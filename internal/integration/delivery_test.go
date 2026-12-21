package integration

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"watchtower/internal/testutil"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// 1. Happy path.
func TestHappyPath(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	col := newFakeCollector(20, 2)
	ag := startAgent(t, in.addr, keyAcme, col, nil)

	waitFor(t, 20*time.Second, "the collector should produce 2000 samples", func() bool {
		s, _ := col.produced()
		return s >= 2000
	})
	ag.settle(20 * time.Second)

	tt := assertDeliveryInvariant(t, ag, "acme", in.sink)
	if tt.dropped["sample"] != 0 || tt.dropped["log"] != 0 {
		t.Errorf("nothing should be dropped on the happy path: %+v", tt.dropped)
	}
	ps, pl := col.produced()
	if ds, dl, _ := in.sink.distinct("acme"); ds != ps || dl != pl {
		t.Errorf("the sink holds %d samples and %d logs, want all %d and %d", ds, dl, ps, pl)
	}

	ids := in.sink.BatchIDCounts("acme")
	if len(ids) == 0 {
		t.Fatal("no batches reached the sink")
	}
	for id, n := range ids {
		if n != 1 {
			t.Errorf("batch %s reached the sink %d times, want exactly once", id, n)
		}
	}
}

// 2. Ingest killed mid-stream, then restarted on the same address.
func TestIngestKilledThenRestarted(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	col := newFakeCollector(10, 1)
	ag := startAgent(t, in.addr, keyAcme, col, func(s *agentSetup) {
		s.cfg.QueueMaxBatches = 5000 // the outage must fit: nothing may be dropped
		// With the random factor fixed just under 1, each retry waits almost the
		// full ceiling, so the gaps are predictable: 20, 40, 80, 160, 320, 320 ms.
		s.opts.Rand = func() float64 { return 0.999 }
	})

	waitFor(t, 20*time.Second, "data should be flowing", func() bool {
		s, _, _ := in.sink.distinct("acme")
		return s >= 200
	})

	in.Stop()
	killed := time.Now()

	// The collector keeps producing and the sender keeps trying.
	var failed []attempt
	waitFor(t, 30*time.Second, "at least 7 failed attempts after the kill, with data queueing up", func() bool {
		failed = failed[:0]
		for _, a := range ag.attempts.snapshot() {
			if a.code != codes.OK && a.end.After(killed) {
				failed = append(failed, a)
			}
		}
		return len(failed) >= 7 && ag.a.QueueLen() >= 3
	})

	// Retry gaps grow exponentially up to the cap.
	base, ceiling := ag.cfg.BackoffBase, ag.cfg.BackoffCap
	var gaps []time.Duration
	for i := 0; i+1 < 7; i++ {
		gap := failed[i+1].start.Sub(failed[i].end)
		gaps = append(gaps, gap)
		want := min(ceiling, base<<i)
		if gap < want*9/10 || gap > want+400*time.Millisecond {
			t.Errorf("gap before retry %d = %v, want about %v", i+1, gap, want)
		}
	}
	if gaps[len(gaps)-1] < gaps[0]*8 {
		t.Errorf("gaps did not grow: %v", gaps)
	}
	t.Logf("retry gaps: %v", gaps)

	in.Start() // same address
	ag.settle(30 * time.Second)

	tt := assertDeliveryInvariant(t, ag, "acme", in.sink)
	if tt.dropped["sample"] != 0 || tt.dropped["log"] != 0 {
		t.Errorf("everything fit in the queue, so nothing may be dropped: %+v", tt.dropped)
	}
	ps, pl := col.produced()
	if ds, dl, _ := in.sink.distinct("acme"); ds != ps || dl != pl {
		t.Errorf("sink holds %d/%d, produced %d/%d: data from the outage was lost", ds, dl, ps, pl)
	}
}

// 3. An outage longer than the buffer: the oldest batches are dropped, every
// drop is counted, and the books balance exactly.
func TestOutageLongerThanTheBuffer(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	col := newFakeCollector(25, 5)
	ag := startAgent(t, in.addr, keyAcme, col, func(s *agentSetup) {
		s.cfg.QueueMaxBatches = 3
		s.cfg.BatchMaxItems = 30
	})

	waitFor(t, 20*time.Second, "data should be flowing", func() bool {
		s, _, _ := in.sink.distinct("acme")
		return s >= 100
	})
	in.Stop()

	var maxQueue float64
	reg := ag.a.Registry()
	waitFor(t, 30*time.Second, "the queue should overflow and drop batches", func() bool {
		maxQueue = max(maxQueue, testutil.Sum(reg, "agent_queue_batches", nil))
		return testutil.Sum(reg, "agent_dropped_batches_total", map[string]string{"reason": "queue_full"}) >= 10
	})
	if maxQueue > 3 {
		t.Errorf("the queue held %v batches, its bound is 3", maxQueue)
	}

	in.Start()
	ag.settle(30 * time.Second)

	tt := assertDeliveryInvariant(t, ag, "acme", in.sink)
	if droppedFor(reg, "sample", "queue_full") == 0 || tt.dropped["sample"] != droppedFor(reg, "sample", "queue_full") {
		t.Errorf("samples were dropped only for queue_full, and some must have been: %+v", tt.dropped)
	}
	if tt.sent["sample"] == 0 {
		t.Error("nothing was delivered after the restart")
	}
	if got := testutil.Sum(reg, "agent_dropped_batches_total", map[string]string{"reason": "queue_full"}); got < 10 {
		t.Errorf("dropped batches = %v", got)
	}
}

// 4. The sink is down, so ingest answers Unavailable and the agent retries.
func TestSinkDownThenUp(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	col := newFakeCollector(10, 1)
	ag := startAgent(t, in.addr, keyAcme, col, func(s *agentSetup) { s.cfg.QueueMaxBatches = 5000 })
	reg := ag.a.Registry()

	// Never OK for a batch the sink does not hold: whatever the agent has had
	// acknowledged, the sink has. The agent's counter is read first and the sink's
	// after, and the sink only grows, so this holds at every instant.
	acknowledgedIsHeld := func() {
		t.Helper()
		acked := readTotals(reg).sent
		ds, dl, _ := in.sink.distinct("acme")
		if float64(ds) < acked["sample"] || float64(dl) < acked["log"] {
			t.Fatalf("agent was told OK for %v samples and %v logs, but the sink holds %d and %d", acked["sample"], acked["log"], ds, dl)
		}
	}

	waitFor(t, 20*time.Second, "data should be flowing", func() bool {
		acknowledgedIsHeld()
		s, _, _ := in.sink.distinct("acme")
		return s >= 100
	})

	in.sink.SetDown(true)
	// After the first Unavailable the sender has a single batch in hand and no
	// call can be in flight (one sender), so the sink must stand still from here.
	waitFor(t, 20*time.Second, "an Unavailable response", func() bool {
		return testutil.Sum(reg, "agent_send_attempts_total", map[string]string{"code": "Unavailable"}) >= 1
	})
	frozen, _, _ := in.sink.distinct("acme")
	waitFor(t, 30*time.Second, "several retries while the sink is down", func() bool {
		acknowledgedIsHeld()
		return testutil.Sum(reg, "agent_retries_total", map[string]string{"code": "Unavailable"}) >= 5 && ag.a.QueueLen() >= 3
	})
	if now, _, _ := in.sink.distinct("acme"); now != frozen {
		t.Errorf("the sink grew from %d to %d samples while it was down", frozen, now)
	}
	if testutil.Sum(in.Registry(), "ingest_produce_errors_total", nil) < 1 {
		t.Error("ingest did not record the sink failures")
	}
	if testutil.Sum(in.Registry(), "ingest_throttled_requests_total", nil) != 0 {
		t.Error("failed produces must refund their rate-limit tokens, not throttle the retries")
	}

	in.sink.SetDown(false)
	waitFor(t, 30*time.Second, "everything to be delivered", func() bool {
		acknowledgedIsHeld()
		ok, _ := ag.settledAfterPause()
		return ok
	})

	tt := assertDeliveryInvariant(t, ag, "acme", in.sink)
	if tt.dropped["sample"] != 0 || tt.dropped["log"] != 0 {
		t.Errorf("nothing may be dropped: %+v", tt.dropped)
	}
	for id, n := range in.sink.BatchIDCounts("acme") {
		if n != 1 {
			t.Errorf("batch %s is in the sink %d times", id, n)
		}
	}
}

// settledAfterPause pauses the collector (once) and reports settled().
func (r *runningAgent) settledAfterPause() (bool, string) {
	r.col.pause()
	return r.settled()
}

// 6. The same batch_id twice: produced once, and the second answer says duplicate.
func TestDuplicateBatchIDIsProducedOnce(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()

	conn, err := grpc.NewClient(in.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := telemetryv1.NewIngestClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+keyAcme)

	req := &telemetryv1.WriteRequest{
		BatchId: "11111111-2222-7333-8444-555555555555",
		Series: []*telemetryv1.Series{{
			Labels:  map[string]string{"__name__": "dup_test"},
			Samples: []*telemetryv1.Sample{{TsMs: time.Now().UnixMilli(), Value: 1}, {TsMs: time.Now().UnixMilli(), Value: 2}},
		}},
	}
	first, err := client.Write(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Write(ctx, req)
	if err != nil {
		t.Fatalf("a duplicate is not an error, the client must see success: %v", err)
	}

	if first.GetDuplicate() || first.GetAcceptedSamples() != 2 {
		t.Errorf("first response = %v", first)
	}
	if !second.GetDuplicate() {
		t.Errorf("second response = %v, want duplicate=true", second)
	}
	if got := in.sink.Total().Samples; got != 2 {
		t.Errorf("the sink holds %d samples, want 2: the duplicate must not be produced", got)
	}
	if n := in.sink.BatchIDCounts("acme")[req.BatchId]; n != 1 {
		t.Errorf("batch produced %d times", n)
	}
	if testutil.Sum(in.Registry(), "ingest_dedup_hits_total", nil) != 1 {
		t.Error("the dedup hit was not counted")
	}
}

// 7. Cancelling the agent's root context with data still buffered delivers it.
func TestShutdownFlushesEverythingBuffered(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	col := newFakeCollector(20, 2)
	logs := &syncBuffer{}
	logPath := filepath.Join(t.TempDir(), "app.log") // does not exist yet
	ag := startAgent(t, in.addr, keyAcme, col, func(s *agentSetup) {
		// Nothing seals by itself during the test: the data stays buffered.
		s.cfg.BatchFlushInterval = time.Hour
		s.cfg.StatsdFlushInterval = time.Hour
		s.cfg.BatchMaxItems = 1_000_000
		s.cfg.BatchMaxBytes = 32 << 20
		s.cfg.QueueMaxBytes = 64 << 20
		s.cfg.StatsdUDPAddr = "127.0.0.1:0"
		s.cfg.LogFiles = []string{logPath}
		s.opts.Logger = newJSONLogger(logs)
	})
	reg := ag.a.Registry()

	// Feed the other two inputs: StatsD lines over HTTP, and lines in a tailed
	// file. A file that does not exist when the agent starts is read from its
	// first byte once it appears, so once the tailer says it is waiting for the
	// file, exactly the lines written here will be read.
	postStatsd(t, ag, "shutdown.counter:3|c\nshutdown.gauge:7|g\n")
	waitFor(t, 20*time.Second, "the tailer to wait for the file", func() bool {
		return strings.Contains(logs.String(), `"from":"beginning"`)
	})
	if err := os.WriteFile(logPath, []byte("one\ntwo\nthree\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, "the three file lines to be accepted", func() bool {
		return testutil.Sum(reg, "agent_items_collected_total", map[string]string{"kind": "log", "source": "logtail"}) == 3
	})
	waitFor(t, 20*time.Second, "the collector to have produced 400 samples", func() bool {
		s, _ := col.produced()
		return s >= 400
	})

	if got := in.sink.Total().Samples; got != 0 {
		t.Fatalf("%d samples were sent before the shutdown; the test needs them buffered", got)
	}
	if got := readTotals(reg).sent["sample"]; got != 0 {
		t.Fatalf("%v samples acknowledged before the shutdown", got)
	}

	began := time.Now()
	if err := ag.Stop(); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if took := time.Since(began); took > ag.cfg.ShutdownTimeout {
		t.Errorf("shutdown took %v, longer than --shutdown-timeout %v", took, ag.cfg.ShutdownTimeout)
	}

	// Count the two other inputs as produced: the aggregated StatsD series (one
	// counter, one gauge) and the three file lines.
	statsdSamples := testutil.Sum(reg, "agent_items_collected_total", map[string]string{"kind": "sample", "source": "statsd"})
	if statsdSamples != 2 {
		t.Errorf("the final StatsD flush produced %v samples, want 2 (one counter, one gauge)", statsdSamples)
	}
	col.addExternal(int64(statsdSamples), 3)
	tt := assertDeliveryInvariant(t, ag, "acme", in.sink)
	for _, kind := range []string{"sample", "log"} {
		if got := droppedFor(reg, kind, "shutdown"); got != 0 {
			t.Errorf("%v %ss were counted as shutdown drops; the shutdown must flush them", got, kind)
		}
		if tt.dropped[kind] != 0 {
			t.Errorf("%ss dropped for some reason: %v", kind, tt.dropped[kind])
		}
	}
	if ag.a.QueueLen() != 0 {
		t.Error("the queue was not drained")
	}
	if !containsAll(logs.String(), `"msg":"agent stopped"`, `"unsent_batches":0`) {
		t.Errorf("the shutdown summary should report nothing unsent: %s", logs.String())
	}
	if ds, _, _ := in.sink.distinct("acme"); ds < 402 {
		t.Errorf("sink holds %d samples; the collector's 400 and the 2 StatsD samples were all buffered at shutdown", ds)
	}
}

// 7b. The other half of shutdown: when ingest cannot be reached, what is left at
// the deadline is counted as "shutdown" drops, logged, and the books still balance.
func TestShutdownDeadlineCountsWhatIsLeft(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	in.Stop() // nobody is listening

	col := newFakeCollector(20, 2)
	logs := &syncBuffer{}
	ag := startAgent(t, in.addr, keyAcme, col, func(s *agentSetup) {
		s.cfg.ShutdownTimeout = 400 * time.Millisecond
		s.cfg.BackoffBase, s.cfg.BackoffCap = 10*time.Millisecond, 50*time.Millisecond
		s.opts.Logger = newJSONLogger(logs)
	})
	reg := ag.a.Registry()
	waitFor(t, 20*time.Second, "data to queue up", func() bool {
		s, _ := col.produced()
		return s >= 300 && ag.a.QueueLen() >= 2
	})

	began := time.Now()
	if err := ag.Stop(); err != nil {
		t.Fatal(err)
	}
	took := time.Since(began)
	if took < 300*time.Millisecond {
		t.Errorf("shutdown took %v: it should keep trying until the %v timeout", took, ag.cfg.ShutdownTimeout)
	}
	if took > 10*time.Second {
		t.Errorf("shutdown took %v, far over the %v timeout", took, ag.cfg.ShutdownTimeout)
	}

	assertDeliveryInvariant(t, ag, "acme", in.sink)
	if droppedFor(reg, "sample", "shutdown") == 0 || droppedFor(reg, "log", "shutdown") == 0 {
		t.Error("the unsent data should be counted with reason=shutdown")
	}
	if !containsAll(logs.String(), `"msg":"agent stopped"`, `"unsent_batches"`) || containsAll(logs.String(), `"unsent_batches":0`) {
		t.Errorf("the total unsent should be logged: %s", logs.String())
	}
}

// 8. Compression works end to end, and really shrinks what crosses the wire.
func TestCompressionEndToEnd(t *testing.T) {
	perItem := map[string]float64{}
	for _, mode := range []string{"none", "gzip", "zstd"} {
		t.Run(mode, func(t *testing.T) {
			var wire atomic.Int64
			in := newIngest(t, defaultTenants(), withListenerWrap(func(l net.Listener) net.Listener {
				return countingListener{Listener: l, bytes: &wire}
			}))
			in.Start()
			col := newFakeCollector(200, 10)
			ag := startAgent(t, in.addr, keyAcme, col, func(s *agentSetup) {
				s.cfg.Compression = mode
				s.cfg.BatchMaxItems = 2000
			})
			waitFor(t, 30*time.Second, "10000 samples", func() bool {
				s, _ := col.produced()
				return s >= 10000
			})
			ag.settle(30 * time.Second)

			assertDeliveryInvariant(t, ag, "acme", in.sink)
			ps, pl := col.produced()
			if ds, dl, _ := in.sink.distinct("acme"); ds != ps || dl != pl {
				t.Errorf("sink holds %d/%d, produced %d/%d", ds, dl, ps, pl)
			}
			perItem[mode] = float64(wire.Load()) / float64(ps+pl)
			t.Logf("%s: %.1f bytes on the wire per item", mode, perItem[mode])
		})
	}
	for _, mode := range []string{"gzip", "zstd"} {
		if perItem[mode] == 0 || perItem["none"] == 0 {
			continue // a subtest already failed
		}
		if perItem[mode] > perItem["none"]*0.7 {
			t.Errorf("%s sent %.1f bytes/item against %.1f uncompressed: it did not compress", mode, perItem[mode], perItem["none"])
		}
	}
}
