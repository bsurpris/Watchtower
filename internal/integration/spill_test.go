package integration

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"watchtower/internal/testutil"
)

func spillFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".batch") {
			out = append(out, e.Name())
		}
	}
	return out
}

// M6, overflow: an outage longer than the memory queue. Without a spill the oldest
// batches are dropped (test 3). With one, they go to disk, nothing is dropped,
// and they are replayed when ingest is back.
func TestSpillOverflowKeepsEverythingAndReplaysIt(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	dir := filepath.Join(t.TempDir(), "spill")
	col := newFakeCollector(25, 5)
	ag := startAgent(t, in.addr, keyAcme, col, func(s *agentSetup) {
		s.cfg.QueueMaxBatches = 3
		s.cfg.BatchMaxItems = 30
		s.cfg.SpillDir = dir
	})
	reg := ag.a.Registry()

	waitFor(t, 20*time.Second, "data should be flowing", func() bool {
		s, _, _ := in.sink.distinct("acme")
		return s >= 100
	})
	in.Stop()
	waitFor(t, 30*time.Second, "batches to overflow onto the disk", func() bool {
		return testutil.Sum(reg, "agent_spilled_batches_total", map[string]string{"reason": "overflow"}) >= 10 &&
			len(spillFiles(t, dir)) >= 10
	})
	if got := testutil.Sum(reg, "agent_dropped_batches_total", nil); got != 0 {
		t.Errorf("%v batches were dropped although the disk had room", got)
	}
	if testutil.Sum(reg, "agent_spill_bytes", nil) == 0 {
		t.Error("the spill gauge does not show what is on disk")
	}

	in.Start()
	ag.settle(30 * time.Second)

	tt := assertDeliveryInvariant(t, ag, "acme", in.sink)
	if tt.dropped["sample"] != 0 || tt.dropped["log"] != 0 {
		t.Errorf("nothing may be dropped: %+v", tt.dropped)
	}
	ps, pl := col.produced()
	if ds, dl, _ := in.sink.distinct("acme"); ds != ps || dl != pl {
		t.Errorf("sink holds %d/%d, produced %d/%d", ds, dl, ps, pl)
	}
	if testutil.Sum(reg, "agent_replayed_batches_total", nil) < 10 {
		t.Error("the spilled batches were not replayed")
	}
	if n := in.sink.lateSamples(); n != 0 {
		t.Errorf("%d samples arrived after newer ones of their series: the backlog was not sent oldest first", n)
	}
	if files := spillFiles(t, dir); len(files) != 0 {
		t.Errorf("spill files left after everything was delivered: %v", files)
	}
}

// M6, shutdown and replay: what is unsent when the agent stops is written to
// disk instead of being counted as lost, and the next agent started on the same
// directory delivers it.
func TestSpillShutdownThenNextRunReplays(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	in.Stop() // run 1 cannot deliver anything
	dir := filepath.Join(t.TempDir(), "spill")

	col1 := newFakeCollector(20, 2)
	logs := &syncBuffer{}
	ag1 := startAgent(t, in.addr, keyAcme, col1, func(s *agentSetup) {
		s.cfg.QueueMaxBatches = 4
		s.cfg.BatchMaxItems = 40
		s.cfg.SpillDir = dir
		s.cfg.ShutdownTimeout = 400 * time.Millisecond
		s.opts.Logger = newJSONLogger(logs)
	})
	reg1 := ag1.a.Registry()
	waitFor(t, 20*time.Second, "data to pile up past the memory queue", func() bool {
		s, _ := col1.produced()
		return s >= 600 && testutil.Sum(reg1, "agent_spilled_batches_total", map[string]string{"reason": "overflow"}) >= 1
	})
	if err := ag1.Stop(); err != nil {
		t.Fatal(err)
	}

	// Run 1: nothing delivered, nothing lost, everything on disk.
	ps, pl := col1.produced()
	if got := readTotals(reg1); got.sent["sample"] != 0 || got.dropped["sample"] != 0 || got.dropped["log"] != 0 {
		t.Errorf("run 1 should have delivered nothing and dropped nothing: %+v", got)
	}
	if testutil.Sum(reg1, "agent_spilled_batches_total", map[string]string{"reason": "shutdown"}) < 1 {
		t.Error("the unsent batches at shutdown were not spilled")
	}
	files := spillFiles(t, dir)
	if len(files) == 0 {
		t.Fatal("no spill files after shutdown")
	}
	if !containsAll(logs.String(), `"msg":"agent stopped"`, `"spilled_batches"`) || containsAll(logs.String(), `"spilled_batches":0`) {
		t.Errorf("the shutdown summary should say how many batches were spilled: %s", logs.String())
	}
	t.Logf("run 1 produced %d samples and %d logs and left %d files", ps, pl, len(files))

	// Run 2: ingest is back and a new agent starts on the same directory, with
	// fresh data of its own.
	in.Start()
	col2 := newFakeCollector(20, 2)
	ag2 := startAgent(t, in.addr, keyAcme, col2, func(s *agentSetup) {
		s.cfg.BatchMaxItems = 40
		s.cfg.SpillDir = dir
	})
	reg2 := ag2.a.Registry()
	waitFor(t, 30*time.Second, "run 2 to deliver what run 1 left", func() bool {
		ds, _, _ := in.sink.distinct("acme")
		return ds > ps
	})
	col2.pause()
	waitFor(t, 30*time.Second, "run 1's and run 2's data to arrive", func() bool {
		ds, dl, _ := in.sink.distinct("acme")
		ps2, pl2 := col2.produced()
		return ds == ps+ps2 && dl == pl+pl2
	})
	if n := in.sink.lateSamples(); n != 0 {
		t.Errorf("%d samples arrived after newer ones of their series: run 1's backlog should go first", n)
	}
	waitFor(t, 10*time.Second, "the spill directory to empty", func() bool { return len(spillFiles(t, dir)) == 0 })
	if got := testutil.Sum(reg2, "agent_replayed_batches_total", nil); got < float64(len(files)) {
		t.Errorf("replayed %v batches, want at least the %d that were on disk", got, len(files))
	}
	if got := readTotals(reg2).dropped["sample"]; got != 0 {
		t.Errorf("run 2 dropped %v samples", got)
	}
	for id, n := range in.sink.BatchIDCounts("acme") {
		if n != 1 {
			t.Errorf("batch %s reached the sink %d times", id, n)
		}
	}
}

// M6, size cap: when the disk is full too, the oldest spilled batches are
// dropped, counted as spill_full, and the books still balance.
func TestSpillFullDropsOldestAndCountsIt(t *testing.T) {
	in := newIngest(t, defaultTenants())
	in.Start()
	dir := filepath.Join(t.TempDir(), "spill")
	col := newFakeCollector(25, 5)
	ag := startAgent(t, in.addr, keyAcme, col, func(s *agentSetup) {
		s.cfg.QueueMaxBatches = 2
		s.cfg.BatchMaxItems = 30
		s.cfg.SpillDir = dir
		s.cfg.SpillMaxBytes = 6 << 10 // a handful of batches
	})
	reg := ag.a.Registry()

	waitFor(t, 20*time.Second, "data should be flowing", func() bool {
		s, _, _ := in.sink.distinct("acme")
		return s >= 100
	})
	in.Stop()
	waitFor(t, 30*time.Second, "the spill directory to overflow", func() bool {
		return testutil.Sum(reg, "agent_dropped_batches_total", map[string]string{"reason": "spill_full"}) >= 3
	})
	if got := testutil.Sum(reg, "agent_spill_bytes", nil); got > 6<<10 {
		t.Errorf("the spill holds %v bytes, over its 6 KiB cap", got)
	}

	in.Start()
	ag.settle(30 * time.Second)

	tt := assertDeliveryInvariant(t, ag, "acme", in.sink)
	if droppedFor(reg, "sample", "spill_full") == 0 || tt.dropped["sample"] != droppedFor(reg, "sample", "spill_full") {
		t.Errorf("samples may only have been dropped for spill_full, and some must have been: %+v", tt.dropped)
	}
	if tt.sent["sample"] == 0 {
		t.Error("nothing was delivered after the restart")
	}
}
