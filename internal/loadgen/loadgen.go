// Package loadgen generates load for the demo and the throttling tests. It has
// two modes: StatsD, which sends UDP packets to an agent, and Direct, which acts
// as an agent and calls Write on ingest with a given API key.
package loadgen

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"watchtower/internal/agent/sender"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// Stats are the running totals of a load run. It is safe to read while the run
// is going.
type Stats struct {
	Requests  atomic.Int64 // Write calls made, including retries
	Accepted  atomic.Int64 // samples ingest accepted
	Rejected  atomic.Int64 // samples ingest rejected as invalid
	Duplicate atomic.Int64 // responses marked duplicate
	Throttled atomic.Int64 // ResourceExhausted with RetryInfo
	Failed    atomic.Int64 // any other failed call
	Sent      atomic.Int64 // StatsD lines sent
}

// Snapshot is a plain copy of Stats.
type Snapshot struct {
	Requests, Accepted, Rejected, Duplicate, Throttled, Failed, Sent int64
}

func (s *Stats) Snapshot() Snapshot {
	return Snapshot{
		Requests: s.Requests.Load(), Accepted: s.Accepted.Load(), Rejected: s.Rejected.Load(),
		Duplicate: s.Duplicate.Load(), Throttled: s.Throttled.Load(), Failed: s.Failed.Load(), Sent: s.Sent.Load(),
	}
}

// DirectConfig configures RunDirect.
type DirectConfig struct {
	Addr     string
	APIKey   string
	TenantID string // advisory field of the request; empty leaves it unset
	// Rate is the target samples per second across all workers. Zero means no
	// limit: each worker sends as fast as ingest answers.
	Rate        float64
	BatchSize   int // samples per request; default 100
	Workers     int // concurrent requests; default 1
	Series      int // distinct series; default 10
	Compression string
	// Metric is the metric name of every sample. Default "loadgen_metric".
	Metric      string
	DialOptions []grpc.DialOption
	Logger      *slog.Logger
}

// RunDirect sends batches to ingest until ctx ends, behaving like an agent: a
// throttled batch is retried after the delay ingest asked for, an unavailable
// ingest is retried after a short pause, and a batch is never resent under a
// different batch_id. It returns after every worker has stopped.
func RunDirect(ctx context.Context, cfg DirectConfig, stats *Stats) error {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.Series <= 0 {
		cfg.Series = 10
	}
	if cfg.Metric == "" {
		cfg.Metric = "loadgen_metric"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	callOpts, err := sender.CallOptions(cfg.Compression)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(cfg.Addr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, cfg.DialOptions...)...)
	if err != nil {
		return err
	}
	defer conn.Close()
	client := telemetryv1.NewIngestClient(conn)

	var limiter *rate.Limiter
	if cfg.Rate > 0 {
		// A burst of one batch per worker lets every worker send without waiting
		// for the others, and keeps the average at Rate.
		limiter = rate.NewLimiter(rate.Limit(cfg.Rate), cfg.BatchSize*cfg.Workers)
	}

	var wg sync.WaitGroup
	for w := 0; w < cfg.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			(&worker{cfg: cfg, client: client, callOpts: callOpts, limiter: limiter, stats: stats, id: w}).run(ctx)
		}()
	}
	wg.Wait()
	return nil
}

type worker struct {
	cfg      DirectConfig
	client   telemetryv1.IngestClient
	callOpts []grpc.CallOption
	limiter  *rate.Limiter
	stats    *Stats
	id       int
}

func (w *worker) run(ctx context.Context) {
	for ctx.Err() == nil {
		if w.limiter != nil {
			if err := w.limiter.WaitN(ctx, w.cfg.BatchSize); err != nil {
				return
			}
		}
		w.send(ctx, w.build())
	}
}

func (w *worker) build() *telemetryv1.WriteRequest {
	now := time.Now().UnixMilli()
	bySeries := make([]*telemetryv1.Series, w.cfg.Series)
	for i := range bySeries {
		bySeries[i] = &telemetryv1.Series{Labels: map[string]string{
			"__name__": w.cfg.Metric,
			"worker":   fmt.Sprint(w.id),
			"series":   fmt.Sprint(i),
		}}
	}
	for i := 0; i < w.cfg.BatchSize; i++ {
		s := bySeries[i%len(bySeries)]
		s.Samples = append(s.Samples, &telemetryv1.Sample{TsMs: now + int64(i), Value: rand.Float64()})
	}
	req := &telemetryv1.WriteRequest{BatchId: uuid.Must(uuid.NewV7()).String(), Series: bySeries}
	req.TenantId = w.cfg.TenantID
	return req
}

// send delivers req, retrying what an agent would retry.
func (w *worker) send(ctx context.Context, req *telemetryv1.WriteRequest) {
	for ctx.Err() == nil {
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		callCtx = metadata.AppendToOutgoingContext(callCtx, "authorization", "Bearer "+w.cfg.APIKey)
		resp, err := w.client.Write(callCtx, req, w.callOpts...)
		cancel()
		w.stats.Requests.Add(1)

		if err == nil {
			w.stats.Accepted.Add(resp.GetAcceptedSamples())
			w.stats.Rejected.Add(resp.GetRejectedSamples())
			if resp.GetDuplicate() {
				w.stats.Duplicate.Add(1)
			}
			return
		}
		if runOver(ctx) {
			return // cut off by the end of the run, not a failure
		}

		d := sender.Classify(err)
		if d.Action == sender.Drop {
			w.stats.Failed.Add(1)
			w.cfg.Logger.Warn("batch refused for good", "reason", d.Reason, "error", status.Convert(err).Message())
			return
		}
		if d.MinDelay > 0 {
			w.stats.Throttled.Add(1)
		} else {
			w.stats.Failed.Add(1)
		}
		wait := max(d.MinDelay, 50*time.Millisecond)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return
		}
	}
}

// runOver reports whether the run has ended. The deadline is checked as well as
// Err because gRPC can fail a call for passing the deadline a moment before the
// context's own timer has fired.
func runOver(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline)
}

// StatsdConfig configures RunStatsD.
type StatsdConfig struct {
	Addr string // the agent's UDP address
	// Rate is lines per second. Zero means 1000.
	Rate           float64
	LinesPerPacket int // default 20
	Metrics        int // distinct metric names; default 10
	Logger         *slog.Logger
}

// RunStatsD sends StatsD lines (counters, gauges and timers) until ctx ends.
func RunStatsD(ctx context.Context, cfg StatsdConfig, stats *Stats) error {
	if cfg.Rate <= 0 {
		cfg.Rate = 1000
	}
	if cfg.LinesPerPacket <= 0 {
		cfg.LinesPerPacket = 20
	}
	if cfg.Metrics <= 0 {
		cfg.Metrics = 10
	}
	conn, err := net.Dial("udp", cfg.Addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	limiter := rate.NewLimiter(rate.Limit(cfg.Rate), cfg.LinesPerPacket)
	var b strings.Builder
	for n := 0; ; n++ {
		if err := limiter.WaitN(ctx, cfg.LinesPerPacket); err != nil {
			return nil
		}
		b.Reset()
		for i := 0; i < cfg.LinesPerPacket; i++ {
			m := (n*cfg.LinesPerPacket + i) % cfg.Metrics
			switch i % 3 {
			case 0:
				fmt.Fprintf(&b, "loadgen.requests_%d:1|c|#route:r%d\n", m, m)
			case 1:
				fmt.Fprintf(&b, "loadgen.queue_depth_%d:%d|g\n", m, rand.IntN(100))
			default:
				fmt.Fprintf(&b, "loadgen.latency_%d:%.1f|ms|#route:r%d\n", m, rand.Float64()*50, m)
			}
		}
		if _, err := conn.Write([]byte(b.String())); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			stats.Failed.Add(1)
			var ne net.Error
			if !errors.As(err, &ne) { // not a transient network error
				return err
			}
			continue
		}
		stats.Sent.Add(int64(cfg.LinesPerPacket))
	}
}
