package sender

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"watchtower/internal/agent/metrics"
	"watchtower/internal/agent/queue"
	"watchtower/internal/backoff"
	"watchtower/internal/clock"
	"watchtower/internal/ratelog"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// Config configures a Sender.
type Config struct {
	Client  telemetryv1.IngestClient
	Queue   queue.Queue
	Metrics *metrics.Metrics
	Backoff *backoff.Backoff

	// APIKey goes out as "authorization: Bearer <key>". It is never logged.
	APIKey string
	// Compression is gzip, zstd or none.
	Compression string
	// SendTimeout bounds one attempt, not the whole retry loop.
	SendTimeout time.Duration
	// Workers is how many batches are in flight at once. One keeps a single
	// agent's batches in order; that is the default.
	Workers int

	// OnLeftover receives a batch that was in flight when ctx ended, so it can be
	// accounted for. The default counts it as a "shutdown" drop; a disk spill
	// would write it out instead.
	OnLeftover func(*queue.Batch)

	Clock  clock.Clock // used for backoff waits
	Logger *slog.Logger
}

// Sender pops batches and delivers each one: retrying with backoff while the
// failure is worth retrying, and dropping, with a counted reason, when it is not.
type Sender struct {
	cfg  Config
	opts []grpc.CallOption
	rl   *ratelog.Limiter
}

func New(cfg Config) (*Sender, error) {
	opts, err := CallOptions(cfg.Compression)
	if err != nil {
		return nil, err
	}
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.Real{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.OnLeftover == nil {
		m := cfg.Metrics
		cfg.OnLeftover = func(b *queue.Batch) { m.DropBatch("shutdown", b.Samples, b.Logs) }
	}
	return &Sender{cfg: cfg, opts: opts, rl: ratelog.New(cfg.Clock, 10*time.Second)}, nil
}

// Run delivers batches until the queue is closed and empty, or ctx ends. A batch
// that ctx interrupts is handed to OnLeftover. Batches still in the queue are
// left there for the caller to drain.
func (s *Sender) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < s.cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.worker(ctx)
		}()
	}
	wg.Wait()
}

func (s *Sender) worker(ctx context.Context) {
	for {
		b, err := s.cfg.Queue.Pop(ctx)
		if err != nil {
			return // queue closed and empty, or ctx ended
		}
		if !s.deliver(ctx, b) {
			s.cfg.OnLeftover(b)
			return
		}
	}
}

// deliver sends b until it succeeds or is dropped. It returns false if ctx ended
// first, leaving b undelivered and unaccounted for.
func (s *Sender) deliver(ctx context.Context, b *queue.Batch) bool {
	m := s.cfg.Metrics
	for attempt := 0; ; attempt++ {
		start := s.cfg.Clock.Now()
		resp, err := s.attempt(ctx, b)
		code := status.Code(err)
		m.SendAttempts.WithLabelValues(code.String()).Inc()
		m.SendDuration.Observe(s.cfg.Clock.Now().Sub(start).Seconds())

		if err == nil {
			s.delivered(b, resp)
			return true
		}
		if ctx.Err() != nil {
			// The attempt failed because shutdown cancelled it. That says nothing
			// about the batch, so it is neither retried nor dropped as an error.
			return false
		}

		d := Classify(err)
		if d.Action == Drop {
			s.dropped(b, d.Reason, err)
			return true
		}

		wait := max(s.cfg.Backoff.Delay(attempt), d.MinDelay)
		m.Retries.WithLabelValues(code.String()).Inc()
		if s.rl.Allow("retry/" + code.String()) {
			s.cfg.Logger.Warn("send failed, will retry",
				"code", code.String(), "attempt", attempt+1, "wait", wait.String(), "batch_id", b.Req.BatchId)
		}
		select {
		case <-s.cfg.Clock.After(wait):
		case <-ctx.Done():
			return false
		}
	}
}

// attempt makes one Write call with its own timeout.
func (s *Sender) attempt(ctx context.Context, b *queue.Batch) (*telemetryv1.WriteResponse, error) {
	callCtx, cancel := context.WithTimeout(ctx, s.cfg.SendTimeout)
	defer cancel()
	if s.cfg.APIKey != "" {
		callCtx = metadata.AppendToOutgoingContext(callCtx, "authorization", "Bearer "+s.cfg.APIKey)
	}
	return s.cfg.Client.Write(callCtx, b.Req, s.opts...)
}

func (s *Sender) delivered(b *queue.Batch, resp *telemetryv1.WriteResponse) {
	m := s.cfg.Metrics
	m.BatchesSent.Inc()
	m.SentItems.WithLabelValues(metrics.KindSample).Add(float64(b.Samples))
	m.SentItems.WithLabelValues(metrics.KindLog).Add(float64(b.Logs))

	rs, rl := resp.GetRejectedSamples(), resp.GetRejectedLogs()
	if rs > 0 || rl > 0 {
		m.RejectedItems.WithLabelValues(metrics.KindSample).Add(float64(rs))
		m.RejectedItems.WithLabelValues(metrics.KindLog).Add(float64(rl))
		if s.rl.Allow("rejected") {
			s.cfg.Logger.Warn("ingest rejected some items as invalid",
				"rejected_samples", rs, "rejected_logs", rl, "batch_id", b.Req.GetBatchId())
		}
	}
}

func (s *Sender) dropped(b *queue.Batch, reason string, err error) {
	s.cfg.Metrics.DropBatch(reason, b.Samples, b.Logs)

	level := slog.LevelWarn
	if reason == "auth" {
		level = slog.LevelError // a config problem: make it loud
	}
	if s.rl.Allow("drop/" + reason) {
		s.cfg.Logger.Log(context.Background(), level, "dropped batch",
			"reason", reason, "samples", b.Samples, "logs", b.Logs,
			"batch_id", b.Req.GetBatchId(), "error", status.Convert(err).Message())
	}
}
