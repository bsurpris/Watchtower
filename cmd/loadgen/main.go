// Command loadgen generates load for the demo and for throttling experiments.
//
//	loadgen --mode=statsd --statsd-addr=127.0.0.1:8125 --rate=2000
//	loadgen --mode=direct --ingest-addr=localhost:9100 --api-key-file=key.txt --rate=5000
//
// In statsd mode it sends StatsD packets to an agent. In direct mode it acts as
// an agent itself and calls Write on ingest with the given API key, honouring
// RetryInfo when it is throttled.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"watchtower/internal/loadgen"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string, out io.Writer) error {
	fs := flag.NewFlagSet("loadgen", flag.ContinueOnError)
	fs.SetOutput(out)
	var (
		mode       = fs.String("mode", "statsd", "statsd (send StatsD packets to an agent) or direct (act as an agent and call Write)")
		duration   = fs.Duration("duration", 0, "stop after this long; 0 runs until interrupted")
		reportEach = fs.Duration("report-interval", 5*time.Second, "how often to log progress; 0 disables")
		rate       = fs.Float64("rate", 0, "target rate: StatsD lines per second (default 1000) or, in direct mode, samples per second (0 = flat out)")

		statsdAddr = fs.String("statsd-addr", "127.0.0.1:8125", "statsd mode: the agent's UDP address")
		perPacket  = fs.Int("lines-per-packet", 20, "statsd mode: lines in each UDP packet")
		metrics    = fs.Int("metrics", 10, "statsd mode: distinct metric names")

		ingestAddr  = fs.String("ingest-addr", "localhost:9100", "direct mode: ingest gRPC address")
		apiKeyFile  = fs.String("api-key-file", "", "direct mode: file holding the API key (or set LOADGEN_API_KEY)")
		tenantID    = fs.String("tenant-id", "", "direct mode: advisory tenant_id to send")
		batchSize   = fs.Int("batch-size", 100, "direct mode: samples per request")
		workers     = fs.Int("workers", 1, "direct mode: concurrent requests")
		series      = fs.Int("series", 10, "direct mode: distinct series")
		compression = fs.String("compression", "none", "direct mode: gzip, zstd or none")
		metric      = fs.String("metric", "loadgen_metric", "direct mode: metric name")
		name        = fs.String("name", "loadgen", "name to put in progress logs")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(out, nil)).With("service", "loadgen", "name", *name)

	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	stats := &loadgen.Stats{}
	done := make(chan error, 1)
	switch *mode {
	case "statsd":
		go func() {
			done <- loadgen.RunStatsD(ctx, loadgen.StatsdConfig{
				Addr: *statsdAddr, Rate: *rate, LinesPerPacket: *perPacket, Metrics: *metrics, Logger: log,
			}, stats)
		}()
	case "direct":
		key := strings.TrimSpace(getenv("LOADGEN_API_KEY"))
		if *apiKeyFile != "" {
			b, err := os.ReadFile(*apiKeyFile)
			if err != nil {
				return fmt.Errorf("--api-key-file: %w", err)
			}
			key = strings.TrimSpace(string(b))
		}
		if key == "" {
			return errors.New("direct mode needs an API key: --api-key-file or LOADGEN_API_KEY")
		}
		go func() {
			done <- loadgen.RunDirect(ctx, loadgen.DirectConfig{
				Addr: *ingestAddr, APIKey: key, TenantID: *tenantID, Rate: *rate, BatchSize: *batchSize,
				Workers: *workers, Series: *series, Compression: *compression, Metric: *metric, Logger: log,
			}, stats)
		}()
	default:
		return fmt.Errorf("--mode must be statsd or direct, not %q", *mode)
	}
	log.Info("load started", "mode", *mode)

	var ticks <-chan time.Time
	if *reportEach > 0 {
		t := time.NewTicker(*reportEach)
		defer t.Stop()
		ticks = t.C
	}
	prev, prevAt := loadgen.Snapshot{}, time.Now()
	for {
		select {
		case err := <-done:
			s := stats.Snapshot()
			log.Info("load finished", "requests", s.Requests, "accepted", s.Accepted, "throttled", s.Throttled,
				"failed", s.Failed, "statsd_lines", s.Sent)
			return err
		case now := <-ticks:
			s := stats.Snapshot()
			secs := now.Sub(prevAt).Seconds()
			log.Info("progress",
				"accepted_per_s", float64(s.Accepted-prev.Accepted)/secs,
				"statsd_lines_per_s", float64(s.Sent-prev.Sent)/secs,
				"throttled", s.Throttled, "failed", s.Failed, "accepted_total", s.Accepted)
			prev, prevAt = s, now
		}
	}
}
