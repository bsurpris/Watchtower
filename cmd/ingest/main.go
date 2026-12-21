// Command ingest authenticates, rate-limits and validates telemetry batches and
// hands them to a durable sink, acknowledging a client only after the sink
// confirms.
//
//	ingest [flags]            run the service
//	ingest hash-key [KEY]     print the SHA-256 hex of an API key for tenants.yaml
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"watchtower/internal/ingest/auth"
	"watchtower/internal/ingest/server"
	"watchtower/internal/ingest/sink"
	"watchtower/internal/ingest/validate"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "hash-key" {
		if err := hashKey(os.Args[2:], os.Stdin, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "ingest hash-key:", err)
			os.Exit(1)
		}
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "ingest:", err)
		os.Exit(1)
	}
}

// hashKey prints the hash of the key given as an argument, or read from stdin
// when there is none (so the key need not appear in shell history).
func hashKey(args []string, stdin io.Reader, stdout io.Writer) error {
	var key string
	switch len(args) {
	case 0:
		line, err := bufio.NewReader(stdin).ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		key = strings.TrimRight(line, "\r\n")
	case 1:
		key = args[0]
	default:
		return errors.New("usage: ingest hash-key [KEY]")
	}
	if key == "" {
		return errors.New("empty key")
	}
	fmt.Fprintln(stdout, auth.HashKey(key))
	return nil
}

func run(ctx context.Context, args []string, logOut io.Writer) error {
	fs := flag.NewFlagSet("ingest", flag.ContinueOnError)
	var (
		grpcAddr   = fs.String("grpc-addr", ":9100", "gRPC listen address")
		httpAddr   = fs.String("http-addr", ":9102", "HTTP listen address (/metrics, and /debug/sink with --dev)")
		tenants    = fs.String("tenants", "configs/tenants.yaml", "tenants file: SHA-256 of each API key mapped to its tenant and limits")
		dev        = fs.Bool("dev", false, "enable gRPC reflection and the /debug/sink fault-injection endpoint")
		logLevel   = fs.String("log-level", "info", "log level: debug, info, warn or error")
		maxRecv    = fs.Int("max-recv-msg-size", 8<<20, "largest request ingest accepts, in bytes after decompression")
		maxSeries  = fs.Int("max-series-per-request", 5000, "most series in one request")
		maxItems   = fs.Int("max-items-per-request", 10000, "most samples plus log lines in one request")
		maxPast    = fs.Duration("max-past", time.Hour, "oldest accepted timestamp, relative to now")
		maxFuture  = fs.Duration("max-future", 10*time.Minute, "furthest-ahead accepted timestamp, relative to now")
		dedupTTL   = fs.Duration("dedup-ttl", 10*time.Minute, "how long a batch_id is remembered")
		dedupCap   = fs.Int("dedup-cap", 100_000, "most batch_ids remembered")
		rateIdle   = fs.Duration("rate-idle-ttl", 10*time.Minute, "evict a tenant's rate-limit bucket after this long idle")
		rateEvict  = fs.Duration("rate-evict-every", time.Minute, "how often idle buckets are evicted")
		keepalive  = fs.Duration("keepalive-min", 20*time.Second, "shortest keepalive ping interval clients may use")
		shutdownTO = fs.Duration("shutdown-timeout", 15*time.Second, "how long to let in-flight requests finish on shutdown")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("--log-level: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: level})).With("service", "ingest")

	limits := validate.DefaultLimits()
	limits.MaxSeriesPerRequest = *maxSeries
	limits.MaxItemsPerRequest = *maxItems
	limits.Past, limits.Future = *maxPast, *maxFuture

	store, err := auth.Load(*tenants, limits.MaxItemsPerRequest)
	if err != nil {
		return err
	}

	memSink := sink.NewMemory(sink.MemoryOptions{})
	srv := server.New(server.Options{
		Auth:           store,
		Sink:           memSink,
		Limits:         limits,
		DedupTTL:       *dedupTTL,
		DedupCap:       *dedupCap,
		RateIdleTTL:    *rateIdle,
		RateEvictEvery: *rateEvict,
		MaxRecvMsgSize: *maxRecv,
		KeepaliveMin:   *keepalive,
		ShutdownGrace:  *shutdownTO,
		Dev:            *dev,
		DebugSink:      memSink.DebugHandler(),
		Logger:         log,
	})

	grpcLis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	httpLis, err := net.Listen("tcp", *httpAddr)
	if err != nil {
		_ = grpcLis.Close()
		return fmt.Errorf("listen HTTP: %w", err)
	}
	return srv.Run(ctx, grpcLis, httpLis)
}
