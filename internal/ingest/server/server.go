// Package server implements the Ingest gRPC service and its HTTP side port.
package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	"watchtower/internal/clock"
	_ "watchtower/internal/grpczstd" // lets ingest decompress zstd requests
	"watchtower/internal/ingest/auth"
	"watchtower/internal/ingest/dedup"
	"watchtower/internal/ingest/ratelimit"
	"watchtower/internal/ingest/sink"
	"watchtower/internal/ingest/validate"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// Options configures a Server. Auth and Sink are required.
type Options struct {
	Auth *auth.Store
	Sink sink.Sink

	Limits validate.Limits

	// DedupTTL and DedupCap bound the duplicate-batch memory.
	DedupTTL time.Duration
	DedupCap int

	// RateIdleTTL is how long a tenant may be idle before its bucket is evicted,
	// and RateEvictEvery is how often the janitor looks.
	RateIdleTTL    time.Duration
	RateEvictEvery time.Duration

	MaxRecvMsgSize int           // bytes; default 8 MiB
	KeepaliveMin   time.Duration // shortest ping interval clients may use; default 20s
	ShutdownGrace  time.Duration // how long GracefulStop may take; default 15s

	// Dev turns on gRPC reflection and the sink debug endpoint.
	Dev bool
	// DebugSink serves /debug/sink when Dev is set.
	DebugSink http.Handler

	Clock    clock.Clock
	Logger   *slog.Logger
	Registry *prometheus.Registry // default: a new one with Go runtime and process metrics
}

func (o *Options) setDefaults() {
	if o.Limits == (validate.Limits{}) {
		o.Limits = validate.DefaultLimits()
	}
	if o.DedupTTL <= 0 {
		o.DedupTTL = 10 * time.Minute
	}
	if o.DedupCap <= 0 {
		o.DedupCap = 100_000
	}
	if o.RateIdleTTL <= 0 {
		o.RateIdleTTL = 10 * time.Minute
	}
	if o.RateEvictEvery <= 0 {
		o.RateEvictEvery = time.Minute
	}
	if o.MaxRecvMsgSize <= 0 {
		o.MaxRecvMsgSize = 8 << 20
	}
	if o.KeepaliveMin <= 0 {
		o.KeepaliveMin = 20 * time.Second
	}
	if o.ShutdownGrace <= 0 {
		o.ShutdownGrace = 15 * time.Second
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Registry == nil {
		// The default also carries the Go runtime and process metrics. A registry a
		// caller passes in is left as it is.
		o.Registry = prometheus.NewRegistry()
		o.Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	}
}

// Server owns the gRPC server, the HTTP side port and the background janitor.
type Server struct {
	opts    Options
	log     *slog.Logger
	grpc    *grpc.Server
	health  *health.Server
	limiter *ratelimit.Limiter
	httpSrv *http.Server
}

func New(opts Options) *Server {
	opts.setDefaults()
	m := newMetrics(opts.Registry)
	limiter := ratelimit.New(opts.Clock, opts.RateIdleTTL)

	svc := &Service{
		validator: validate.New(opts.Limits),
		limiter:   limiter,
		dedup:     dedup.New(opts.Clock, opts.DedupTTL, opts.DedupCap),
		sink:      opts.Sink,
		clock:     opts.Clock,
		m:         m,
	}

	g := grpc.NewServer(
		grpc.MaxRecvMsgSize(opts.MaxRecvMsgSize),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             opts.KeepaliveMin,
			PermitWithoutStream: true,
		}),
		grpc.ChainUnaryInterceptor(
			recoveryInterceptor(opts.Logger, m),
			metricsInterceptor(m, opts.Clock),
			loggingInterceptor(opts.Logger, opts.Clock),
			authInterceptor(opts.Auth),
		),
	)
	telemetryv1.RegisterIngestServer(g, svc)

	h := health.NewServer()
	healthpb.RegisterHealthServer(g, h)
	h.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	h.SetServingStatus(telemetryv1.Ingest_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)

	if opts.Dev {
		reflection.Register(g)
	}

	s := &Server{opts: opts, log: opts.Logger, grpc: g, health: h, limiter: limiter}
	s.httpSrv = &http.Server{Handler: s.httpHandler(), ReadHeaderTimeout: 10 * time.Second}
	return s
}

// Registry is where the server's metrics are registered.
func (s *Server) Registry() *prometheus.Registry { return s.opts.Registry }

func (s *Server) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(s.opts.Registry, promhttp.HandlerOpts{}))
	if s.opts.Dev && s.opts.DebugSink != nil {
		mux.Handle("/debug/sink", s.opts.DebugSink)
	}
	return mux
}

// Run serves gRPC on grpcLis and HTTP on httpLis until ctx is cancelled or a
// listener fails, then shuts down: health goes to NOT_SERVING, GracefulStop lets
// in-flight requests finish their produce, and Stop cuts off anything still
// running after the grace period. It returns once every goroutine has exited.
func (s *Server) Run(ctx context.Context, grpcLis, httpLis net.Listener) error {
	var wg sync.WaitGroup
	serveErr := make(chan error, 2)

	janitorCtx, stopJanitor := context.WithCancel(context.Background())
	defer stopJanitor()
	wg.Add(1)
	go func() { defer wg.Done(); s.limiter.Run(janitorCtx, s.opts.RateEvictEvery) }()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := s.grpc.Serve(grpcLis); err != nil {
			serveErr <- err
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := s.httpSrv.Serve(httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()
	s.log.Info("ingest started", "grpc", grpcLis.Addr().String(), "http", httpLis.Addr().String(), "dev", s.opts.Dev)

	var result error
	select {
	case <-ctx.Done():
	case result = <-serveErr:
		s.log.Error("listener failed", "err", result)
	}

	s.shutdown()
	stopJanitor()
	wg.Wait()
	return result
}

func (s *Server) shutdown() {
	s.log.Info("shutting down", "grace", s.opts.ShutdownGrace.String())
	s.health.Shutdown() // every service reports NOT_SERVING from now on

	stopped := make(chan struct{})
	go func() { s.grpc.GracefulStop(); close(stopped) }()

	timer := time.NewTimer(s.opts.ShutdownGrace)
	defer timer.Stop()
	select {
	case <-stopped:
	case <-timer.C:
		s.log.Warn("graceful stop timed out, forcing stop")
		s.grpc.Stop()
		<-stopped
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = s.httpSrv.Shutdown(ctx)
}
