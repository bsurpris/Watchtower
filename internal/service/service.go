// Package service holds the startup code every Watchtower binary shares: logging,
// signal handling, and the /healthz and /metrics endpoints.
package service

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Env is what a service receives from the shared startup code.
type Env struct {
	Log *slog.Logger
	// Registry is served on /metrics; register service-specific metrics here.
	Registry *prometheus.Registry
}

// Func is a service's main loop. It should return once ctx is cancelled.
type Func func(ctx context.Context, env Env) error

// Main runs a service until SIGINT or SIGTERM and exits non-zero on failure.
// The HTTP_ADDR environment variable overrides defaultAddr. A nil run only
// serves the health and metrics endpoints.
func Main(name, defaultAddr string, run Func) {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("service", name)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := serve(ctx, Getenv("HTTP_ADDR", defaultAddr), log, run); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

// Getenv returns the environment variable key, or fallback if it is unset or empty.
func Getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func newRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return reg
}

func handler(reg *prometheus.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}))
	return mux
}

func serve(ctx context.Context, addr string, log *slog.Logger, run Func) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	reg := newRegistry()
	srv := &http.Server{Handler: handler(reg), ReadHeaderTimeout: 5 * time.Second}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	srvErr := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		cancel() // stop the service if the HTTP server dies
		srvErr <- err
	}()
	log.Info("listening", "addr", ln.Addr().String())

	var runErr error
	if run == nil {
		<-ctx.Done()
	} else {
		runErr = run(ctx, Env{Log: log, Registry: reg})
	}
	// Returning because we were asked to stop is not a failure.
	if errors.Is(runErr, context.Canceled) && ctx.Err() != nil {
		runErr = nil
	}

	shutdownCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	shutdownErr := srv.Shutdown(shutdownCtx)

	if err := <-srvErr; !errors.Is(err, http.ErrServerClosed) {
		return errors.Join(runErr, err)
	}
	return errors.Join(runErr, shutdownErr)
}
