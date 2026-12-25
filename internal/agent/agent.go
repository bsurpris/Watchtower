package agent

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	grpcbackoff "google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"watchtower/internal/agent/batcher"
	"watchtower/internal/agent/collect"
	"watchtower/internal/agent/item"
	"watchtower/internal/agent/logtail"
	"watchtower/internal/agent/metrics"
	"watchtower/internal/agent/queue"
	"watchtower/internal/agent/sender"
	"watchtower/internal/agent/statsd"
	"watchtower/internal/backoff"
	"watchtower/internal/clock"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// inputBuffer is how many items can wait between the inputs and the batcher.
// The batcher only appends to memory, so this is normally empty; it absorbs a
// burst while the batcher seals a batch.
const inputBuffer = 8192

// Options are the parts of an Agent that production code leaves at their
// defaults and tests replace.
type Options struct {
	Logger *slog.Logger
	// Registry receives the agent's metrics. The default is a new registry that
	// also carries the Go runtime and process collectors.
	Registry *prometheus.Registry
	Clock    clock.Clock
	// Hostname is the value of the host label. Default os.Hostname().
	Hostname string
	// Collectors replace the host collector when non-nil.
	Collectors []collect.Collector
	// DialOptions are added after the agent's own gRPC dial options.
	DialOptions []grpc.DialOption
	// NewID makes batch ids. Default UUIDv7.
	NewID func() string
	// Rand is the random source of the retry backoff, returning [0, 1). Default
	// math/rand/v2. Tests fix it to make the retry gaps predictable.
	Rand func() float64
	// Leftover receives every batch still unsent when shutdown ends. The default
	// counts it as dropped with reason "shutdown".
	Leftover func(*queue.Batch)
}

// Agent is the whole pipeline of one agent process.
//
//	collectors, StatsD, log tailer ──> input channel ──> batcher ──> queue ──> sender ──> ingest
type Agent struct {
	cfg  Config
	opts Options
	log  *slog.Logger

	reg     *prometheus.Registry
	metrics *metrics.Metrics
	clock   clock.Clock
	labels  map[string]string // host plus static labels, shared by every input

	conn     *grpc.ClientConn
	queue    pipelineQueue
	spill    *queue.Spill // nil unless --spill-dir is set
	in       chan item.Item
	emitter  *item.Emitter
	batcher  *batcher.Batcher
	sender   *sender.Sender
	statsd   *statsd.Server
	runner   *collect.Runner
	tailer   *logtail.Tailer
	httpSrv  *http.Server
	httpLis  net.Listener
	stopping atomic.Bool

	leftBatches, leftSamples, leftLogs, spilledLeft atomic.Int64
}

// pipelineQueue is what the agent needs of its queue: the Queue contract plus a
// length for tests and metrics. Memory and Spilled (memory with a disk behind it)
// both satisfy it.
type pipelineQueue interface {
	queue.Queue
	Len() int
}

// New builds an agent and binds its sockets, so a bad address or key fails here
// and not later. Nothing runs until Run.
func New(cfg Config, opts Options) (*Agent, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	key, err := loadAPIKey(cfg)
	if err != nil {
		return nil, err
	}
	cfg.APIKey = key

	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	if opts.Registry == nil {
		opts.Registry = prometheus.NewRegistry()
		opts.Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	}
	if opts.Hostname == "" {
		if opts.Hostname, err = os.Hostname(); err != nil || opts.Hostname == "" {
			opts.Hostname = "unknown"
		}
	}

	a := &Agent{cfg: cfg, opts: opts, log: opts.Logger, reg: opts.Registry, clock: opts.Clock}
	a.metrics = metrics.New(a.reg)

	// Static labels win over the hostname, so a host label can be overridden.
	a.labels = map[string]string{"host": opts.Hostname}
	for k, v := range cfg.StaticLabels {
		a.labels[k] = v
	}

	a.in = make(chan item.Item, inputBuffer)
	a.emitter = item.NewEmitter(a.in, a.metrics)
	if cfg.SendWorkers > 1 {
		a.log.Warn("--send-workers above 1 can deliver batches out of order; storage that keeps each series in time order would drop the late samples",
			"send_workers", cfg.SendWorkers)
	}
	mem := queue.NewMemory(cfg.QueueMaxBatches, cfg.QueueMaxBytes, a.metrics)
	a.queue = mem
	if cfg.SpillDir != "" {
		if a.spill, err = queue.OpenSpill(cfg.SpillDir, cfg.SpillMaxBytes, a.metrics, a.log); err != nil {
			return nil, err
		}
		a.queue = queue.NewSpilled(mem, a.spill)
	}

	a.batcher = batcher.New(batcher.Config{
		TenantID:      cfg.TenantID,
		MaxItems:      cfg.BatchMaxItems,
		MaxBytes:      cfg.BatchMaxBytes,
		FlushInterval: cfg.BatchFlushInterval,
		Queue:         a.queue,
		Clock:         a.clock,
		NewID:         opts.NewID,
	}, a.in)

	// Sockets last, so a failure above leaves nothing to close.
	a.statsd = statsd.New(statsd.Config{
		UDPAddr:       cfg.StatsdUDPAddr,
		FlushInterval: cfg.StatsdFlushInterval,
		MaxSeries:     cfg.StatsdMaxSeries,
		Labels:        a.labels,
		Emitter:       a.emitter,
		Metrics:       a.metrics,
		Clock:         a.clock,
		Logger:        a.log,
	})
	if err := a.statsd.Listen(); err != nil {
		return nil, fmt.Errorf("listen StatsD UDP %s: %w", cfg.StatsdUDPAddr, err)
	}
	if a.httpLis, err = net.Listen("tcp", cfg.HTTPAddr); err != nil {
		a.statsd.Close()
		return nil, fmt.Errorf("listen HTTP %s: %w", cfg.HTTPAddr, err)
	}
	a.httpSrv = &http.Server{
		Handler:           a.httpHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	if a.conn, err = a.dial(); err != nil {
		a.closeSockets()
		return nil, err
	}
	a.sender, err = sender.New(sender.Config{
		Client:      telemetryv1.NewIngestClient(a.conn),
		Queue:       a.queue,
		Metrics:     a.metrics,
		Backoff:     &backoff.Backoff{Base: cfg.BackoffBase, Cap: cfg.BackoffCap, Rand: opts.Rand},
		APIKey:      key,
		Compression: cfg.Compression,
		SendTimeout: cfg.SendTimeout,
		Workers:     cfg.SendWorkers,
		OnLeftover:  a.leftover,
		Clock:       a.clock,
		Logger:      a.log,
	})
	if err != nil {
		a.closeSockets()
		_ = a.conn.Close()
		return nil, err
	}

	cols := opts.Collectors
	if cols == nil {
		cols = []collect.Collector{collect.NewHost(collect.HostConfig{
			Clock: a.clock, Labels: a.labels, ExcludeFSTypes: cfg.DiskExcludeFSTypes,
		})}
	}
	a.runner = &collect.Runner{
		Collectors: cols, Interval: cfg.HostInterval,
		Emitter: a.emitter, Clock: a.clock, Logger: a.log,
	}
	if len(cfg.LogFiles) > 0 {
		a.tailer = logtail.New(logtail.Config{
			Paths: cfg.LogFiles, Labels: a.labels, MaxLineBytes: cfg.LogMaxLineBytes, Poll: cfg.LogPoll,
			Emitter: a.emitter, Metrics: a.metrics, Clock: a.clock, Logger: a.log,
		})
	}
	return a, nil
}

// loadAPIKey reads the key from the file if one is configured, else from the
// environment value. It never logs the key and keeps it out of errors.
func loadAPIKey(cfg Config) (string, error) {
	key := cfg.APIKey
	if cfg.APIKeyFile != "" {
		b, err := os.ReadFile(cfg.APIKeyFile)
		if err != nil {
			return "", fmt.Errorf("--api-key-file: %w", err)
		}
		key = string(b)
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return "", errors.New("the API key is empty")
	}
	if strings.ContainsAny(key, "\r\n\x00") {
		return "", errors.New("the API key contains control characters")
	}
	return key, nil
}

// dial creates the gRPC client. It does not connect yet; the first call does.
func (a *Agent) dial() (*grpc.ClientConn, error) {
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if a.cfg.TLSCA != "" || !a.cfg.Insecure {
		if a.cfg.TLSCA != "" {
			c, err := credentials.NewClientTLSFromFile(a.cfg.TLSCA, "")
			if err != nil {
				return nil, fmt.Errorf("--tls-ca: %w", err)
			}
			creds = c
		} else {
			creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
		}
	}
	dial := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		// The channel's own reconnect backoff follows the retry backoff settings.
		// With gRPC's defaults (up to 2 minutes) the agent could sit idle long after
		// ingest came back.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: grpcbackoff.Config{
				BaseDelay:  a.cfg.BackoffBase,
				Multiplier: 1.6,
				Jitter:     0.2,
				MaxDelay:   a.cfg.BackoffCap,
			},
			MinConnectTimeout: a.cfg.SendTimeout,
		}),
		// Ingest refuses pings more often than every 20s (its --keepalive-min).
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time: 30 * time.Second, Timeout: 10 * time.Second, PermitWithoutStream: true,
		}),
	}
	conn, err := grpc.NewClient(a.cfg.IngestAddr, append(dial, a.opts.DialOptions...)...)
	if err != nil {
		return nil, fmt.Errorf("create gRPC client for %s: %w", a.cfg.IngestAddr, err)
	}
	return conn, nil
}

func (a *Agent) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(a.reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if a.stopping.Load() {
			http.Error(w, "shutting down", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("/v1/statsd", a.statsd.Handler()) // answers non-POST itself
	return mux
}

// Metrics returns the agent's metrics, for tests.
func (a *Agent) Metrics() *metrics.Metrics { return a.metrics }

// Registry is where the agent's metrics are registered.
func (a *Agent) Registry() *prometheus.Registry { return a.reg }

// HTTPAddr is the address of the HTTP server.
func (a *Agent) HTTPAddr() net.Addr { return a.httpLis.Addr() }

// StatsdAddr is the UDP address of the StatsD listener, or nil when disabled.
func (a *Agent) StatsdAddr() net.Addr { return a.statsd.Addr() }

// Emitter lets code in the same process, such as tests and the load generator,
// feed items in exactly as an input would.
func (a *Agent) Emitter() *item.Emitter { return a.emitter }

// QueueLen is how many batches are waiting to be sent.
func (a *Agent) QueueLen() int { return a.queue.Len() }

func (a *Agent) closeSockets() {
	a.statsd.Close()
	_ = a.httpLis.Close()
}

// leftover accounts for a batch that shutdown ended before it was delivered. With
// a spill directory it is written to disk, to be sent by the next run; if that is
// not possible, or there is no spill, it is dropped and counted as "shutdown".
func (a *Agent) leftover(b *queue.Batch) {
	a.leftBatches.Add(1)
	a.leftSamples.Add(int64(b.Samples))
	a.leftLogs.Add(int64(b.Logs))
	if a.opts.Leftover != nil {
		a.opts.Leftover(b)
		return
	}
	if a.spill != nil {
		err := a.spill.Store(b, queue.SpillShutdown)
		if err == nil {
			a.spilledLeft.Add(1)
			return
		}
		if errors.Is(err, queue.ErrSpillFull) {
			a.metrics.DropBatch("spill_full", b.Samples, b.Logs)
			return
		}
		a.log.Error("could not spill an unsent batch, dropping it", "error", err, "samples", b.Samples, "logs", b.Logs)
	}
	a.metrics.DropBatch("shutdown", b.Samples, b.Logs)
}

// Run runs the agent until ctx ends, then shuts it down in order:
//
//  1. stop the inputs (collectors, StatsD with its final flush, log tailer);
//  2. close the input channel, so the batcher takes what is left and seals its
//     partial batch;
//  3. close the queue and let the sender drain it, until ShutdownTimeout counted
//     from the moment ctx ended;
//  4. write whatever is still unsent to the spill directory, if there is one, and
//     otherwise count it as dropped (reason "shutdown");
//  5. stop the HTTP server, last, so /metrics can be read throughout.
//
// It returns nil after a clean stop, or the error that made it stop early.
func (a *Agent) Run(ctx context.Context) error {
	a.log.Info("agent starting",
		"ingest", a.cfg.IngestAddr, "http", a.httpLis.Addr().String(), "statsd_udp", addrString(a.statsd.Addr()),
		"compression", a.cfg.Compression, "log_files", len(a.cfg.LogFiles))

	// Everything that produces items stops with inputsCtx.
	inputsCtx, stopInputs := context.WithCancel(ctx)
	defer stopInputs()
	// The sender is cut off at the shutdown deadline, not when ctx ends.
	sendCtx, cutOffSender := context.WithCancel(context.WithoutCancel(ctx))
	defer cutOffSender()
	// The batcher ends when its input channel closes.
	batchCtx, stopBatcher := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBatcher()

	var inputs sync.WaitGroup
	start := func(wg *sync.WaitGroup, f func()) {
		wg.Add(1)
		go func() { defer wg.Done(); f() }()
	}

	batcherDone := make(chan struct{})
	go func() { defer close(batcherDone); a.batcher.Run(batchCtx) }()
	var senderWG sync.WaitGroup
	start(&senderWG, func() { a.sender.Run(sendCtx) })

	start(&inputs, func() { a.runner.Run(inputsCtx) })
	start(&inputs, func() { a.statsd.Run(inputsCtx) })
	if a.tailer != nil {
		start(&inputs, func() { a.tailer.Run(inputsCtx) })
	}

	serveErr := make(chan error, 1)
	go func() {
		if err := a.httpSrv.Serve(a.httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-serveErr:
		runErr = fmt.Errorf("HTTP server: %w", err)
		a.log.Error("HTTP server failed, shutting down", "error", err)
	}

	// Shutdown. The deadline is counted from here.
	a.stopping.Store(true)
	began := a.clock.Now()
	a.log.Info("shutting down", "timeout", a.cfg.ShutdownTimeout.String())
	deadline := a.clock.After(a.cfg.ShutdownTimeout)
	finished := make(chan struct{})
	deadlineHit := make(chan struct{})
	go func() {
		select {
		case <-deadline:
			close(deadlineHit)
			cutOffSender()
		case <-finished:
		}
	}()

	stopInputs()
	inputs.Wait()
	close(a.in) // every producer has returned, so nothing can send on it now
	<-batcherDone
	a.queue.Close()
	senderWG.Wait()

	for _, b := range a.queue.Drain() {
		a.leftover(b)
	}
	close(finished)

	select {
	case <-deadlineHit:
		a.log.Warn("shutdown timeout reached before everything was sent")
	default:
	}
	level := slog.LevelInfo
	if a.leftBatches.Load() > 0 {
		level = slog.LevelWarn
	}
	a.log.Log(ctx, level, "agent stopped",
		"unsent_batches", a.leftBatches.Load(), "unsent_samples", a.leftSamples.Load(), "unsent_logs", a.leftLogs.Load(),
		"spilled_batches", a.spilledLeft.Load(), "took", a.clock.Now().Sub(began).String())

	httpCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := a.httpSrv.Shutdown(httpCtx); err != nil {
		_ = a.httpSrv.Close()
	}
	_ = a.conn.Close()
	return runErr
}

func addrString(a net.Addr) string {
	if a == nil {
		return ""
	}
	return a.String()
}
