package statsd

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"watchtower/internal/agent/item"
	"watchtower/internal/agent/metrics"
	"watchtower/internal/clock"
	"watchtower/internal/ratelog"
)

const (
	// source labels agent_items_collected_total for everything this package emits.
	source = "statsd"

	maxPacket   = 64 << 10 // read buffer: the largest UDP datagram
	maxBodySize = 1 << 20  // largest POST /v1/statsd body
	udpRcvBuf   = 4 << 20  // ask the kernel for a deep buffer; UDP drops what does not fit
	finalFlush  = 5 * time.Second
)

// Config configures a Server.
type Config struct {
	// UDPAddr is where to listen for UDP packets. Empty disables UDP, leaving only
	// the HTTP endpoint.
	UDPAddr       string
	FlushInterval time.Duration
	MaxSeries     int
	GaugeTTL      time.Duration
	// Labels go on every emitted series: host plus the static labels.
	Labels map[string]string

	Emitter *item.Emitter
	Metrics *metrics.Metrics
	Clock   clock.Clock
	Logger  *slog.Logger
}

// Server receives StatsD lines, aggregates them and flushes every interval.
type Server struct {
	cfg  Config
	agg  *Aggregator
	conn net.PacketConn
	rl   *ratelog.Limiter
}

func New(cfg Config) *Server {
	if cfg.Clock == nil {
		cfg.Clock = clock.Real{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Server{
		cfg: cfg,
		agg: NewAggregator(AggregatorConfig{
			Base: cfg.Labels, MaxSeries: cfg.MaxSeries, GaugeTTL: cfg.GaugeTTL, Metrics: cfg.Metrics,
		}),
		rl: ratelog.New(cfg.Clock, 10*time.Second),
	}
}

// Listen binds the UDP socket, so that a bad address fails at startup. It does
// nothing when UDP is disabled.
func (s *Server) Listen() error {
	if s.cfg.UDPAddr == "" {
		return nil
	}
	conn, err := net.ListenPacket("udp", s.cfg.UDPAddr)
	if err != nil {
		return err
	}
	if uc, ok := conn.(*net.UDPConn); ok {
		_ = uc.SetReadBuffer(udpRcvBuf) // best effort: the OS may cap it
	}
	s.conn = conn
	return nil
}

// Addr is the UDP address in use, or nil when UDP is disabled or not listening.
func (s *Server) Addr() net.Addr {
	if s.conn == nil {
		return nil
	}
	return s.conn.LocalAddr()
}

// Close releases the UDP socket of a server whose Run was never started. It is
// harmless after Run, which closes the socket itself.
func (s *Server) Close() {
	if s.conn != nil {
		_ = s.conn.Close()
	}
}

// Series is how many series are waiting for the next flush (for tests).
func (s *Server) Series() int { return s.agg.Series() }

// Run reads packets and flushes every FlushInterval until ctx ends. Then it
// stops reading, refuses further HTTP posts, and flushes once more so the last
// partial interval is not lost. It returns when all of that is done.
func (s *Server) Run(ctx context.Context) {
	var wg sync.WaitGroup
	if s.conn != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.readLoop()
		}()
	}

	tick := s.cfg.Clock.NewTicker(s.cfg.FlushInterval)
	defer tick.Stop()
loop:
	for {
		select {
		case <-tick.C():
			s.flush(ctx)
		case <-ctx.Done():
			break loop
		}
	}

	if s.conn != nil {
		_ = s.conn.Close() // unblocks readLoop
	}
	wg.Wait()
	s.agg.Close()

	// The batcher is still running while inputs shut down, so this emit completes.
	// WithoutCancel keeps it from being refused just because ctx is already done.
	final, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalFlush)
	defer cancel()
	s.flush(final)
}

func (s *Server) flush(ctx context.Context) {
	// Emit counts every item it refuses (ctx ended), so keep going rather than
	// abandon the rest of this flush, which has already left the aggregator.
	for _, it := range s.agg.Flush(s.cfg.Clock.Now()) {
		s.cfg.Emitter.Emit(ctx, source, it)
	}
}

func (s *Server) readLoop() {
	buf := make([]byte, maxPacket)
	for {
		n, _, err := s.conn.ReadFrom(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if s.rl.Allow("read") {
				s.cfg.Logger.Warn("statsd read failed", "error", err.Error())
			}
			continue
		}
		s.ingest(string(buf[:n]))
	}
}

// ingest parses every line of a packet or request body. It returns how many
// lines were accepted, how many were malformed, and how many were refused
// because the agent is shutting down.
func (s *Server) ingest(payload string) (ok, bad, refused int) {
	now := s.cfg.Clock.Now()
	for _, line := range strings.Split(payload, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		m, err := Parse(line)
		if err != nil {
			bad++
			s.cfg.Metrics.StatsdParseErrors.Inc()
			if s.rl.Allow("parse") {
				s.cfg.Logger.Warn("bad statsd line", "error", err.Error(), "line", truncate(line, 100))
			}
			continue
		}
		if s.agg.Add(m, now) {
			ok++
		} else {
			refused++
		}
	}
	return ok, bad, refused
}

// Handler serves POST /v1/statsd, with the same line format as the UDP socket.
//
//	204  every line was accepted, or the body was empty
//	400  the body had lines and none of them parsed
//	405  not a POST
//	413  body over 1 MiB
//	503  the agent is shutting down
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "use POST", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodySize))
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "cannot read body", http.StatusBadRequest)
			return
		}

		ok, bad, refused := s.ingest(string(body))
		switch {
		case refused > 0:
			http.Error(w, "agent is shutting down", http.StatusServiceUnavailable)
		case ok == 0 && bad > 0:
			http.Error(w, "no valid statsd lines", http.StatusBadRequest)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
