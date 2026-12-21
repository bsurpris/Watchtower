package sink

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"watchtower/internal/clock"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

var (
	// ErrDown is returned while the sink is switched off.
	ErrDown = errors.New("sink is down")
	// ErrInjected is returned for a randomly injected failure.
	ErrInjected = errors.New("injected sink error")
)

// Stats is what one tenant has had durably accepted.
type Stats struct {
	Batches int64
	Samples int64
	Logs    int64
}

// MemoryOptions configures a MemorySink. The zero value is usable.
type MemoryOptions struct {
	Clock clock.Clock
	// RecentBatches is how many recent batches Recent keeps (default 1000).
	RecentBatches int
	// TrackBatchIDs counts how often each batch_id was accepted, per tenant.
	// It grows without bound, so it is for tests.
	TrackBatchIDs bool
}

// MemorySink keeps everything in memory. It has fault injection so tests and the
// demo can simulate a broker outage.
type MemorySink struct {
	clock clock.Clock

	mu        sync.Mutex
	stats     map[string]*Stats
	recent    []*telemetryv1.WriteRequest
	recentCap int
	ids       map[string]map[string]int
	trackIDs  bool

	// Fault injection.
	down      bool
	latency   time.Duration
	errorRate float64
	rnd       func() float64
}

func NewMemory(opts MemoryOptions) *MemorySink {
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	if opts.RecentBatches <= 0 {
		opts.RecentBatches = 1000
	}
	return &MemorySink{
		clock:     opts.Clock,
		stats:     make(map[string]*Stats),
		recentCap: opts.RecentBatches,
		trackIDs:  opts.TrackBatchIDs,
		ids:       make(map[string]map[string]int),
		rnd:       rand.Float64,
	}
}

func (m *MemorySink) Produce(ctx context.Context, tenantID string, req *telemetryv1.WriteRequest) error {
	m.mu.Lock()
	down, latency, errorRate := m.down, m.latency, m.errorRate
	inject := errorRate > 0 && m.rnd() < errorRate
	m.mu.Unlock()

	if latency > 0 {
		select {
		case <-m.clock.After(latency):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if down {
		return ErrDown
	}
	if inject {
		return ErrInjected
	}

	var samples int64
	for _, s := range req.GetSeries() {
		samples += int64(len(s.GetSamples()))
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.stats[tenantID]
	if st == nil {
		st = new(Stats)
		m.stats[tenantID] = st
	}
	st.Batches++
	st.Samples += samples
	st.Logs += int64(len(req.GetLogs()))

	if len(m.recent) >= m.recentCap {
		m.recent = append(m.recent[:0], m.recent[1:]...)
	}
	m.recent = append(m.recent, req)

	if m.trackIDs {
		if m.ids[tenantID] == nil {
			m.ids[tenantID] = make(map[string]int)
		}
		m.ids[tenantID][req.GetBatchId()]++
	}
	return nil
}

// Stats returns what tenant has had accepted so far.
func (m *MemorySink) Stats(tenant string) Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	if st := m.stats[tenant]; st != nil {
		return *st
	}
	return Stats{}
}

// Total adds up Stats over all tenants.
func (m *MemorySink) Total() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	var t Stats
	for _, st := range m.stats {
		t.Batches += st.Batches
		t.Samples += st.Samples
		t.Logs += st.Logs
	}
	return t
}

// Recent returns the most recently accepted batches, oldest first.
func (m *MemorySink) Recent() []*telemetryv1.WriteRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*telemetryv1.WriteRequest(nil), m.recent...)
}

// BatchIDCounts returns how many times each batch_id was accepted for tenant.
// It needs TrackBatchIDs.
func (m *MemorySink) BatchIDCounts(tenant string) map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]int, len(m.ids[tenant]))
	for id, n := range m.ids[tenant] {
		out[id] = n
	}
	return out
}

func (m *MemorySink) SetDown(down bool) {
	m.mu.Lock()
	m.down = down
	m.mu.Unlock()
}

func (m *MemorySink) SetLatency(d time.Duration) {
	m.mu.Lock()
	m.latency = d
	m.mu.Unlock()
}

func (m *MemorySink) SetErrorRate(p float64) {
	m.mu.Lock()
	m.errorRate = p
	m.mu.Unlock()
}

// SetRand replaces the random source used for error injection.
func (m *MemorySink) SetRand(f func() float64) {
	m.mu.Lock()
	m.rnd = f
	m.mu.Unlock()
}

// DebugHandler serves POST /debug/sink?down=true|false&latency=200ms&error_rate=0.1
// and reports the resulting state. Only the parameters present are changed.
func (m *MemorySink) DebugHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "use POST", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		if v := q.Get("down"); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				http.Error(w, "bad down: "+err.Error(), http.StatusBadRequest)
				return
			}
			m.SetDown(b)
		}
		if v := q.Get("latency"); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d < 0 {
				http.Error(w, "bad latency", http.StatusBadRequest)
				return
			}
			m.SetLatency(d)
		}
		if v := q.Get("error_rate"); v != "" {
			p, err := strconv.ParseFloat(v, 64)
			if err != nil || p < 0 || p > 1 {
				http.Error(w, "bad error_rate (want 0..1)", http.StatusBadRequest)
				return
			}
			m.SetErrorRate(p)
		}

		m.mu.Lock()
		defer m.mu.Unlock()
		fmt.Fprintf(w, "down=%v latency=%v error_rate=%v\n", m.down, m.latency, m.errorRate)
	})
}
