package statsd

import (
	"maps"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"watchtower/internal/agent/item"
	"watchtower/internal/agent/metrics"
)

type counter struct {
	labels map[string]string
	sum    float64
}

type gauge struct {
	labels  map[string]string
	value   float64
	updated bool // changed since the last flush
	last    time.Time
}

type timer struct {
	labels        map[string]string
	count         float64
	sum, min, max float64
}

// Aggregator folds StatsD metrics into one value per series per flush interval.
//
//   - counters add up (scaled by 1/sample_rate) and start again from zero;
//   - gauges keep their last value, which relative +N/-N updates build on, but
//     are emitted only in intervals where they changed;
//   - timers and histograms become _count, _sum, _min and _max.
//
// The number of distinct series is capped, so a client that puts a request id in
// a tag cannot grow the agent's memory without bound.
type Aggregator struct {
	base      map[string]string
	maxSeries int
	gaugeTTL  time.Duration
	m         *metrics.Metrics

	mu       sync.Mutex
	closed   bool
	counters map[string]*counter
	gauges   map[string]*gauge
	timers   map[string]*timer
}

// AggregatorConfig configures an Aggregator.
type AggregatorConfig struct {
	// Base labels (host and the static labels) go on every emitted series. They
	// win over a StatsD tag of the same name, so one host's data keeps one
	// identity whatever the application sends.
	Base map[string]string
	// MaxSeries caps distinct series held at once. Default 10000.
	MaxSeries int
	// GaugeTTL forgets a gauge not updated for this long. Default 1h.
	GaugeTTL time.Duration
	Metrics  *metrics.Metrics
}

func NewAggregator(cfg AggregatorConfig) *Aggregator {
	if cfg.MaxSeries <= 0 {
		cfg.MaxSeries = 10000
	}
	if cfg.GaugeTTL <= 0 {
		cfg.GaugeTTL = time.Hour
	}
	return &Aggregator{
		base:      cfg.Base,
		maxSeries: cfg.MaxSeries,
		gaugeTTL:  cfg.GaugeTTL,
		m:         cfg.Metrics,
		counters:  make(map[string]*counter),
		gauges:    make(map[string]*gauge),
		timers:    make(map[string]*timer),
	}
}

// Add folds one metric in. It returns false once the aggregator is closed, so
// callers (the HTTP endpoint) can tell the client the agent is shutting down.
// A metric dropped for cardinality is counted and still returns true.
func (a *Aggregator) Add(m Metric, now time.Time) bool {
	key := seriesKey(m.Name, m.Tags)

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return false
	}

	switch m.Type {
	case Counter:
		c := a.counters[key]
		if c == nil {
			if !a.hasRoom() {
				a.dropCardinality()
				return true
			}
			c = &counter{labels: a.labelsFor(m)}
			a.counters[key] = c
		}
		c.sum += m.Value / m.Rate
	case Gauge:
		g := a.gauges[key]
		if g == nil {
			if !a.hasRoom() {
				a.dropCardinality()
				return true
			}
			g = &gauge{labels: a.labelsFor(m)}
			a.gauges[key] = g
		}
		if m.Relative {
			g.value += m.Value
		} else {
			g.value = m.Value
		}
		g.updated, g.last = true, now
	case Timer:
		t := a.timers[key]
		if t == nil {
			if !a.hasRoom() {
				a.dropCardinality()
				return true
			}
			t = &timer{labels: a.labelsFor(m), min: math.Inf(1), max: math.Inf(-1)}
			a.timers[key] = t
		}
		t.count++
		t.sum += m.Value
		t.min = math.Min(t.min, m.Value)
		t.max = math.Max(t.max, m.Value)
	}
	return true
}

func (a *Aggregator) hasRoom() bool {
	return len(a.counters)+len(a.gauges)+len(a.timers) < a.maxSeries
}

func (a *Aggregator) dropCardinality() {
	if a.m != nil {
		a.m.StatsdDropped.WithLabelValues("cardinality").Inc()
	}
}

// labelsFor merges tags and base labels into a fresh map (tags first, so the
// base labels win) and adds nothing else: the name is added at flush time.
func (a *Aggregator) labelsFor(m Metric) map[string]string {
	labels := make(map[string]string, len(m.Tags)+len(a.base)+1)
	maps.Copy(labels, m.Tags)
	maps.Copy(labels, a.base)
	return labels
}

// Flush returns the aggregated points for the interval that just ended and
// starts the next one. Points carry now as their timestamp. The order is stable
// (by series) so output is deterministic.
func (a *Aggregator) Flush(now time.Time) []item.Item {
	ts := now.UnixMilli()

	a.mu.Lock()
	defer a.mu.Unlock()

	var out []item.Item
	point := func(name string, labels map[string]string, v float64) {
		l := make(map[string]string, len(labels)+1)
		maps.Copy(l, labels)
		l["__name__"] = name
		out = append(out, item.Sample(l, ts, v))
	}

	for _, k := range sortedKeys(a.counters) {
		c := a.counters[k]
		point(nameOf(k), c.labels, c.sum)
	}
	clear(a.counters) // a counter reports the change in one interval

	for _, k := range sortedKeys(a.gauges) {
		g := a.gauges[k]
		if g.updated {
			point(nameOf(k), g.labels, g.value)
			g.updated = false
		}
		if now.Sub(g.last) >= a.gaugeTTL {
			delete(a.gauges, k)
		}
	}

	for _, k := range sortedKeys(a.timers) {
		t := a.timers[k]
		name := nameOf(k)
		point(name+"_count", t.labels, t.count)
		point(name+"_sum", t.labels, t.sum)
		point(name+"_min", t.labels, t.min)
		point(name+"_max", t.labels, t.max)
	}
	clear(a.timers)
	return out
}

// Close makes Add refuse further metrics. Flush still works.
func (a *Aggregator) Close() {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
}

// Series is the number of distinct series currently held.
func (a *Aggregator) Series() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.counters) + len(a.gauges) + len(a.timers)
}

// seriesKey is name, a separator, then the tags in sorted order.
func seriesKey(name string, tags map[string]string) string {
	if len(tags) == 0 {
		return name + "\x00"
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(name)
	b.WriteByte(0)
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte(1)
		b.WriteString(tags[k])
		b.WriteByte(2)
	}
	return b.String()
}

func nameOf(key string) string {
	name, _, _ := strings.Cut(key, "\x00")
	return name
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
