package statsd

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"watchtower/internal/agent/item"
	"watchtower/internal/agent/metrics"
	"watchtower/internal/testutil"
)

var t0 = time.UnixMilli(1_700_000_000_000)

func mustParse(t *testing.T, line string) Metric {
	t.Helper()
	m, err := Parse(line)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func add(t *testing.T, a *Aggregator, now time.Time, lines ...string) {
	t.Helper()
	for _, l := range lines {
		if !a.Add(mustParse(t, l), now) {
			t.Fatalf("Add(%q) refused", l)
		}
	}
}

// values maps "name{k=v,...}" to value for the points a flush returned.
func values(items []item.Item) map[string]float64 {
	out := map[string]float64{}
	for _, it := range items {
		out[labelKey(it.Labels)] = it.Value
	}
	return out
}

func labelKey(labels map[string]string) string {
	k := seriesKey(labels["__name__"], func() map[string]string {
		c := map[string]string{}
		for k, v := range labels {
			if k != "__name__" {
				c[k] = v
			}
		}
		return c
	}())
	return fmt.Sprintf("%q", k)
}

func newAgg(cfg AggregatorConfig) (*Aggregator, *prometheus.Registry) {
	reg := prometheus.NewRegistry()
	cfg.Metrics = metrics.New(reg)
	return NewAggregator(cfg), reg
}

func find(t *testing.T, items []item.Item, name string, tags map[string]string) float64 {
	t.Helper()
	for _, it := range items {
		if it.Labels["__name__"] != name {
			continue
		}
		match := true
		for k, v := range tags {
			if it.Labels[k] != v {
				match = false
			}
		}
		if match {
			return it.Value
		}
	}
	t.Fatalf("no point %s%v in %d items", name, tags, len(items))
	return 0
}

func TestCountersSumAndScaleBySampleRate(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{})
	add(t, a, t0, "hits:1|c", "hits:2|c", "hits:1|c|@0.1", "other:5|c")

	items := a.Flush(t0)
	// 1 + 2, plus one sampled event at 1/10 standing for ten.
	if got := find(t, items, "hits", nil); got != 13 {
		t.Errorf("hits = %v, want 13", got)
	}
	if got := find(t, items, "other", nil); got != 5 {
		t.Errorf("other = %v", got)
	}
	for _, it := range items {
		if it.TsMs != t0.UnixMilli() || it.Kind != item.KindSample {
			t.Errorf("point %v: ts %d kind %v", it.Labels, it.TsMs, it.Kind)
		}
	}
}

func TestCountersStartAgainEachInterval(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{})
	add(t, a, t0, "hits:4|c")
	a.Flush(t0)
	if items := a.Flush(t0.Add(10 * time.Second)); len(items) != 0 {
		t.Errorf("an idle counter reported %d points", len(items))
	}
	add(t, a, t0, "hits:1|c")
	if got := find(t, a.Flush(t0), "hits", nil); got != 1 {
		t.Errorf("hits = %v, want only the new interval's 1", got)
	}
}

func TestGaugesLastValueWinsAndRelativeUpdatesBuildOnIt(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{})
	add(t, a, t0, "temp:10|g", "temp:20|g", "temp:+5|g", "temp:-1|g", "fresh:+3|g")

	items := a.Flush(t0)
	if got := find(t, items, "temp", nil); got != 24 {
		t.Errorf("temp = %v, want 24", got)
	}
	if got := find(t, items, "fresh", nil); got != 3 {
		t.Errorf("a relative update on a new gauge starts from 0: %v", got)
	}
}

func TestGaugesAreEmittedOnlyWhenUpdatedButRemembered(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{})
	add(t, a, t0, "temp:10|g")
	a.Flush(t0)

	if items := a.Flush(t0.Add(10 * time.Second)); len(items) != 0 {
		t.Errorf("an untouched gauge emitted %d points", len(items))
	}
	add(t, a, t0.Add(20*time.Second), "temp:+5|g")
	if got := find(t, a.Flush(t0.Add(20*time.Second)), "temp", nil); got != 15 {
		t.Errorf("temp = %v, want 15: the relative update must use the remembered 10", got)
	}
}

func TestStaleGaugesAreForgotten(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{GaugeTTL: time.Minute})
	add(t, a, t0, "temp:10|g")
	a.Flush(t0)
	if a.Series() != 1 {
		t.Fatalf("series = %d", a.Series())
	}
	a.Flush(t0.Add(2 * time.Minute))
	if a.Series() != 0 {
		t.Errorf("series = %d; a gauge idle past its TTL should be forgotten", a.Series())
	}
	add(t, a, t0.Add(3*time.Minute), "temp:+5|g")
	if got := find(t, a.Flush(t0.Add(3*time.Minute)), "temp", nil); got != 5 {
		t.Errorf("temp = %v, want 5 (the old value was forgotten)", got)
	}
}

func TestTimersAndHistogramsEmitCountSumMinMax(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{})
	add(t, a, t0, "lat:100|ms", "lat:300|ms", "lat:200|h", "quiet:7|ms")

	items := a.Flush(t0)
	for name, want := range map[string]float64{
		"lat_count": 3, "lat_sum": 600, "lat_min": 100, "lat_max": 300,
		"quiet_count": 1, "quiet_sum": 7, "quiet_min": 7, "quiet_max": 7,
	} {
		if got := find(t, items, name, nil); got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	if len(items) != 8 {
		t.Errorf("%d points, want 8", len(items))
	}
	for _, it := range items {
		if math.IsInf(it.Value, 0) || math.IsNaN(it.Value) {
			t.Errorf("%s = %v", it.Labels["__name__"], it.Value)
		}
	}
	if items := a.Flush(t0); len(items) != 0 {
		t.Error("timers must reset each interval")
	}
}

func TestTagsMakeSeparateSeriesAndBaseLabelsWin(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{Base: map[string]string{"host": "h1", "env": "prod"}})
	add(t, a, t0,
		"hits:1|c|#route:/a",
		"hits:1|c|#route:/b",
		"hits:2|c|#route:/a",
		"hits:1|c|#env:dev,route:/c", // the app tries to override a static label
	)
	items := a.Flush(t0)

	if len(items) != 3 {
		t.Fatalf("%d series, want 3", len(items))
	}
	if got := find(t, items, "hits", map[string]string{"route": "/a", "host": "h1", "env": "prod"}); got != 3 {
		t.Errorf("/a = %v, want 3", got)
	}
	if got := find(t, items, "hits", map[string]string{"route": "/c", "env": "prod"}); got != 1 {
		t.Errorf("the static env label must win over the app's tag: %v", got)
	}
}

func TestSeriesWithTheSameTagsInAnyOrderAreOne(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{})
	add(t, a, t0, "hits:1|c|#a:1,b:2", "hits:1|c|#b:2,a:1")
	items := a.Flush(t0)
	if len(items) != 1 || items[0].Value != 2 {
		t.Errorf("items = %v", values(items))
	}
}

func TestEmittedItemsHaveTheirOwnLabelMaps(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{Base: map[string]string{"host": "h"}})
	add(t, a, t0, "t:1|ms")
	items := a.Flush(t0) // four points from one timer series
	items[0].Labels["mutated"] = "yes"
	for _, it := range items[1:] {
		if _, bad := it.Labels["mutated"]; bad {
			t.Fatal("points share a label map; the batcher takes ownership of each")
		}
	}
}

func TestCardinalityCapDropsNewSeriesAndCountsThem(t *testing.T) {
	a, reg := newAgg(AggregatorConfig{MaxSeries: 3})
	for i := 0; i < 10; i++ {
		add(t, a, t0, fmt.Sprintf("hits:1|c|#req:%d", i))
	}
	if a.Series() != 3 {
		t.Errorf("series = %d, want the cap of 3", a.Series())
	}
	if got := testutil.Sum(reg, "agent_statsd_dropped_total", map[string]string{"reason": "cardinality"}); got != 7 {
		t.Errorf("dropped = %v, want 7", got)
	}

	// Existing series keep working at the cap.
	add(t, a, t0, "hits:5|c|#req:0")
	if got := find(t, a.Flush(t0), "hits", map[string]string{"req": "0"}); got != 6 {
		t.Errorf("req:0 = %v, want 6", got)
	}
	// A flush frees the counters, so new series fit again.
	add(t, a, t0, "hits:1|c|#req:99")
	if a.Series() != 1 {
		t.Errorf("series = %d after flush and re-add", a.Series())
	}
}

func TestClosedAggregatorRefusesButStillFlushes(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{})
	add(t, a, t0, "hits:3|c")
	a.Close()
	if a.Add(mustParse(t, "hits:1|c"), t0) {
		t.Error("Add after Close must report refusal")
	}
	if got := find(t, a.Flush(t0), "hits", nil); got != 3 {
		t.Errorf("hits = %v; what was accepted before Close must still flush", got)
	}
}

func TestFlushOrderIsDeterministic(t *testing.T) {
	a, _ := newAgg(AggregatorConfig{})
	add(t, a, t0, "zeta:1|c", "alpha:1|c", "mid:1|c")
	items := a.Flush(t0)
	if items[0].Labels["__name__"] != "alpha" || items[1].Labels["__name__"] != "mid" || items[2].Labels["__name__"] != "zeta" {
		t.Errorf("order = %s %s %s", items[0].Labels["__name__"], items[1].Labels["__name__"], items[2].Labels["__name__"])
	}
}
