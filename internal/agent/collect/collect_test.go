package collect

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/mem"
	"go.uber.org/goleak"

	"watchtower/internal/agent/item"
	"watchtower/internal/agent/metrics"
	"watchtower/internal/clock"
	"watchtower/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

// ---- host collector ---------------------------------------------------------

type fakeSource struct {
	cpuTotal  float64
	cpuCores  []float64
	cpuErr    error
	cpuCalls  int
	memStat   *mem.VirtualMemoryStat
	memErr    error
	parts     []disk.PartitionStat
	partsErr  error
	usage     map[string]*disk.UsageStat
	usageErrs map[string]error
}

func (f *fakeSource) CPUPercent(context.Context) (float64, []float64, error) {
	f.cpuCalls++
	return f.cpuTotal, f.cpuCores, f.cpuErr
}
func (f *fakeSource) Memory(context.Context) (*mem.VirtualMemoryStat, error) {
	return f.memStat, f.memErr
}
func (f *fakeSource) Partitions(context.Context) ([]disk.PartitionStat, error) {
	return f.parts, f.partsErr
}
func (f *fakeSource) DiskUsage(_ context.Context, mp string) (*disk.UsageStat, error) {
	if err := f.usageErrs[mp]; err != nil {
		return nil, err
	}
	return f.usage[mp], nil
}

func healthySource() *fakeSource {
	return &fakeSource{
		cpuTotal: 25,
		cpuCores: []float64{10, 40},
		memStat:  &mem.VirtualMemoryStat{Total: 1000, Available: 400, Used: 600},
		parts: []disk.PartitionStat{
			{Device: "/dev/sda1", Mountpoint: "/", Fstype: "ext4"},
			{Device: "tmpfs", Mountpoint: "/run", Fstype: "tmpfs"},
			{Device: "overlay", Mountpoint: "/var/lib/docker", Fstype: "overlay"},
			{Device: "/dev/sdb1", Mountpoint: "/data", Fstype: "xfs"},
			{Device: "/dev/sda1", Mountpoint: "/", Fstype: "ext4"}, // listed twice
			{Device: "/dev/sdc1", Mountpoint: "/empty", Fstype: "ext4"},
		},
		usage: map[string]*disk.UsageStat{
			"/":      {Total: 100, Used: 40, Free: 60, UsedPercent: 40},
			"/data":  {Total: 1000, Used: 900, Free: 100, UsedPercent: 90},
			"/empty": {Total: 0},
		},
	}
}

type byKey map[string]float64

// index maps "name{k=v,...}" (labels sorted, __name__ excluded) to the value.
func index(items []item.Item) byKey {
	out := byKey{}
	for _, it := range items {
		var kv []string
		for k, v := range it.Labels {
			if k != "__name__" {
				kv = append(kv, k+"="+v)
			}
		}
		sort.Strings(kv)
		out[it.Labels["__name__"]+"{"+strings.Join(kv, ",")+"}"] = it.Value
	}
	return out
}

func newHost(src Source, labels map[string]string) *Host {
	return NewHost(HostConfig{Source: src, Clock: clock.NewFake(time.UnixMilli(1_700_000_000_000)), Labels: labels})
}

func TestHostFirstCPUReadingIsDiscarded(t *testing.T) {
	h := newHost(healthySource(), map[string]string{"host": "h1"})

	first, err := h.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range first {
		if strings.HasPrefix(it.Labels["__name__"], "host_cpu") {
			t.Fatalf("first collection emitted %v; the first CPU reading is an average since boot", it.Labels)
		}
	}
	if len(first) == 0 {
		t.Fatal("memory and disk should still be emitted on the first collection")
	}

	second, _ := h.Collect(context.Background())
	got := index(second)
	for key, want := range map[string]float64{
		"host_cpu_utilization_ratio{cpu=total,host=h1}": 0.25,
		"host_cpu_utilization_ratio{cpu=0,host=h1}":     0.10,
		"host_cpu_utilization_ratio{cpu=1,host=h1}":     0.40,
	} {
		if got[key] != want {
			t.Errorf("%s = %v, want %v", key, got[key], want)
		}
	}
}

func TestHostMemoryAndDiskMetrics(t *testing.T) {
	h := newHost(healthySource(), map[string]string{"host": "h1", "env": "prod"})
	h.Collect(context.Background()) // primes CPU
	items, err := h.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got := index(items)

	want := byKey{
		"host_memory_total_bytes{env=prod,host=h1}":               1000,
		"host_memory_available_bytes{env=prod,host=h1}":           400,
		"host_memory_used_bytes{env=prod,host=h1}":                600,
		"host_memory_used_ratio{env=prod,host=h1}":                0.6,
		"host_disk_used_bytes{env=prod,host=h1,mountpoint=/}":     40,
		"host_disk_free_bytes{env=prod,host=h1,mountpoint=/}":     60,
		"host_disk_used_ratio{env=prod,host=h1,mountpoint=/}":     0.4,
		"host_disk_used_bytes{env=prod,host=h1,mountpoint=/data}": 900,
		"host_disk_used_ratio{env=prod,host=h1,mountpoint=/data}": 0.9,
		"host_disk_free_bytes{env=prod,host=h1,mountpoint=/data}": 100,
		"host_cpu_utilization_ratio{cpu=total,env=prod,host=h1}":  0.25,
	}
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			t.Errorf("%s = %v (present %v), want %v", k, g, ok, v)
		}
	}
	for k := range got {
		if strings.Contains(k, "/run") || strings.Contains(k, "docker") || strings.Contains(k, "/empty") {
			t.Errorf("unexpected series %s: pseudo or empty filesystems must be skipped", k)
		}
	}
	// "/" was listed twice but must be reported once.
	n := 0
	for _, it := range items {
		if it.Labels["__name__"] == "host_disk_used_bytes" && it.Labels["mountpoint"] == "/" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("mountpoint / reported %d times", n)
	}
	for _, it := range items {
		if it.Kind != item.KindSample || it.TsMs != 1_700_000_000_000 {
			t.Errorf("item %v: kind %v ts %d", it.Labels, it.Kind, it.TsMs)
		}
	}
}

func TestHostItemsDoNotShareLabelMaps(t *testing.T) {
	base := map[string]string{"host": "h1"}
	h := newHost(healthySource(), base)
	items, _ := h.Collect(context.Background())
	items[0].Labels["mutated"] = "yes" // the batcher takes ownership of these maps
	for _, it := range items[1:] {
		if _, bad := it.Labels["mutated"]; bad {
			t.Fatal("two items share a label map")
		}
	}
	if _, bad := base["__name__"]; bad {
		t.Fatal("the configured base labels were modified")
	}
}

func TestHostExcludeListIsConfigurable(t *testing.T) {
	src := healthySource()
	src.usage["/run"] = &disk.UsageStat{Total: 10, Used: 1, Free: 9, UsedPercent: 10}
	src.usage["/var/lib/docker"] = &disk.UsageStat{Total: 10, Used: 1, Free: 9, UsedPercent: 10}
	h := NewHost(HostConfig{Source: src, ExcludeFSTypes: []string{"xfs"}})
	h.Collect(context.Background())
	items, _ := h.Collect(context.Background())
	got := index(items)
	for k := range got {
		if strings.Contains(k, "mountpoint=/data") {
			t.Errorf("xfs was excluded but %s was reported", k)
		}
	}
	if _, ok := got["host_disk_used_bytes{mountpoint=/run}"]; !ok {
		t.Error("with a custom list, tmpfs is no longer excluded")
	}
}

func TestHostPartialFailuresStillReturnTheRest(t *testing.T) {
	src := healthySource()
	src.memErr = errors.New("no /proc/meminfo")
	src.usageErrs = map[string]error{"/data": errors.New("permission denied")}
	h := newHost(src, nil)
	h.Collect(context.Background())

	items, err := h.Collect(context.Background())
	if err == nil || !strings.Contains(err.Error(), "memory") || !strings.Contains(err.Error(), "/data") {
		t.Errorf("err = %v, want it to name both failures", err)
	}
	got := index(items)
	if _, ok := got["host_cpu_utilization_ratio{cpu=total}"]; !ok {
		t.Error("cpu missing although only memory and one disk failed")
	}
	if _, ok := got["host_disk_used_bytes{mountpoint=/}"]; !ok {
		t.Error("disk / missing although only /data failed")
	}
	for k := range got {
		if strings.HasPrefix(k, "host_memory") || strings.Contains(k, "mountpoint=/data") {
			t.Errorf("series %s from a failed source", k)
		}
	}
}

func TestHostCPUErrorDoesNotPrimeOrBreakOthers(t *testing.T) {
	src := healthySource()
	src.cpuErr = errors.New("boom")
	h := newHost(src, nil)
	items, err := h.Collect(context.Background())
	if err == nil {
		t.Fatal("expected the cpu error")
	}
	if _, ok := index(items)["host_memory_used_bytes{}"]; !ok {
		t.Error("memory missing")
	}
	src.cpuErr = nil
	if items, _ := h.Collect(context.Background()); hasCPU(items) {
		t.Error("the first successful reading must still be discarded")
	}
	if items, _ := h.Collect(context.Background()); !hasCPU(items) {
		t.Error("cpu should be reported from the second successful reading")
	}
}

func hasCPU(items []item.Item) bool {
	for _, it := range items {
		if it.Labels["__name__"] == "host_cpu_utilization_ratio" {
			return true
		}
	}
	return false
}

// A smoke test against the machine running the tests: the numbers must be
// plausible, whatever they are.
func TestSystemSourceOnThisMachine(t *testing.T) {
	h := NewHost(HostConfig{Labels: map[string]string{"host": "local"}})
	if _, err := h.Collect(context.Background()); err != nil {
		t.Logf("first collection: %v", err) // a sandboxed disk may fail; not fatal
	}
	// A second reading needs a little CPU time to have passed.
	testutil.Eventually(t, 10*time.Second, func() bool {
		items, _ := h.Collect(context.Background())
		return hasCPU(items)
	}, "a CPU reading")

	items, _ := h.Collect(context.Background())
	got := index(items)
	total := got["host_memory_total_bytes{host=local}"]
	ratio := got["host_memory_used_ratio{host=local}"]
	if total <= 0 || ratio <= 0 || ratio > 1 {
		t.Errorf("memory total %v ratio %v", total, ratio)
	}
	for _, it := range items {
		if it.Labels["__name__"] == "host_cpu_utilization_ratio" && (it.Value < 0 || it.Value > 1) {
			t.Errorf("cpu ratio %v out of range", it.Value)
		}
	}
}

// ---- runner -----------------------------------------------------------------

type scripted struct {
	name   string
	mu     sync.Mutex
	calls  int
	result func(n int) ([]item.Item, error)
}

func (s *scripted) Name() string { return s.name }
func (s *scripted) Collect(context.Context) ([]item.Item, error) {
	s.mu.Lock()
	s.calls++
	n := s.calls
	s.mu.Unlock()
	return s.result(n)
}
func (s *scripted) count() int { s.mu.Lock(); defer s.mu.Unlock(); return s.calls }

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func sampleItem(name string) item.Item {
	return item.Sample(map[string]string{"__name__": name}, 1, 1)
}

type runnerRig struct {
	reg  *prometheus.Registry
	m    *metrics.Metrics
	in   chan item.Item
	fake *clock.Fake
	logs *syncBuffer
	r    *Runner
}

func newRunnerRig(collectors ...Collector) *runnerRig {
	reg := prometheus.NewRegistry()
	in := make(chan item.Item, 1000)
	fake := clock.NewFake(time.Unix(1_700_000_000, 0))
	logs := &syncBuffer{}
	m := metrics.New(reg)
	return &runnerRig{reg: reg, m: m, in: in, fake: fake, logs: logs, r: &Runner{
		Collectors: collectors,
		Interval:   10 * time.Second,
		Emitter:    item.NewEmitter(in, m),
		Clock:      fake,
		Logger:     slog.New(slog.NewJSONHandler(logs, nil)),
	}}
}

func (rr *runnerRig) start(t *testing.T) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { rr.r.Run(ctx); close(done) }()
	stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("runner did not stop")
		}
	}
	t.Cleanup(stop)
	return stop
}

func TestRunnerCollectsImmediatelyThenOnEveryTick(t *testing.T) {
	c := &scripted{name: "a", result: func(n int) ([]item.Item, error) {
		return []item.Item{sampleItem(fmt.Sprintf("m%d", n))}, nil
	}}
	rr := newRunnerRig(c)
	rr.start(t)

	testutil.Eventually(t, 5*time.Second, func() bool { return c.count() == 1 && rr.fake.Waiters() == 1 }, "immediate first collection")
	rr.fake.Advance(10 * time.Second)
	testutil.Eventually(t, 5*time.Second, func() bool { return c.count() == 2 }, "second collection on the tick")
	testutil.Eventually(t, 5*time.Second, func() bool { return len(rr.in) == 2 }, "items emitted")

	if testutil.Sum(rr.reg, "agent_items_collected_total", map[string]string{"kind": "sample", "source": "a"}) != 2 {
		t.Error("collected items not counted under the collector's name")
	}
}

func TestRunnerFailureOfOneCollectorDoesNotAffectOthers(t *testing.T) {
	bad := &scripted{name: "bad", result: func(int) ([]item.Item, error) { return nil, errors.New("disk on fire") }}
	partial := &scripted{name: "partial", result: func(int) ([]item.Item, error) {
		return []item.Item{sampleItem("kept")}, errors.New("one mount failed")
	}}
	good := &scripted{name: "good", result: func(int) ([]item.Item, error) { return []item.Item{sampleItem("fine")}, nil }}
	rr := newRunnerRig(bad, partial, good)
	rr.start(t)

	testutil.Eventually(t, 5*time.Second, func() bool { return rr.fake.Waiters() == 3 }, "three collectors running")
	for i := 0; i < 3; i++ {
		rr.fake.Advance(10 * time.Second)
		want := i + 2
		testutil.Eventually(t, 5*time.Second, func() bool {
			return bad.count() >= want && partial.count() >= want && good.count() >= want
		}, "all collectors keep running after failures")
	}

	names := map[string]int{}
	testutil.Eventually(t, 5*time.Second, func() bool { return len(rr.in) >= 8 }, "items from partial and good")
	for len(rr.in) > 0 {
		names[(<-rr.in).Labels["__name__"]]++
	}
	if names["kept"] == 0 || names["fine"] == 0 {
		t.Errorf("items = %v; a partial result must still be emitted", names)
	}

	logs := rr.logs.String()
	for _, want := range []string{`"collector":"bad"`, `"collector":"partial"`, "disk on fire"} {
		if !strings.Contains(logs, want) {
			t.Errorf("log lacks %s:\n%s", want, logs)
		}
	}
	if n := strings.Count(logs, `"collector":"bad"`); n != 1 {
		t.Errorf("the same failure logged %d times in a row, want it rate-limited to 1", n)
	}
}

func TestRunnerSurvivesAPanickingCollector(t *testing.T) {
	boom := &scripted{name: "boom", result: func(int) ([]item.Item, error) { panic("nil map write") }}
	good := &scripted{name: "good", result: func(int) ([]item.Item, error) { return []item.Item{sampleItem("fine")}, nil }}
	rr := newRunnerRig(boom, good)
	rr.start(t)

	testutil.Eventually(t, 5*time.Second, func() bool { return rr.fake.Waiters() == 2 }, "both running")
	rr.fake.Advance(10 * time.Second)
	testutil.Eventually(t, 5*time.Second, func() bool { return boom.count() == 2 && good.count() == 2 }, "both collected again after the panic")
	if !strings.Contains(rr.logs.String(), "collector panicked") {
		t.Error("panic not logged")
	}
}

func TestRunnerStopsOnCancelAndCountsItemsItCouldNotEmit(t *testing.T) {
	c := &scripted{name: "a", result: func(int) ([]item.Item, error) {
		return []item.Item{sampleItem("x"), sampleItem("y"), sampleItem("z")}, nil
	}}
	rr := newRunnerRig(c)
	rr.r.Emitter = item.NewEmitter(make(chan item.Item), rr.m) // nobody reads: Emit blocks
	stop := rr.start(t)

	testutil.Eventually(t, 5*time.Second, func() bool { return c.count() == 1 }, "collection started")
	stop() // must not hang on the blocked Emit

	// All three items of the collection must be accounted for, not just the one
	// that was blocked: the other two must not vanish uncounted.
	if got := testutil.Sum(rr.reg, "agent_dropped_items_total", map[string]string{"kind": "sample", "reason": "shutdown"}); got != 3 {
		t.Errorf("shutdown drops = %v, want 3: every item the collector returned is either emitted or counted", got)
	}
}
