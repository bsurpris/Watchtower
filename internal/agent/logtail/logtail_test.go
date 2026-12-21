package logtail

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"

	"watchtower/internal/agent/item"
	"watchtower/internal/agent/metrics"
	"watchtower/internal/clock"
	"watchtower/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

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

// collected gathers every line the tailer emits.
type collected struct {
	mu    sync.Mutex
	lines []item.Item
}

func (c *collected) add(it item.Item) { c.mu.Lock(); c.lines = append(c.lines, it); c.mu.Unlock() }

func (c *collected) snapshot() []item.Item {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]item.Item(nil), c.lines...)
}

func (c *collected) texts() []string {
	var out []string
	for _, it := range c.snapshot() {
		out = append(out, it.Line)
	}
	return out
}

func (c *collected) has(text string) bool {
	for _, it := range c.snapshot() {
		if it.Line == text {
			return true
		}
	}
	return false
}

type rig struct {
	t    *testing.T
	dir  string
	reg  *prometheus.Registry
	got  *collected
	fake *clock.Fake
	logs *syncBuffer
	cfg  Config
	stop func()

	generation int
}

func newRig(t *testing.T, mutate func(*Config)) *rig {
	t.Helper()
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	in := make(chan item.Item, 1024)
	r := &rig{
		t: t, dir: t.TempDir(), reg: reg, got: &collected{},
		fake: clock.NewFake(time.UnixMilli(1_700_000_000_000)), logs: &syncBuffer{},
	}
	r.cfg = Config{
		Labels:  map[string]string{"host": "h1", "env": "test"},
		Emitter: item.NewEmitter(in, m),
		Metrics: m,
		Clock:   r.fake,
		Logger:  slog.New(slog.NewJSONHandler(r.logs, nil)),
	}
	if mutate != nil {
		mutate(&r.cfg)
	}

	// Move items from the channel into the collector as they arrive.
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case it := <-in:
				r.got.add(it)
			case <-ctx.Done():
				return
			}
		}
	}()
	t.Cleanup(func() { r.stopTailer(); cancel(); wg.Wait() })
	return r
}

func (r *rig) path(name string) string { return filepath.Join(r.dir, name) }

// start runs the tailer over paths.
func (r *rig) start(paths ...string) {
	r.t.Helper()
	cfg := r.cfg
	cfg.Paths = paths
	tl := New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { tl.Run(ctx); close(done) }()
	r.stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			r.t.Error("tailer did not stop")
		}
	}
}

func (r *rig) stopTailer() {
	if r.stop != nil {
		r.stop()
		r.stop = nil
	}
}

func appendTo(t *testing.T, path, text string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(text); err != nil {
		t.Fatal(err)
	}
}

// following waits until the tailer is really following path, by writing probe
// lines until one comes back. Without this, a line written just after start could
// land before the tailer opened the file and be skipped, as lines from before
// startup are.
func (r *rig) following(path string) {
	r.t.Helper()
	r.generation++
	prefix := fmt.Sprintf("probe-%d-", r.generation) // unique per call, so probes from an earlier run do not count
	n := 0
	testutil.Eventually(r.t, 15*time.Second, func() bool {
		n++
		appendTo(r.t, path, fmt.Sprintf("%s%d\n", prefix, n))
		for _, text := range r.got.texts() {
			if strings.HasPrefix(text, prefix) {
				return true // an early probe may have been skipped; any later one proves the tailer is following
			}
		}
		return false
	}, "tailer should start following "+path)
}

func (r *rig) waitFor(text string) {
	r.t.Helper()
	testutil.Eventually(r.t, 15*time.Second, func() bool { return r.got.has(text) }, fmt.Sprintf("line %q: have %q", text, r.got.texts()))
}

func (r *rig) sum(name string, labels map[string]string) float64 {
	return testutil.Sum(r.reg, name, labels)
}

func without(texts []string, prefix string) []string {
	var out []string
	for _, s := range texts {
		if !strings.HasPrefix(s, prefix) {
			out = append(out, s)
		}
	}
	return out
}

func TestStartsAtTheEndOfAnExistingFile(t *testing.T) {
	r := newRig(t, nil)
	p := r.path("app.log")
	appendTo(t, p, "old-1\nold-2\n")
	r.start(p)
	r.following(p)

	appendTo(t, p, "new-1\nnew-2\n")
	r.waitFor("new-2")

	got := without(r.got.texts(), "probe-")
	if fmt.Sprint(got) != "[new-1 new-2]" {
		t.Errorf("lines = %v; history from before startup must not be read", got)
	}
}

func TestLinesCarryLabelsAndTimestamp(t *testing.T) {
	r := newRig(t, nil)
	p := r.path("app.log")
	appendTo(t, p, "")
	r.start(p)
	r.following(p)
	appendTo(t, p, "hello\r\n") // CRLF endings are common

	r.waitFor("hello")
	for _, it := range r.got.snapshot() {
		if it.Line != "hello" {
			continue
		}
		if it.Kind != item.KindLog || it.TsMs != 1_700_000_000_000 {
			t.Errorf("kind %v ts %d", it.Kind, it.TsMs)
		}
		want := map[string]string{"source": p, "host": "h1", "env": "test"}
		if fmt.Sprint(it.Labels) != fmt.Sprint(want) {
			t.Errorf("labels = %v, want %v", it.Labels, want)
		}
	}
	if r.sum("agent_log_lines_read_total", map[string]string{"source": p}) < 1 {
		t.Error("lines read not counted per source")
	}
	if r.sum("agent_items_collected_total", map[string]string{"kind": "log", "source": "logtail"}) < 1 {
		t.Error("accepted lines not counted as collected")
	}
}

func TestFollowsRotationByRename(t *testing.T) {
	r := newRig(t, nil)
	p := r.path("app.log")
	appendTo(t, p, "")
	r.start(p)
	r.following(p)

	appendTo(t, p, "before-rotate\n")
	r.waitFor("before-rotate")

	// logrotate with "create": move the file away and start a new one.
	if err := os.Rename(p, p+".1"); err != nil {
		t.Fatal(err)
	}
	appendTo(t, p, "after-rotate-1\n")
	r.waitFor("after-rotate-1")
	appendTo(t, p, "after-rotate-2\n")
	r.waitFor("after-rotate-2")
}

func TestFollowsCopytruncate(t *testing.T) {
	r := newRig(t, nil)
	p := r.path("app.log")
	appendTo(t, p, "")
	r.start(p)
	r.following(p)

	appendTo(t, p, "a-long-line-before-truncate-so-the-offset-is-large\n")
	r.waitFor("a-long-line-before-truncate-so-the-offset-is-large")

	// logrotate with "copytruncate": the same file is emptied in place.
	if err := os.Truncate(p, 0); err != nil {
		t.Fatal(err)
	}
	appendTo(t, p, "after-truncate\n")
	r.waitFor("after-truncate")
}

func TestFollowsAFileThatAppearsLaterFromItsFirstLine(t *testing.T) {
	r := newRig(t, nil)
	p := r.path("later.log")
	r.start(p)
	// Wait until the tailer has looked and found no file. Creating it any earlier
	// races with that look, and a file that exists at startup is followed from its
	// end by design, which would skip these lines.
	testutil.Eventually(t, 15*time.Second, func() bool {
		return strings.Contains(r.logs.String(), `"from":"beginning"`)
	}, "the tailer to start waiting for the file")

	appendTo(t, p, "first\nsecond\n") // created after the agent started
	r.waitFor("first")
	r.waitFor("second")
}

func TestPollingModeFollowsToo(t *testing.T) {
	r := newRig(t, func(c *Config) { c.Poll = true })
	p := r.path("app.log")
	appendTo(t, p, "")
	r.start(p)
	r.following(p)

	appendTo(t, p, "polled\n")
	r.waitFor("polled")
	if err := os.Rename(p, p+".1"); err != nil {
		t.Fatal(err)
	}
	appendTo(t, p, "polled-after-rotate\n")
	r.waitFor("polled-after-rotate")
}

func TestSeveralFilesAreLabelledBySource(t *testing.T) {
	r := newRig(t, nil)
	a, b := r.path("a.log"), r.path("b.log")
	appendTo(t, a, "")
	appendTo(t, b, "")
	r.start(a, b)
	r.following(a)
	r.following(b)

	appendTo(t, a, "from-a\n")
	appendTo(t, b, "from-b\n")
	r.waitFor("from-a")
	r.waitFor("from-b")

	for _, it := range r.got.snapshot() {
		switch it.Line {
		case "from-a":
			if it.Labels["source"] != a {
				t.Errorf("from-a has source %q", it.Labels["source"])
			}
		case "from-b":
			if it.Labels["source"] != b {
				t.Errorf("from-b has source %q", it.Labels["source"])
			}
		}
	}
}

func TestLongLinesAreTruncatedAndLabelled(t *testing.T) {
	r := newRig(t, func(c *Config) { c.MaxLineBytes = 100 })
	p := r.path("app.log")
	appendTo(t, p, "")
	r.start(p)
	r.following(p)

	exact := strings.Repeat("e", 100)
	over := strings.Repeat("o", 101)
	huge := strings.Repeat("h", 1050) // many times the limit: arrives in several chunks
	appendTo(t, p, exact+"\n"+over+"\n"+huge+"\nnext-line\n")
	r.waitFor("next-line")

	byFirst := map[byte]item.Item{}
	for _, it := range r.got.snapshot() {
		if len(it.Line) > 0 && (it.Line[0] == 'e' || it.Line[0] == 'o' || it.Line[0] == 'h') {
			if _, dup := byFirst[it.Line[0]]; dup {
				t.Errorf("line %c... emitted twice: the overflow chunks must be dropped", it.Line[0])
			}
			byFirst[it.Line[0]] = it
		}
	}
	if it := byFirst['e']; it.Line != exact || it.Labels["truncated"] != "" {
		t.Errorf("a line exactly at the limit must be kept whole and unlabelled: len %d labels %v", len(it.Line), it.Labels)
	}
	for _, c := range []byte{'o', 'h'} {
		it := byFirst[c]
		if it.Line != strings.Repeat(string(c), 100) || it.Labels["truncated"] != "true" {
			t.Errorf("%c: len %d, labels %v; want 100 bytes with truncated=true", c, len(it.Line), it.Labels)
		}
	}
	if it := firstWith(r.got, "next-line"); it.Labels["truncated"] != "" {
		t.Error("the line after a truncated one must not inherit the label or be swallowed")
	}
	if got := r.sum("agent_log_lines_truncated_total", map[string]string{"source": p}); got != 2 {
		t.Errorf("truncated = %v, want 2", got)
	}
}

func firstWith(c *collected, text string) item.Item {
	for _, it := range c.snapshot() {
		if it.Line == text {
			return it
		}
	}
	return item.Item{}
}

func TestTruncationNeverCutsAMultiByteCharacter(t *testing.T) {
	r := newRig(t, func(c *Config) { c.MaxLineBytes = 100 })
	p := r.path("app.log")
	appendTo(t, p, "")
	r.start(p)
	r.following(p)

	appendTo(t, p, strings.Repeat("日", 60)+"\nafter\n") // 180 bytes; a 100-byte cut lands mid-character
	r.waitFor("after")

	var long item.Item
	for _, it := range r.got.snapshot() {
		if strings.HasPrefix(it.Line, "日") {
			long = it
		}
	}
	if !utf8.ValidString(long.Line) || len(long.Line) > 100 || len(long.Line) < 97 || long.Labels["truncated"] != "true" {
		t.Errorf("line: %d bytes, valid=%v, labels %v", len(long.Line), utf8.ValidString(long.Line), long.Labels)
	}
}

func TestInvalidUTF8IsReplacedNotPropagated(t *testing.T) {
	r := newRig(t, nil)
	p := r.path("app.log")
	appendTo(t, p, "")
	r.start(p)
	r.following(p)

	appendTo(t, p, "bad\xff\xfe\xfdbytes\n")
	r.waitFor("bad?bytes")
}

func TestAnUnfinishedLineIsNotSplit(t *testing.T) {
	r := newRig(t, nil)
	p := r.path("app.log")
	appendTo(t, p, "")
	r.start(p)
	r.following(p)

	appendTo(t, p, "par")
	appendTo(t, p, "tial ")
	appendTo(t, p, "line\n")
	r.waitFor("partial line")
	for _, text := range r.got.texts() {
		if text == "par" || text == "tial " || text == "line" || text == "partial " {
			t.Errorf("a line the writer had not finished was emitted in pieces: %q", text)
		}
	}
}

func TestStopsPromptlyEvenWithTheEmitterBlocked(t *testing.T) {
	r := newRig(t, nil)
	blocked := make(chan item.Item) // nothing reads this
	r.cfg.Emitter = item.NewEmitter(blocked, r.cfg.Metrics)
	p := r.path("app.log")
	appendTo(t, p, "")
	r.start(p)

	// Keep writing until a line is stuck in Emit. The counter proves it was read.
	testutil.Eventually(t, 15*time.Second, func() bool {
		appendTo(t, p, "stuck\n")
		return r.sum("agent_log_lines_read_total", map[string]string{"source": p}) >= 1
	}, "a line read while the pipeline is blocked")
	r.stopTailer() // must not hang

	if r.sum("agent_dropped_items_total", map[string]string{"kind": "log", "reason": "shutdown"}) != 1 {
		t.Error("the line that could not be emitted must be counted as a shutdown drop")
	}
}

// Regression test: stopping a tailer must leave the library in a state where a
// new tailer on the same path still receives events.
func TestCanBeStoppedAndStartedAgainOnTheSamePath(t *testing.T) {
	r := newRig(t, nil)
	p := r.path("app.log")
	appendTo(t, p, "")

	r.start(p)
	r.following(p)
	appendTo(t, p, "first-run\n")
	r.waitFor("first-run")
	r.stopTailer()

	r.start(p)
	r.following(p)
	appendTo(t, p, "second-run\n")
	r.waitFor("second-run")
}

func TestRestartsATailerThatFailed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("file permissions do not apply to root")
	}
	r := newRig(t, func(c *Config) { c.RetryDelay = 30 * time.Second })
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("agent log:\n%s", r.logs.String())
		}
	})
	p := r.path("secret.log")
	appendTo(t, p, "hidden\n")
	if err := os.Chmod(p, 0o000); err != nil {
		t.Fatal(err)
	}
	r.start(p)

	testutil.Eventually(t, 15*time.Second, func() bool {
		return strings.Contains(r.logs.String(), "log tailer stopped") && r.fake.Waiters() == 1
	}, "the failure should be logged and a retry scheduled")
	if !strings.Contains(r.logs.String(), p) {
		t.Error("the log line should name the file")
	}

	if err := os.Chmod(p, 0o644); err != nil {
		t.Fatal(err)
	}
	r.fake.Advance(30 * time.Second)
	r.following(p)
	appendTo(t, p, "visible\n")
	r.waitFor("visible")
}
