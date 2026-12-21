// Package logtail follows log files and turns each new line into a log item.
package logtail

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/nxadm/tail"

	"watchtower/internal/agent/item"
	"watchtower/internal/agent/metrics"
	"watchtower/internal/clock"
	"watchtower/internal/ratelog"
)

// source labels agent_items_collected_total for everything this package emits.
const source = "logtail"

// DefaultMaxLineBytes is the longest line kept whole; longer ones are cut.
const DefaultMaxLineBytes = 64 << 10

// Config configures a Tailer.
type Config struct {
	Paths []string
	// Labels go on every line: host plus the static labels. "source=<path>" is
	// added per file and wins over a label of the same name here.
	Labels map[string]string
	// MaxLineBytes is the longest line kept. Longer lines are cut to this length
	// and labelled truncated="true". Default DefaultMaxLineBytes.
	MaxLineBytes int
	// Poll watches files by polling instead of inotify. It is slower but works on
	// filesystems that do not deliver change events.
	Poll bool
	// RetryDelay is how long to wait before reopening a file whose tailer failed.
	// Default 5s.
	RetryDelay time.Duration

	Emitter *item.Emitter
	Metrics *metrics.Metrics
	Clock   clock.Clock
	Logger  *slog.Logger
}

// Tailer follows every configured file in its own goroutine.
//
// Each file is followed from its current end, so lines written before the agent
// started are not read, and the position is not saved across restarts. A file
// that does not exist yet is followed from its beginning once it appears.
// Rotation by rename (logrotate with create) and by truncation (copytruncate)
// are both followed.
type Tailer struct {
	cfg Config
	rl  *ratelog.Limiter
}

func New(cfg Config) *Tailer {
	if cfg.MaxLineBytes <= 0 {
		cfg.MaxLineBytes = DefaultMaxLineBytes
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = 5 * time.Second
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.Real{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Tailer{cfg: cfg, rl: ratelog.New(cfg.Clock, time.Minute)}
}

// Run follows all files until ctx ends and returns once every goroutine has stopped.
func (t *Tailer) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, path := range t.cfg.Paths {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t.follow(ctx, path)
		}()
	}
	wg.Wait()
}

// follow keeps one file tailed, starting a fresh tailer if the previous one fails.
func (t *Tailer) follow(ctx context.Context, path string) {
	f := &file{t: t, path: path, labels: t.baseLabels(path)}
	for ctx.Err() == nil {
		err := f.tailOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if t.rl.Allow("fail/" + path) {
			t.cfg.Logger.Error("log tailer stopped, will retry", "path", path, "error", errString(err), "retry_in", t.cfg.RetryDelay.String())
		}
		select {
		case <-t.cfg.Clock.After(t.cfg.RetryDelay):
		case <-ctx.Done():
			return
		}
	}
}

func (t *Tailer) baseLabels(path string) map[string]string {
	labels := make(map[string]string, len(t.cfg.Labels)+1)
	maps.Copy(labels, t.cfg.Labels)
	labels["source"] = path
	return labels
}

type file struct {
	t      *Tailer
	path   string
	labels map[string]string // shared by every line of this file, so never modified

	// A line longer than the limit arrives from the tail library as several
	// chunks that all report the same file offset. After emitting the first
	// (truncated) chunk, the others are skipped by matching that offset.
	skipping   bool
	skipOffset int64
}

func (f *file) tailOnce(ctx context.Context) error {
	cfg := tail.Config{
		Follow:    true,
		ReOpen:    true,  // follow rotation by rename
		MustExist: false, // wait for the file to appear
		Poll:      f.t.cfg.Poll,
		// Never emit half a line that the writer has not finished.
		CompleteLines: true,
		// One byte over the limit: the library splits only lines longer than this,
		// so a chunk longer than MaxLineBytes means the line was too long.
		MaxLineSize: f.t.cfg.MaxLineBytes + 1,
		Logger:      tail.DiscardingLogger,
	}
	from := "beginning"
	if _, err := os.Stat(f.path); err == nil {
		cfg.Location = &tail.SeekInfo{Offset: 0, Whence: io.SeekEnd} // start at the end
		from = "end"
	}
	if f.t.rl.Allow("start/" + f.path) {
		f.t.cfg.Logger.Info("following log file", "path", f.path, "from", from)
	}

	tf, err := tail.TailFile(f.path, cfg)
	if err != nil {
		return err
	}
	// Stop is enough: the library's file watcher removes its own watch when the
	// tailer stops. Calling tf.Cleanup() as well removes it a second time, which
	// leaves the library's per-file counter negative, and the next tailer started
	// for the same path then never registers its watch and silently reads nothing.
	defer func() { _ = tf.Stop() }()

	for {
		select {
		case <-ctx.Done():
			return nil
		case line, ok := <-tf.Lines:
			if !ok {
				if err := tf.Wait(); err != nil {
					return err
				}
				return errors.New("tail ended")
			}
			if line.Err != nil {
				continue
			}
			if !f.handle(ctx, line) {
				return nil
			}
		}
	}
}

// handle turns one line from the tail library into an item. It returns false if
// the pipeline could not take it because ctx ended.
func (f *file) handle(ctx context.Context, line *tail.Line) bool {
	cfg := &f.t.cfg
	if f.skipping && line.SeekInfo.Offset == f.skipOffset {
		return true // the rest of a line that was already emitted, truncated
	}
	f.skipping = false

	cfg.Metrics.LogLinesRead.WithLabelValues(f.path).Inc()

	text := line.Text
	truncated := len(text) > cfg.MaxLineBytes
	if truncated {
		f.skipping, f.skipOffset = true, line.SeekInfo.Offset
		cfg.Metrics.LogLinesTruncated.WithLabelValues(f.path).Inc()
	} else {
		text = strings.TrimSuffix(text, "\r")
	}

	// Protobuf strings must be valid UTF-8, and one bad byte would otherwise fail
	// the whole batch. Each run of bad bytes becomes one "?", so the text can only
	// get shorter, never past the limit.
	text = strings.ToValidUTF8(text, "?")
	if len(text) > cfg.MaxLineBytes {
		cut := cfg.MaxLineBytes
		for cut > 0 && !utf8.RuneStart(text[cut]) {
			cut-- // do not cut inside a multi-byte character
		}
		text = text[:cut]
	}

	labels := f.labels
	if truncated {
		labels = make(map[string]string, len(f.labels)+1)
		maps.Copy(labels, f.labels)
		labels["truncated"] = "true"
	}
	return cfg.Emitter.Emit(ctx, source, item.Log(labels, cfg.Clock.Now().UnixMilli(), text))
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
