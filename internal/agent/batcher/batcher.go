// Package batcher groups items into batches and seals them for the queue.
package batcher

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"watchtower/internal/agent/item"
	"watchtower/internal/agent/queue"
	"watchtower/internal/clock"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// Config controls when a batch is sealed.
type Config struct {
	TenantID string // advisory, copied into every request

	// A batch is sealed as soon as it reaches MaxItems (samples plus log lines)
	// or an estimated MaxBytes, and on every FlushInterval tick if it is not empty.
	MaxItems      int
	MaxBytes      int
	FlushInterval time.Duration

	Queue queue.Queue
	Clock clock.Clock
	// NewID makes a batch_id. The default is a UUIDv7, which sorts by creation
	// time. Tests inject a counter.
	NewID func() string
}

// Rough encoded sizes, deliberately a little high so a sealed batch lands under
// MaxBytes rather than over it. The exact size is measured when the batch is sealed.
const (
	sampleBytes    = 20 // ts_ms varint + value double + tags and length
	seriesOverhead = 8
	logOverhead    = 20
	labelOverhead  = 6 // tags, lengths and map-entry framing for one label
)

// Batcher reads items from one channel and writes sealed batches to a queue.
// It never waits on the network, only on its input and its ticker.
type Batcher struct {
	cfg Config
	in  <-chan item.Item

	series  []*telemetryv1.Series
	index   map[string]*telemetryv1.Series
	logs    []*telemetryv1.LogLine
	items   int
	size    int
	keyBuf  strings.Builder
	keyKeys []string
}

func New(cfg Config, in <-chan item.Item) *Batcher {
	if cfg.NewID == nil {
		cfg.NewID = func() string { return uuid.Must(uuid.NewV7()).String() }
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.Real{}
	}
	b := &Batcher{cfg: cfg, in: in}
	b.reset()
	return b
}

// Run batches until the input channel is closed (a graceful end: everything the
// inputs emitted has been read) or ctx ends (stop now). In both cases the
// partial batch is sealed first, and on ctx the items already waiting in the
// channel are taken too, so nothing the agent accepted is left behind.
func (b *Batcher) Run(ctx context.Context) {
	tick := b.cfg.Clock.NewTicker(b.cfg.FlushInterval)
	defer tick.Stop()

	for {
		select {
		case it, ok := <-b.in:
			if !ok {
				b.seal()
				return
			}
			b.add(it)
		case <-tick.C():
			b.seal() // does nothing if the batch is empty
		case <-ctx.Done():
			for {
				select {
				case it, ok := <-b.in:
					if !ok {
						b.seal()
						return
					}
					b.add(it)
				default:
					b.seal()
					return
				}
			}
		}
	}
}

func (b *Batcher) add(it item.Item) {
	switch it.Kind {
	case item.KindSample:
		key := b.seriesKey(it.Labels)
		s := b.index[key]
		if s == nil {
			s = &telemetryv1.Series{Labels: it.Labels}
			b.index[key] = s
			b.series = append(b.series, s)
			b.size += seriesOverhead + labelsBytes(it.Labels)
		}
		s.Samples = append(s.Samples, &telemetryv1.Sample{TsMs: it.TsMs, Value: it.Value})
		b.size += sampleBytes
	case item.KindLog:
		b.logs = append(b.logs, &telemetryv1.LogLine{TsMs: it.TsMs, Labels: it.Labels, Line: it.Line})
		b.size += logOverhead + labelsBytes(it.Labels) + len(it.Line)
	}
	b.items++

	if b.items >= b.cfg.MaxItems || b.size >= b.cfg.MaxBytes {
		b.seal()
	}
}

// seal hands the current batch to the queue. An empty batch is never emitted.
func (b *Batcher) seal() {
	if b.items == 0 {
		return
	}
	req := &telemetryv1.WriteRequest{
		TenantId: b.cfg.TenantID,
		BatchId:  b.cfg.NewID(), // generated once here; every retry reuses it
		Series:   b.series,
		Logs:     b.logs,
	}
	b.cfg.Queue.Push(queue.NewBatch(req))
	b.reset()
}

func (b *Batcher) reset() {
	b.series = nil
	b.index = make(map[string]*telemetryv1.Series)
	b.logs = nil
	b.items = 0
	b.size = 0
}

// seriesKey is a canonical string for a label set: the same labels give the same
// key whatever the map's iteration order.
func (b *Batcher) seriesKey(labels map[string]string) string {
	b.keyKeys = b.keyKeys[:0]
	for k := range labels {
		b.keyKeys = append(b.keyKeys, k)
	}
	sort.Strings(b.keyKeys)

	b.keyBuf.Reset()
	for _, k := range b.keyKeys {
		b.keyBuf.WriteString(k)
		b.keyBuf.WriteByte(0)
		b.keyBuf.WriteString(labels[k])
		b.keyBuf.WriteByte(1)
	}
	return b.keyBuf.String()
}

func labelsBytes(labels map[string]string) int {
	n := 0
	for k, v := range labels {
		n += len(k) + len(v) + labelOverhead
	}
	return n
}
