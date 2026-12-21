// Package item defines what the agent's inputs produce and the batcher consumes.
package item

import (
	"context"

	"watchtower/internal/agent/metrics"
)

// Kind says whether an Item is a metric sample or a log line.
type Kind uint8

const (
	KindSample Kind = iota
	KindLog
)

func (k Kind) String() string {
	if k == KindLog {
		return metrics.KindLog
	}
	return metrics.KindSample
}

// Item is one sample or one log line. Labels carries "__name__" for samples.
//
// The map is handed over to the pipeline: whoever built it must not change it
// after Emit, and nothing downstream changes it either. That is what lets one
// map be shared by many items, as the log tailer does for every line of a file.
type Item struct {
	Kind   Kind
	Labels map[string]string
	TsMs   int64
	Value  float64 // samples only
	Line   string  // logs only
}

// Sample builds a sample item.
func Sample(labels map[string]string, tsMs int64, value float64) Item {
	return Item{Kind: KindSample, Labels: labels, TsMs: tsMs, Value: value}
}

// Log builds a log-line item.
func Log(labels map[string]string, tsMs int64, line string) Item {
	return Item{Kind: KindLog, Labels: labels, TsMs: tsMs, Line: line}
}

// Emitter is how inputs hand items to the pipeline. It is also where an item
// becomes "accepted": the moment it is in the input channel, it is counted as
// collected, and from then on the agent owes either delivery or a counted drop.
type Emitter struct {
	ch chan<- Item
	m  *metrics.Metrics
}

func NewEmitter(ch chan<- Item, m *metrics.Metrics) *Emitter {
	return &Emitter{ch: ch, m: m}
}

// Emit blocks until the batcher takes the item, which gives inputs back-pressure
// when the pipeline is slow. It returns false when ctx ends first, and counts
// the item as dropped with reason "shutdown", so an item an input had in hand is
// never lost silently.
func (e *Emitter) Emit(ctx context.Context, source string, it Item) bool {
	select {
	case e.ch <- it: // room in the channel: take it even if ctx just ended
	default:
		select {
		case e.ch <- it:
		case <-ctx.Done():
			e.m.DroppedItems.WithLabelValues(it.Kind.String(), "shutdown").Inc()
			return false
		}
	}
	e.m.ItemsCollected.WithLabelValues(it.Kind.String(), source).Inc()
	return true
}
