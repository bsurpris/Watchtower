// Package queue is the buffer between the batcher and the sender. It is what
// lets collection carry on while ingest is unreachable.
package queue

import (
	"context"
	"errors"
	"sync"

	"google.golang.org/protobuf/proto"

	"watchtower/internal/agent/metrics"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// ErrClosed is returned by Pop once the queue is closed and empty.
var ErrClosed = errors.New("queue closed")

// Batch is one sealed WriteRequest and what the agent needs to account for it.
type Batch struct {
	Req     *telemetryv1.WriteRequest
	Size    int // encoded size in bytes
	Samples int
	Logs    int
}

// NewBatch measures req.
func NewBatch(req *telemetryv1.WriteRequest) *Batch {
	b := &Batch{Req: req, Size: proto.Size(req), Logs: len(req.GetLogs())}
	for _, s := range req.GetSeries() {
		b.Samples += len(s.GetSamples())
	}
	return b
}

// Queue is the contract between the batcher (Push) and the sender (Pop).
//
// A disk-backed implementation can sit behind the same interface: Push may
// spill instead of dropping, and Drain may return what is on disk. Nothing else
// in the agent needs to change.
type Queue interface {
	// Push never blocks. If the queue is over its bounds it makes room by
	// dropping the oldest batches, and counts them.
	Push(b *Batch)
	// Pop blocks until a batch is available, ctx ends, or the queue is closed
	// and empty (ErrClosed). The batch leaves the queue; the caller owns it.
	Pop(ctx context.Context) (*Batch, error)
	// Close stops accepting batches. Pop keeps returning what is left, then ErrClosed.
	Close()
	// Drain removes and returns everything still queued.
	Drain() []*Batch
}

// Memory is an in-memory Queue bounded by batch count and by total bytes.
type Memory struct {
	maxBatches int
	maxBytes   int64
	m          *metrics.Metrics

	mu       sync.Mutex
	batches  []*Batch // oldest first
	bytes    int64
	closed   bool
	wake     chan struct{} // capacity 1: "something may be available"
	closedCh chan struct{}
}

// NewMemory returns a queue that holds at most maxBatches batches and maxBytes
// bytes. When either bound would be exceeded, the oldest batches are dropped:
// for monitoring data, fresh matters more than old.
func NewMemory(maxBatches int, maxBytes int64, m *metrics.Metrics) *Memory {
	return &Memory{
		maxBatches: maxBatches,
		maxBytes:   maxBytes,
		m:          m,
		wake:       make(chan struct{}, 1),
		closedCh:   make(chan struct{}),
	}
}

func (q *Memory) Push(b *Batch) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		q.m.DropBatch("shutdown", b.Samples, b.Logs)
		return
	}
	if q.maxBatches < 1 || int64(b.Size) > q.maxBytes {
		// It can never fit, even alone. Drop the new batch rather than empty the
		// queue for something that still would not fit.
		q.m.DropBatch("queue_full", b.Samples, b.Logs)
		return
	}
	for len(q.batches) > 0 && (len(q.batches)+1 > q.maxBatches || q.bytes+int64(b.Size) > q.maxBytes) {
		old := q.batches[0]
		q.batches[0] = nil
		q.batches = q.batches[1:]
		q.bytes -= int64(old.Size)
		q.m.DropBatch("queue_full", old.Samples, old.Logs)
	}
	q.batches = append(q.batches, b)
	q.bytes += int64(b.Size)
	q.updateGauges()
	q.signal()
}

func (q *Memory) Pop(ctx context.Context) (*Batch, error) {
	for {
		q.mu.Lock()
		if len(q.batches) > 0 {
			b := q.batches[0]
			q.batches[0] = nil
			q.batches = q.batches[1:]
			q.bytes -= int64(b.Size)
			q.updateGauges()
			if len(q.batches) > 0 {
				q.signal() // let another waiting sender take the next one
			}
			q.mu.Unlock()
			return b, nil
		}
		closed := q.closed
		q.mu.Unlock()
		if closed {
			return nil, ErrClosed
		}

		select {
		case <-q.wake:
		case <-q.closedCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (q *Memory) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.closedCh)
	}
}

func (q *Memory) Drain() []*Batch {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := q.batches
	q.batches = nil
	q.bytes = 0
	q.updateGauges()
	return out
}

// Len is the number of queued batches.
func (q *Memory) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.batches)
}

// Bytes is the encoded size of the queued batches.
func (q *Memory) Bytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

func (q *Memory) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *Memory) updateGauges() {
	q.m.QueueBatches.Set(float64(len(q.batches)))
	q.m.QueueBytes.Set(float64(q.bytes))
}
