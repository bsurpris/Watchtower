package tsdb

import "time"

// headBlock holds the samples of one window that are not in a segment yet.
type headBlock struct {
	window  int64 // the timestamp divided by the block length, rounded down
	chunks  map[*memSeries]*headChunk
	minT    int64
	maxT    int64
	samples int

	opened, written time.Time // the first and the latest write

	// frozen blocks get no more samples: they are being written to a segment.
	frozen bool
}

type headChunk struct {
	chunk
	first int64 // the timestamp of the first sample
}

func newHeadBlock(window int64, now time.Time) *headBlock {
	return &headBlock{window: window, chunks: map[*memSeries]*headChunk{}, opened: now, written: now}
}

func (b *headBlock) append(s *memSeries, smp Sample) {
	c := b.chunks[s]
	if c == nil {
		c = &headChunk{first: smp.T}
		b.chunks[s] = c
		s.blocks++
	}
	c.append(smp)
	if b.samples == 0 {
		b.minT, b.maxT = smp.T, smp.T
	}
	b.minT, b.maxT = min(b.minT, smp.T), max(b.maxT, smp.T)
	b.samples++
}

func (b *headBlock) overlaps(start, end int64) bool { return b.minT <= end && b.maxT >= start }

func windowOf(ts, blockMs int64) int64 {
	w := ts / blockMs
	if ts%blockMs < 0 {
		w--
	}
	return w
}
