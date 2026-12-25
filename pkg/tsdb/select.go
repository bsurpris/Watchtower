package tsdb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
)

// Select calls fn for every series of the tenant that has all the given labels and
// samples between start and end, both included. No labels means every series. The
// samples are in time order; the series come in no particular order. fn must not
// change the labels. An error from fn ends the query and is returned.
//
// A corrupt chunk ends the query with ErrCorrupt, so that a partial result is not
// taken for a complete one.
//
// Samples appended during the call may or may not be seen.
func (db *DB) Select(ctx context.Context, tenant string, labels []Label, start, end int64, fn func(Series) error) error {
	if tenant == "" {
		return ErrNoTenant
	}

	// Taken together, so that a block that becomes a segment meanwhile is seen
	// exactly once. A block found here stays readable after that.
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return ErrClosed
	}
	var series []*memSeries
	for _, id := range db.index.lookup(tenant, labels) {
		series = append(series, db.series.byID[id])
	}
	var segments []*segment
	for _, s := range db.segments {
		if s.overlaps(start, end) {
			s.acquire()
			defer s.release()
			segments = append(segments, s)
		}
	}
	var blocks []*headBlock
	for _, b := range db.blocks {
		if b.overlaps(start, end) {
			blocks = append(blocks, b)
		}
	}
	db.mu.RUnlock()

	for _, s := range series {
		if err := ctx.Err(); err != nil {
			return err
		}
		samples, err := db.read(s, segments, blocks, start, end)
		if err != nil {
			return err
		}
		if len(samples) == 0 {
			continue
		}
		if err := fn(Series{Labels: s.labels, Samples: samples}); err != nil {
			return err
		}
	}
	return nil
}

// read merges what the segments and head blocks have of one series.
func (db *DB) read(s *memSeries, segments []*segment, blocks []*headBlock, start, end int64) ([]Sample, error) {
	var samples []Sample
	add := func(data []byte, count int) error {
		return decodeChunk(data, count, func(smp Sample) bool {
			if smp.T >= start && smp.T <= end {
				samples = append(samples, smp)
			}
			return smp.T <= end
		})
	}

	for _, seg := range segments {
		e, ok := seg.find(s.id)
		if !ok || e.minT > end || e.maxT < start {
			continue
		}
		data, count, err := seg.chunk(e)
		if err == nil {
			if err = add(data, count); err != nil {
				err = fmt.Errorf("%s: %w: %w", seg.path, ErrCorrupt, err)
			}
		}
		if err != nil {
			if errors.Is(err, ErrCorrupt) {
				db.mu.Lock()
				db.stats.CorruptChunks++
				db.mu.Unlock()
			}
			return nil, err
		}
	}
	for _, b := range blocks {
		db.mu.RLock()
		c := b.chunks[s]
		if c == nil || c.first > end || c.t < start {
			db.mu.RUnlock()
			continue
		}
		data, count := slices.Clone(c.w.b), c.count // the last byte may still change
		db.mu.RUnlock()
		if err := add(data, count); err != nil {
			return nil, err
		}
	}

	// Segments and blocks are visited oldest first and a series never goes back in
	// time, so this is already sorted. Make sure, in case files were copied around.
	newer := func(a, b Sample) int { return cmp.Compare(a.T, b.T) }
	if !slices.IsSortedFunc(samples, newer) {
		slices.SortStableFunc(samples, newer)
	}
	return slices.CompactFunc(samples, func(a, b Sample) bool { return a.T == b.T }), nil
}
