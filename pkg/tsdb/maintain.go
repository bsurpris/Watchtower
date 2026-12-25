package tsdb

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"time"
)

func (db *DB) maintainLoop() {
	defer db.stopped.Done()
	ticker := time.NewTicker(db.opts.MaintainEvery)
	defer ticker.Stop()
	for {
		if err := db.maintain(); err != nil && !errors.Is(err, ErrClosed) {
			db.opts.Logger.Error("tsdb maintenance failed, will try again", "err", err)
		}
		select {
		case <-ticker.C:
		case <-db.stop:
			return
		}
	}
}

// maintain writes the windows that are over to segments, and deletes segments past
// the retention.
func (db *DB) maintain() error {
	db.maintainMu.Lock()
	defer db.maintainMu.Unlock()

	err := errors.Join(db.flush(), db.retain())
	if err != nil && !errors.Is(err, ErrClosed) {
		db.mu.Lock()
		db.stats.MaintenanceErrors++
		db.mu.Unlock()
	}
	return err
}

// flush turns closed windows into segments, strictly oldest first: replay depends
// on it (see DB.replay). So one that cannot be written yet holds up the later ones.
func (db *DB) flush() error {
	for {
		b, seq, err := db.freeze()
		if b == nil || err != nil {
			return err
		}
		path, err := writeSegment(db.opts, db.segmentDir(), seq, b)
		if err != nil {
			return fmt.Errorf("write segment: %w", err)
		}
		if err := db.publish(b, path); err != nil {
			return err
		}
	}
}

// freeze returns the oldest head block if its window is closed, or nil.
func (db *DB) freeze() (*headBlock, uint64, error) {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.closed {
		return nil, 0, ErrClosed
	}
	if len(db.blocks) == 0 {
		return nil, 0, nil
	}
	b := db.blocks[0]
	if !b.frozen {
		if !db.closable(b) {
			return nil, 0, nil
		}
		db.mu.Lock()
		b.frozen = true
		db.mu.Unlock()
		// Later samples go to another log file, which this block does not hold up.
		if db.wal.f != nil {
			db.wal.cut()
		}
	}
	db.nextSeg++
	return b, db.nextSeg - 1, nil
}

func (db *DB) closable(b *headBlock) bool {
	now := db.opts.Now()
	end := (b.window + 1) * db.opts.BlockDuration.Milliseconds()
	if now.Add(-db.opts.CloseDelay).UnixMilli() < end {
		return false
	}
	// A trickle of late samples must not keep the log from being cut for ever.
	return now.Sub(b.written) >= db.opts.CloseDelay || now.Sub(b.opened) >= 2*db.opts.BlockDuration
}

// publish replaces a block by the segment written from it, and deletes the log files
// that only that block still needed. A crash before this leaves samples both in the
// segment and in the log, and replay skips them.
func (db *DB) publish(b *headBlock, path string) error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	// Reading it back checks it before the log is deleted.
	seg, err := db.loadSegment(path)
	if err != nil {
		_ = os.Remove(path) // the block is still here and will be written again
		return fmt.Errorf("read back segment: %w", err)
	}

	db.mu.Lock()
	db.blocks = slices.DeleteFunc(db.blocks, func(other *headBlock) bool { return other == b })
	db.segments = append(db.segments, seg)
	db.mu.Unlock()

	err = db.wal.release(b)
	db.mu.Lock()
	db.updateSizes()
	db.mu.Unlock()
	db.opts.Logger.Info("wrote segment", "file", path, "bytes", seg.size, "series", len(seg.entries), "samples", b.samples)
	if err != nil {
		return fmt.Errorf("delete log files: %w", err)
	}
	return nil
}

// retain deletes the segments whose newest sample is past the retention, and forgets
// the series that are left without samples. Their lastTs goes with them, which is
// safe: Append refuses anything as old as what they had.
func (db *DB) retain() error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.closed {
		return ErrClosed
	}
	errs := []error{db.wal.collect()} // what could not be deleted earlier

	oldest := db.oldest(db.opts.Now())
	var kept, expired []*segment
	for _, seg := range db.segments {
		if seg.maxT >= oldest {
			kept = append(kept, seg)
			continue
		}
		// Queries that are reading it have it open and are not disturbed.
		if err := os.Remove(seg.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
			kept = append(kept, seg)
			continue
		}
		expired = append(expired, seg)
	}
	if len(expired) > 0 {
		db.mu.Lock()
		db.segments = kept
		var gone []*memSeries
		for _, seg := range expired {
			for _, e := range seg.entries {
				s := db.series.byID[e.id]
				if s.blocks--; s.blocks == 0 {
					gone = append(gone, s)
				}
			}
			seg.release()
			db.opts.Logger.Info("deleted a segment past the retention", "file", seg.path)
		}
		for _, s := range gone {
			db.series.remove(s)
		}
		db.index.remove(gone)
		db.mu.Unlock()
	}
	db.mu.Lock()
	db.updateSizes()
	db.mu.Unlock()
	return errors.Join(errs...)
}
