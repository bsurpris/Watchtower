package tsdb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// Errors of the DB methods, besides ErrFailed and ErrCorrupt.
var (
	ErrClosed   = errors.New("the database is closed")
	ErrNoTenant = errors.New("a tenant is required")
)

// noTime stands for "no sample yet". No sample can have it as its timestamp.
const noTime = math.MinInt64

const (
	maxGroupBytes = 8 << 20 // a group commit takes no more writes past this size
	maxWaiting    = 64      // Append calls at once; more wait outside the queue
)

// Options configures a DB. The zero value of each field means its default.
type Options struct {
	// BlockDuration is the length of a window, and so of a segment. Default 2h.
	BlockDuration time.Duration
	// CloseDelay is how long after its end, and after its last write, a window is
	// kept open for late samples. Default 5m.
	CloseDelay time.Duration
	// Retention is how long samples are kept. 0 keeps them for ever.
	Retention time.Duration
	// MaxFuture is how far ahead of the clock a sample may be. Default 24h.
	MaxFuture time.Duration
	// WALFileSize is the size at which a new log file is started. Default 64 MiB.
	WALFileSize int64
	// MaintainEvery is how often windows are closed and old segments deleted.
	// Default 30s.
	MaintainEvery time.Duration

	Logger *slog.Logger     // default: none
	Now    func() time.Time // default: time.Now

	// For the tests of this package.
	manual bool // no background maintenance
	hash   func(tenant string, labels []Label) uint64
	write  func(*os.File, []byte) (int, error)
	sync   func(*os.File) error
	// syncDir makes the creation, renaming and deletion of files in dir durable.
	syncDir func(dir string) error
	hook    func(point string) // called at the points where a crash is interesting
}

func (o Options) withDefaults() (*Options, error) {
	o.BlockDuration = cmp.Or(o.BlockDuration, 2*time.Hour)
	o.CloseDelay = cmp.Or(o.CloseDelay, 5*time.Minute)
	o.MaxFuture = cmp.Or(o.MaxFuture, 24*time.Hour)
	o.WALFileSize = cmp.Or(o.WALFileSize, 64<<20)
	o.MaintainEvery = cmp.Or(o.MaintainEvery, 30*time.Second)
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.hash == nil {
		o.hash = seriesHash
	}
	if o.write == nil {
		o.write = (*os.File).Write
	}
	if o.sync == nil {
		o.sync = (*os.File).Sync
	}
	if o.syncDir == nil {
		o.syncDir = syncDir
	}
	if o.hook == nil {
		o.hook = func(string) {}
	}
	if o.BlockDuration < time.Millisecond || o.CloseDelay < 0 || o.Retention < 0 || o.MaxFuture < 0 || o.WALFileSize < 0 || o.MaintainEvery < 0 {
		return nil, errors.New("tsdb: negative option, or a block shorter than a millisecond")
	}
	return &o, nil
}

// DB is an open database. Its methods can be called from any goroutine.
type DB struct {
	opts *Options
	dir  string
	lock *os.File

	slots   chan struct{} // one per Append in progress
	queueMu sync.Mutex
	queue   []*appendReq

	maintainMu sync.Mutex // one maintenance run at a time; taken before writeMu
	stop       chan struct{}
	stopped    sync.WaitGroup

	// writeMu is held by whoever changes the state: through the sync of a commit,
	// but not while a segment is written. It is taken before mu.
	writeMu sync.Mutex
	closed  bool // changed with mu held too
	wal     *wal
	nextSeg uint64

	// mu guards what queries read. It is never held during a sync. Except for stats,
	// everything under it changes only with writeMu held as well, so holding either
	// is enough to read.
	mu       sync.RWMutex
	series   *seriesTable
	index    indexes
	blocks   []*headBlock // by window, then by age
	segments []*segment
	stats    Stats
}

// Stats are counters since Open and the current sizes.
type Stats struct {
	Appended // totals

	Series       int
	HeadBlocks   int
	HeadSamples  int
	Segments     int
	SegmentBytes int64
	WALFiles     int
	WALBytes     int64

	CorruptWALRecords int64 // damaged stretches of log skipped at startup
	CorruptSegments   int64 // segments set aside at startup
	CorruptChunks     int64 // chunks that failed their check in a query
	MaintenanceErrors int64 // failed attempts to write a segment or delete a file
}

// Open opens the database in dir, creating it if needed. It reads the indexes of the
// segments and replays the log, so what an earlier process acknowledged is there
// however that process ended.
//
// It may also find what that process wrote but never synced. Before Open relies on such
// data, to refuse a repeat of it or to delete the log for it, it makes it durable. If
// it cannot, it fails.
func Open(dir string, options Options) (_ *DB, err error) {
	opts, err := options.withDefaults()
	if err != nil {
		return nil, err
	}
	db := &DB{
		opts: opts, dir: dir,
		slots:  make(chan struct{}, maxWaiting),
		stop:   make(chan struct{}),
		series: newSeriesTable(opts.hash),
		index:  indexes{},
	}
	defer func() {
		if err != nil {
			db.closeFiles()
			err = fmt.Errorf("open tsdb: %w", err)
		}
	}()

	if err := mkdirAll(dir, opts.syncDir); err != nil {
		return nil, err
	}
	for _, d := range []string{db.walDir(), db.segmentDir()} {
		if err := os.Mkdir(d, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
	}
	if err := opts.syncDir(dir); err != nil {
		return nil, err
	}
	if db.lock, err = lockDir(filepath.Join(dir, "LOCK")); err != nil {
		return nil, err
	}

	start := time.Now()
	if err := db.loadSegments(); err != nil {
		return nil, err
	}
	if err := db.replay(); err != nil {
		return nil, err
	}
	all := make([]*memSeries, 0, len(db.series.byID))
	for _, s := range db.series.byID {
		all = append(all, s)
	}
	db.index.add(all)
	db.updateSizes()
	opts.Logger.Info("tsdb open", "dir", dir, "took", time.Since(start).String(), "series", db.stats.Series,
		"segments", db.stats.Segments, "replayed_samples", db.stats.HeadSamples)

	if !opts.manual {
		db.stopped.Add(1)
		go db.maintainLoop()
	}
	return db, nil
}

func (db *DB) walDir() string     { return filepath.Join(db.dir, "wal") }
func (db *DB) segmentDir() string { return filepath.Join(db.dir, "segments") }

func (db *DB) loadSegments() error {
	dir := db.segmentDir()
	unfinished, _, err := listNumbered(dir, segmentExt+tmpExt)
	if err != nil {
		return err
	}
	for _, f := range unfinished { // the log still has what was being written
		if err := os.Remove(f.path); err != nil {
			return err
		}
	}
	files, highest, err := listNumbered(dir, segmentExt)
	if err != nil {
		return err
	}
	db.nextSeg = highest + 1
	for _, f := range files {
		seg, err := db.loadSegment(f.path)
		if errors.Is(err, ErrCorrupt) {
			db.opts.Logger.Error("segment is corrupt, setting it aside", "err", err)
			db.stats.CorruptSegments++
			if err := os.Rename(f.path, f.path+corruptExt); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		for _, e := range seg.entries {
			s := db.series.byID[e.id]
			s.blocks++
			s.lastTs = max(s.lastTs, e.maxT)
			s.next = s.lastTs
		}
		db.segments = append(db.segments, seg)
	}
	// The files were synced before they got their names, but the process may have been
	// killed before it synced the names. Replay deletes log files because of them.
	return db.opts.syncDir(dir)
}

// loadSegment opens a segment and gives its entries the IDs that their series have
// in this process. Those can differ from the ones in the file after a collision.
func (db *DB) loadSegment(path string) (*segment, error) {
	seg, series, err := openSegment(path)
	if err != nil {
		return nil, err
	}
	for i, sr := range series {
		s, hash := db.series.find(sr.tenant, sr.labels)
		if s == nil {
			s = db.series.add(hash, sr.tenant, sr.labels)
		}
		seg.entries[i].id = s.id
	}
	slices.SortFunc(seg.entries, func(a, b indexEntry) int { return cmp.Compare(a.id, b.id) })
	return seg, nil
}

// replay puts the samples of the log that are not in a segment back into the head.
// They are told apart by the rule every write follows, ts <= lastTs: windows are
// written to segments oldest first, so a series' samples in segments are all older
// than those only in the log.
func (db *DB) replay() error {
	type ref struct {
		segmentSeries
		s *memSeries // nil until a sample needs it
	}
	var refs map[uint64]*ref
	var current *walFile
	now := db.opts.Now()
	oldest := db.oldest(now)

	w, corrupt, err := openWAL(db.opts, db.walDir(), func(f *walFile, payload []byte) error {
		if f != current {
			current, refs = f, map[uint64]*ref{}
		}
		lost := 0
		err := decodeRecord(payload, func(n uint64, tenant string, labels []Label) {
			refs[n] = &ref{segmentSeries: segmentSeries{tenant, labels}}
		}, func(n uint64, samples []Sample) {
			r := refs[n]
			if r == nil {
				lost += len(samples)
				return
			}
			for _, smp := range samples {
				if r.s == nil {
					var hash uint64
					if r.s, hash = db.series.find(r.tenant, r.labels); r.s == nil {
						if smp.T < oldest {
							continue
						}
						r.s = db.series.add(hash, r.tenant, r.labels)
					}
				}
				if smp.T <= r.s.lastTs || smp.T < oldest {
					continue
				}
				b := db.block(smp.T, now)
				b.append(r.s, smp)
				r.s.lastTs, r.s.next = smp.T, smp.T
				f.blocks[b] = struct{}{}
			}
		})
		if err == nil && lost > 0 {
			err = corruptf("%d samples belong to series that were defined in a damaged part", lost)
		}
		return err
	})
	if err != nil {
		return err
	}
	db.wal = w
	db.stats.CorruptWALRecords += int64(corrupt)
	return w.collect()
}

// oldest is the timestamp before which samples are not kept.
func (db *DB) oldest(now time.Time) int64 {
	if db.opts.Retention == 0 {
		return noTime
	}
	return now.Add(-db.opts.Retention).UnixMilli()
}

// block returns the open head block for a timestamp, creating it if needed.
func (db *DB) block(ts int64, now time.Time) *headBlock {
	w := windowOf(ts, db.opts.BlockDuration.Milliseconds())
	at := len(db.blocks) // where a new one goes: after those of the same window
	for at > 0 && db.blocks[at-1].window >= w {
		if b := db.blocks[at-1]; b.window == w {
			if !b.frozen {
				return b
			}
			break
		}
		at--
	}
	b := newHeadBlock(w, now)
	db.blocks = slices.Insert(db.blocks, at, b)
	return b
}

// Appended says what became of the samples given to Append.
type Appended struct {
	Stored   int64
	NotNewer int64 // no newer than the series' last sample: a repeat, or out of order
	TooOld   int64 // past the retention
	TooNew   int64 // further ahead of the clock than MaxFuture
	Invalid  int64 // in series whose labels cannot identify a series
	// InvalidErr says what was wrong with the first of those series.
	InvalidErr error
}

func (a *Appended) add(b Appended) {
	a.Stored += b.Stored
	a.NotNewer += b.NotNewer
	a.TooOld += b.TooOld
	a.TooNew += b.TooNew
	a.Invalid += b.Invalid
}

type appendReq struct {
	tenant string
	series []Series
	res    Appended
	err    error
	done   bool
}

// Append stores samples of one tenant. Samples that cannot be stored are counted in
// the result and are not an error.
//
// When it returns nil, every sample counted as Stored is on disk, synced, and so is
// everything that made it count others as NotNewer. When it returns an error, any
// part of the write may have been stored, and it is safe to repeat it.
//
// Samples of a series must be in time order.
func (db *DB) Append(ctx context.Context, tenant string, series []Series) (Appended, error) {
	if tenant == "" {
		return Appended{}, ErrNoTenant
	}
	select {
	case db.slots <- struct{}{}:
		defer func() { <-db.slots }()
	case <-ctx.Done():
		return Appended{}, ctx.Err()
	}

	// Writes that arrive during a sync queue up here. The first of them to get
	// writeMu commits them all with one sync, and the others find theirs done.
	req := &appendReq{tenant: tenant, series: series}
	db.queueMu.Lock()
	db.queue = append(db.queue, req)
	db.queueMu.Unlock()

	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	for !req.done {
		db.commit()
	}
	return req.res, req.err
}

func (db *DB) dequeue() *appendReq {
	db.queueMu.Lock()
	defer db.queueMu.Unlock()
	if len(db.queue) == 0 {
		return nil
	}
	req := db.queue[0]
	db.queue[0] = nil
	db.queue = db.queue[1:]
	return req
}

// seriesWrite is the part of a group commit that belongs to one series.
type seriesWrite struct {
	s       *memSeries
	samples []Sample
}

// group is a group commit in the making.
type group struct {
	rec    *record
	reqs   []*appendReq
	writes []seriesWrite
	fresh  []*memSeries // created for it
}

// commit takes writes from the queue and commits them together. The head changes
// only once the log is synced, so a sample is only ever refused as a repeat of one
// that is safely stored, or that is about to be by the same commit.
func (db *DB) commit() {
	now := db.opts.Now()
	g := &group{rec: newRecord(now.UnixMilli())}
	for len(g.rec.b) < maxGroupBytes {
		req := db.dequeue()
		if req == nil {
			break
		}
		g.reqs = append(g.reqs, req)
		if !db.closed {
			db.prepare(g, req, now)
		}
	}

	var file *walFile
	var err error
	switch {
	case db.closed:
		err = ErrClosed
	case db.wal.failed != nil:
		err = db.wal.failed
	case len(g.writes) > 0:
		file, err = db.wal.append(g.rec.b)
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	if err == nil {
		for _, w := range g.writes {
			for _, smp := range w.samples {
				b := db.block(smp.T, now)
				b.append(w.s, smp)
				b.written = now
				file.blocks[b] = struct{}{}
			}
			w.s.lastTs = w.s.next
		}
		db.index.add(g.fresh)
	} else {
		for _, w := range g.writes {
			w.s.next = w.s.lastTs
		}
		for _, s := range g.fresh {
			db.series.remove(s)
		}
	}
	for _, req := range g.reqs {
		req.done, req.err = true, err
		if err != nil {
			req.res = Appended{}
		}
		db.stats.add(req.res)
	}
	db.updateSizes()
}

// prepare decides which samples of a write to store and adds them to the record.
func (db *DB) prepare(g *group, req *appendReq, now time.Time) {
	oldest, newest := db.oldest(now), now.Add(db.opts.MaxFuture).UnixMilli()
	for _, in := range req.series {
		labels, err := normalize(in.Labels)
		if err != nil {
			req.res.Invalid += int64(len(in.Samples))
			req.res.InvalidErr = cmp.Or(req.res.InvalidErr, err)
			continue
		}
		s, hash := db.series.find(req.tenant, labels)
		last := int64(noTime)
		if s != nil {
			last = s.next
		}

		samples := in.Samples // copied only if something has to be left out
		for i, smp := range in.Samples {
			store := false
			switch {
			case smp.T <= last:
				req.res.NotNewer++
			case smp.T < oldest:
				req.res.TooOld++
			case smp.T > newest:
				req.res.TooNew++
			default:
				req.res.Stored++
				store, last = true, smp.T
			}
			copied := len(samples) < len(in.Samples)
			switch {
			case store && copied:
				samples = append(samples, smp)
			case !store && !copied:
				samples = append(make([]Sample, 0, len(in.Samples)-1), in.Samples[:i]...)
			}
		}
		if len(samples) == 0 {
			continue
		}

		if s == nil {
			db.mu.Lock()
			s = db.series.add(hash, req.tenant, labels)
			db.mu.Unlock()
			g.fresh = append(g.fresh, s)
		}
		s.next = last
		if s.walSeq != db.wal.seq {
			s.walSeq, s.walRef = db.wal.seq, db.wal.refs
			db.wal.refs++
			g.rec.series(s.walRef, s.tenant, s.labels)
		}
		g.rec.samples(s.walRef, samples)
		g.writes = append(g.writes, seriesWrite{s, samples})
	}
}

// updateSizes refreshes the gauges in stats. mu and writeMu are held.
func (db *DB) updateSizes() {
	st := &db.stats
	st.Series, st.HeadBlocks, st.Segments = len(db.series.byID), len(db.blocks), len(db.segments)
	st.HeadSamples, st.SegmentBytes = 0, 0
	for _, b := range db.blocks {
		st.HeadSamples += b.samples
	}
	for _, s := range db.segments {
		st.SegmentBytes += s.size
	}
	if db.wal != nil {
		st.WALFiles, st.WALBytes = len(db.wal.files), db.wal.bytes()
	}
}

// Stats returns the counters and sizes. It does not wait for a write in progress.
func (db *DB) Stats() Stats {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.stats
}

// Close stops the background work and closes the files. It writes no segment: the
// next Open replays the log, as it does after a crash.
func (db *DB) Close() error {
	db.writeMu.Lock()
	if db.closed {
		db.writeMu.Unlock()
		return nil
	}
	db.mu.Lock()
	db.closed = true
	db.mu.Unlock()
	db.writeMu.Unlock()

	close(db.stop)
	db.stopped.Wait()

	db.maintainMu.Lock() // a run started by hand
	defer db.maintainMu.Unlock()
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	db.closeFiles()
	return nil
}

func (db *DB) closeFiles() {
	for _, s := range db.segments {
		s.release() // queries still running keep theirs open
	}
	db.segments = nil
	if db.wal != nil && db.wal.f != nil {
		_ = db.wal.f.Close()
	}
	if db.lock != nil {
		_ = db.lock.Close()
	}
}
