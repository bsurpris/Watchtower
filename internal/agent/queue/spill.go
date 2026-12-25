package queue

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"watchtower/internal/agent/metrics"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// Spill file format. One file holds one batch:
//
//	magic       4 bytes  "WTB1"
//	samples     4 bytes  big endian: samples in the batch
//	logs        4 bytes  big endian: log lines in the batch
//	length      4 bytes  big endian: length of the payload
//	payload crc 4 bytes  CRC-32C of the payload
//	header crc  4 bytes  CRC-32C of the 20 bytes above
//	payload     length bytes: the WriteRequest, as protobuf
//
// The counts are in the header so that a batch whose payload has rotted can
// still be counted as dropped, item for item.
const (
	spillMagic     = "WTB1"
	spillHeaderLen = 24
	spillExt       = ".batch"
	spillTmpExt    = ".tmp"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrSpillTooBig is returned by Store for a batch that could not fit even in an
// empty spill directory.
var ErrSpillTooBig = errors.New("batch is larger than the spill size cap")

// ErrSpillFull is returned by Store when there is no room and the batch is older
// than everything on disk, which makes it the one to drop.
var ErrSpillFull = errors.New("spill directory is full of newer batches")

// Reasons given to Store, as the label of agent_spilled_batches_total.
const (
	SpillOverflow = "overflow" // the memory queue was full
	SpillShutdown = "shutdown" // unsent when the shutdown deadline arrived
)

type spillFile struct {
	name    string
	order   uint64 // the batch's age, from the name: lower is older
	size    int64
	samples int
	logs    int
}

// Spill is a directory of batches on disk, oldest first. It is the second tier
// behind the in-memory queue: batches the queue would drop, and batches still
// unsent at shutdown, are written here instead, and are read back ahead of
// everything newer.
//
// The directory is bounded by maxBytes. To make room the oldest files are
// deleted and counted as dropped (reason "spill_full"), the same policy as the
// memory queue.
//
// A batch is deleted from disk when Take hands it over, not when it is
// delivered, so a crash while it is being sent loses it, exactly as a crash
// would lose it from memory.
type Spill struct {
	dir      string
	maxBytes int64
	m        *metrics.Metrics
	log      *slog.Logger
	now      func() time.Time

	mu    sync.Mutex
	files []spillFile // oldest first
	bytes int64
	last  uint64 // the highest order handed out or found on disk
}

// SpillOption adjusts a Spill.
type SpillOption func(*Spill)

// WithSpillClock sets the clock used to name files (for tests).
func WithSpillClock(now func() time.Time) SpillOption { return func(s *Spill) { s.now = now } }

// OpenSpill opens dir, creating it if needed, and indexes the batches already
// there from an earlier run. Half-written files from a crash are removed, and a
// file whose header is unreadable is removed and counted as dropped.
func OpenSpill(dir string, maxBytes int64, m *metrics.Metrics, log *slog.Logger, opts ...SpillOption) (*Spill, error) {
	if maxBytes <= 0 {
		return nil, errors.New("spill size cap must be positive")
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("spill dir: %w", err)
	}
	s := &Spill{dir: dir, maxBytes: maxBytes, m: m, log: log, now: time.Now}
	for _, o := range opts {
		o(s)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("spill dir: %w", err)
	}
	var names []string
	for _, e := range entries {
		switch {
		case e.IsDir():
		case strings.HasSuffix(e.Name(), spillTmpExt):
			_ = os.Remove(filepath.Join(dir, e.Name())) // an interrupted write
		case strings.HasSuffix(e.Name(), spillExt):
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	for _, name := range names {
		f, err := readHeader(filepath.Join(dir, name))
		if err != nil {
			// Not even the counts can be trusted, so only the batch can be counted.
			log.Error("spill file unreadable, removing it", "file", name, "error", err)
			m.DroppedBatches.WithLabelValues("spill_corrupt").Inc()
			_ = os.Remove(filepath.Join(dir, name))
			continue
		}
		f.name, f.order = name, orderOf(name)
		s.last = max(s.last, f.order)
		s.files = append(s.files, f)
		s.bytes += f.size
	}
	s.updateGauges()
	if len(s.files) > 0 {
		log.Info("spill directory has batches from an earlier run", "batches", len(s.files), "bytes", s.bytes)
	}
	return s, nil
}

// Len is the number of batches on disk.
func (s *Spill) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.files)
}

// Bytes is the size of the batches on disk.
func (s *Spill) Bytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bytes
}

// nextOrder returns the age of a batch that is new now: the time in
// nanoseconds, pushed forward if needed so that it is higher than any before it,
// including those left on disk by an earlier run whose clock was ahead.
func (s *Spill) nextOrder() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nextOrderLocked()
}

func (s *Spill) nextOrderLocked() uint64 {
	s.last = max(uint64(s.now().UnixNano()), s.last+1)
	return s.last
}

// orderOf reads the age back from a file name, which starts with it.
func orderOf(name string) uint64 {
	n, _, _ := strings.Cut(strings.TrimSuffix(name, spillExt), "-")
	order, _ := strconv.ParseUint(n, 10, 64) // an unexpected name sorts as oldest
	return order
}

// Store writes b to disk and counts it as spilled. On error nothing was written,
// and the caller must account for b itself.
func (s *Spill) Store(b *Batch, reason string) error {
	payload, err := proto.Marshal(b.Req)
	if err != nil {
		return fmt.Errorf("encode batch: %w", err)
	}
	size := int64(spillHeaderLen + len(payload))
	if size > s.maxBytes {
		return ErrSpillTooBig
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if b.order == 0 {
		b.order = s.nextOrderLocked()
	}

	// Make room by dropping the oldest, which may be b itself: a batch that was
	// being sent at shutdown can be older than all that is on disk.
	for s.bytes+size > s.maxBytes && len(s.files) > 0 {
		old := s.files[0]
		if b.order < old.order {
			return ErrSpillFull
		}
		if err := os.Remove(filepath.Join(s.dir, old.name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("make room in the spill directory: %w", err)
		}
		s.files = s.files[1:]
		s.bytes -= old.size
		s.m.DropBatch("spill_full", old.samples, old.logs)
		s.log.Warn("spill directory full, dropped the oldest batch", "file", old.name, "samples", old.samples, "logs", old.logs)
	}

	name := fmt.Sprintf("%020d%s", b.order, spillExt)
	if err := s.write(name, b, payload); err != nil {
		return err
	}
	// Usually the newest, so this appends.
	i := sort.Search(len(s.files), func(i int) bool { return s.files[i].order > b.order })
	s.files = slices.Insert(s.files, i, spillFile{name: name, order: b.order, size: size, samples: b.Samples, logs: b.Logs})
	s.bytes += size
	s.updateGauges()
	s.m.SpilledBatches.WithLabelValues(reason).Inc()
	return nil
}

// write creates the file atomically: it is written and synced under a temporary
// name, then renamed, so a crash leaves either the whole file or none of it.
func (s *Spill) write(name string, b *Batch, payload []byte) (err error) {
	final := filepath.Join(s.dir, name)
	tmp := final + spillTmpExt
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create spill file: %w", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
		}
	}()

	hdr := make([]byte, spillHeaderLen)
	copy(hdr, spillMagic)
	binary.BigEndian.PutUint32(hdr[4:], uint32(b.Samples))
	binary.BigEndian.PutUint32(hdr[8:], uint32(b.Logs))
	binary.BigEndian.PutUint32(hdr[12:], uint32(len(payload)))
	binary.BigEndian.PutUint32(hdr[16:], crc32.Checksum(payload, crcTable))
	binary.BigEndian.PutUint32(hdr[20:], crc32.Checksum(hdr[:20], crcTable))

	if _, err = f.Write(hdr); err != nil {
		return fmt.Errorf("write spill file: %w", err)
	}
	if _, err = f.Write(payload); err != nil {
		return fmt.Errorf("write spill file: %w", err)
	}
	if err = f.Sync(); err != nil {
		return fmt.Errorf("sync spill file: %w", err)
	}
	if err = f.Close(); err != nil {
		return fmt.Errorf("close spill file: %w", err)
	}
	if err = os.Rename(tmp, final); err != nil {
		return fmt.Errorf("publish spill file: %w", err)
	}
	if d, derr := os.Open(s.dir); derr == nil { // make the rename itself durable; best effort
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// Take removes and returns the oldest batch, or nil if there is none. A file
// that fails its checks is counted as dropped ("spill_corrupt") and skipped.
func (s *Spill) Take() *Batch {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.files) > 0 {
		f := s.files[0]
		s.files = s.files[1:]
		s.bytes -= f.size
		s.updateGauges()

		path := filepath.Join(s.dir, f.name)
		req, err := readBatch(path)
		_ = os.Remove(path)
		if err != nil {
			s.m.DropBatch("spill_corrupt", f.samples, f.logs)
			s.log.Error("spill file corrupt, dropped it", "file", f.name, "samples", f.samples, "logs", f.logs, "error", err)
			continue
		}
		b := NewBatch(req)
		b.order = f.order
		s.m.ReplayedBatches.Inc()
		return b
	}
	return nil
}

func (s *Spill) updateGauges() {
	s.m.SpillBatches.Set(float64(len(s.files)))
	s.m.SpillBytes.Set(float64(s.bytes))
}

func parseHeader(hdr []byte) (samples, logs, length int, payloadCRC uint32, err error) {
	if string(hdr[:4]) != spillMagic {
		return 0, 0, 0, 0, errors.New("not a spill file (bad magic)")
	}
	if crc32.Checksum(hdr[:20], crcTable) != binary.BigEndian.Uint32(hdr[20:]) {
		return 0, 0, 0, 0, errors.New("header checksum mismatch")
	}
	return int(binary.BigEndian.Uint32(hdr[4:])), int(binary.BigEndian.Uint32(hdr[8:])),
		int(binary.BigEndian.Uint32(hdr[12:])), binary.BigEndian.Uint32(hdr[16:]), nil
}

// readHeader indexes a file without reading its payload.
func readHeader(path string) (spillFile, error) {
	f, err := os.Open(path)
	if err != nil {
		return spillFile{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return spillFile{}, err
	}
	hdr := make([]byte, spillHeaderLen)
	if _, err := io.ReadFull(f, hdr); err != nil {
		return spillFile{}, fmt.Errorf("short header: %w", err)
	}
	samples, logs, length, _, err := parseHeader(hdr)
	if err != nil {
		return spillFile{}, err
	}
	if st.Size() != int64(spillHeaderLen+length) {
		return spillFile{}, fmt.Errorf("file is %d bytes, header says %d", st.Size(), spillHeaderLen+length)
	}
	return spillFile{size: st.Size(), samples: samples, logs: logs}, nil
}

func readBatch(path string) (*telemetryv1.WriteRequest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(data) < spillHeaderLen {
		return nil, errors.New("short file")
	}
	_, _, length, crc, err := parseHeader(data[:spillHeaderLen])
	if err != nil {
		return nil, err
	}
	if len(data) != spillHeaderLen+length {
		return nil, fmt.Errorf("file is %d bytes, header says %d", len(data), spillHeaderLen+length)
	}
	payload := data[spillHeaderLen:]
	if crc32.Checksum(payload, crcTable) != crc {
		return nil, errors.New("payload checksum mismatch")
	}
	req := &telemetryv1.WriteRequest{}
	if err := proto.Unmarshal(payload, req); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return req, nil
}

// Spilled is the memory queue with a disk behind it. It satisfies Queue, so
// nothing else in the agent changes. Batches leave it oldest first, wherever they
// are, because storage that keeps each series in time order discards whatever
// arrives after something newer.
//
//   - Push goes to memory. When that makes the memory queue evict its oldest
//     batch, the batch is written to disk instead of being dropped (unless the
//     disk cannot take it, and then it is dropped and counted as before).
//   - Pop returns the oldest batch on disk, and from memory only once the disk
//     is empty: everything on disk is older than everything in memory. After an
//     outage new data therefore waits behind the backlog. The same holds after
//     Close, so a shutdown sends what it can of the oldest until its deadline.
//   - Drain returns what is in memory. Batches on disk stay there.
type Spilled struct {
	mem   *Memory
	spill *Spill

	// mu keeps an eviction and a Pop apart. An evicted batch is briefly in
	// neither tier; without mu, Pop could find the disk empty just then and send
	// a newer batch ahead of it.
	mu sync.Mutex
}

// NewSpilled puts spill behind mem.
func NewSpilled(mem *Memory, spill *Spill) *Spilled {
	mem.OnEvict(func(b *Batch) bool {
		err := spill.Store(b, SpillOverflow)
		if err != nil {
			spill.log.Error("could not spill an evicted batch, dropping it", "error", err, "samples", b.Samples, "logs", b.Logs)
		}
		return err == nil
	})
	return &Spilled{mem: mem, spill: spill}
}

func (q *Spilled) Push(b *Batch) {
	q.mu.Lock()
	defer q.mu.Unlock()
	b.order = q.spill.nextOrder()
	q.mem.Push(b)
}

func (q *Spilled) Pop(ctx context.Context) (*Batch, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if b := q.takeOldest(); b != nil {
			return b, nil
		}
		// Both are empty. Memory is the only way new work arrives (an eviction
		// needs a non-empty memory queue), so waiting on it cannot miss anything.
		if err := q.mem.Wait(ctx); err != nil {
			return nil, err
		}
	}
}

func (q *Spilled) takeOldest() *Batch {
	q.mu.Lock()
	defer q.mu.Unlock()
	if b := q.spill.Take(); b != nil {
		return b
	}
	b, _ := q.mem.TryPop()
	return b
}

func (q *Spilled) Close()          { q.mem.Close() }
func (q *Spilled) Drain() []*Batch { return q.mem.Drain() }

// Len is the number of batches in memory.
func (q *Spilled) Len() int { return q.mem.Len() }

// SpillLen is the number of batches on disk.
func (q *Spilled) SpillLen() int { return q.spill.Len() }

// Spill is the disk tier, for storing batches that are unsent at shutdown.
func (q *Spilled) Spill() *Spill { return q.spill }

var _ Queue = (*Spilled)(nil)
var _ Queue = (*Memory)(nil)
