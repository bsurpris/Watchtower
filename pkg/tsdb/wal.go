package tsdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/rand/v2"
	"os"
)

// The write-ahead log is a directory of numbered files. A file is
//
//	header  magic "WTWL", version, marker, seed, CRC-32C of those (4 bytes each)
//	records marker, length of the payload, CRC-32C (4 bytes each), payload
//
// with all fixed-width integers little endian. The CRC of a record covers its
// length and payload and starts from the seed. Marker and seed are random numbers of
// the file's own, so nothing a tenant puts in a label can pass for a record when the
// log is searched for one after a damaged stretch.
//
// A payload is one group commit:
//
//	base time             varint
//	entries, each one of
//	  1  ref, tenant, labels             defines a series for the rest of the file
//	  2  ref, count, count samples       timestamp as a varint, relative to the one
//	                                     before it (the first: to the base time), and
//	                                     8 bytes of value
//
// Refs mean something only within a file. Every file defines the series it uses, so
// it can be read, and deleted, without the others.
//
// Each record is synced before the next is written, and each file before the next is
// created. After a crash only the last record of the newest file can therefore be
// incomplete, or complete but not durable.
const (
	walMagic      = 0x4c575457 // "WTWL"
	walVersion    = 1
	walHeaderLen  = 20
	walRecordHead = 12
	walExt        = ".wal"
	corruptExt    = ".corrupt"

	entrySeries  = 1
	entrySamples = 2
)

// ErrFailed is why a DB refuses writes after a sync failed: the operating system may
// have dropped the data and would report the next sync as a success.
var ErrFailed = errors.New("the write-ahead log failed and the state on disk is unknown; reopen the database")

type wal struct {
	opts *Options
	dir  string

	files []*walFile // oldest first; the last is the one being written if f is set

	// The file the next record goes to. It is created with its first record.
	seq    uint64
	f      *os.File
	marker uint32
	seed   uint32
	refs   uint64 // series defined in it so far

	failed error
}

type walFile struct {
	path    string
	size    int64
	damaged bool // some of it was unreadable at startup
	// blocks are the head blocks holding samples of this file. When they are all in
	// segments the file is no longer needed.
	blocks map[*headBlock]struct{}
}

// openWAL reads the log in dir, calling fn for the payload of every intact record in
// order. It cuts off a torn last record, and counts other damage and skips it. When it
// returns, everything it read is durable.
func openWAL(opts *Options, dir string, fn func(f *walFile, payload []byte) error) (w *wal, corrupt int, err error) {
	files, highest, err := listNumbered(dir, walExt)
	if err != nil {
		return nil, 0, err
	}
	w = &wal{opts: opts, dir: dir, seq: highest + 1}
	for i, nf := range files {
		data, err := os.ReadFile(nf.path)
		if err != nil {
			return nil, 0, err
		}
		f := &walFile{path: nf.path, size: int64(len(data)), blocks: map[*headBlock]struct{}{}}
		log := opts.Logger.With("file", nf.path)

		marker, seed, err := parseWALHeader(data)
		switch {
		case errors.Is(err, ErrCorrupt) && len(data) <= walHeaderLen:
			// The header is synced before the first record is written, so this file
			// was being created during a crash.
			log.Info("removing a log file that was never used")
			if err := os.Remove(nf.path); err != nil {
				return nil, 0, err
			}
			continue
		case errors.Is(err, ErrCorrupt):
			log.Error("log file unreadable, its samples are lost unless they are in a segment", "err", err)
			f.damaged = true
			corrupt++
			w.files = append(w.files, f)
			continue
		case err != nil:
			return nil, 0, fmt.Errorf("%s: %w", nf.path, err)
		}

		last, end := walHeaderLen, walHeaderLen // the last intact record
		for pos := end; pos < len(data); {
			payload, next := recordAt(data, pos, marker, seed)
			if next == 0 {
				intact := findRecord(data, pos+1, marker, seed)
				if intact < 0 {
					break
				}
				log.Error("log damaged, skipping to the next intact record", "offset", pos, "bytes", intact-pos)
				f.damaged = true
				corrupt++
				pos = intact
				continue
			}
			if err := fn(f, payload); err != nil {
				log.Error("log record unreadable", "offset", pos, "err", err)
				f.damaged = true
				corrupt++
			}
			last, pos, end = pos, next, next
		}

		if i == len(files)-1 {
			if end < len(data) {
				log.Warn("cutting off an incomplete write at the end of the log", "offset", end, "bytes", len(data)-end)
			}
			if err := w.settle(nf.path, data, last, end); err != nil {
				return nil, 0, fmt.Errorf("make the end of the log durable: %w", err)
			}
			f.size = int64(end)
		} else if end < len(data) {
			// A newer file exists, so everything here had been synced.
			log.Error("end of log file damaged", "offset", end, "bytes", len(data)-end)
			f.damaged = true
			corrupt++
		}
		w.files = append(w.files, f)
	}
	return w, corrupt, nil
}

func parseWALHeader(b []byte) (marker, seed uint32, err error) {
	if len(b) < walHeaderLen {
		return 0, 0, corruptf("log file header is incomplete")
	}
	u32 := func(i int) uint32 { return binary.LittleEndian.Uint32(b[4*i:]) }
	if u32(0) != walMagic || u32(4) != crc32.Checksum(b[:16], castagnoli) {
		return 0, 0, corruptf("log file header fails its check")
	}
	if u32(1) != walVersion {
		return 0, 0, fmt.Errorf("log file has version %d, this program reads version %d", u32(1), walVersion)
	}
	return u32(2), u32(3), nil
}

// recordAt returns the payload of the record at pos and the offset after it, which
// is 0 if there is no intact record there.
func recordAt(data []byte, pos int, marker, seed uint32) (payload []byte, next int) {
	b := data[pos:]
	if len(b) < walRecordHead || binary.LittleEndian.Uint32(b) != marker {
		return nil, 0
	}
	n := binary.LittleEndian.Uint32(b[4:])
	if uint64(n) > uint64(len(b)-walRecordHead) {
		return nil, 0
	}
	payload = b[walRecordHead : walRecordHead+int(n)]
	if recordCRC(seed, b[4:8], payload) != binary.LittleEndian.Uint32(b[8:]) {
		return nil, 0
	}
	return payload, pos + walRecordHead + int(n)
}

// findRecord returns the offset of the first intact record at or after pos, or -1.
func findRecord(data []byte, pos int, marker, seed uint32) int {
	m := binary.LittleEndian.AppendUint32(nil, marker)
	for pos < len(data) {
		i := bytes.Index(data[pos:], m)
		if i < 0 {
			return -1
		}
		pos += i
		if _, next := recordAt(data, pos, marker, seed); next != 0 {
			return pos
		}
		pos++
	}
	return -1
}

func recordCRC(seed uint32, length, payload []byte) uint32 {
	return crc32.Update(crc32.Update(seed, castagnoli, length), castagnoli, payload)
}

// settle makes the newest file durable up to end, which is where its last intact record
// ends, and cuts off what follows. last is where that record starts, and data is the
// file as it was read.
//
// The process that wrote the record may have been killed before it synced it, or have
// failed to sync it, so what was read may be in the page cache only. A sync alone would
// not do: after a failed one, Linux takes the pages for written, and the next sync
// succeeds without them. Writing the same bytes over themselves makes it write them
// out. Whatever interrupts that, the file still says the same.
func (w *wal) settle(path string, data []byte, last, end int) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if end < len(data) {
		if err := f.Truncate(int64(end)); err != nil {
			return err
		}
	}
	if _, err := f.Seek(int64(last), io.SeekStart); err != nil {
		return err
	}
	if _, err := w.opts.write(f, data[last:end]); err != nil {
		return err
	}
	return w.opts.sync(f)
}

// append writes one record and syncs it, and returns the file it went to. After an
// error the record is not in the log, or the log is failed for good.
func (w *wal) append(payload []byte) (*walFile, error) {
	if w.failed != nil {
		return nil, w.failed
	}
	if w.f == nil {
		if err := w.create(); err != nil {
			w.cut() // the refs handed out for this file will not be in it
			return nil, fmt.Errorf("create log file: %w", err)
		}
	}
	file := w.files[len(w.files)-1]

	rec := make([]byte, walRecordHead, walRecordHead+len(payload))
	binary.LittleEndian.PutUint32(rec, w.marker)
	binary.LittleEndian.PutUint32(rec[4:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(rec[8:], recordCRC(w.seed, rec[4:8], payload))
	rec = append(rec, payload...)

	if _, err := w.opts.write(w.f, rec); err != nil {
		// Typically a full disk. The records before this one are safe: cut off what
		// was written of it and carry on in a new file.
		if terr := errors.Join(w.f.Truncate(file.size), w.opts.sync(w.f)); terr != nil {
			w.failed = fmt.Errorf("%w: write: %w, and undoing it: %w", ErrFailed, err, terr)
			return nil, w.failed
		}
		w.cut()
		return nil, fmt.Errorf("write to the log: %w", err)
	}
	w.opts.hook("wal written")
	if err := w.opts.sync(w.f); err != nil {
		w.failed = fmt.Errorf("%w: sync: %w", ErrFailed, err)
		return nil, w.failed
	}
	w.opts.hook("wal synced")

	file.size += int64(len(rec))
	if file.size >= w.opts.WALFileSize {
		w.cut()
	}
	return file, nil
}

func (w *wal) create() (err error) {
	path := numberedPath(w.dir, w.seq, walExt)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(path)
		}
	}()
	w.marker, w.seed = rand.Uint32(), rand.Uint32()
	var hdr []byte
	for _, v := range []uint32{walMagic, walVersion, w.marker, w.seed} {
		hdr = binary.LittleEndian.AppendUint32(hdr, v)
	}
	hdr = binary.LittleEndian.AppendUint32(hdr, crc32.Checksum(hdr, castagnoli))
	if _, err := w.opts.write(f, hdr); err != nil {
		return err
	}
	if err := w.opts.sync(f); err != nil {
		return err
	}
	if err := w.opts.syncDir(w.dir); err != nil {
		return err
	}
	w.f = f
	w.files = append(w.files, &walFile{path: path, size: walHeaderLen, blocks: map[*headBlock]struct{}{}})
	return nil
}

// cut ends the current file. The next record starts a new one.
func (w *wal) cut() {
	if w.f != nil {
		_ = w.f.Close() // it is synced
		w.f = nil
	}
	w.seq++
	w.refs = 0
}

// release forgets a block that is in a segment now, and deletes the files that no
// other block needs.
func (w *wal) release(b *headBlock) error {
	for _, f := range w.files {
		delete(f.blocks, b)
	}
	return w.collect()
}

// collect deletes the files whose samples are all in segments. A damaged file is
// renamed instead, for someone to look at.
func (w *wal) collect() error {
	var errs []error
	var kept []*walFile
	for i, f := range w.files {
		if len(f.blocks) > 0 || (w.f != nil && i == len(w.files)-1) {
			kept = append(kept, f)
			continue
		}
		var err error
		if f.damaged {
			err = os.Rename(f.path, f.path+corruptExt)
		} else {
			err = os.Remove(f.path)
		}
		if err != nil {
			errs = append(errs, err)
			kept = append(kept, f)
			continue
		}
		w.opts.hook("wal file removed")
	}
	w.files = kept
	return errors.Join(errs...)
}

func (w *wal) bytes() int64 {
	var n int64
	for _, f := range w.files {
		n += f.size
	}
	return n
}

// record builds a payload.
type record struct {
	b    []byte
	base int64
}

func newRecord(base int64) *record {
	return &record{b: binary.AppendVarint(nil, base), base: base}
}

func (r *record) series(ref uint64, tenant string, labels []Label) {
	r.b = append(r.b, entrySeries)
	r.b = binary.AppendUvarint(r.b, ref)
	r.b = appendString(r.b, tenant)
	r.b = appendLabels(r.b, labels)
}

func (r *record) samples(ref uint64, samples []Sample) {
	r.b = append(r.b, entrySamples)
	r.b = binary.AppendUvarint(r.b, ref)
	r.b = binary.AppendUvarint(r.b, uint64(len(samples)))
	prev := r.base
	for _, s := range samples {
		r.b = binary.AppendVarint(r.b, s.T-prev)
		r.b = binary.LittleEndian.AppendUint64(r.b, math.Float64bits(s.V))
		prev = s.T
	}
}

// decodeRecord calls onSeries and onSamples for the entries of a payload, in order.
// The samples are valid only during the call.
func decodeRecord(payload []byte, onSeries func(ref uint64, tenant string, labels []Label), onSamples func(ref uint64, samples []Sample)) error {
	d := &recordReader{b: payload}
	base := d.varint()
	var samples []Sample
	for d.err == nil && len(d.b) > 0 {
		kind := d.b[0]
		d.b = d.b[1:]
		ref := d.uvarint()
		switch kind {
		case entrySeries:
			tenant, labels := d.string(), d.labels()
			if d.err == nil {
				onSeries(ref, tenant, labels)
			}
		case entrySamples:
			samples = samples[:0]
			prev := base
			for range d.count(9) {
				prev += d.varint()
				samples = append(samples, Sample{prev, math.Float64frombits(d.uint64())})
			}
			if d.err == nil {
				onSamples(ref, samples)
			}
		default:
			return corruptf("log entry of unknown kind %d", kind)
		}
	}
	return d.err
}
