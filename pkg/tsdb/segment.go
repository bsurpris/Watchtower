package tsdb

import (
	"bufio"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"sync/atomic"
)

// A segment file holds the samples of one closed window and never changes:
//
//	header  magic "WTSG" (4 bytes), version (4), minT (8), maxT (8)
//	chunks  per series: number of samples (4), the chunk (see chunk.go), and the
//	        CRC-32C of both (4)
//	series  zstd: the number of series, then the tenant and labels of each, in the
//	        order of the index
//	index   per series, by ascending ID: ID (8), offset (8) and length (4) of its
//	        part of the chunks, its minT (8) and maxT (8)
//	footer  offset of the series section (8), offset of the index (8), CRC-32C (4),
//	        magic (4)
//
// with all fixed-width integers little endian. The CRC in the footer covers the
// header and everything from the series section up to itself. With the CRCs of the
// chunks, which are checked whenever one is read, that is every byte of the file.
const (
	segmentMagic     = 0x47535457 // "WTSG"
	segmentVersion   = 1
	segmentHeaderLen = 24
	segmentFooterLen = 24
	indexEntryLen    = 36
	segmentExt       = ".seg"
	tmpExt           = ".tmp"
)

// segment is an open segment file.
type segment struct {
	path       string
	f          *os.File
	size       int64
	minT, maxT int64
	entries    []indexEntry // by ascending ID

	// refs counts the DB and the queries using the file, which is closed when the
	// last of them lets go. Retention can then delete a file that is being read.
	refs atomic.Int32
}

type indexEntry struct {
	id         uint64
	off        int64
	len        uint32
	minT, maxT int64
}

func (s *segment) acquire() { s.refs.Add(1) }

func (s *segment) release() {
	if s.refs.Add(-1) == 0 {
		_ = s.f.Close()
	}
}

func (s *segment) overlaps(start, end int64) bool { return s.minT <= end && s.maxT >= start }

// writeSegment writes a frozen block to the file numbered seq. When it returns nil
// the file is complete and durable. On error there is no such file.
func writeSegment(opts *Options, dir string, seq uint64, b *headBlock) (_ string, err error) {
	path := numberedPath(dir, seq, segmentExt)
	f, err := os.OpenFile(path+tmpExt, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return "", err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(path + tmpExt)
			_ = os.Remove(path)
		}
	}()

	list := make([]*memSeries, 0, len(b.chunks))
	for s := range b.chunks {
		list = append(list, s)
	}
	slices.SortFunc(list, func(a, b *memSeries) int { return cmp.Compare(a.id, b.id) })

	le := binary.LittleEndian
	out := bufio.NewWriterSize(writerFunc(func(p []byte) (int, error) { return opts.write(f, p) }), 1<<20)

	header := le.AppendUint32(nil, segmentMagic)
	header = le.AppendUint32(header, segmentVersion)
	header = le.AppendUint64(header, uint64(b.minT))
	header = le.AppendUint64(header, uint64(b.maxT))
	_, _ = out.Write(header) // bufio keeps the first error for Flush
	off := uint64(len(header))

	var index, buf []byte
	names := binary.AppendUvarint(nil, uint64(len(list)))
	for _, s := range list {
		c := b.chunks[s]
		buf = le.AppendUint32(buf[:0], uint32(c.count))
		buf = append(buf, c.w.b...)
		buf = le.AppendUint32(buf, crc32.Checksum(buf, castagnoli))
		_, _ = out.Write(buf)

		index = le.AppendUint64(index, s.id)
		index = le.AppendUint64(index, off)
		index = le.AppendUint32(index, uint32(len(buf)))
		index = le.AppendUint64(index, uint64(c.first))
		index = le.AppendUint64(index, uint64(c.t))
		off += uint64(len(buf))

		names = appendString(names, s.tenant)
		names = appendLabels(names, s.labels)
	}

	tail := CompressBlock(nil, names)
	indexOff := off + uint64(len(tail))
	tail = append(tail, index...)
	tail = le.AppendUint64(tail, off)
	tail = le.AppendUint64(tail, indexOff)
	tail = le.AppendUint32(tail, crc32.Update(crc32.Checksum(header, castagnoli), castagnoli, tail))
	tail = le.AppendUint32(tail, segmentMagic)
	_, _ = out.Write(tail)

	if err := out.Flush(); err != nil {
		return "", err
	}
	if err := opts.sync(f); err != nil {
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	opts.hook("segment written")
	if err := os.Rename(path+tmpExt, path); err != nil {
		return "", err
	}
	opts.hook("segment renamed")
	if err := opts.syncDir(dir); err != nil {
		return "", err
	}
	opts.hook("segment durable")
	return path, nil
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// segmentSeries is what a segment says about a series.
type segmentSeries struct {
	tenant string
	labels []Label
}

// openSegment opens a file and checks everything but the chunks. The entries still
// have the IDs of the file; series[i] belongs to entries[i].
func openSegment(path string) (seg *segment, series []segmentSeries, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			err = fmt.Errorf("%s: %w", path, err)
		}
	}()
	st, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	size := st.Size()
	if size < segmentHeaderLen+segmentFooterLen {
		return nil, nil, corruptf("only %d bytes long", size)
	}

	header, footer := make([]byte, segmentHeaderLen), make([]byte, segmentFooterLen)
	if err := readAt(f, header, 0); err != nil {
		return nil, nil, err
	}
	if err := readAt(f, footer, size-segmentFooterLen); err != nil {
		return nil, nil, err
	}
	le := binary.LittleEndian
	if le.Uint32(header) != segmentMagic {
		return nil, nil, corruptf("not a segment file")
	}
	if v := le.Uint32(header[4:]); v != segmentVersion {
		// Perhaps written by a newer program. Not a reason to set the file aside.
		return nil, nil, fmt.Errorf("segment has version %d, this program reads version %d", v, segmentVersion)
	}
	seriesOff, indexOff := le.Uint64(footer), le.Uint64(footer[8:])
	end := uint64(size - segmentFooterLen)
	if le.Uint32(footer[20:]) != segmentMagic || seriesOff < segmentHeaderLen || indexOff < seriesOff || indexOff > end {
		return nil, nil, corruptf("bad footer, the file may be cut short")
	}
	tail := make([]byte, uint64(size)-8-seriesOff) // up to the CRC
	if err := readAt(f, tail, int64(seriesOff)); err != nil {
		return nil, nil, err
	}
	if crc32.Update(crc32.Checksum(header, castagnoli), castagnoli, tail) != le.Uint32(footer[16:]) {
		return nil, nil, corruptf("header or index fails its check")
	}

	seg = &segment{path: path, f: f, size: size, minT: int64(le.Uint64(header[8:])), maxT: int64(le.Uint64(header[16:]))}
	names, index := tail[:indexOff-seriesOff], tail[indexOff-seriesOff:end-seriesOff]
	if seg.entries, err = parseIndex(index, seriesOff); err != nil {
		return nil, nil, err
	}
	if series, err = parseSeries(names, len(seg.entries)); err != nil {
		return nil, nil, err
	}
	seg.refs.Store(1)
	return seg, series, nil
}

// parseIndex reads the index. chunksEnd is the offset at which the chunks end.
func parseIndex(b []byte, chunksEnd uint64) ([]indexEntry, error) {
	if len(b)%indexEntryLen != 0 {
		return nil, corruptf("index of %d bytes", len(b))
	}
	le := binary.LittleEndian
	entries := make([]indexEntry, len(b)/indexEntryLen)
	for i := range entries {
		e := b[i*indexEntryLen:]
		off, n := le.Uint64(e[8:]), le.Uint32(e[16:])
		if off < segmentHeaderLen || off > chunksEnd || uint64(n) > chunksEnd-off || n < 8 {
			return nil, corruptf("index entry %d points outside the chunks", i)
		}
		entries[i] = indexEntry{id: le.Uint64(e), off: int64(off), len: n, minT: int64(le.Uint64(e[20:])), maxT: int64(le.Uint64(e[28:]))}
	}
	return entries, nil
}

func parseSeries(b []byte, want int) ([]segmentSeries, error) {
	b, err := DecompressBlock(nil, b)
	if err != nil {
		return nil, corruptf("series: %v", err)
	}
	d := &recordReader{b: b}
	series := make([]segmentSeries, d.count(2))
	for i := range series {
		series[i] = segmentSeries{tenant: d.string(), labels: d.labels()}
	}
	if d.err != nil {
		return nil, d.err
	}
	if len(series) != want || len(d.b) > 0 {
		return nil, corruptf("%d series in the index, %d with labels", want, len(series))
	}
	return series, nil
}

// readAt fills b from offset off. A file that is too short is corrupt, unlike one
// that cannot be read.
func readAt(f *os.File, b []byte, off int64) error {
	_, err := f.ReadAt(b, off)
	if errors.Is(err, io.EOF) {
		return corruptf("file ends early")
	}
	return err
}

// find returns the entry of the series with this ID.
func (s *segment) find(id uint64) (indexEntry, bool) {
	i, ok := slices.BinarySearchFunc(s.entries, id, func(e indexEntry, id uint64) int { return cmp.Compare(e.id, id) })
	if !ok {
		return indexEntry{}, false
	}
	return s.entries[i], true
}

// chunk reads and checks one chunk.
func (s *segment) chunk(e indexEntry) (data []byte, count int, err error) {
	b := make([]byte, e.len)
	if err := readAt(s.f, b, e.off); err != nil {
		return nil, 0, fmt.Errorf("%s: %w", s.path, err)
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return nil, 0, fmt.Errorf("%s: %w", s.path, corruptf("chunk at offset %d fails its check", e.off))
	}
	return body[4:], int(binary.LittleEndian.Uint32(body)), nil
}
