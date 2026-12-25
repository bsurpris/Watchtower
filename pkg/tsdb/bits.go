package tsdb

import "io"

// bitWriter appends bits to a byte slice, most significant bit first.
type bitWriter struct {
	b    []byte
	free uint // unused low bits in the last byte
}

// write appends the low n bits of v. n is at most 64.
func (w *bitWriter) write(v uint64, n uint) {
	if n < 64 {
		v &= 1<<n - 1
	}
	for n > 0 {
		if w.free == 0 {
			w.b = append(w.b, 0)
			w.free = 8
		}
		take := min(n, w.free)
		n -= take
		w.free -= take
		w.b[len(w.b)-1] |= byte(v>>n) << w.free // the byte conversion drops bits already written
	}
}

// bitReader reads what a bitWriter wrote.
type bitReader struct {
	b    []byte
	left uint // unread low bits in b[0]; 0 means b[0] is untouched
}

// read returns the next n bits, or io.ErrUnexpectedEOF if there are fewer.
func (r *bitReader) read(n uint) (uint64, error) {
	var v uint64
	for n > 0 {
		if len(r.b) == 0 {
			return 0, io.ErrUnexpectedEOF
		}
		if r.left == 0 {
			r.left = 8
		}
		take := min(n, r.left)
		n -= take
		r.left -= take
		v = v<<take | uint64(r.b[0]>>r.left)&(1<<take-1)
		if r.left == 0 {
			r.b = r.b[1:]
		}
	}
	return v, nil
}
