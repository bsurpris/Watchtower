package tsdb

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
)

// Sample is one measurement. T is in milliseconds since the Unix epoch.
type Sample struct {
	T int64
	V float64
}

// chunk holds one series' samples, compressed as in Facebook's Gorilla paper.
//
// The first sample is stored whole: 64 bits of timestamp, 64 bits of value. Every
// later one is a timestamp followed by a value.
//
// Timestamp: the change of the interval between samples (the delta of the delta;
// the interval before the first sample counts as 0), in the smallest bucket that
// holds it as a two's complement number:
//
//	0                    the interval did not change
//	10   +  7 bits       -64 ... 63 ms
//	110  + 12 bits       about ±2 s
//	1110 + 20 bits       about ±8.7 min
//	1111 + 64 bits       anything
//
// The paper's buckets are for seconds. These are for milliseconds: a regular series
// has a few milliseconds of jitter, which has to stay cheap.
//
// Value: the XOR with the previous value.
//
//	0                    the same value
//	10 + bits            the XOR has no set bits outside the window of the last
//	                     value that defined one: only the bits inside it follow
//	11 + 5 + 6 + bits    a new window: leading zeros (at most 31), length (0 means
//	                     64), and the bits
type chunk struct {
	w     bitWriter
	count int

	t     int64
	delta int64
	v     uint64

	lead, trail uint // the current window
	hasWindow   bool
}

// append adds a sample. Any timestamp is allowed: arithmetic wraps, and unwraps
// again when reading.
func (c *chunk) append(s Sample) {
	v := math.Float64bits(s.V)
	if c.count == 0 {
		c.w.write(uint64(s.T), 64)
		c.w.write(v, 64)
	} else {
		delta := s.T - c.t
		c.appendTime(delta - c.delta)
		c.appendValue(v ^ c.v)
		c.delta = delta
	}
	c.t, c.v = s.T, v
	c.count++
}

func (c *chunk) appendTime(dod int64) {
	switch {
	case dod == 0:
		c.w.write(0b0, 1)
	case fits(dod, 7):
		c.w.write(0b10, 2)
		c.w.write(uint64(dod), 7)
	case fits(dod, 12):
		c.w.write(0b110, 3)
		c.w.write(uint64(dod), 12)
	case fits(dod, 20):
		c.w.write(0b1110, 4)
		c.w.write(uint64(dod), 20)
	default:
		c.w.write(0b1111, 4)
		c.w.write(uint64(dod), 64)
	}
}

// fits reports whether v is an n-bit two's complement number.
func fits(v int64, n uint) bool { return v == signExtend(uint64(v), n) }

func signExtend(v uint64, n uint) int64 { return int64(v<<(64-n)) >> (64 - n) }

func (c *chunk) appendValue(xor uint64) {
	if xor == 0 {
		c.w.write(0b0, 1)
		return
	}
	lead := min(uint(bits.LeadingZeros64(xor)), 31) // 5 bits to store it in
	trail := uint(bits.TrailingZeros64(xor))
	if c.hasWindow && lead >= c.lead && trail >= c.trail {
		c.w.write(0b10, 2)
		c.w.write(xor>>c.trail, 64-c.lead-c.trail)
		return
	}
	c.lead, c.trail, c.hasWindow = lead, trail, true
	length := 64 - lead - trail
	c.w.write(0b11, 2)
	c.w.write(uint64(lead), 5)
	c.w.write(uint64(length), 6) // 64 is written as 0; a length of 0 cannot occur
	c.w.write(xor>>trail, length)
}

var errChunk = errors.New("malformed chunk")

// decodeChunk calls fn for each of the count samples in b, until fn returns false.
// Malformed input gives an error, never a panic, but it can also decode to wrong
// samples: callers check a CRC first.
func decodeChunk(b []byte, count int, fn func(Sample) bool) error {
	if count == 0 {
		return nil
	}
	r := bitReader{b: b}
	first, err := r.read(64)
	if err != nil {
		return err
	}
	v, err := r.read(64)
	if err != nil {
		return err
	}
	t, delta := int64(first), int64(0)
	var lead, trail uint
	hasWindow := false
	if !fn(Sample{t, math.Float64frombits(v)}) {
		return nil
	}

	for i := 1; i < count; i++ {
		dod, err := readTime(&r)
		if err != nil {
			return fmt.Errorf("sample %d: %w", i, err)
		}
		delta += dod
		t += delta

		control, err := r.read(1)
		if err != nil {
			return fmt.Errorf("sample %d: %w", i, err)
		}
		if control == 1 {
			fresh, err := r.read(1)
			if err != nil {
				return fmt.Errorf("sample %d: %w", i, err)
			}
			switch {
			case fresh == 1:
				w, err := r.read(5 + 6)
				if err != nil {
					return fmt.Errorf("sample %d: %w", i, err)
				}
				length := uint(w & 63)
				if length == 0 {
					length = 64
				}
				lead = uint(w >> 6)
				if lead+length > 64 {
					return fmt.Errorf("sample %d: %w: window of %d+%d bits", i, errChunk, lead, length)
				}
				trail, hasWindow = 64-lead-length, true
			case !hasWindow:
				return fmt.Errorf("sample %d: %w: no window to reuse", i, errChunk)
			}
			xor, err := r.read(64 - lead - trail)
			if err != nil {
				return fmt.Errorf("sample %d: %w", i, err)
			}
			v ^= xor << trail
		}
		if !fn(Sample{t, math.Float64frombits(v)}) {
			return nil
		}
	}
	return nil
}

func readTime(r *bitReader) (int64, error) {
	var width uint
	for _, width = range [...]uint{0, 7, 12, 20, 64} {
		if width == 64 {
			break // 1111: there is no fifth prefix bit
		}
		bit, err := r.read(1)
		if err != nil {
			return 0, err
		}
		if bit == 0 {
			break
		}
	}
	if width == 0 {
		return 0, nil
	}
	v, err := r.read(width)
	if err != nil {
		return 0, err
	}
	return signExtend(v, width), nil
}
