package tsdb

import (
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"testing"
)

func encode(samples []Sample) *chunk {
	c := &chunk{}
	for _, s := range samples {
		c.append(s)
	}
	return c
}

func decode(b []byte, count int) ([]Sample, error) {
	var out []Sample
	err := decodeChunk(b, count, func(s Sample) bool { out = append(out, s); return true })
	return out, err
}

// sameSamples compares values bit for bit, so that NaNs and -0 count.
func sameSamples(a, b []Sample) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].T != b[i].T || math.Float64bits(a[i].V) != math.Float64bits(b[i].V) {
			return false
		}
	}
	return true
}

func checkRoundTrip(t *testing.T, samples []Sample) *chunk {
	t.Helper()
	c := encode(samples)
	got, err := decode(c.w.b, c.count)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !sameSamples(got, samples) {
		t.Fatalf("round trip changed the samples\n got %v\nwant %v", got, samples)
	}
	return c
}

func TestChunkRoundTrip(t *testing.T) {
	otherNaN := math.Float64frombits(0x7ff8_0000_dead_beef)
	values := []float64{0, math.Copysign(0, -1), 1, 1, -1, math.Pi, math.NaN(), otherNaN, math.NaN(),
		math.Inf(1), math.Inf(-1), math.MaxFloat64, math.SmallestNonzeroFloat64, 15.5, 14.0625, 3.25}
	// Every bucket's edges, both sides, and arithmetic that wraps.
	deltas := []int64{0, 1, 63, 64, 65, -64, -65, 2047, 2048, -2048, -2049, 1<<19 - 1, 1 << 19, -1 << 19, -1<<19 - 1,
		10_000, 10_000, 10_003, 9_998, math.MaxInt64, math.MinInt64, 1}

	for name, samples := range map[string][]Sample{
		"none":     nil,
		"one":      {{T: 1, V: 2}},
		"extremes": {{math.MaxInt64, 1}, {math.MinInt64, 2}, {0, 3}, {math.MaxInt64, 4}},
	} {
		t.Run(name, func(t *testing.T) { checkRoundTrip(t, samples) })
	}
	t.Run("buckets and special values", func(t *testing.T) {
		var samples []Sample
		ts := int64(1_766_620_800_000)
		for i, d := range deltas {
			for j := range values {
				ts += d
				samples = append(samples, Sample{ts, values[(i+j)%len(values)]})
			}
		}
		checkRoundTrip(t, samples)
	})
}

// The point of the format: a regular series must cost far less than 16 bytes a sample.
func TestChunkSize(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	regular, jitter := make([]Sample, 720), make([]Sample, 720)
	for i := range regular {
		ts := 1_766_620_800_000 + int64(i)*10_000
		regular[i] = Sample{ts, 42}
		jitter[i] = Sample{ts + rng.Int64N(20), float64(rng.IntN(100))}
	}
	size := func(s []Sample) float64 { return float64(len(checkRoundTrip(t, s).w.b)) / float64(len(s)) }
	if got := size(regular); got > 0.3 {
		t.Errorf("a constant series takes %.2f bytes a sample", got)
	}
	if got := size(jitter); got > 4 {
		t.Errorf("a jittery series of small integers takes %.2f bytes a sample", got)
	}
	t.Logf("bytes per sample: constant %.2f, jittery integers %.2f", size(regular), size(jitter))
}

// Every shorter version of a chunk must be an error, not a panic or made-up data.
func TestChunkTruncated(t *testing.T) {
	c := encode([]Sample{{1000, 1.5}, {2003, 1.5}, {3000, math.Inf(1)}, {99_999, -7}, {100_000, 3}})
	for n := range c.w.b {
		if _, err := decode(c.w.b[:n], c.count); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%d of %d bytes: err = %v, want unexpected EOF", n, len(c.w.b), err)
		}
	}
}

func FuzzBits(f *testing.F) {
	f.Add([]byte{1, 1, 64, 255, 7, 3, 0, 9, 33, 200})
	f.Fuzz(func(t *testing.T, in []byte) {
		type field struct {
			v uint64
			n uint
		}
		var fields []field
		var w bitWriter
		for i := 0; i+1 < len(in); i += 2 {
			n := uint(in[i]) % 65
			v := uint64(in[i+1]) * 0x9e37_79b9_7f4a_7c15 // spread over all 64 bits
			w.write(v, n)                                // the bits above n must be ignored
			if n < 64 {
				v &= 1<<n - 1
			}
			fields = append(fields, field{v, n})
		}
		r := bitReader{b: w.b}
		for i, want := range fields {
			got, err := r.read(want.n)
			if err != nil || got != want.v {
				t.Fatalf("field %d (%d bits) = %x, %v, want %x", i, want.n, got, err, want.v)
			}
		}
		if rest, err := r.read(8); err == nil {
			t.Fatalf("read %x past the end", rest)
		}
	})
}

// samplesFrom turns fuzz input into a series. The first byte of each step picks
// how the timestamp and the value are made, so that the fuzzer finds regular
// series, jitter, and arbitrary bit patterns (NaNs and infinities among them).
func samplesFrom(in []byte) []Sample {
	var out []Sample
	var ts, step int64
	var v float64
	next := func(n int) uint64 {
		var b [8]byte
		k := copy(b[:n], in)
		in = in[k:]
		return binary.LittleEndian.Uint64(b[:])
	}
	for len(in) > 0 {
		op := next(1)
		switch op & 3 {
		case 0: // the same interval again
		case 1:
			step += int64(int8(next(1)))
		case 2:
			step = int64(int32(next(4)))
		case 3:
			step = int64(next(8))
		}
		ts += step
		switch op >> 2 & 7 {
		case 0: // the same value again
		case 1:
			v++
		case 2:
			v = float64(int16(next(2))) / 4
		case 3:
			v = math.NaN()
		case 4:
			v = math.Inf(int(op>>5&1)*2 - 1)
		default:
			v = math.Float64frombits(next(8))
		}
		out = append(out, Sample{ts, v})
	}
	return out
}

func FuzzChunkRoundTrip(f *testing.F) {
	f.Add([]byte{2, 0x10, 0x27, 0, 0, 4, 4, 4, 5, 3, 12, 16, 48, 0})
	f.Add([]byte("\x17\xff\xff\xff\xff\xff\xff\xff\x7f\x01\x00\x00\x00\x00\x00\xf0\x7f\x03\x00\x00\x00\x00\x00\x00\x00\x80"))
	f.Fuzz(func(t *testing.T, in []byte) { checkRoundTrip(t, samplesFrom(in)) })
}

// Whatever the bytes, decoding must end in samples or an error.
func FuzzChunkDecode(f *testing.F) {
	c := encode([]Sample{{1000, 1.5}, {2003, 1.5}, {3000, math.Inf(1)}, {99_999, -7}})
	f.Add(c.w.b, 4)
	f.Fuzz(func(t *testing.T, b []byte, count int) {
		count = min(max(count, 0), 1<<20)
		got, err := decode(b, count)
		if err == nil && len(got) != count {
			t.Fatalf("decoded %d samples of %d without an error", len(got), count)
		}
	})
}
