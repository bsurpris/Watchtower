package grpczstd

import (
	"bytes"
	"io"
	"math/rand/v2"
	"sync"
	"testing"

	"go.uber.org/goleak"
	"google.golang.org/grpc/encoding"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func roundTrip(t *testing.T, c encoding.Compressor, in []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := c.Compress(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(in); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := c.Decompress(&buf)
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRegisteredUnderZstd(t *testing.T) {
	if encoding.GetCompressor(Name) == nil {
		t.Fatalf("no compressor registered as %q", Name)
	}
}

func TestRoundTrip(t *testing.T) {
	c := encoding.GetCompressor(Name)
	for _, size := range []int{0, 1, 1000, 3 << 20} {
		in := bytes.Repeat([]byte("watchtower "), size/11+1)[:size]
		if got := roundTrip(t, c, in); !bytes.Equal(got, in) {
			t.Errorf("size %d: round trip changed the data", size)
		}
	}
}

func TestActuallyCompresses(t *testing.T) {
	c := encoding.GetCompressor(Name)
	in := bytes.Repeat([]byte("cpu_usage{host=\"web-1\"} 0.5\n"), 5000)
	var buf bytes.Buffer
	w, _ := c.Compress(&buf)
	_, _ = w.Write(in)
	_ = w.Close()
	if buf.Len() > len(in)/10 {
		t.Errorf("compressed %d bytes to %d, expected at least 10x", len(in), buf.Len())
	}
}

func TestConcurrentUseOfPooledCoders(t *testing.T) {
	c := encoding.GetCompressor(Name)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			rnd := rand.New(rand.NewPCG(seed, seed))
			for i := 0; i < 50; i++ {
				in := make([]byte, rnd.IntN(20000))
				for j := range in {
					in[j] = byte('a' + rnd.IntN(4))
				}
				if got := roundTrip(t, c, in); !bytes.Equal(got, in) {
					t.Error("corrupted data under concurrency")
					return
				}
			}
		}(uint64(g + 1))
	}
	wg.Wait()
}

func TestDecompressRejectsGarbage(t *testing.T) {
	c := encoding.GetCompressor(Name)
	r, err := c.Decompress(bytes.NewReader([]byte("this is not zstd data at all")))
	if err == nil {
		_, err = io.ReadAll(r)
	}
	if err == nil {
		t.Error("garbage input should fail to decompress")
	}
	// The coder must still be usable afterwards.
	in := []byte("still works")
	if got := roundTrip(t, c, in); !bytes.Equal(got, in) {
		t.Error("compressor broken after a failed decompress")
	}
}
