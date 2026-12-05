package tsdb

import (
	"bytes"
	"testing"
)

func TestBlockRoundTrip(t *testing.T) {
	want := bytes.Repeat([]byte("cpu.user host=web-1 "), 100)

	compressed := CompressBlock(nil, want)
	if len(compressed) >= len(want) {
		t.Errorf("compressed %d bytes to %d", len(want), len(compressed))
	}
	got, err := DecompressBlock(nil, compressed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Error("round trip changed the data")
	}
}
