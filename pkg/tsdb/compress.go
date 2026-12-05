package tsdb

import "github.com/klauspost/compress/zstd"

// One encoder and decoder are shared: EncodeAll and DecodeAll are safe for
// concurrent use. Neither constructor can fail with these arguments.
var (
	encoder, _ = zstd.NewWriter(nil)
	decoder, _ = zstd.NewReader(nil)
)

// CompressBlock appends the zstd-compressed form of src to dst.
func CompressBlock(dst, src []byte) []byte {
	return encoder.EncodeAll(src, dst)
}

// DecompressBlock appends the decompressed form of src to dst.
func DecompressBlock(dst, src []byte) ([]byte, error) {
	return decoder.DecodeAll(src, dst)
}
