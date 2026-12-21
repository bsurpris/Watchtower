package sender

import (
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding/gzip"

	"watchtower/internal/grpczstd"
)

// Compression names accepted by --compression.
const (
	CompressionGzip = "gzip"
	CompressionZstd = "zstd"
	CompressionNone = "none"
)

// CallOptions returns the gRPC call options that select a compression. The
// gzip import registers the gzip compressor and grpczstd registers zstd, which
// ingest needs registered too to decode what the agent sends.
func CallOptions(compression string) ([]grpc.CallOption, error) {
	switch compression {
	case CompressionGzip:
		return []grpc.CallOption{grpc.UseCompressor(gzip.Name)}, nil
	case CompressionZstd:
		return []grpc.CallOption{grpc.UseCompressor(grpczstd.Name)}, nil
	case CompressionNone, "":
		return nil, nil
	default:
		return nil, fmt.Errorf("unknown compression %q (want gzip, zstd or none)", compression)
	}
}
