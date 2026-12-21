// Package grpczstd registers a zstd compressor with gRPC under the name "zstd".
// Import it for its side effect in both the agent (which compresses requests)
// and ingest (which must be able to decompress them).
//
// Encoders and decoders are expensive to build and cheap to reset, so they are
// pooled. Both run single-threaded: gRPC already runs many calls in parallel, and
// a synchronous coder leaves no background goroutines behind.
package grpczstd

import (
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc/encoding"
)

// Name is the value of the grpc-encoding header and of grpc.UseCompressor.
const Name = "zstd"

func init() {
	encoding.RegisterCompressor(newCompressor())
}

type compressor struct {
	encoders sync.Pool
	decoders sync.Pool
}

func newCompressor() *compressor {
	c := &compressor{}
	c.encoders.New = func() any {
		e, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
		if err != nil {
			panic("grpczstd: " + err.Error()) // only fails on invalid options
		}
		return e
	}
	c.decoders.New = func() any {
		d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
		if err != nil {
			panic("grpczstd: " + err.Error())
		}
		return d
	}
	return c
}

func (c *compressor) Name() string { return Name }

func (c *compressor) Compress(w io.Writer) (io.WriteCloser, error) {
	e := c.encoders.Get().(*zstd.Encoder)
	e.Reset(w)
	return &pooledWriter{Encoder: e, pool: &c.encoders}, nil
}

func (c *compressor) Decompress(r io.Reader) (io.Reader, error) {
	d := c.decoders.Get().(*zstd.Decoder)
	if err := d.Reset(r); err != nil {
		c.decoders.Put(d)
		return nil, err
	}
	return &pooledReader{Decoder: d, pool: &c.decoders}, nil
}

// pooledWriter returns its encoder to the pool when closed.
type pooledWriter struct {
	*zstd.Encoder
	pool *sync.Pool
	once sync.Once
}

func (w *pooledWriter) Close() error {
	err := w.Encoder.Close()
	w.once.Do(func() { w.pool.Put(w.Encoder) })
	return err
}

// pooledReader returns its decoder to the pool once the stream is fully read or
// has failed. A reader abandoned early is simply garbage collected.
type pooledReader struct {
	*zstd.Decoder
	pool *sync.Pool
	once sync.Once
}

func (r *pooledReader) Read(p []byte) (int, error) {
	n, err := r.Decoder.Read(p)
	if err != nil {
		r.once.Do(func() {
			_ = r.Decoder.Reset(nil) // drop the reference to the finished stream
			r.pool.Put(r.Decoder)
		})
	}
	return n, err
}
