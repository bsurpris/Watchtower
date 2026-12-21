package main

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	storagev1 "watchtower/proto/storage/v1"
)

type server struct {
	storagev1.UnimplementedStorageServiceServer
	samples prometheus.Counter
}

func newServer(reg prometheus.Registerer) *server {
	s := &server{
		samples: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "storaged_samples_received_total",
			Help: "Samples received through Write.",
		}),
	}
	reg.MustRegister(s.samples)
	return s
}

// Write accepts a batch.
//
// It does not store anything yet: pkg/tsdb has no storage engine. Replace the
// counting below with a write into it.
func (s *server) Write(_ context.Context, req *storagev1.WriteRequest) (*storagev1.WriteResponse, error) {
	batch := req.GetBatch()
	if batch == nil {
		return nil, status.Error(codes.InvalidArgument, "batch is required")
	}

	var n int
	for _, series := range batch.GetSeries() {
		n += len(series.GetSamples())
	}
	s.samples.Add(float64(n))

	return &storagev1.WriteResponse{}, nil
}
