// Package server implements the Ingest gRPC service.
package server

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"watchtower/internal/ingest/sink"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// Service is the Ingest gRPC service.
type Service struct {
	telemetryv1.UnimplementedIngestServer
	sink sink.Sink
}

func NewService(s sink.Sink) *Service { return &Service{sink: s} }

// Write hands the batch to the sink and acknowledges it only after the sink
// confirms.
func (s *Service) Write(ctx context.Context, req *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
	tenant := req.GetTenantId()
	if tenant == "" {
		tenant = "anonymous"
	}
	if err := s.sink.Produce(ctx, tenant, req); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, status.Error(codes.DeadlineExceeded, "sink timed out")
		}
		return nil, status.Error(codes.Unavailable, "sink unavailable")
	}

	resp := &telemetryv1.WriteResponse{AcceptedLogs: int64(len(req.GetLogs()))}
	for _, series := range req.GetSeries() {
		resp.AcceptedSamples += int64(len(series.GetSamples()))
	}
	return resp, nil
}
