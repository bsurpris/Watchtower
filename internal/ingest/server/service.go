package server

import (
	"context"
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"watchtower/internal/clock"
	"watchtower/internal/ingest/auth"
	"watchtower/internal/ingest/dedup"
	"watchtower/internal/ingest/ratelimit"
	"watchtower/internal/ingest/sink"
	"watchtower/internal/ingest/validate"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

// Service is the Ingest gRPC service. It stays thin: each concern lives in its
// own package.
type Service struct {
	telemetryv1.UnimplementedIngestServer

	validator *validate.Validator
	limiter   *ratelimit.Limiter
	dedup     *dedup.Dedup
	sink      sink.Sink
	clock     clock.Clock
	m         *metrics
}

// Write handles one batch.
//
// The order is: request checks, rate limit, duplicate check, per-item checks,
// produce, record. The client is acknowledged only after the sink confirms.
func (s *Service) Write(ctx context.Context, req *telemetryv1.WriteRequest) (*telemetryv1.WriteResponse, error) {
	tenant, ok := auth.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Internal, "no authenticated tenant")
	}
	ci := infoFrom(ctx)
	ci.tenant = tenant.ID
	ci.batchID = req.GetBatchId()

	if err := s.validator.Request(req, tenant.ID); err != nil {
		return nil, err
	}

	cost := validate.Cost(req)
	reservation, retryAfter, outcome := s.limiter.Reserve(tenant.ID, tenant.SamplesPerSec, tenant.Burst, cost)
	switch outcome {
	case ratelimit.TooLarge:
		// Not ResourceExhausted: the agent would retry a request that can never fit.
		return nil, status.Errorf(codes.InvalidArgument,
			"request has %d items, more than the tenant burst of %d", cost, tenant.Burst)
	case ratelimit.Throttled:
		s.m.throttledReqs.WithLabelValues(tenant.ID).Inc()
		s.m.throttledItems.WithLabelValues(tenant.ID).Add(float64(cost))
		st := status.New(codes.ResourceExhausted, "tenant rate limit")
		if withInfo, err := st.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(retryAfter)}); err == nil {
			st = withInfo
		}
		return nil, st.Err()
	}

	if s.dedup.Seen(tenant.ID, req.GetBatchId()) {
		s.m.dedupHits.WithLabelValues(tenant.ID).Inc()
		ci.duplicate = true
		return &telemetryv1.WriteResponse{Duplicate: true}, nil
	}

	res := s.validator.Items(s.clock.Now(), req)
	for r, n := range res.Rejected {
		s.m.rejected.WithLabelValues(tenant.ID, r.Kind, r.Reason).Add(float64(n))
	}
	ci.samples, ci.logs = res.AcceptedSamples, res.AcceptedLogs
	ci.rejSamples, ci.rejLogs = res.RejectedSamples, res.RejectedLogs

	// A request whose items were all rejected has nothing to produce. It is still
	// acknowledged: retrying cannot make the items valid.
	if res.AcceptedSamples+res.AcceptedLogs > 0 {
		start := s.clock.Now()
		err := s.sink.Produce(ctx, tenant.ID, res.Req)
		s.m.produceDuration.Observe(s.clock.Now().Sub(start).Seconds())
		if err != nil {
			s.m.produceErrors.Inc()
			reservation.Refund() // the batch was not accepted, so do not charge for it
			return nil, produceStatus(ctx, err)
		}
	}
	s.dedup.Record(tenant.ID, req.GetBatchId())

	s.m.accepted.WithLabelValues(tenant.ID, "sample").Add(float64(res.AcceptedSamples))
	s.m.accepted.WithLabelValues(tenant.ID, "log").Add(float64(res.AcceptedLogs))
	return &telemetryv1.WriteResponse{
		AcceptedSamples: int64(res.AcceptedSamples),
		AcceptedLogs:    int64(res.AcceptedLogs),
		RejectedSamples: int64(res.RejectedSamples),
		RejectedLogs:    int64(res.RejectedLogs),
	}, nil
}

// produceStatus maps a sink error to the code the agent acts on: Unavailable
// makes it retry, DeadlineExceeded is also retried and is safe because the
// batch_id deduplicates.
func produceStatus(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "sink did not confirm in time")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request cancelled")
	default:
		return status.Error(codes.Unavailable, "sink unavailable")
	}
}
