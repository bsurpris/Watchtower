package server

import (
	"context"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"watchtower/internal/clock"
	"watchtower/internal/ingest/auth"
)

// ingestPrefix is the full-method prefix of the Ingest service. Health checks
// and reflection are not metered, logged or authenticated like writes.
const ingestPrefix = "/telemetry.v1.Ingest/"

func isIngest(fullMethod string) bool { return strings.HasPrefix(fullMethod, ingestPrefix) }

// recoveryInterceptor turns a panic into Internal and logs it with its stack.
// It is outermost, so it also covers the other interceptors.
func recoveryInterceptor(log *slog.Logger, m *metrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("panic in handler", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
				if isIngest(info.FullMethod) {
					m.requests.WithLabelValues("unknown", codes.Internal.String()).Inc()
				}
				resp, err = nil, status.Error(codes.Internal, "internal error")
			}
		}()
		return handler(ctx, req)
	}
}

// metricsInterceptor records request count, duration and size. It also creates
// the callInfo that the inner interceptors and the handler fill in.
func metricsInterceptor(m *metrics, clk clock.Clock) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !isIngest(info.FullMethod) {
			return handler(ctx, req)
		}
		ctx, ci := withCallInfo(ctx)
		start := clk.Now()
		resp, err := handler(ctx, req)

		tenant := ci.tenant
		if tenant == "" {
			tenant = "unknown" // failed authentication
		}
		m.requests.WithLabelValues(tenant, status.Code(err).String()).Inc()
		m.duration.Observe(clk.Now().Sub(start).Seconds())
		if msg, ok := req.(proto.Message); ok {
			m.requestBytes.Observe(float64(proto.Size(msg)))
		}
		return resp, err
	}
}

// loggingInterceptor logs one line per write.
func loggingInterceptor(log *slog.Logger, clk clock.Clock) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !isIngest(info.FullMethod) {
			return handler(ctx, req)
		}
		start := clk.Now()
		resp, err := handler(ctx, req)

		ci := infoFrom(ctx)
		code := status.Code(err)
		level := slog.LevelInfo
		if code != codes.OK {
			level = slog.LevelWarn
		}
		log.LogAttrs(ctx, level, "write",
			slog.String("method", info.FullMethod),
			slog.String("tenant", ci.tenant),
			slog.String("code", code.String()),
			slog.Float64("duration_ms", float64(clk.Now().Sub(start))/float64(time.Millisecond)),
			slog.String("batch_id", ci.batchID),
			slog.Int("samples", ci.samples),
			slog.Int("logs", ci.logs),
			slog.Int("rejected_samples", ci.rejSamples),
			slog.Int("rejected_logs", ci.rejLogs),
			slog.Bool("duplicate", ci.duplicate),
		)
		return resp, err
	}
}

// authInterceptor authenticates writes and puts the tenant in the context.
func authInterceptor(store *auth.Store) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !isIngest(info.FullMethod) {
			return handler(ctx, req)
		}
		tenant, err := store.Authenticate(ctx)
		if err != nil {
			return nil, err
		}
		infoFrom(ctx).tenant = tenant.ID
		return handler(auth.NewContext(ctx, tenant), req)
	}
}
