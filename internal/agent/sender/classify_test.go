package sender

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func withRetryInfo(t *testing.T, d time.Duration) error {
	t.Helper()
	st, err := status.New(codes.ResourceExhausted, "tenant rate limit").
		WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(d)})
	if err != nil {
		t.Fatal(err)
	}
	return st.Err()
}

func TestClassify(t *testing.T) {
	otherDetail, _ := status.New(codes.ResourceExhausted, "quota").
		WithDetails(&errdetails.ErrorInfo{Reason: "QUOTA"}) // a detail, but not RetryInfo

	tests := []struct {
		name string
		err  error
		want Decision
	}{
		{"unavailable", status.Error(codes.Unavailable, "down"), Decision{Action: Retry}},
		{"deadline exceeded", status.Error(codes.DeadlineExceeded, "slow"), Decision{Action: Retry}},
		{"rate limited with RetryInfo", withRetryInfo(t, 1500*time.Millisecond), Decision{Action: Retry, MinDelay: 1500 * time.Millisecond}},
		{"RetryInfo of zero", withRetryInfo(t, 0), Decision{Action: Retry}},
		{"negative RetryInfo is clamped", withRetryInfo(t, -time.Second), Decision{Action: Retry}},
		{"ResourceExhausted without RetryInfo (gRPC size limit)", status.Error(codes.ResourceExhausted, "grpc: received message larger than max"), Decision{Action: Drop, Reason: "too_large"}},
		{"ResourceExhausted with an unrelated detail", otherDetail.Err(), Decision{Action: Drop, Reason: "too_large"}},
		{"invalid argument", status.Error(codes.InvalidArgument, "bad"), Decision{Action: Drop, Reason: "invalid"}},
		{"unauthenticated", status.Error(codes.Unauthenticated, "no key"), Decision{Action: Drop, Reason: "auth"}},
		{"permission denied", status.Error(codes.PermissionDenied, "wrong tenant"), Decision{Action: Drop, Reason: "auth"}},
		{"internal", status.Error(codes.Internal, "boom"), Decision{Action: Drop, Reason: "internal"}},
		{"unimplemented", status.Error(codes.Unimplemented, "no zstd"), Decision{Action: Drop, Reason: "unimplemented"}},
		{"failed precondition", status.Error(codes.FailedPrecondition, "x"), Decision{Action: Drop, Reason: "failedprecondition"}},
		{"canceled", status.Error(codes.Canceled, "x"), Decision{Action: Drop, Reason: "canceled"}},
		{"plain error is unknown", errors.New("surprise"), Decision{Action: Drop, Reason: "unknown"}},
		{"wrapped status keeps its code", fmt.Errorf("send: %w", status.Error(codes.Unavailable, "down")), Decision{Action: Retry}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Classify(tt.err); got != tt.want {
				t.Errorf("Classify = %+v, want %+v", got, tt.want)
			}
		})
	}
}
