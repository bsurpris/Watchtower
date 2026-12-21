// Package sender delivers sealed batches to ingest, retrying what can succeed
// later and counting what is dropped.
package sender

import (
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Action is what to do with a batch after a failed attempt.
type Action int

const (
	// Retry the same batch, with the same batch_id, after a delay.
	Retry Action = iota
	// Drop the batch and count it with Decision.Reason.
	Drop
)

func (a Action) String() string {
	if a == Retry {
		return "retry"
	}
	return "drop"
}

// Decision is the outcome of Classify.
type Decision struct {
	Action Action
	// Reason labels the drop in agent_dropped_*_total. Empty for Retry.
	Reason string
	// MinDelay is the least the sender must wait before retrying: ingest's own
	// RetryInfo hint for a rate limit. Zero when there is no hint.
	MinDelay time.Duration
}

// Classify turns the error from a failed Write into a Decision. It is the one
// place that decides which failures are worth retrying:
//
//	Unavailable                          retry  ingest down, or its sink is down
//	DeadlineExceeded                     retry  safe: batch_id deduplicates on the server
//	ResourceExhausted + RetryInfo        retry  tenant rate limit, wait the advised time
//	ResourceExhausted without RetryInfo  drop   "too_large": gRPC's own size errors use
//	                                            this code, and retrying them loops forever
//	InvalidArgument                      drop   "invalid": retrying cannot change the answer
//	Unauthenticated, PermissionDenied    drop   "auth": a config problem, made loud
//	anything else                        drop   reason is the lower-case code, e.g. "internal"
func Classify(err error) Decision {
	st, _ := status.FromError(err) // a non-gRPC error becomes code Unknown

	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded:
		return Decision{Action: Retry}
	case codes.ResourceExhausted:
		if d, ok := retryInfo(st); ok {
			return Decision{Action: Retry, MinDelay: d}
		}
		return Decision{Action: Drop, Reason: "too_large"}
	case codes.InvalidArgument:
		return Decision{Action: Drop, Reason: "invalid"}
	case codes.Unauthenticated, codes.PermissionDenied:
		return Decision{Action: Drop, Reason: "auth"}
	default:
		return Decision{Action: Drop, Reason: strings.ToLower(st.Code().String())}
	}
}

// retryInfo returns the delay from a RetryInfo detail, if the status carries one.
func retryInfo(st *status.Status) (time.Duration, bool) {
	for _, d := range st.Details() {
		if ri, ok := d.(*errdetails.RetryInfo); ok {
			delay := ri.GetRetryDelay().AsDuration()
			if delay < 0 {
				delay = 0
			}
			return delay, true
		}
	}
	return 0, false
}
