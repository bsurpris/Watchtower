// Package validate checks incoming batches. Request-level problems reject the
// whole request. Item-level problems drop only the bad item and are counted.
package validate

import (
	"fmt"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	telemetryv1 "watchtower/proto/telemetry/v1"
)

// NameLabel is the label that carries a series' metric name.
const NameLabel = "__name__"

// Limits are the rules a batch is checked against.
type Limits struct {
	MaxSeriesPerRequest int
	MaxItemsPerRequest  int // samples + log lines
	MaxBatchIDLen       int
	MaxLabels           int
	MaxLabelNameLen     int
	MaxLabelValueLen    int
	MaxLogLineBytes     int
	// Samples and logs must be timestamped within [now-Past, now+Future].
	Past, Future time.Duration
}

// DefaultLimits are the values from the spec.
func DefaultLimits() Limits {
	return Limits{
		MaxSeriesPerRequest: 5000,
		MaxItemsPerRequest:  10000,
		MaxBatchIDLen:       64,
		MaxLabels:           30,
		MaxLabelNameLen:     128,
		MaxLabelValueLen:    1024,
		MaxLogLineBytes:     64 << 10,
		Past:                time.Hour,
		Future:              10 * time.Minute,
	}
}

// Reject identifies one kind of dropped item, for counting.
type Reject struct {
	Kind   string // "sample" or "log"
	Reason string
}

// Result is a request with its invalid items removed.
type Result struct {
	// Req holds only the valid items. It is a new message; the original is not changed.
	Req             *telemetryv1.WriteRequest
	AcceptedSamples int
	AcceptedLogs    int
	RejectedSamples int
	RejectedLogs    int
	Rejected        map[Reject]int
}

// Validator applies Limits.
type Validator struct{ lim Limits }

func New(lim Limits) *Validator { return &Validator{lim: lim} }

// Cost is what a request is charged by the rate limiter: samples plus log lines.
func Cost(req *telemetryv1.WriteRequest) int {
	n := len(req.GetLogs())
	for _, s := range req.GetSeries() {
		n += len(s.GetSamples())
	}
	return n
}

// Request runs the cheap whole-request checks. authenticatedTenant is the tenant
// the API key belongs to.
func (v *Validator) Request(req *telemetryv1.WriteRequest, authenticatedTenant string) error {
	if t := req.GetTenantId(); t != "" && t != authenticatedTenant {
		return status.Errorf(codes.PermissionDenied, "tenant_id %q does not match the API key's tenant", t)
	}
	id := req.GetBatchId()
	if id == "" {
		return status.Error(codes.InvalidArgument, "batch_id is required")
	}
	if len(id) > v.lim.MaxBatchIDLen {
		return status.Errorf(codes.InvalidArgument, "batch_id is %d bytes, the limit is %d", len(id), v.lim.MaxBatchIDLen)
	}
	if n := len(req.GetSeries()); n > v.lim.MaxSeriesPerRequest {
		return status.Errorf(codes.InvalidArgument, "request has %d series, the limit is %d", n, v.lim.MaxSeriesPerRequest)
	}
	if n := Cost(req); n > v.lim.MaxItemsPerRequest {
		return status.Errorf(codes.InvalidArgument, "request has %d items (samples + logs), the limit is %d", n, v.lim.MaxItemsPerRequest)
	}
	return nil
}

// Items checks every sample and log line and returns what is left.
func (v *Validator) Items(now time.Time, req *telemetryv1.WriteRequest) Result {
	lo := now.Add(-v.lim.Past).UnixMilli()
	hi := now.Add(v.lim.Future).UnixMilli()

	res := Result{
		Req:      &telemetryv1.WriteRequest{TenantId: req.GetTenantId(), BatchId: req.GetBatchId()},
		Rejected: make(map[Reject]int),
	}
	reject := func(kind, reason string, n int) {
		res.Rejected[Reject{Kind: kind, Reason: reason}] += n
		if kind == "sample" {
			res.RejectedSamples += n
		} else {
			res.RejectedLogs += n
		}
	}
	tsReason := func(ts int64) string {
		switch {
		case ts < lo:
			return "timestamp_too_old"
		case ts > hi:
			return "timestamp_too_new"
		}
		return ""
	}

	for _, s := range req.GetSeries() {
		if reason := v.seriesProblem(s.GetLabels()); reason != "" {
			reject("sample", reason, len(s.GetSamples()))
			continue
		}
		valid := s.GetSamples()[:0:0]
		for _, smp := range s.GetSamples() {
			if reason := tsReason(smp.GetTsMs()); reason != "" {
				reject("sample", reason, 1)
				continue
			}
			valid = append(valid, smp)
		}
		switch {
		case len(valid) == 0:
		case len(valid) == len(s.GetSamples()):
			res.Req.Series = append(res.Req.Series, s) // nothing was removed: reuse it
		default:
			res.Req.Series = append(res.Req.Series, &telemetryv1.Series{Labels: s.GetLabels(), Samples: valid})
		}
		res.AcceptedSamples += len(valid)
	}

	for _, l := range req.GetLogs() {
		reason := v.labelsProblem(l.GetLabels())
		if reason == "" && len(l.GetLine()) > v.lim.MaxLogLineBytes {
			reason = "line_too_long"
		}
		if reason == "" {
			reason = tsReason(l.GetTsMs())
		}
		if reason != "" {
			reject("log", reason, 1)
			continue
		}
		res.Req.Logs = append(res.Req.Logs, l)
		res.AcceptedLogs++
	}
	return res
}

// seriesProblem returns why a series' labels are invalid, or "".
func (v *Validator) seriesProblem(labels map[string]string) string {
	name, ok := labels[NameLabel]
	if !ok || name == "" {
		return "missing_name"
	}
	if !validMetricName(name) {
		return "bad_name"
	}
	return v.labelsProblem(labels)
}

func (v *Validator) labelsProblem(labels map[string]string) string {
	if len(labels) > v.lim.MaxLabels {
		return "too_many_labels"
	}
	for k, val := range labels {
		switch {
		case !validLabelName(k):
			return "bad_label_name"
		case len(k) > v.lim.MaxLabelNameLen:
			return "label_name_too_long"
		case val == "":
			return "empty_label_value"
		case len(val) > v.lim.MaxLabelValueLen:
			return "label_value_too_long"
		case !utf8.ValidString(k) || !utf8.ValidString(val):
			return "invalid_utf8"
		}
	}
	return ""
}

// validMetricName reports whether s matches [a-zA-Z_:][a-zA-Z0-9_:]*.
func validMetricName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := c == '_' || c == ':' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (i > 0 && c >= '0' && c <= '9')
		if !ok {
			return false
		}
	}
	return true
}

// validLabelName reports whether s matches [a-zA-Z_][a-zA-Z0-9_]*.
func validLabelName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (i > 0 && c >= '0' && c <= '9')
		if !ok {
			return false
		}
	}
	return true
}

// Describe is a one-line summary of the rejections, for logs.
func (r Result) Describe() string {
	return fmt.Sprintf("%d samples and %d logs rejected", r.RejectedSamples, r.RejectedLogs)
}
