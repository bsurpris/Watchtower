package validate

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	telemetryv1 "watchtower/proto/telemetry/v1"
)

var now = time.Unix(1_700_000_000, 0)

func nowMs() int64 { return now.UnixMilli() }

func series(labels map[string]string, ts ...int64) *telemetryv1.Series {
	s := &telemetryv1.Series{Labels: labels}
	for _, t := range ts {
		s.Samples = append(s.Samples, &telemetryv1.Sample{TsMs: t, Value: 1})
	}
	return s
}

func named(name string) map[string]string { return map[string]string{NameLabel: name} }

func TestRequestLevel(t *testing.T) {
	lim := DefaultLimits()
	lim.MaxSeriesPerRequest = 2
	lim.MaxItemsPerRequest = 3
	v := New(lim)

	three := series(named("a"), nowMs(), nowMs(), nowMs())
	tests := []struct {
		name string
		req  *telemetryv1.WriteRequest
		code codes.Code
	}{
		{"ok", &telemetryv1.WriteRequest{BatchId: "b", Series: []*telemetryv1.Series{three}}, codes.OK},
		{"tenant matches", &telemetryv1.WriteRequest{TenantId: "acme", BatchId: "b"}, codes.OK},
		{"tenant mismatch", &telemetryv1.WriteRequest{TenantId: "evil", BatchId: "b"}, codes.PermissionDenied},
		{"empty batch id", &telemetryv1.WriteRequest{}, codes.InvalidArgument},
		{"long batch id", &telemetryv1.WriteRequest{BatchId: strings.Repeat("x", 65)}, codes.InvalidArgument},
		{"64 byte batch id", &telemetryv1.WriteRequest{BatchId: strings.Repeat("x", 64)}, codes.OK},
		{"too many series", &telemetryv1.WriteRequest{BatchId: "b", Series: []*telemetryv1.Series{{}, {}, {}}}, codes.InvalidArgument},
		{"too many items", &telemetryv1.WriteRequest{BatchId: "b", Series: []*telemetryv1.Series{three}, Logs: []*telemetryv1.LogLine{{}}}, codes.InvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := status.Code(v.Request(tt.req, "acme")); got != tt.code {
				t.Errorf("code = %v, want %v", got, tt.code)
			}
		})
	}
}

func TestSeriesRules(t *testing.T) {
	lim := DefaultLimits()
	lim.MaxLabels = 3
	lim.MaxLabelNameLen = 8
	lim.MaxLabelValueLen = 8
	v := New(lim)

	tests := []struct {
		name   string
		labels map[string]string
		reason string // "" means accepted
	}{
		{"valid", map[string]string{NameLabel: "req:tot", "code": "200"}, ""},
		{"no name", map[string]string{"a": "b"}, "missing_name"},
		{"empty name", map[string]string{NameLabel: ""}, "missing_name"},
		{"name starts with digit", named("1abc"), "bad_name"},
		{"name has dash", named("a-b"), "bad_name"},
		{"name has dot", named("a.b"), "bad_name"},
		{"label name has colon", map[string]string{NameLabel: "a", "a:b": "v"}, "bad_label_name"},
		{"label name starts with digit", map[string]string{NameLabel: "a", "1a": "v"}, "bad_label_name"},
		{"label name too long", map[string]string{NameLabel: "a", "abcdefghi": "v"}, "label_name_too_long"},
		{"label value too long", map[string]string{NameLabel: "a", "k": "123456789"}, "label_value_too_long"},
		{"empty label value", map[string]string{NameLabel: "a", "k": ""}, "empty_label_value"},
		{"invalid utf8 value", map[string]string{NameLabel: "a", "k": "\xff\xfe"}, "invalid_utf8"},
		{"too many labels", map[string]string{NameLabel: "a", "b": "1", "c": "1", "d": "1"}, "too_many_labels"},
		{"exactly the label limit", map[string]string{NameLabel: "a", "b": "1", "c": "1"}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &telemetryv1.WriteRequest{Series: []*telemetryv1.Series{series(tt.labels, nowMs(), nowMs())}}
			res := v.Items(now, req)
			if tt.reason == "" {
				if res.AcceptedSamples != 2 || res.RejectedSamples != 0 {
					t.Fatalf("accepted %d rejected %d, want 2/0 (%v)", res.AcceptedSamples, res.RejectedSamples, res.Rejected)
				}
				return
			}
			if res.RejectedSamples != 2 || res.AcceptedSamples != 0 || res.Rejected[Reject{"sample", tt.reason}] != 2 {
				t.Fatalf("want 2 samples rejected as %s, got %v (accepted %d)", tt.reason, res.Rejected, res.AcceptedSamples)
			}
			if len(res.Req.Series) != 0 {
				t.Error("a rejected series must not appear in the result")
			}
		})
	}
}

func TestTimestampWindow(t *testing.T) {
	v := New(DefaultLimits()) // [-1h, +10m]
	ms := func(d time.Duration) int64 { return now.Add(d).UnixMilli() }

	req := &telemetryv1.WriteRequest{
		Series: []*telemetryv1.Series{series(named("a"),
			ms(0),               // ok
			ms(-59*time.Minute), // ok
			ms(-61*time.Minute), // too old
			ms(9*time.Minute),   // ok
			ms(11*time.Minute),  // too new
			ms(-time.Hour),      // exactly at the edge: ok
			ms(10*time.Minute),  // exactly at the edge: ok
		)},
		Logs: []*telemetryv1.LogLine{
			{TsMs: ms(0), Line: "fine"},
			{TsMs: ms(-2 * time.Hour), Line: "old"},
			{TsMs: ms(time.Hour), Line: "future"},
		},
	}
	res := v.Items(now, req)

	if res.AcceptedSamples != 5 || res.RejectedSamples != 2 {
		t.Errorf("samples accepted %d rejected %d, want 5/2", res.AcceptedSamples, res.RejectedSamples)
	}
	if res.Rejected[Reject{"sample", "timestamp_too_old"}] != 1 || res.Rejected[Reject{"sample", "timestamp_too_new"}] != 1 {
		t.Errorf("sample reasons = %v", res.Rejected)
	}
	if res.AcceptedLogs != 1 || res.RejectedLogs != 2 {
		t.Errorf("logs accepted %d rejected %d, want 1/2", res.AcceptedLogs, res.RejectedLogs)
	}
	if len(res.Req.Series) != 1 || len(res.Req.Series[0].Samples) != 5 {
		t.Errorf("result series = %v", res.Req.Series)
	}
}

func TestLogRules(t *testing.T) {
	lim := DefaultLimits()
	lim.MaxLogLineBytes = 10
	v := New(lim)

	req := &telemetryv1.WriteRequest{Logs: []*telemetryv1.LogLine{
		{TsMs: nowMs(), Line: "0123456789"},                                    // at the limit
		{TsMs: nowMs(), Line: "0123456789a"},                                   // too long
		{TsMs: nowMs(), Line: "ok", Labels: map[string]string{"k": ""}},        // empty label value
		{TsMs: nowMs(), Line: "ok", Labels: map[string]string{"source": "/x"}}, // fine
	}}
	res := v.Items(now, req)
	if res.AcceptedLogs != 2 || res.RejectedLogs != 2 {
		t.Fatalf("accepted %d rejected %d, want 2/2 (%v)", res.AcceptedLogs, res.RejectedLogs, res.Rejected)
	}
	if res.Rejected[Reject{"log", "line_too_long"}] != 1 || res.Rejected[Reject{"log", "empty_label_value"}] != 1 {
		t.Errorf("reasons = %v", res.Rejected)
	}
}

func TestPartialAcceptanceKeepsGoodItemsAndDoesNotMutateTheInput(t *testing.T) {
	v := New(DefaultLimits())
	good := series(named("good"), nowMs(), nowMs())
	mixed := series(named("mixed"), nowMs(), now.Add(-5*time.Hour).UnixMilli())
	bad := series(map[string]string{"no": "name"}, nowMs())
	req := &telemetryv1.WriteRequest{TenantId: "acme", BatchId: "b", Series: []*telemetryv1.Series{good, mixed, bad}}

	res := v.Items(now, req)

	if res.AcceptedSamples != 3 || res.RejectedSamples != 2 {
		t.Errorf("accepted %d rejected %d, want 3/2", res.AcceptedSamples, res.RejectedSamples)
	}
	if res.Req.BatchId != "b" || res.Req.TenantId != "acme" {
		t.Errorf("ids not carried over: %v", res.Req)
	}
	if len(res.Req.Series) != 2 || res.Req.Series[0] != good {
		t.Errorf("untouched series should be reused as is")
	}
	if len(mixed.Samples) != 2 {
		t.Error("the input series was modified")
	}
	if len(res.Req.Series[1].Samples) != 1 {
		t.Errorf("mixed series kept %d samples, want 1", len(res.Req.Series[1].Samples))
	}
}

func TestEverythingRejectedStillReturnsAResult(t *testing.T) {
	v := New(DefaultLimits())
	req := &telemetryv1.WriteRequest{BatchId: "b", Series: []*telemetryv1.Series{series(map[string]string{}, nowMs())}}
	res := v.Items(now, req)
	if res.AcceptedSamples != 0 || res.RejectedSamples != 1 || len(res.Req.Series) != 0 {
		t.Errorf("result = %+v", res)
	}
}

func TestCost(t *testing.T) {
	req := &telemetryv1.WriteRequest{
		Series: []*telemetryv1.Series{series(named("a"), 1, 2, 3), series(named("b"), 4)},
		Logs:   []*telemetryv1.LogLine{{}, {}},
	}
	if got := Cost(req); got != 6 {
		t.Errorf("cost = %d, want 6", got)
	}
}
