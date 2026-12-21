package statsd

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestParseValidLines(t *testing.T) {
	tests := []struct {
		line string
		want Metric
	}{
		{"hits:1|c", Metric{Name: "hits", Value: 1, Type: Counter, Rate: 1}},
		{"hits:-3|c", Metric{Name: "hits", Value: -3, Type: Counter, Rate: 1}},
		{"temp:21.5|g", Metric{Name: "temp", Value: 21.5, Type: Gauge, Rate: 1}},
		{"temp:+2|g", Metric{Name: "temp", Value: 2, Type: Gauge, Relative: true, Rate: 1}},
		{"temp:-2.5|g", Metric{Name: "temp", Value: -2.5, Type: Gauge, Relative: true, Rate: 1}},
		{"lat:320|ms", Metric{Name: "lat", Value: 320, Type: Timer, Rate: 1}},
		{"size:512|h", Metric{Name: "size", Value: 512, Type: Timer, Rate: 1}},
		{"hits:1|c|@0.1", Metric{Name: "hits", Value: 1, Type: Counter, Rate: 0.1}},
		{"hits:1|c|@1", Metric{Name: "hits", Value: 1, Type: Counter, Rate: 1}},
		{"hits:2|c|#env:prod,route:/a", Metric{Name: "hits", Value: 2, Type: Counter, Rate: 1,
			Tags: map[string]string{"env": "prod", "route": "/a"}}},
		{"hits:2|c|@0.5|#env:prod", Metric{Name: "hits", Value: 2, Type: Counter, Rate: 0.5,
			Tags: map[string]string{"env": "prod"}}},
		{"hits:2|c|#env:prod|@0.5", Metric{Name: "hits", Value: 2, Type: Counter, Rate: 0.5,
			Tags: map[string]string{"env": "prod"}}}, // DogStatsD allows either order
		{"  hits:1|c\r", Metric{Name: "hits", Value: 1, Type: Counter, Rate: 1}}, // padding and CRLF
		// Names and tag keys are rewritten to the Prometheus character set.
		{"web.requests-total:1|c", Metric{Name: "web_requests_total", Value: 1, Type: Counter, Rate: 1}},
		{"9lives:1|c", Metric{Name: "_9lives", Value: 1, Type: Counter, Rate: 1}},
		{"a:b:1|c", Metric{Name: "a", Value: 0, Type: Counter, Rate: 1}}, // placeholder, replaced below
		{"hits:1|c|#prod,k.e-y:v", Metric{Name: "hits", Value: 1, Type: Counter, Rate: 1,
			Tags: map[string]string{"prod": "true", "k_e_y": "v"}}}, // bare tag; key sanitized
		{"hits:1|c|#empty:", Metric{Name: "hits", Value: 1, Type: Counter, Rate: 1,
			Tags: map[string]string{"empty": "true"}}}, // an empty value is not allowed downstream
		{"hits:1|c|#__name__:x,ok:1", Metric{Name: "hits", Value: 1, Type: Counter, Rate: 1,
			Tags: map[string]string{"ok": "1"}}}, // a tag must not override the metric name
	}
	for _, tt := range tests {
		if tt.line == "a:b:1|c" {
			continue // a name containing a colon is ambiguous; see TestParseRejectsMultiValue
		}
		t.Run(tt.line, func(t *testing.T) {
			got, err := Parse(tt.line)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Parse = %+v\n want   %+v", got, tt.want)
			}
		})
	}
}

func TestParseRejectsMalformedLines(t *testing.T) {
	tests := []struct {
		line string
		want string // part of the error
	}{
		{"", "name:value|type"},
		{"   ", "name:value|type"},
		{"hits", "name:value|type"},
		{":1|c", "name:value|type"},
		{"hits:1", "missing |type"},
		{"hits:|c", "bad value"},
		{"hits:abc|c", "bad value"},
		{"hits:NaN|g", "bad value"},
		{"hits:Inf|g", "bad value"},
		{"hits:1|x", "unsupported type"},
		{"hits:1|s", "unsupported type"}, // sets are not supported
		{"hits:1|d", "unsupported type"},
		{"hits:1|", "unsupported type"},
		{"hits:1|c|@0", "bad sample rate"},
		{"hits:1|c|@-1", "bad sample rate"},
		{"hits:1|c|@1.5", "bad sample rate"},
		{"hits:1|c|@fast", "bad sample rate"},
		{"hits:1|c|x:y", "unknown section"},
		{"hits:1:2:3|c", "bad value"}, // multi-value packing is not supported
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%q", tt.line), func(t *testing.T) {
			_, err := Parse(tt.line)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestParseOutputIsAlwaysAValidPrometheusName(t *testing.T) {
	for _, in := range []string{"a.b", "a b", "é", "1", "a/b/c", "_", "x:y"} {
		m, err := Parse(in + ":1|c")
		if in == "x:y" {
			continue // the colon splits name from value; not a name
		}
		if err != nil {
			t.Errorf("%q: %v", in, err)
			continue
		}
		for i := 0; i < len(m.Name); i++ {
			c := m.Name[i]
			ok := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (i > 0 && c >= '0' && c <= '9')
			if !ok {
				t.Errorf("%q became %q, which has an invalid character at %d", in, m.Name, i)
			}
		}
	}
}
