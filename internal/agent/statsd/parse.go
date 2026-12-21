// Package statsd accepts StatsD and DogStatsD metrics over UDP and HTTP,
// aggregates them per flush interval, and emits the result as samples.
package statsd

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Type is the kind of a StatsD metric.
type Type uint8

const (
	Counter Type = iota // c
	Gauge               // g
	Timer               // ms and h: both aggregate the same way
)

// Metric is one parsed line.
type Metric struct {
	Name     string
	Value    float64
	Type     Type
	Relative bool    // a gauge written with an explicit + or -: adjust, do not set
	Rate     float64 // sample rate in (0, 1]; 1 when the line has none
	Tags     map[string]string
}

// Parse reads one line: name:value|type[|@sample_rate][|#k:v,k2:v2].
//
// Names and tag keys are rewritten to the Prometheus character set, so a StatsD
// name like "web.requests" becomes "web_requests" and ingest accepts it. A tag
// with no value (DogStatsD "#prod") gets the value "true".
func Parse(line string) (Metric, error) {
	line = strings.TrimSpace(line)
	name, rest, ok := strings.Cut(line, ":")
	if !ok || name == "" {
		return Metric{}, errors.New("want name:value|type")
	}
	parts := strings.Split(rest, "|")
	if len(parts) < 2 {
		return Metric{}, errors.New("missing |type")
	}

	m := Metric{Name: sanitizeName(name), Rate: 1}

	switch parts[1] {
	case "c":
		m.Type = Counter
	case "g":
		m.Type = Gauge
	case "ms", "h":
		m.Type = Timer
	default:
		return Metric{}, fmt.Errorf("unsupported type %q", parts[1])
	}

	v, err := strconv.ParseFloat(parts[0], 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return Metric{}, fmt.Errorf("bad value %q", parts[0])
	}
	m.Value = v
	m.Relative = m.Type == Gauge && (strings.HasPrefix(parts[0], "+") || strings.HasPrefix(parts[0], "-"))

	for _, extra := range parts[2:] {
		switch {
		case strings.HasPrefix(extra, "@"):
			r, err := strconv.ParseFloat(extra[1:], 64)
			if err != nil || math.IsNaN(r) || r <= 0 || r > 1 {
				return Metric{}, fmt.Errorf("bad sample rate %q (want a number in (0, 1])", extra)
			}
			m.Rate = r
		case strings.HasPrefix(extra, "#"):
			m.Tags = parseTags(extra[1:])
		default:
			return Metric{}, fmt.Errorf("unknown section %q", extra)
		}
	}
	return m, nil
}

func parseTags(s string) map[string]string {
	if s == "" {
		return nil
	}
	tags := make(map[string]string)
	for _, tag := range strings.Split(s, ",") {
		k, v, hasValue := strings.Cut(tag, ":")
		k = sanitizeLabelName(k)
		if k == "" || k == "__name__" {
			continue
		}
		if !hasValue || v == "" {
			v = "true"
		}
		tags[k] = strings.ToValidUTF8(v, "?")
	}
	return tags
}

// sanitizeName maps s onto [a-zA-Z_:][a-zA-Z0-9_:]*.
func sanitizeName(s string) string { return sanitize(s, true) }

// sanitizeLabelName maps s onto [a-zA-Z_][a-zA-Z0-9_]*.
func sanitizeLabelName(s string) string { return sanitize(s, false) }

func sanitize(s string, allowColon bool) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	b := make([]byte, 0, len(s)+1)
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || (allowColon && c == ':')
		if !ok {
			c = '_'
		}
		b = append(b, c)
	}
	if b[0] >= '0' && b[0] <= '9' {
		b = append([]byte{'_'}, b...)
	}
	return string(b)
}
