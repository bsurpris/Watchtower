package tsdb

import (
	"cmp"
	"errors"
	"slices"
)

// MetricName is the label that carries a series' metric name.
const MetricName = "__name__"

// Label is one dimension of a series.
type Label struct{ Name, Value string }

// Series is a label set with samples. The metric name is the label MetricName.
type Series struct {
	Labels  []Label
	Samples []Sample
}

// normalize returns the labels sorted by name, copied if they were not, or an
// error if they cannot identify a series.
func normalize(labels []Label) ([]Label, error) {
	byName := func(a, b Label) int { return cmp.Compare(a.Name, b.Name) }
	if !slices.IsSortedFunc(labels, byName) {
		labels = slices.Clone(labels)
		slices.SortFunc(labels, byName)
	}
	named := false
	for i, l := range labels {
		switch {
		case l.Name == "":
			return nil, errors.New("a label has no name")
		case l.Value == "":
			return nil, errors.New("a label has no value")
		case i > 0 && labels[i-1].Name == l.Name:
			return nil, errors.New("a label appears twice")
		}
		named = named || l.Name == MetricName
	}
	if !named {
		return nil, errors.New("no metric name")
	}
	return labels, nil
}

// seriesHash is the ID a series gets unless another one has it already: FNV-1a 64
// over the tenant and the sorted labels. Each string is preceded by its length, so
// that two different series never hash the same bytes.
func seriesHash(tenant string, labels []Label) uint64 {
	const offset, prime = 14695981039346656037, 1099511628211
	h := uint64(offset)
	octet := func(b byte) { h = (h ^ uint64(b)) * prime }
	add := func(s string) {
		n := len(s)
		for ; n >= 0x80; n >>= 7 {
			octet(byte(n) | 0x80)
		}
		octet(byte(n))
		for i := range len(s) {
			octet(s[i])
		}
	}
	add(tenant)
	for _, l := range labels {
		add(l.Name)
		add(l.Value)
	}
	return h
}
