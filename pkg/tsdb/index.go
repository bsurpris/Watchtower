package tsdb

import (
	"cmp"
	"slices"
)

// memSeries is a series known to the engine, whether its samples are in memory, in
// segments or both.
type memSeries struct {
	id     uint64
	hash   uint64 // equal to id unless another series had taken that ID
	tenant string
	labels []Label // sorted; never changed

	lastTs int64 // the newest durable sample; noTime if there is none

	// The rest belongs to the writer (DB.writeMu).
	next   int64  // lastTs as it will be once the write in progress is durable
	walSeq uint64 // the WAL file that has this series' definition, 0 if none has
	walRef uint64 // what that file calls it
	blocks int    // how many head blocks and segments hold samples of it
}

func (s *memSeries) is(tenant string, labels []Label) bool {
	return s.tenant == tenant && slices.Equal(s.labels, labels)
}

// seriesTable finds series by their labels and gives each an ID of its own.
type seriesTable struct {
	hash func(tenant string, labels []Label) uint64
	byID map[uint64]*memSeries
	// collided holds, by hash, the series that could not have their hash as ID.
	collided map[uint64][]*memSeries
}

func newSeriesTable(hash func(string, []Label) uint64) *seriesTable {
	return &seriesTable{hash: hash, byID: map[uint64]*memSeries{}, collided: map[uint64][]*memSeries{}}
}

// find returns the series with these sorted labels, or nil, and its hash.
func (t *seriesTable) find(tenant string, labels []Label) (*memSeries, uint64) {
	h := t.hash(tenant, labels)
	if s := t.byID[h]; s != nil && s.is(tenant, labels) {
		return s, h
	}
	for _, s := range t.collided[h] {
		if s.is(tenant, labels) {
			return s, h
		}
	}
	return nil, h
}

// add creates a series that find did not find.
func (t *seriesTable) add(hash uint64, tenant string, labels []Label) *memSeries {
	s := &memSeries{id: hash, hash: hash, tenant: tenant, labels: slices.Clone(labels), lastTs: noTime, next: noTime}
	for t.byID[s.id] != nil {
		s.id++
	}
	if s.id != hash {
		t.collided[hash] = append(t.collided[hash], s)
	}
	t.byID[s.id] = s
	return s
}

func (t *seriesTable) remove(s *memSeries) {
	delete(t.byID, s.id)
	if s.id == s.hash {
		return
	}
	rest := slices.DeleteFunc(t.collided[s.hash], func(c *memSeries) bool { return c == s })
	if len(rest) == 0 {
		delete(t.collided, s.hash)
	} else {
		t.collided[s.hash] = rest
	}
}

// index answers label queries for one tenant.
type index struct {
	postings map[Label][]uint64 // the IDs of the series with this label, sorted
	all      []uint64           // the IDs of every series, sorted
}

// indexes holds one index per tenant, so that a query cannot reach another's series.
type indexes map[string]*index

// add indexes new series. Merging them together, rather than one by one, keeps a
// burst of new series and the load at startup from moving the lists each time.
func (x indexes) add(series []*memSeries) {
	fresh := map[string]*index{}
	for _, s := range series {
		ix := fresh[s.tenant]
		if ix == nil {
			ix = &index{postings: map[Label][]uint64{}}
			fresh[s.tenant] = ix
		}
		ix.all = append(ix.all, s.id)
		for _, l := range s.labels {
			ix.postings[l] = append(ix.postings[l], s.id)
		}
	}
	for tenant, add := range fresh {
		ix := x[tenant]
		if ix == nil {
			ix = &index{postings: make(map[Label][]uint64, len(add.postings))}
			x[tenant] = ix
		}
		ix.all = merge(ix.all, add.all)
		for l, ids := range add.postings {
			ix.postings[l] = merge(ix.postings[l], ids)
		}
	}
}

// merge adds the unsorted fresh IDs to a sorted list.
func merge(list, fresh []uint64) []uint64 {
	slices.Sort(fresh)
	if len(list) == 0 {
		return fresh
	}
	// Fill from the back, so that nothing is overwritten before it has moved.
	i, j := len(list)-1, len(fresh)-1
	list = append(list, fresh...)
	for k := len(list) - 1; j >= 0; k-- {
		if i >= 0 && list[i] > fresh[j] {
			list[k] = list[i]
			i--
		} else {
			list[k] = fresh[j]
			j--
		}
	}
	return list
}

// remove takes series out of the index.
func (x indexes) remove(series []*memSeries) {
	gone := make(map[uint64]bool, len(series))
	labels := map[string]map[Label]bool{}
	for _, s := range series {
		gone[s.id] = true
		if labels[s.tenant] == nil {
			labels[s.tenant] = map[Label]bool{}
		}
		for _, l := range s.labels {
			labels[s.tenant][l] = true
		}
	}
	isGone := func(id uint64) bool { return gone[id] }
	for tenant, affected := range labels {
		ix := x[tenant]
		for l := range affected {
			if ix.postings[l] = slices.DeleteFunc(ix.postings[l], isGone); len(ix.postings[l]) == 0 {
				delete(ix.postings, l)
			}
		}
		if ix.all = slices.DeleteFunc(ix.all, isGone); len(ix.all) == 0 {
			delete(x, tenant)
		}
	}
}

// lookup returns the IDs of the tenant's series that have every one of the labels,
// or of all its series if there are none. The result is a copy.
func (x indexes) lookup(tenant string, labels []Label) []uint64 {
	ix := x[tenant]
	if ix == nil {
		return nil
	}
	if len(labels) == 0 {
		return slices.Clone(ix.all)
	}
	lists := make([][]uint64, len(labels))
	for i, l := range labels {
		if lists[i] = ix.postings[l]; len(lists[i]) == 0 {
			return nil
		}
	}
	// Starting with the shortest list bounds the work by its length.
	slices.SortFunc(lists, func(a, b []uint64) int { return cmp.Compare(len(a), len(b)) })
	ids := slices.Clone(lists[0])
	for _, list := range lists[1:] {
		ids = intersect(ids, list)
	}
	return ids
}

// intersect keeps the IDs that are also in list. Both are sorted.
func intersect(ids, list []uint64) []uint64 {
	kept := ids[:0]
	for _, id := range ids {
		// Look ahead in growing steps, then search the last one: cheap both when
		// the lists are alike and when list is much longer.
		step := 1
		for step < len(list) && list[step] < id {
			step *= 2
		}
		lo := step / 2
		i, found := slices.BinarySearch(list[lo:min(step+1, len(list))], id)
		if found {
			kept = append(kept, id)
		}
		list = list[lo+i:]
	}
	return kept
}
