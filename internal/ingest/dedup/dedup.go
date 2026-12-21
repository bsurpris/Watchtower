// Package dedup remembers recently produced batch IDs so that a retry whose
// acknowledgement was lost is not produced twice.
//
// It is best effort. It is in memory and per process, so it does not survive a
// restart or span several ingest instances, and two identical retries that
// arrive at the same moment can both pass the Seen check. End-to-end
// deduplication has to happen downstream in a later phase.
package dedup

import (
	"container/list"
	"sync"
	"time"

	"watchtower/internal/clock"
)

type entry struct {
	key string
	at  time.Time
}

// Dedup is a bounded set of (tenant, batch_id) pairs with a time to live.
type Dedup struct {
	clock    clock.Clock
	ttl      time.Duration
	capacity int

	mu    sync.Mutex
	order *list.List // oldest at the front; every entry has the same TTL, so this is also expiry order
	index map[string]*list.Element
}

func New(c clock.Clock, ttl time.Duration, capacity int) *Dedup {
	return &Dedup{
		clock:    c,
		ttl:      ttl,
		capacity: capacity,
		order:    list.New(),
		index:    make(map[string]*list.Element),
	}
}

func key(tenant, batchID string) string { return tenant + "\x00" + batchID }

// Seen reports whether batchID was recorded for tenant within the TTL.
func (d *Dedup) Seen(tenant, batchID string) bool {
	now := d.clock.Now()
	d.mu.Lock()
	defer d.mu.Unlock()

	el, ok := d.index[key(tenant, batchID)]
	if !ok {
		return false
	}
	if now.Sub(el.Value.(*entry).at) >= d.ttl {
		d.remove(el)
		return false
	}
	return true
}

// Record remembers batchID for tenant. Call it only after the sink confirmed the
// batch, so a batch that failed to produce is never reported as a duplicate.
func (d *Dedup) Record(tenant, batchID string) {
	now := d.clock.Now()
	k := key(tenant, batchID)

	d.mu.Lock()
	defer d.mu.Unlock()

	d.expire(now)
	if el, ok := d.index[k]; ok {
		el.Value.(*entry).at = now
		d.order.MoveToBack(el)
		return
	}
	d.index[k] = d.order.PushBack(&entry{key: k, at: now})
	for d.order.Len() > d.capacity {
		d.remove(d.order.Front())
	}
}

// Len is the number of IDs currently remembered.
func (d *Dedup) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.order.Len()
}

func (d *Dedup) expire(now time.Time) {
	for el := d.order.Front(); el != nil; el = d.order.Front() {
		if now.Sub(el.Value.(*entry).at) < d.ttl {
			return
		}
		d.remove(el)
	}
}

func (d *Dedup) remove(el *list.Element) {
	delete(d.index, el.Value.(*entry).key)
	d.order.Remove(el)
}
