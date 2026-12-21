// Package ratelimit applies one token bucket per tenant, charged by items.
package ratelimit

import (
	"context"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"watchtower/internal/clock"
)

// Outcome says what happened to a reservation request.
type Outcome int

const (
	// Allowed: the tokens were taken.
	Allowed Outcome = iota
	// TooLarge: the request is bigger than the bucket, so it can never pass. The
	// caller should reject it as invalid rather than ask the client to retry.
	TooLarge
	// Throttled: the bucket is too empty right now. Nothing was taken, and the
	// returned delay says when the request would fit.
	Throttled
)

// Reservation is a successful reservation that can be given back.
type Reservation struct {
	r     *rate.Reservation
	clock clock.Clock
}

// Refund returns the tokens, for a request that was admitted but never accepted
// (the sink failed), so a tenant is not charged for an outage on our side.
func (r *Reservation) Refund() {
	if r != nil {
		r.r.CancelAt(r.clock.Now())
	}
}

type entry struct {
	lim      *rate.Limiter
	lastSeen time.Time
}

// Limiter holds a bucket per tenant. Buckets idle for longer than the idle TTL
// are evicted by Run, which resets that tenant to a full bucket the next time
// it is seen. That is a deliberate trade: memory stays bounded, and a tenant
// that was quiet for ten minutes was not near its limit anyway.
type Limiter struct {
	clock   clock.Clock
	idleTTL time.Duration

	mu      sync.Mutex
	entries map[string]*entry
}

func New(c clock.Clock, idleTTL time.Duration) *Limiter {
	return &Limiter{clock: c, idleTTL: idleTTL, entries: make(map[string]*entry)}
}

// Reserve tries to take cost tokens from tenant's bucket, creating it with the
// given rate and burst on first use.
func (l *Limiter) Reserve(tenant string, perSec float64, burst, cost int) (*Reservation, time.Duration, Outcome) {
	now := l.clock.Now()

	l.mu.Lock()
	e := l.entries[tenant]
	if e == nil {
		e = &entry{lim: rate.NewLimiter(rate.Limit(perSec), burst)}
		l.entries[tenant] = e
	}
	e.lastSeen = now
	lim := e.lim
	l.mu.Unlock()

	r := lim.ReserveN(now, cost)
	if !r.OK() {
		return nil, 0, TooLarge
	}
	if d := r.DelayFrom(now); d > 0 {
		r.CancelAt(now)
		return nil, d, Throttled
	}
	return &Reservation{r: r, clock: l.clock}, 0, Allowed
}

// Evict removes buckets that have been idle longer than the idle TTL and returns
// how many it removed.
func (l *Limiter) Evict() int {
	now := l.clock.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for k, e := range l.entries {
		if now.Sub(e.lastSeen) > l.idleTTL {
			delete(l.entries, k)
			n++
		}
	}
	return n
}

// Len is the number of tenants currently tracked.
func (l *Limiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}

// Run evicts idle buckets every interval until ctx is cancelled.
func (l *Limiter) Run(ctx context.Context, every time.Duration) {
	t := l.clock.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			l.Evict()
		}
	}
}
