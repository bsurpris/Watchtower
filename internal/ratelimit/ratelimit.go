// Package ratelimit applies a token bucket per key, for example per tenant.
package ratelimit

import (
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/time/rate"
)

// Limiter holds one token bucket for each recently seen key.
type Limiter struct {
	limit rate.Limit
	burst int

	mu      sync.Mutex
	buckets *lru.Cache[string, *rate.Limiter]
}

// New allows each key perSecond events with bursts up to burst. At most maxKeys
// buckets are kept; a key that is evicted starts again with a full bucket.
func New(perSecond float64, burst, maxKeys int) (*Limiter, error) {
	buckets, err := lru.New[string, *rate.Limiter](maxKeys)
	if err != nil {
		return nil, err
	}
	return &Limiter{limit: rate.Limit(perSecond), burst: burst, buckets: buckets}, nil
}

// AllowN reports whether n events for key may happen now, and consumes them if so.
func (l *Limiter) AllowN(key string, n int) bool {
	l.mu.Lock()
	bucket, ok := l.buckets.Get(key)
	if !ok {
		bucket = rate.NewLimiter(l.limit, l.burst)
		l.buckets.Add(key, bucket)
	}
	l.mu.Unlock()

	return bucket.AllowN(time.Now(), n)
}
