// Package cache provides the in-memory cache for query results.
package cache

import (
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
)

// New returns a concurrency-safe LRU holding at most size entries, each of which
// expires after ttl.
func New[K comparable, V any](size int, ttl time.Duration) *expirable.LRU[K, V] {
	return expirable.NewLRU[K, V](size, nil, ttl)
}
