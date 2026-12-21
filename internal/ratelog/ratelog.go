// Package ratelog decides when a repeated log message may be printed again, so a
// failure that happens thousands of times a second logs once per interval.
package ratelog

import (
	"sync"
	"time"

	"watchtower/internal/clock"
)

const maxKeys = 1024

// Limiter allows each key at most once per interval.
type Limiter struct {
	clock clock.Clock
	every time.Duration

	mu   sync.Mutex
	last map[string]time.Time
}

func New(c clock.Clock, every time.Duration) *Limiter {
	return &Limiter{clock: c, every: every, last: make(map[string]time.Time)}
}

// Allow reports whether a message for key may be logged now.
func (l *Limiter) Allow(key string) bool {
	now := l.clock.Now()

	l.mu.Lock()
	defer l.mu.Unlock()
	if t, ok := l.last[key]; ok && now.Sub(t) < l.every {
		return false
	}
	if len(l.last) >= maxKeys {
		clear(l.last) // keys are few in practice; this only bounds a pathological caller
	}
	l.last[key] = now
	return true
}
