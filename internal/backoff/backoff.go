// Package backoff computes retry delays: exponential growth with full jitter.
package backoff

import (
	"math/rand/v2"
	"time"
)

// Backoff produces delays of rand[0, min(Cap, Base*2^attempt)).
//
// Full jitter (a uniformly random delay, not the ceiling plus a bit) spreads
// out agents that all lost the same ingest at the same moment, so they do not
// come back as one synchronized wave.
//
// A Backoff holds no state, so one value can serve any number of goroutines as
// long as Rand can. The caller keeps the attempt counter and starts it at zero
// again after a success.
type Backoff struct {
	Base time.Duration
	Cap  time.Duration
	// Rand returns a number in [0, 1). The default is math/rand/v2, which is safe
	// for concurrent use. Tests inject a fixed value.
	Rand func() float64
}

// New returns a Backoff with the default random source.
func New(base, cap time.Duration) *Backoff {
	return &Backoff{Base: base, Cap: cap}
}

// Ceiling is the upper bound of the delay for the given attempt (0 is the
// first retry).
func (b *Backoff) Ceiling(attempt int) time.Duration {
	if b.Base <= 0 {
		return 0
	}
	d := b.Base
	// Double step by step so a large attempt cannot overflow.
	for i := 0; i < attempt && d < b.Cap; i++ {
		d *= 2
	}
	if d > b.Cap {
		d = b.Cap
	}
	return d
}

// Delay returns a random delay for the given attempt.
func (b *Backoff) Delay(attempt int) time.Duration {
	ceiling := b.Ceiling(attempt)
	if ceiling <= 0 {
		return 0
	}
	r := rand.Float64
	if b.Rand != nil {
		r = b.Rand
	}
	return time.Duration(r() * float64(ceiling))
}
