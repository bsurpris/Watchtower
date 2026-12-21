// Package collect gathers metrics the agent pulls itself, on a timer: host CPU,
// memory and disk.
package collect

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"watchtower/internal/agent/item"
	"watchtower/internal/clock"
	"watchtower/internal/ratelog"
)

// Collector gathers one batch of samples each time it is called.
//
// If part of the collection fails it returns what it did gather along with the
// error, so one broken disk does not hide the CPU numbers.
type Collector interface {
	// Name labels the source in logs and metrics.
	Name() string
	Collect(ctx context.Context) ([]item.Item, error)
}

// Runner calls each collector on its own ticker and emits what they return.
// Every collector has its own goroutine, so a slow or failing one cannot delay
// or stop the others.
type Runner struct {
	Collectors []Collector
	Interval   time.Duration
	Emitter    *item.Emitter
	Clock      clock.Clock
	Logger     *slog.Logger

	rl *ratelog.Limiter
}

// Run collects once immediately, which also primes collectors that need a
// previous reading, and then every Interval until ctx ends. It returns when all
// collector goroutines have stopped.
func (r *Runner) Run(ctx context.Context) {
	if r.Clock == nil {
		r.Clock = clock.Real{}
	}
	if r.Logger == nil {
		r.Logger = slog.New(slog.DiscardHandler)
	}
	r.rl = ratelog.New(r.Clock, time.Minute)

	var wg sync.WaitGroup
	for _, c := range r.Collectors {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.loop(ctx, c)
		}()
	}
	wg.Wait()
}

func (r *Runner) loop(ctx context.Context, c Collector) {
	tick := r.Clock.NewTicker(r.Interval)
	defer tick.Stop()

	for {
		r.once(ctx, c)
		select {
		case <-ctx.Done():
			return
		case <-tick.C():
		}
	}
}

func (r *Runner) once(ctx context.Context, c Collector) {
	items, err := r.safeCollect(ctx, c)
	if err != nil && r.rl.Allow("collect/"+c.Name()) {
		r.Logger.Warn("collector failed", "collector", c.Name(), "error", err.Error())
	}
	// Keep going when Emit refuses an item (shutdown): each refused item is
	// counted by Emit, and stopping at the first would leave the rest of this
	// collection neither delivered nor counted. Once ctx is done each refusal is
	// immediate, so this costs nothing.
	for _, it := range items {
		r.Emitter.Emit(ctx, c.Name(), it)
	}
}

// safeCollect turns a panic in a collector into an error, so it cannot take the
// whole agent down.
func (r *Runner) safeCollect(ctx context.Context, c Collector) (items []item.Item, err error) {
	defer func() {
		if p := recover(); p != nil {
			r.Logger.Error("collector panicked", "collector", c.Name(), "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
			items, err = nil, fmt.Errorf("panic: %v", p)
		}
	}()
	return c.Collect(ctx)
}
