package gtimerwheel

import (
	"context"
	"sync"
	"time"

	"github.com/reoden/gTimerWheel/delayqueue"
)

// Clock is a function that returns the current time in milliseconds.
// Use WithClock to provide a custom clock (e.g., game server time).
// Defaults to time.Now().UnixMilli().
type Clock func() int64

// Option configures a TimerWheel.
type Option func(*TimerWheel)

func WithClock(clock Clock) Option {
	return func(t *TimerWheel) {
		t.clock = clock
	}
}

func WithTickerMode() Option {
	return func(tw *TimerWheel) {
		tw.tickerMode = true
	}
}

// TimerWheel is the public API for the hierarchical timing wheel.
// It manages task scheduling, the polling goroutine, and shutdown.
type TimerWheel struct {
	w      *Wheel
	tick   time.Duration
	sched  scheduler
	clock  Clock
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	tickerMode bool
}

// NewTimerWheel creates a new TimerWheel with the given tick duration and wheel size.
// tick is the base time resolution, wheelSize is the number of buckets per wheel.
// Use WithClock() to provide a custom time source.
// Use WithTickerMode() to witch from the default delay queue scheduler to a ticker scheduler.
func NewTimerWheel(tick time.Duration, wheelSize int64, opts ...Option) *TimerWheel {
	tickMs := int64(tick / time.Millisecond)
	if tickMs <= 0 {
		tickMs = 1
	}

	ctx, cancel := context.WithCancel(context.Background())

	t := &TimerWheel{
		tick:   tick,
		clock:  func() int64 { return time.Now().UnixMilli() },
		ctx:    ctx,
		cancel: cancel,
	}

	for _, opt := range opts {
		opt(t)
	}

	if t.tickerMode {
		t.sched = newTickerScheduler(tick, t.clock)
	} else {
		t.sched = newDelayQueueScheduler(delayqueue.Clock(t.clock))
	}

	wheel := newWheel(tickMs, wheelSize, t.clock(), t.sched)
	t.w = wheel

	return t
}

// Start starts the timer's polling goroutine.
func (t *TimerWheel) Start() {
	t.wg.Go(func() {
		t.sched.run(t.ctx, t.w, t.addEntry)
	})
}

// Stop stops the timer and waits for the polling goroutine to exit.
func (t *TimerWheel) Stop() {
	t.cancel()
	t.wg.Wait()
}

// AfterFunc schedules f to be called after delay d.
// Returns a TimerTask that can be used to cancel the scheduled call.
func (t *TimerWheel) AfterFunc(d time.Duration, f func()) *TimerTask {
	delayMs := int64(d / time.Millisecond)
	exp := t.clock() + delayMs

	task := newTimerTask(delayMs, f)
	entry := newTimerTaskEntry(task, exp)
	t.addEntry(entry)

	return task
}

func (t *TimerWheel) addEntry(entry *TimerTaskEntry) {
	if !t.w.add(entry) {
		// Entry already expired or cancelled.
		if !entry.cancelled() {
			f := entry.task.f
			entry.task.clearEntry(entry)
			putEntry(entry)
			go f()
		} else {
			putEntry(entry)
		}
	}
}
