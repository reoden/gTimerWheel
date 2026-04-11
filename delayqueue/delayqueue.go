package delayqueue

import (
	"context"
	"sync"
	"time"

	"github.com/reoden/gTimerWheel/pq"
)

type Delayed interface {
	Expiration() int64
}

// Clock is a function that returns the current time in milliseconds
type Clock func() int64

type DelayQueue struct {
	pq      *pq.PriorityQueue[Delayed]
	clock   Clock
	lock    sync.Mutex
	awake   chan struct{}
	maxWait time.Duration
}

// Option config a DelayQueue.
type Option func(*DelayQueue)

// WithMaxWait sets the max real-time sleep duration between clock re-check
func WithMaxWait(maxWait time.Duration) Option {
	return func(dq *DelayQueue) {
		dq.maxWait = maxWait
	}
}

func New(clock Clock, opts ...Option) *DelayQueue {
	dq := &DelayQueue{
		// Default maxWait bounds real-time sleep so that clock jumps
		// are detected even when the earliest item is far in the future.
		maxWait: time.Second,
		clock:   clock,
	}
	dq.pq = pq.New[Delayed](func(a, b Delayed) bool {
		return a.Expiration() < b.Expiration()
	})

	// The buffered channel (size 1) naturally deduplicates rapid signals.
	dq.awake = make(chan struct{}, 1)

	for _, opt := range opts {
		opt(dq)
	}
	return dq
}

// Offer: add a delayed item to queue
func (dq *DelayQueue) Offer(d Delayed) {
	dq.lock.Lock()
	dq.pq.Push(d)
	dq.lock.Unlock()

	// Always wake Poll so it can re-evaluate the queue head.
	// This is necessary because cancelled tasks may leave stale buckets
	// in the queue that block newer items from being processed.
	select {
	case dq.awake <- struct{}{}:
	default:
	}
}

// Poll waits for an expired item or until the context is done.
func (dq *DelayQueue) Poll(ctx context.Context) (Delayed, bool) {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		now := dq.clock()

		dq.lock.Lock()

		if !dq.pq.Empty() {
			item := dq.pq.Peek()
			exp := item.Val.Expiration()

			if exp <= now {
				// already expiration
				val := dq.pq.Pop().Val
				dq.lock.Unlock()
				return val, true
			}

			wait := time.Duration(exp-now) * time.Millisecond
			if dq.maxWait > 0 && dq.maxWait < wait {
				wait = dq.maxWait
			}

			dq.lock.Unlock()

			if timer == nil {
				timer = time.NewTimer(wait)
			} else {
				timer.Reset(wait)
			}

			select {
			case <-ctx.Done():
				return nil, false
			case <-timer.C:
				// re-check
			case <-dq.awake:
				// New item may have arrived with earlier expiration.
				// Drain the timer channel to safely reuse it.
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			}
		} else {
			dq.lock.Unlock()

			// empty queue. wait for a signal or context cancellation.
			select {
			case <-ctx.Done():
				return nil, false
			case <-dq.awake:
				// delayed item was offered. re-check
			}
		}
	}
}

func (dq *DelayQueue) Size() int {
	dq.lock.Lock()
	defer dq.lock.Unlock()
	return dq.pq.Len()
}

// Wake signals Poll to re-evaluate the queue head without adding a new item.
func (dq *DelayQueue) Wake() {
	select {
	case dq.awake <- struct{}{}:
	default:
	}
}
