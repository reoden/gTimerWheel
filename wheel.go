package gtimerwheel

import (
	"sync"
	"time"

	"github.com/reoden/gTimerWheel/delayqueue"
)

// TimingWheel is a hierarchical timing wheel.
// Each wheel has a fixed number of buckets, each spanning a tick duration.
// When a task's delay exceeds the wheel's range, it overflows to a higher-level wheel.
type Wheel struct {
	tick        int64 // duration of a single tick in millisecond
	wheelSize   int64 // number of buckets in this wheel
	interval    int64 // tick * wheelSize total time range of this wheel
	currentTime int64 // current time truncated to tick boundary

	buckets []*Bucket
	dq      *delayqueue.DelayQueue

	overflowWheel *Wheel
	mu            sync.Mutex
}

func newWheel(tick int64, wheelSize int64, startMs int64) *Wheel {
	buckets := make([]*Bucket, wheelSize)
	for i := range wheelSize {
		buckets[i] = newBucket()
	}

	dq := delayqueue.New(func() int64 {
		return time.Now().UnixMilli()
	})
	curTime := startMs - (startMs % tick) // truncate to tick boundary
	return &Wheel{
		tick:        tick,
		wheelSize:   wheelSize,
		currentTime: curTime,
		interval:    tick * wheelSize,
		buckets:     buckets,
		dq:          dq,
	}
}

// add inserts a TimerTaskEntry into the appropriate bucket.
func (w *Wheel) add(entry *TimerTaskEntry) bool {
	exp := entry.expiration

	if entry.cancelled() {
		return false
	}

	w.mu.Lock()
	now := w.currentTime
	w.mu.Unlock()

	if exp < now+w.tick {
		// already expiration
		return false
	} else if exp < now+w.interval {
		// fits in this wheel.
		tickNum := exp / w.tick
		bucketIndex := tickNum % w.wheelSize
		bucket := w.buckets[bucketIndex]
		bucket.Add(entry)

		if bucket.SetExpiration(tickNum * w.tick) {
			// bucket expiration changed
			w.dq.Offer(bucket)
		} else {
			// bucket already in the delay queue with same expiration
			// but Poll may be sleeping on a state real-time timer.
			// wake it to re-evaluate
			w.dq.Wake()
		}

		return true
	} else {
		w.mu.Lock()

		if w.overflowWheel == nil {
			w.overflowWheel = newWheel(w.interval, w.wheelSize, w.currentTime)
		}

		w.mu.Unlock()
		return w.overflowWheel.add(entry)
	}
}

// advanceClock advances the timing wheel's current time.
// This is called when a bucket expires in the delay queue.
func (w *Wheel) advanceClock(exp int64) {
	if exp < w.currentTime+w.tick {
		return
	}
	w.currentTime = exp - (exp % w.tick)

	w.mu.Lock()
	overflow := w.overflowWheel
	w.mu.Unlock()

	if overflow != nil {
		overflow.advanceClock(w.currentTime)
	}
}
