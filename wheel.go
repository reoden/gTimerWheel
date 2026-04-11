package gtimerwheel

import (
	"sync"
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
	sched   scheduler

	overflowWheel *Wheel
	mu            sync.Mutex
}

func newWheel(tick int64, wheelSize int64, startMs int64, sched scheduler) *Wheel {
	buckets := make([]*Bucket, wheelSize)
	for i := range wheelSize {
		buckets[i] = newBucket()
	}

	curTime := startMs - (startMs % tick) // truncate to tick boundary
	return &Wheel{
		tick:        tick,
		wheelSize:   wheelSize,
		currentTime: curTime,
		interval:    tick * wheelSize,
		buckets:     buckets,
		sched:       sched,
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
			w.sched.notify(bucket)
		} else {
			// bucket already in the delay queue with same expiration
			// but Poll may be sleeping on a state real-time timer.
			// wake it to re-evaluate
			w.sched.wakeup()
		}

		return true
	} else {
		w.mu.Lock()

		if w.overflowWheel == nil {
			w.overflowWheel = newWheel(w.interval, w.wheelSize, w.currentTime, w.sched)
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

// advanceAndFlush advances the clock and flushes all expired buckets at every level.
// Used by the ticker scheduler.
func (w *Wheel) advanceAndFlush(now int64, reinsert func(*TimerTaskEntry)) {
	w.mu.Lock()
	currentTime := now - (now % w.tick)
	if currentTime <= w.currentTime {
		w.mu.Unlock()
		return
	}
	w.currentTime = currentTime
	w.mu.Unlock()

	for _, bucket := range w.buckets {
		if exp := bucket.Expiration(); exp != -1 && exp <= currentTime {
			bucket.Flush(reinsert)
		}
	}

	// Propagate to overflow wheel.
	w.mu.Lock()
	overflow := w.overflowWheel
	w.mu.Unlock()

	if overflow != nil {
		overflow.advanceAndFlush(now, reinsert)
	}
}
