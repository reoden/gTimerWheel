package gtimerwheel

import (
	"sync"
)

// TimerTask represents a task to be executed after a delay.
type TimerTask struct {
	mu    sync.Mutex
	entry *TimerTaskEntry
	delay int64 // millisecond
	f     func()
}

func newTimerTask(delay int64, fun func()) *TimerTask {
	return &TimerTask{
		delay: delay,
		f:     fun,
	}
}

// Cancel cancels the timer task so it will not be executed.
func (t *TimerTask) Cancel() {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.entry != nil {
		t.entry.remove()
		putEntry(t.entry)
		t.entry = nil
	}
}

// clearEntry clears the entry reference if it matches, without removing from bucket.
// Used after the entry has already been unlinked and is about to be pooled.
func (t *TimerTask) clearEntry(entry *TimerTaskEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.entry == entry {
		t.entry = nil
	}
}

func (t *TimerTask) setEntry(entry *TimerTaskEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.entry != nil && t.entry != entry {
		t.entry.remove()
	}
	t.entry = entry
}

func (t *TimerTask) getEntry() *TimerTaskEntry {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.entry
}
