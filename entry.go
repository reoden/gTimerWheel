package gtimerwheel

import "sync"

var entryPool = sync.Pool{
	New: func() any {
		return &TimerTaskEntry{}
	},
}

// TimerTaskEntry is a node in the bucket's doubly-linked list.
type TimerTaskEntry struct {
	expiration int64
	task       *TimerTask
	bucket     *Bucket
	prev       *TimerTaskEntry
	nxt        *TimerTaskEntry
}

// newTimerTaskEntry
func newTimerTaskEntry(task *TimerTask, expiration int64) *TimerTaskEntry {
	entry := entryPool.Get().(*TimerTaskEntry)
	entry.expiration = expiration
	entry.task = task
	entry.bucket = nil
	entry.prev = nil
	entry.nxt = nil
	task.setEntry(entry)
	return entry
}

// putEntry resets the entry and returns it to the pool.
func putEntry(entry *TimerTaskEntry) {
	entry.expiration = 0
	entry.task = nil
	entry.bucket = nil
	entry.prev = nil
	entry.nxt = nil

	entryPool.Put(entry)
}

// cancelled returns true if the entry is no longer associated with its task.
func (e *TimerTaskEntry) cancelled() bool {
	return e.task.getEntry() != e
}

// remove removes this entry from its bucket
func (e *TimerTaskEntry) remove() {
	b := e.bucket
	for b != nil {
		b.Remove(e)
		b = e.bucket
	}
}
