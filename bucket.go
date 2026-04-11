package main

import (
	"sync"
	"sync/atomic"
)

// Bucket is a doubly-linked list of TimerTaskEntry nodes.
// It represents one slot in the timing wheel and implements the Delayed interface
// so it can be inserted into the delay queue.
type Bucket struct {
	mu         sync.Mutex
	root       TimerTaskEntry // sential node
	expiration atomic.Int64
}

func newBucket(exp int64) *Bucket {
	b := &Bucket{}
	b.expiration.Store(-1)
	b.root.nxt = &b.root
	b.root.prev = &b.root
	return b
}

func (b *Bucket) Expiration() int64 {
	return b.expiration.Load()
}

// SetExpiration sets the bucket's expiration time.
// returns true if the expiration is changed (bucket need to be re-inserted into the delay queue)
func (b *Bucket) SetExpiration(exp int64) bool {
	return b.expiration.Swap(exp) != exp
}

// Add appends a timer task entry to this bucket (doubly-linked list)
func (b *Bucket) Add(entry *TimerTaskEntry) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if entry.bucket != nil && entry.bucket != b {
		entry.remove()
	}

	entry.bucket = b
	tail := b.root.prev
	entry.prev = tail
	entry.nxt = &b.root
	tail.nxt = entry
	b.root.prev = entry
}

// Remove removes a timer task entry from this bucket.
func (b *Bucket) Remove(entry *TimerTaskEntry) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if entry.bucket == b {
		entry.prev.nxt = entry.nxt
		entry.nxt.prev = entry.prev
		entry.bucket = nil
		entry.prev = nil
		entry.nxt = nil
	}
}

// Flush removes all entries from this bucket and calls the reinsert function for each.
// This is used when advancing the timing wheel — entries are moved to a lower-level wheel or executed.
func (b *Bucket) Flush(reinsert func(*TimerTaskEntry)) {
	b.mu.Lock()
	defer b.mu.Unlock()

	entry := b.root.nxt
	for entry != &b.root {
		next := entry.nxt

		// Unlink from this bucket.
		entry.prev = nil
		entry.nxt = nil
		entry.bucket = nil

		reinsert(entry)

		entry = next
	}

	// Reset sentinel.
	b.root.prev = &b.root
	b.root.nxt = &b.root
	b.expiration.Store(-1)
}
