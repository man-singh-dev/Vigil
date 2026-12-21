package store

import (
	"fmt"
	"sync"
)

// buffer holds events that could not be written, dropping the oldest when full so memory stays fixed
type buffer struct {
	mu    sync.Mutex
	docs  []eventDoc
	head  int
	count int
	lost  int64
}

func newBuffer(capacity int) *buffer {
	if capacity < 1 {
		panic(fmt.Sprintf("store: buffer capacity must be at least 1, got %d", capacity))
	}
	return &buffer{docs: make([]eventDoc, capacity)}
}

// push adds docs in order, overwriting the oldest when full because newer events matter more
func (b *buffer) push(docs []eventDoc) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, d := range docs {
		if b.count == len(b.docs) {
			b.docs[b.head] = d
			b.head = (b.head + 1) % len(b.docs)
			b.lost++
			continue
		}
		b.docs[(b.head+b.count)%len(b.docs)] = d
		b.count++
	}
}

// drain removes up to n docs, oldest first, into a new slice so callers never share the ring
func (b *buffer) drain(n int) []eventDoc {
	b.mu.Lock()
	defer b.mu.Unlock()
	n = min(n, b.count)
	if n <= 0 {
		return nil
	}
	out := make([]eventDoc, n)
	for i := range out {
		j := (b.head + i) % len(b.docs)
		out[i] = b.docs[j]
		// clear the slot so a drained doc's meta map can be garbage collected
		b.docs[j] = eventDoc{}
	}
	b.head = (b.head + n) % len(b.docs)
	b.count -= n
	return out
}

func (b *buffer) len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.count
}

func (b *buffer) dropped() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lost
}
