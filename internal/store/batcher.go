package store

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

// flushTimeout bounds one write so a stuck database can't stall the batcher forever.
const flushTimeout = 5 * time.Second

type eventWriter interface {
	InsertEvents(ctx context.Context, docs []eventDoc) error
}

// Batcher collects events and writes them in batches, when a batch is full or the interval passes, whichever comes first.
type Batcher struct {
	w        eventWriter
	size     int
	interval time.Duration
	docs     chan eventDoc
	done     chan struct{}
	written  atomic.Int64
	failed   atomic.Int64

	mu     sync.RWMutex
	closed bool
}

// NewBatcher returns a Batcher that writes to w. Call Start before Add
func NewBatcher(w eventWriter, size int, interval time.Duration) *Batcher {
	if size < 1 {
		panic(fmt.Sprintf("store: size must be at least 1, got %d", size))
	}
	if interval <= 0 {
		panic(fmt.Sprintf("store: interval must be positive, got %v", interval))
	}
	return &Batcher{
		w:        w,
		size:     size,
		interval: interval,
		docs:     make(chan eventDoc, size),
		done:     make(chan struct{}),
	}
}

// Start runs the flush loop in a new goroutine
func (b *Batcher) Start() {
	go b.run()
}

func (b *Batcher) run() {
	defer close(b.done)
	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()

	batch := make([]eventDoc, 0, b.size)
	for {
		select {
		case doc, ok := <-b.docs:
			if !ok {
				if len(batch) > 0 {
					b.flush(batch)
				}
				return
			}
			batch = append(batch, doc)
			if len(batch) >= b.size {
				b.flush(batch)
				batch = make([]eventDoc, 0, b.size)
			}
		case <-ticker.C:
			if len(batch) > 0 {
				b.flush(batch)
				batch = make([]eventDoc, 0, b.size)
			}
		}
	}
}

func (b *Batcher) flush(batch []eventDoc) {
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	if err := b.w.InsertEvents(ctx, batch); err != nil {
		b.failed.Add(int64(len(batch)))
		slog.Error("flush events failed", "batch_size", len(batch), "err", err)
		return
	}
	b.written.Add(int64(len(batch)))
}

// Add queues ev for writing, blocking while the buffer is full so a slow database pushes back on the workers. It returns false once the Batcher is closed.
func (b *Batcher) Add(ev model.Event, receivedAt time.Time) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return false
	}
	b.docs <- toDoc(ev, receivedAt)
	return true
}

// Close stops accepting events and waits until everything queued is flushed or ctx is done.
func (b *Batcher) Close(ctx context.Context) error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.docs)
	}
	b.mu.Unlock()

	select {
	case <-b.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Written returns how many events have been written successfully
func (b *Batcher) Written() int64 { return b.written.Load() }

// Failed returns how many events were dropped because their batch failed to write
func (b *Batcher) Failed() int64 { return b.failed.Load() }
