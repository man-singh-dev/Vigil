package store

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/backoff"
	"github.com/man-singh-dev/vigil/internal/model"
)

const (
	// flushTimeout bounds one write attempt so a stuck database can't stall the batcher forever.
	flushTimeout = 5 * time.Second
	// flushRetryBase and flushRetryMax bound the wait between attempts; the cap
	// keeps a long outage from stretching one batch past the shutdown timeout.
	flushRetryBase = 100 * time.Millisecond
	flushRetryMax  = 2 * time.Second
)

type eventWriter interface {
	InsertEvents(ctx context.Context, docs []eventDoc) error
}

// Batcher collects events and writes them in batches, when a batch is full or the interval passes, whichever comes first.
type Batcher struct {
	w           eventWriter
	size        int
	interval    time.Duration
	retries     int
	retryBase   time.Duration
	retryMax    time.Duration
	isRetryable func(error) bool
	docs        chan eventDoc
	done        chan struct{}
	written     atomic.Int64
	failed      atomic.Int64
	retried     atomic.Int64

	// ctx is cancelled when Close runs out of time, so a retry wait ends at once.
	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.RWMutex
	closed bool
}

// NewBatcher returns a Batcher that writes to w, retrying a failed batch up to
// retries times. Call Start before Add
func NewBatcher(w eventWriter, size int, interval time.Duration, retries int) *Batcher {
	if size < 1 {
		panic(fmt.Sprintf("store: size must be at least 1, got %d", size))
	}
	if interval <= 0 {
		panic(fmt.Sprintf("store: interval must be positive, got %v", interval))
	}
	if retries < 0 {
		panic(fmt.Sprintf("store: retries must be 0 or more, got %d", retries))
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Batcher{
		w:           w,
		size:        size,
		interval:    interval,
		retries:     retries,
		retryBase:   flushRetryBase,
		retryMax:    flushRetryMax,
		isRetryable: IsRetryable,
		docs:        make(chan eventDoc, size),
		done:        make(chan struct{}),
		ctx:         ctx,
		cancel:      cancel,
	}
}

// Start runs the flush loop in a new goroutine
func (b *Batcher) Start() {
	go b.run()
}

func (b *Batcher) run() {
	defer close(b.done)
	defer b.cancel()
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

// flush writes batch, retrying errors that may be temporary. Every attempt sends
// the same documents, which is safe because duplicates count as stored.
func (b *Batcher) flush(batch []eventDoc) {
	for attempt := 0; ; attempt++ {
		err := b.insert(batch)
		if err == nil {
			b.written.Add(int64(len(batch)))
			return
		}
		if attempt >= b.retries || !b.isRetryable(err) || !b.wait(attempt) {
			b.failed.Add(int64(len(batch)))
			slog.Error("flush events failed", "batch_size", len(batch), "attempts", attempt+1, "err", err)
			return
		}
		b.retried.Add(1)
	}
}

func (b *Batcher) insert(batch []eventDoc) error {
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	return b.w.InsertEvents(ctx, batch)
}

// wait sleeps before the next attempt and returns false if the Batcher is told to give up.
func (b *Batcher) wait(attempt int) bool {
	t := time.NewTimer(backoff.Delay(b.retryBase, b.retryMax, attempt))
	defer t.Stop()
	select {
	case <-b.ctx.Done():
		return false
	case <-t.C:
		return true
	}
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

// Close stops accepting events and waits until everything queued is flushed or
// ctx is done. If ctx ends first, any retry wait in progress is abandoned.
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
		b.cancel()
		return ctx.Err()
	}
}

// Written returns how many events have been written successfully
func (b *Batcher) Written() int64 { return b.written.Load() }

// Failed returns how many events were dropped because their batch failed to write
func (b *Batcher) Failed() int64 { return b.failed.Load() }

// Retries returns how many times a failed batch was tried again
func (b *Batcher) Retries() int64 { return b.retried.Load() }
