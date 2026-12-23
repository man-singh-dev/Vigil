package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/backoff"
	"github.com/man-singh-dev/vigil/internal/breaker"
	"github.com/man-singh-dev/vigil/internal/model"
)

const (
	// flushTimeout bounds one write attempt so a stuck database can't stall the batcher forever
	flushTimeout = 5 * time.Second
	// flushRetryBase and flushRetryMax cap the wait between attempts so a long outage can't stretch one batch past the shutdown timeout
	flushRetryBase = 100 * time.Millisecond
	flushRetryMax  = 2 * time.Second
)

// errBreakerOpen means a batch went to the buffer without a write attempt because the breaker refused it
var errBreakerOpen = errors.New("circuit breaker open")

type eventWriter interface {
	InsertEvents(ctx context.Context, docs []eventDoc) (inserted, duplicates int, err error)
}

// BatcherConfig holds the limits and timings of a Batcher
type BatcherConfig struct {
	Size, Retries, BreakerThreshold, BufferSize int
	Interval, BreakerCooldown                   time.Duration
}

// Batcher collects events and writes them when a batch is full or the interval passes, whichever comes first
type Batcher struct {
	w           eventWriter
	size        int
	interval    time.Duration
	retries     int
	retryBase   time.Duration
	retryMax    time.Duration
	isRetryable func(error) bool
	breaker     *breaker.Breaker
	buf         *buffer
	maxBuffered int
	docs        chan eventDoc
	done        chan struct{}
	written     atomic.Int64
	duplicates  atomic.Int64
	failed      atomic.Int64
	retried     atomic.Int64
	buffered    atomic.Int64
	unsaved     atomic.Int64

	// ctx is cancelled when Close runs out of time so a retry wait ends at once
	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.RWMutex
	closed bool
}

// NewBatcher returns a Batcher that writes to w and keeps events in memory while the database is down; call Start before Add
func NewBatcher(w eventWriter, cfg BatcherConfig) *Batcher {
	if cfg.Size < 1 {
		panic(fmt.Sprintf("store: size must be at least 1, got %d", cfg.Size))
	}
	if cfg.Interval <= 0 {
		panic(fmt.Sprintf("store: interval must be positive, got %v", cfg.Interval))
	}
	if cfg.Retries < 0 {
		panic(fmt.Sprintf("store: retries must be 0 or more, got %d", cfg.Retries))
	}
	if cfg.BreakerThreshold < 1 {
		panic(fmt.Sprintf("store: breaker threshold must be at least 1, got %d", cfg.BreakerThreshold))
	}
	if cfg.BreakerCooldown <= 0 {
		panic(fmt.Sprintf("store: breaker cooldown must be positive, got %v", cfg.BreakerCooldown))
	}
	if cfg.BufferSize < 1 {
		panic(fmt.Sprintf("store: buffer size must be at least 1, got %d", cfg.BufferSize))
	}
	onChange := func(from, to breaker.State) {
		slog.Warn("circuit breaker changed", "from", from.String(), "to", to.String())
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Batcher{
		w:           w,
		size:        cfg.Size,
		interval:    cfg.Interval,
		retries:     cfg.Retries,
		retryBase:   flushRetryBase,
		retryMax:    flushRetryMax,
		isRetryable: IsRetryable,
		breaker:     breaker.New(cfg.BreakerThreshold, cfg.BreakerCooldown, time.Now, onChange),
		buf:         newBuffer(cfg.BufferSize),
		// events already in the channel or in the current batch still reach the buffer after the gate closes
		maxBuffered: cfg.BufferSize - cfg.Size - cfg.Size,
		docs:        make(chan eventDoc, cfg.Size),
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
					_ = b.flush(batch, true)
				}
				b.drainAll()
				b.unsaved.Store(int64(b.buf.len()))
				return
			}
			batch = append(batch, doc)
			if len(batch) >= b.size {
				if b.flush(batch, true) == nil {
					_ = b.drainOne()
				}
				batch = make([]eventDoc, 0, b.size)
			}
		case <-ticker.C:
			if len(batch) > 0 {
				_ = b.flush(batch, true)
				batch = make([]eventDoc, 0, b.size)
			}
			_ = b.drainOne()
		}
	}
}

// drainOne flushes at most one batch from the buffer so catching up can't starve new events
func (b *Batcher) drainOne() error {
	batch := b.buf.drain(b.size)
	if len(batch) == 0 {
		return nil
	}
	return b.flush(batch, false)
}

// drainAll leaves the breaker check to flush because asking twice would waste the single trial call after a cooldown
func (b *Batcher) drainAll() {
	for b.buf.len() > 0 && b.ctx.Err() == nil {
		if errors.Is(b.drainOne(), errBreakerOpen) {
			return
		}
	}
}

// flush writes batch or moves it to the buffer; resending the same documents is safe because duplicates count as stored
func (b *Batcher) flush(batch []eventDoc, isNew bool) error {
	for attempt := 0; ; attempt++ {
		if !b.breaker.Allow() {
			b.keep(batch, isNew)
			return errBreakerOpen
		}
		if attempt > 0 {
			b.retried.Add(1)
		}

		inserted, duplicates, err := b.insert(batch)
		if err == nil {
			b.breaker.Success()
			b.written.Add(int64(inserted))
			b.duplicates.Add(int64(duplicates))
			return nil
		}
		if !b.isRetryable(err) {
			// the database answered, so a trial call must be settled or the breaker would refuse every later call
			if b.breaker.State() == breaker.HalfOpen {
				b.breaker.Success()
			}
			b.failed.Add(int64(len(batch)))
			slog.Error("flush events failed", "batch_size", len(batch), "attempts", attempt+1, "err", err)
			return err
		}

		b.breaker.Failure()
		if attempt >= b.retries || !b.wait(attempt) {
			b.keep(batch, isNew)
			slog.Warn("flush events postponed", "batch_size", len(batch), "attempts", attempt+1, "err", err)
			return err
		}
	}
}

// keep counts only new batches so an event that returns to the buffer is not counted twice
func (b *Batcher) keep(batch []eventDoc, isNew bool) {
	b.buf.push(batch)
	if isNew {
		b.buffered.Add(int64(len(batch)))
	}
}

func (b *Batcher) insert(batch []eventDoc) (inserted, duplicates int, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	return b.w.InsertEvents(ctx, batch)
}

// wait sleeps before the next attempt and returns false if the Batcher is told to give up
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

// Add blocks while the buffer is full so a slow database pushes back on the workers; it returns false once the Batcher is closed
func (b *Batcher) Add(ev model.Event, receivedAt time.Time) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return false
	}
	b.docs <- toDoc(ev, receivedAt)
	return true
}

// Close stops accepting events and waits for the final flush; if ctx ends first, a retry wait in progress is abandoned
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

// Written returns how many new events MongoDB has confirmed as inserted
func (b *Batcher) Written() int64 { return b.written.Load() }

// Duplicates returns how many events were already stored, by an earlier request or by a write attempt whose reply was lost
func (b *Batcher) Duplicates() int64 { return b.duplicates.Load() }

// Failed returns how many events were rejected by the database with an error that a retry can't fix
func (b *Batcher) Failed() int64 { return b.failed.Load() }

// Retries returns how many times a failed batch was tried again
func (b *Batcher) Retries() int64 { return b.retried.Load() }

// Buffered returns how many events have entered the buffer, counting each event once
func (b *Batcher) Buffered() int64 { return b.buffered.Load() }

// Dropped returns how many events were lost because the buffer was full
func (b *Batcher) Dropped() int64 { return b.buf.dropped() }

// BufferLen returns how many events are waiting in the buffer now
func (b *Batcher) BufferLen() int { return b.buf.len() }

// BreakerState returns the name of the circuit breaker's current state
func (b *Batcher) BreakerState() string { return b.breaker.State().String() }

// AcceptingEvents reports whether a new event would still fit in the buffer if MongoDB stays down
func (b *Batcher) AcceptingEvents() bool {
	return b.breaker.State() == breaker.Closed || b.buf.len() <= b.maxBuffered
}

// Unsaved returns how many events were still in the buffer when the Batcher stopped; it is 0 until then
func (b *Batcher) Unsaved() int64 { return b.unsaved.Load() }
