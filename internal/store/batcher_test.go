package store

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/man-singh-dev/vigil/internal/breaker"
	"github.com/man-singh-dev/vigil/internal/model"
)

// fakeWriter records every call and returns err for the first failFirst calls, or for every call when failFirst is 0; each successful call reports duplicates
type fakeWriter struct {
	mu         sync.Mutex
	batches    [][]eventDoc
	err        error
	failFirst  int
	duplicates int
	flushed    chan int
}

func (f *fakeWriter) InsertEvents(_ context.Context, docs []eventDoc) (int, int, error) {
	f.mu.Lock()
	f.batches = append(f.batches, docs)
	calls := len(f.batches)
	err := f.err
	f.mu.Unlock()
	select {
	case f.flushed <- len(docs):
	default:
	}
	if err != nil && (f.failFirst == 0 || calls <= f.failFirst) {
		return 0, 0, err
	}
	return len(docs) - f.duplicates, f.duplicates, nil
}

func (f *fakeWriter) recover() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = nil
}

func (f *fakeWriter) sizes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []int
	for _, b := range f.batches {
		out = append(out, len(b))
	}
	return out
}

var fixedNow = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func testEvent(i int) model.Event {
	return model.Event{EventID: fmt.Sprintf("evt-%d", i), CameraID: "cam-1", Type: "motion_detected", TS: fixedNow}
}

// testConfig returns a valid BatcherConfig whose breaker stays closed unless a test lowers the threshold
func testConfig(size int, interval time.Duration, retries int) BatcherConfig {
	return BatcherConfig{
		Size: size, Interval: interval, Retries: retries,
		BreakerThreshold: 1000, BreakerCooldown: 20 * time.Millisecond, BufferSize: 1000,
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !cond() {
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for %s", what)
		case <-tick.C:
		}
	}
}

func closeBatcher(t *testing.T, b *Batcher) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestNewBatcherPanics(t *testing.T) {
	tests := []struct {
		name   string
		change func(c *BatcherConfig)
	}{
		{name: "zero size", change: func(c *BatcherConfig) { c.Size = 0 }},
		{name: "zero interval", change: func(c *BatcherConfig) { c.Interval = 0 }},
		{name: "negative interval", change: func(c *BatcherConfig) { c.Interval = -time.Second }},
		{name: "negative retries", change: func(c *BatcherConfig) { c.Retries = -1 }},
		{name: "zero breaker threshold", change: func(c *BatcherConfig) { c.BreakerThreshold = 0 }},
		{name: "zero breaker cooldown", change: func(c *BatcherConfig) { c.BreakerCooldown = 0 }},
		{name: "zero buffer size", change: func(c *BatcherConfig) { c.BufferSize = 0 }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig(1, time.Second, 0)
			tt.change(&cfg)
			defer func() {
				if recover() == nil {
					t.Error("NewBatcher did not panic")
				}
			}()
			NewBatcher(&fakeWriter{}, cfg)
		})
	}
}

func TestBatcherFlush(t *testing.T) {
	tests := []struct {
		name      string
		size      int
		interval  time.Duration
		events    int
		waitFlush bool
		wantSizes []int
	}{
		{name: "by size", size: 3, interval: time.Hour, events: 4, wantSizes: []int{3, 1}},
		{name: "by time", size: 100, interval: 10 * time.Millisecond, events: 2, waitFlush: true, wantSizes: []int{2}},
		{name: "on close", size: 100, interval: time.Hour, events: 2, wantSizes: []int{2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeWriter{flushed: make(chan int, 10)}
			b := NewBatcher(f, testConfig(tt.size, tt.interval, 0))
			b.Start()

			for i := range tt.events {
				b.Add(testEvent(i), fixedNow)
			}
			if tt.waitFlush {
				select {
				case <-f.flushed:
				case <-time.After(5 * time.Second):
					t.Fatal("no flush after the interval")
				}
			}
			closeBatcher(t, b)

			if got := f.sizes(); !slices.Equal(got, tt.wantSizes) {
				t.Errorf("batch sizes = %v, want %v", got, tt.wantSizes)
			}
			if got := b.Written(); got != int64(tt.events) {
				t.Errorf("Written = %d, want %d", got, tt.events)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if got := f.batches[0][0].EventID; got != "evt-0" {
				t.Errorf("first batch was overwritten: doc 0 = %q, want evt-0", got)
			}
		})
	}
}

func TestBatcherNoEmptyFlushes(t *testing.T) {
	f := &fakeWriter{flushed: make(chan int, 10)}
	b := NewBatcher(f, testConfig(10, time.Millisecond, 0))
	b.Start()

	// about 50 ticks pass with nothing queued, so any flush is a failure
	select {
	case n := <-f.flushed:
		t.Fatalf("flush of %d docs with nothing added", n)
	case <-time.After(50 * time.Millisecond):
	}
	closeBatcher(t, b)

	if got := f.sizes(); len(got) != 0 {
		t.Errorf("batch sizes = %v, want none", got)
	}
}

func TestBatcherAddAfterClose(t *testing.T) {
	b := NewBatcher(&fakeWriter{}, testConfig(10, time.Hour, 0))
	b.Start()
	closeBatcher(t, b)

	if b.Add(testEvent(0), fixedNow) {
		t.Error("Add after Close returned true")
	}
	closeBatcher(t, b)
}

func TestBatcherConcurrentAdd(t *testing.T) {
	const (
		goroutines = 20
		perG       = 50
		total      = goroutines * perG
	)
	f := &fakeWriter{}
	b := NewBatcher(f, testConfig(7, time.Millisecond, 0))
	b.Start()

	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perG {
				if !b.Add(testEvent(g*perG+i), fixedNow) {
					t.Errorf("Add returned false before Close")
				}
			}
		}()
	}
	wg.Wait()
	closeBatcher(t, b)

	f.mu.Lock()
	seen := map[string]bool{}
	for _, batch := range f.batches {
		for _, d := range batch {
			seen[d.EventID] = true
		}
	}
	f.mu.Unlock()
	if len(seen) != total {
		t.Errorf("writer saw %d distinct events, want %d", len(seen), total)
	}
	if got := b.Written(); got != total {
		t.Errorf("Written = %d, want %d", got, total)
	}
}

func TestBatcherRetries(t *testing.T) {
	errTemporary := errors.New("temporary")
	tests := []struct {
		name           string
		retries        int
		failFirst      int
		duplicates     int
		retryable      bool
		wantCalls      int
		wantWritten    int64
		wantDuplicates int64
		wantFailed     int64
		wantUnsaved    int64
		wantRetries    int64
	}{
		{name: "fails twice then succeeds", retries: 3, failFirst: 2, retryable: true, wantCalls: 3, wantWritten: 3, wantRetries: 2},
		{name: "retry finds duplicates", retries: 3, failFirst: 1, duplicates: 2, retryable: true, wantCalls: 2, wantWritten: 1, wantDuplicates: 2, wantRetries: 1},
		{name: "out of retries", retries: 2, retryable: true, wantCalls: 3, wantUnsaved: 3, wantRetries: 2},
		{name: "not retryable", retries: 3, retryable: false, wantCalls: 1, wantFailed: 3},
		{name: "zero retries", retries: 0, retryable: true, wantCalls: 1, wantUnsaved: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeWriter{err: errTemporary, failFirst: tt.failFirst, duplicates: tt.duplicates}
			cfg := testConfig(3, time.Hour, tt.retries)
			// the breaker opens on the last attempt so Close doesn't try the batch again
			cfg.BreakerThreshold, cfg.BreakerCooldown = tt.retries+1, time.Hour
			b := NewBatcher(f, cfg)
			b.retryBase, b.retryMax = time.Millisecond, time.Millisecond
			b.isRetryable = func(err error) bool { return tt.retryable && errors.Is(err, errTemporary) }
			b.Start()

			for i := range 3 {
				b.Add(testEvent(i), fixedNow)
			}
			closeBatcher(t, b)

			f.mu.Lock()
			defer f.mu.Unlock()
			if len(f.batches) != tt.wantCalls {
				t.Fatalf("writer called %d times, want %d", len(f.batches), tt.wantCalls)
			}
			for i, batch := range f.batches[1:] {
				if !reflect.DeepEqual(batch, f.batches[0]) {
					t.Errorf("attempt %d sent %v, want the same docs as attempt 1: %v", i+2, batch, f.batches[0])
				}
			}
			if got := b.Written(); got != tt.wantWritten {
				t.Errorf("Written = %d, want %d", got, tt.wantWritten)
			}
			if got := b.Duplicates(); got != tt.wantDuplicates {
				t.Errorf("Duplicates = %d, want %d", got, tt.wantDuplicates)
			}
			if got := b.Failed(); got != tt.wantFailed {
				t.Errorf("Failed = %d, want %d", got, tt.wantFailed)
			}
			if got := b.Unsaved(); got != tt.wantUnsaved {
				t.Errorf("Unsaved = %d, want %d", got, tt.wantUnsaved)
			}
			if got := b.Retries(); got != tt.wantRetries {
				t.Errorf("Retries = %d, want %d", got, tt.wantRetries)
			}
		})
	}
}

func TestBatcherCloseStopsRetryWait(t *testing.T) {
	const retryWait = 10 * time.Second
	f := &fakeWriter{err: context.DeadlineExceeded, flushed: make(chan int, 10)}
	b := NewBatcher(f, testConfig(1, time.Hour, 100))
	b.retryBase, b.retryMax = retryWait, retryWait
	b.Start()

	b.Add(testEvent(0), fixedNow)
	select {
	case <-f.flushed:
	case <-time.After(5 * time.Second):
		t.Fatal("no write attempt")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	start := time.Now()
	if err := b.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close = %v, want %v", err, context.DeadlineExceeded)
	}

	select {
	case <-b.done:
	case <-time.After(5 * time.Second):
		t.Fatal("batcher still waiting to retry after Close gave up")
	}
	if took := time.Since(start); took >= retryWait {
		t.Errorf("batcher stopped after %v, want well under the %v retry wait", took, retryWait)
	}
	if got := b.Unsaved(); got != 1 {
		t.Errorf("Unsaved = %d, want 1", got)
	}
}

func TestBatcherOutage(t *testing.T) {
	const total = 50
	f := &fakeWriter{err: context.DeadlineExceeded, failFirst: 8}
	cfg := testConfig(5, 5*time.Millisecond, 1)
	cfg.BreakerThreshold = 2
	b := NewBatcher(f, cfg)
	b.retryBase, b.retryMax = time.Millisecond, time.Millisecond
	b.Start()

	for i := range total {
		b.Add(testEvent(i), fixedNow)
	}
	waitFor(t, "every event to be written", func() bool { return b.Written() == total })
	closeBatcher(t, b)

	seen := map[string]bool{}
	for _, batch := range f.batches[f.failFirst:] {
		for _, d := range batch {
			seen[d.EventID] = true
		}
	}
	if len(seen) != total {
		t.Errorf("stored %d distinct events, want %d", len(seen), total)
	}
	if got := b.Buffered(); got < 1 || got > total {
		t.Errorf("Buffered = %d, want 1 to %d", got, total)
	}
	if b.Dropped() != 0 || b.Unsaved() != 0 {
		t.Errorf("Dropped = %d, Unsaved = %d, want 0 and 0", b.Dropped(), b.Unsaved())
	}
}

func TestBatcherOpenBreakerSkipsWriter(t *testing.T) {
	const total = 10
	f := &fakeWriter{err: context.DeadlineExceeded}
	cfg := testConfig(1, time.Millisecond, 0)
	cfg.BreakerThreshold, cfg.BreakerCooldown = 1, time.Hour
	b := NewBatcher(f, cfg)
	b.Start()

	for i := range total {
		b.Add(testEvent(i), fixedNow)
	}
	waitFor(t, "every event to be buffered", func() bool { return b.Buffered() == total })
	closeBatcher(t, b)

	if got := len(f.sizes()); got != 1 {
		t.Errorf("writer called %d times, want 1", got)
	}
	if got := b.Unsaved(); got != total {
		t.Errorf("Unsaved = %d, want %d", got, total)
	}
}

func TestBatcherBufferOverflow(t *testing.T) {
	const total = 100
	f := &fakeWriter{err: context.DeadlineExceeded}
	cfg := testConfig(5, 5*time.Millisecond, 0)
	cfg.BreakerThreshold, cfg.BufferSize = 1, 20
	b := NewBatcher(f, cfg)
	b.Start()

	for i := range total {
		b.Add(testEvent(i), fixedNow)
	}
	waitFor(t, "every event to be buffered", func() bool { return b.Buffered() == total })
	f.recover()
	waitFor(t, "the buffer to empty", func() bool { return b.Written()+b.Dropped() == total })
	closeBatcher(t, b)

	if got := b.Written() + b.Dropped(); got != total {
		t.Errorf("Written + Dropped = %d, want %d", got, total)
	}
	if b.Dropped() == 0 {
		t.Error("Dropped = 0, want more than 0")
	}
}

func TestBatcherNonRetryableError(t *testing.T) {
	const total = 3
	f := &fakeWriter{err: errors.New("bad document")}
	cfg := testConfig(1, time.Hour, 3)
	cfg.BreakerThreshold = 1
	b := NewBatcher(f, cfg)
	b.Start()

	for i := range total {
		b.Add(testEvent(i), fixedNow)
	}
	closeBatcher(t, b)

	if got := len(f.sizes()); got != total {
		t.Errorf("writer called %d times, want %d", got, total)
	}
	if got := b.Failed(); got != total {
		t.Errorf("Failed = %d, want %d", got, total)
	}
	if got := b.Buffered(); got != 0 {
		t.Errorf("Buffered = %d, want 0", got)
	}
	if got := b.breaker.State(); got != breaker.Closed {
		t.Errorf("breaker state = %v, want %v", got, breaker.Closed)
	}
}

func TestAcceptingEvents(t *testing.T) {
	tests := []struct {
		name     string
		open     bool
		buffered int
		want     bool
	}{
		{name: "breaker closed and buffer full", buffered: 20, want: true},
		{name: "breaker open and buffer past the high water mark", open: true, buffered: 13, want: false},
		{name: "breaker open and buffer mostly empty", open: true, buffered: 2, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig(4, time.Hour, 0)
			cfg.BreakerThreshold, cfg.BreakerCooldown, cfg.BufferSize = 1, time.Hour, 20
			b := NewBatcher(&fakeWriter{}, cfg)
			if tt.open {
				b.breaker.Failure()
			}
			b.buf.push(make([]eventDoc, tt.buffered))

			if got := b.AcceptingEvents(); got != tt.want {
				t.Errorf("AcceptingEvents = %v, want %v", got, tt.want)
			}
		})
	}
}
