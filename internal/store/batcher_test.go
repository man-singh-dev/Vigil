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

	"github.com/man-singh-dev/vigil/internal/model"
)

// fakeWriter records every call. It returns err for the first failFirst calls,
// or for every call when failFirst is 0.
type fakeWriter struct {
	mu        sync.Mutex
	batches   [][]eventDoc
	err       error
	failFirst int
	flushed   chan int
}

func (f *fakeWriter) InsertEvents(_ context.Context, docs []eventDoc) error {
	f.mu.Lock()
	f.batches = append(f.batches, docs)
	calls := len(f.batches)
	f.mu.Unlock()
	select {
	case f.flushed <- len(docs):
	default:
	}
	if f.failFirst > 0 && calls > f.failFirst {
		return nil
	}
	return f.err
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
		name     string
		size     int
		interval time.Duration
		retries  int
	}{
		{name: "zero size", size: 0, interval: time.Second},
		{name: "zero interval", size: 1, interval: 0},
		{name: "negative interval", size: 1, interval: -time.Second},
		{name: "negative retries", size: 1, interval: time.Second, retries: -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("NewBatcher did not panic")
				}
			}()
			NewBatcher(&fakeWriter{}, tt.size, tt.interval, tt.retries)
		})
	}
}

func TestBatcherFlushBySize(t *testing.T) {
	f := &fakeWriter{flushed: make(chan int, 10)}
	b := NewBatcher(f, 3, time.Hour, 0)
	b.Start()

	for i := range 3 {
		b.Add(testEvent(i), fixedNow)
	}
	select {
	case n := <-f.flushed:
		if n != 3 {
			t.Fatalf("first flush had %d docs, want 3", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no flush after the batch filled up")
	}

	b.Add(testEvent(3), fixedNow)
	closeBatcher(t, b)

	if got, want := f.sizes(), []int{3, 1}; !slices.Equal(got, want) {
		t.Errorf("batch sizes = %v, want %v", got, want)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if got := f.batches[0][0].EventID; got != "evt-0" {
		t.Errorf("first batch was overwritten: doc 0 = %q, want evt-0", got)
	}
}

func TestBatcherFlushByTime(t *testing.T) {
	f := &fakeWriter{flushed: make(chan int, 10)}
	b := NewBatcher(f, 100, 10*time.Millisecond, 0)
	b.Start()
	defer closeBatcher(t, b)

	b.Add(testEvent(0), fixedNow)
	b.Add(testEvent(1), fixedNow)

	select {
	case n := <-f.flushed:
		if n != 2 {
			t.Errorf("flush had %d docs, want 2", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no flush after the interval")
	}
}

func TestBatcherFlushOnClose(t *testing.T) {
	f := &fakeWriter{flushed: make(chan int, 10)}
	b := NewBatcher(f, 100, time.Hour, 0)
	b.Start()

	b.Add(testEvent(0), fixedNow)
	b.Add(testEvent(1), fixedNow)
	closeBatcher(t, b)

	if got, want := f.sizes(), []int{2}; !slices.Equal(got, want) {
		t.Errorf("batch sizes = %v, want %v", got, want)
	}
	if got := b.Written(); got != 2 {
		t.Errorf("Written = %d, want 2", got)
	}
}

func TestBatcherNoEmptyFlushes(t *testing.T) {
	f := &fakeWriter{flushed: make(chan int, 10)}
	b := NewBatcher(f, 10, time.Millisecond, 0)
	b.Start()

	// About 50 ticks pass with nothing queued; any flush is a failure.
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
	b := NewBatcher(&fakeWriter{}, 10, time.Hour, 0)
	b.Start()
	closeBatcher(t, b)

	if b.Add(testEvent(0), fixedNow) {
		t.Error("Add after Close returned true")
	}
	closeBatcher(t, b)
}

func TestBatcherFailingWriter(t *testing.T) {
	f := &fakeWriter{err: errors.New("mongodb down"), flushed: make(chan int, 10)}
	b := NewBatcher(f, 2, time.Hour, 0)
	b.Start()

	for i := range 3 {
		b.Add(testEvent(i), fixedNow)
	}
	closeBatcher(t, b)

	if got := b.Failed(); got != 3 {
		t.Errorf("Failed = %d, want 3", got)
	}
	if got := b.Written(); got != 0 {
		t.Errorf("Written = %d, want 0", got)
	}
}

func TestBatcherConcurrentAdd(t *testing.T) {
	const (
		goroutines = 20
		perG       = 50
		total      = goroutines * perG
	)
	f := &fakeWriter{}
	b := NewBatcher(f, 7, time.Millisecond, 0)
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
		name        string
		retries     int
		failFirst   int
		retryable   bool
		wantCalls   int
		wantWritten int64
		wantFailed  int64
		wantRetries int64
	}{
		{name: "fails twice then succeeds", retries: 3, failFirst: 2, retryable: true, wantCalls: 3, wantWritten: 3, wantRetries: 2},
		{name: "out of retries", retries: 2, retryable: true, wantCalls: 3, wantFailed: 3, wantRetries: 2},
		{name: "not retryable", retries: 3, retryable: false, wantCalls: 1, wantFailed: 3},
		{name: "zero retries", retries: 0, retryable: true, wantCalls: 1, wantFailed: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeWriter{err: errTemporary, failFirst: tt.failFirst}
			b := NewBatcher(f, 3, time.Hour, tt.retries)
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
			if got := b.Failed(); got != tt.wantFailed {
				t.Errorf("Failed = %d, want %d", got, tt.wantFailed)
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
	b := NewBatcher(f, 1, time.Hour, 100)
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
	if got := b.Failed(); got != 1 {
		t.Errorf("Failed = %d, want 1", got)
	}
}
