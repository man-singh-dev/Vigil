package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

type fakeWriter struct {
	mu      sync.Mutex
	batches [][]eventDoc
	err     error
	flushed chan int
}

func (f *fakeWriter) InsertEvents(_ context.Context, docs []eventDoc) error {
	f.mu.Lock()
	f.batches = append(f.batches, docs)
	f.mu.Unlock()
	select {
	case f.flushed <- len(docs):
	default:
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
	}{
		{name: "zero size", size: 0, interval: time.Second},
		{name: "zero interval", size: 1, interval: 0},
		{name: "negative interval", size: 1, interval: -time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("NewBatcher did not panic")
				}
			}()
			NewBatcher(&fakeWriter{}, tt.size, tt.interval)
		})
	}
}

func TestBatcherFlushBySize(t *testing.T) {
	f := &fakeWriter{flushed: make(chan int, 10)}
	b := NewBatcher(f, 3, time.Hour)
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
	b := NewBatcher(f, 100, 10*time.Millisecond)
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
	b := NewBatcher(f, 100, time.Hour)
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
	b := NewBatcher(f, 10, time.Millisecond)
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
	b := NewBatcher(&fakeWriter{}, 10, time.Hour)
	b.Start()
	closeBatcher(t, b)

	if b.Add(testEvent(0), fixedNow) {
		t.Error("Add after Close returned true")
	}
	closeBatcher(t, b)
}

func TestBatcherFailingWriter(t *testing.T) {
	f := &fakeWriter{err: errors.New("mongodb down"), flushed: make(chan int, 10)}
	b := NewBatcher(f, 2, time.Hour)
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
	b := NewBatcher(f, 7, time.Millisecond)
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
