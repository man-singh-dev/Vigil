package ingest

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

type processorFunc func(ctx context.Context, j Job)

func (f processorFunc) Process(ctx context.Context, j Job) { f(ctx, j) }

func TestPoolProcessesAllJobs(t *testing.T) {
	const n = 100
	processed := make(chan Job, n)
	p := NewPool(4, n, processorFunc(func(_ context.Context, j Job) {
		processed <- j
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)

	for i := range n {
		j := Job{Heartbeat: &model.Heartbeat{CameraID: "cam-1"}}
		if i%2 == 0 {
			j = Job{Event: &model.Event{EventID: "evt-1"}}
		}
		if !p.TrySubmit(j) {
			t.Fatalf("TrySubmit #%d returned false", i)
		}
	}

	for i := range n {
		select {
		case <-processed:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of %d jobs processed", i, n)
		}
	}
}

func TestTrySubmitFullQueue(t *testing.T) {
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	p := NewPool(1, 2, processorFunc(func(ctx context.Context, _ Job) {
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer close(release)
	p.Start(ctx)

	// Occupy the only worker so the queue itself can be filled exactly.
	if !p.TrySubmit(Job{}) {
		t.Fatal("first TrySubmit returned false")
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never picked up the first job")
	}

	for i := range 2 {
		if !p.TrySubmit(Job{}) {
			t.Fatalf("TrySubmit #%d returned false with room in the queue", i)
		}
	}
	if p.TrySubmit(Job{}) {
		t.Fatal("TrySubmit returned true on a full queue")
	}
	if got := p.Len(); got != 2 {
		t.Errorf("Len() = %d, want 2", got)
	}
}

func TestLenCap(t *testing.T) {
	p := NewPool(1, 3, processorFunc(func(context.Context, Job) {}))

	if got := p.Cap(); got != 3 {
		t.Errorf("Cap() = %d, want 3", got)
	}
	if got := p.Len(); got != 0 {
		t.Errorf("Len() = %d, want 0", got)
	}

	p.TrySubmit(Job{})
	p.TrySubmit(Job{})

	if got := p.Len(); got != 2 {
		t.Errorf("Len() after 2 submits = %d, want 2", got)
	}
}

func TestNewPoolPanics(t *testing.T) {
	tests := []struct {
		name      string
		workers   int
		queueSize int
	}{
		{"zero workers", 0, 10},
		{"negative workers", -1, 10},
		{"zero queue", 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("NewPool did not panic")
				}
			}()
			NewPool(tt.workers, tt.queueSize, processorFunc(func(context.Context, Job) {}))
		})
	}
}

func TestShutdownDrainsQueue(t *testing.T) {
	const n = 50
	var processed atomic.Int64
	p := NewPool(2, n, processorFunc(func(context.Context, Job) {
		time.Sleep(time.Millisecond)
		processed.Add(1)
	}))

	for range n {
		if !p.TrySubmit(Job{}) {
			t.Fatal("TrySubmit returned false before Shutdown")
		}
	}
	p.Start(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := processed.Load(); got != n {
		t.Errorf("processed %d jobs, want %d", got, n)
	}
}

func TestTrySubmitAfterShutdown(t *testing.T) {
	p := NewPool(1, 1, processorFunc(func(context.Context, Job) {}))
	p.Start(context.Background())

	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if p.TrySubmit(Job{}) {
		t.Error("TrySubmit returned true after Shutdown")
	}
}

func TestShutdownTwice(t *testing.T) {
	p := NewPool(1, 1, processorFunc(func(context.Context, Job) {}))
	p.Start(context.Background())

	for i := range 2 {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown #%d: %v", i+1, err)
		}
	}
}

func TestShutdownTimeout(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	p := NewPool(1, 1, processorFunc(func(context.Context, Job) {
		close(started)
		<-release
	}))
	p.Start(context.Background())
	p.TrySubmit(Job{})
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := p.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want %v", err, context.DeadlineExceeded)
	}

	close(release)
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown after release: %v", err)
	}
}

func TestTrySubmitDuringShutdown(t *testing.T) {
	var accepted, processed atomic.Int64
	p := NewPool(4, 10, processorFunc(func(context.Context, Job) {
		processed.Add(1)
	}))
	p.Start(context.Background())

	begin := make(chan struct{})
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-begin
			for range 100 {
				if p.TrySubmit(Job{}) {
					accepted.Add(1)
				}
			}
		}()
	}

	close(begin)
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	wg.Wait()

	// Every accepted job must have been drained before Shutdown returned.
	if a, got := accepted.Load(), processed.Load(); a != got {
		t.Errorf("accepted %d jobs but processed %d", a, got)
	}
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func TestProcessPanicKeepsWorkerAlive(t *testing.T) {
	logs := captureLogs(t)

	var processed []string
	p := NewPool(1, 5, processorFunc(func(_ context.Context, j Job) {
		if j.Heartbeat.CameraID == "cam-2" {
			panic("boom")
		}
		processed = append(processed, j.Heartbeat.CameraID)
	}))

	for _, id := range []string{"cam-0", "cam-1", "cam-2", "cam-3", "cam-4"} {
		p.TrySubmit(Job{Heartbeat: &model.Heartbeat{CameraID: id}})
	}
	p.Start(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	want := "cam-0,cam-1,cam-3,cam-4"
	if got := strings.Join(processed, ","); got != want {
		t.Errorf("processed = %s, want %s", got, want)
	}
	if got := p.Panics(); got != 1 {
		t.Errorf("Panics() = %d, want 1", got)
	}
	for _, s := range []string{"processor panicked", "panic=boom", "goroutine"} {
		if !strings.Contains(logs.String(), s) {
			t.Errorf("log missing %q:\n%s", s, logs)
		}
	}
}

func TestEveryJobPanics(t *testing.T) {
	captureLogs(t)

	const n = 10
	p := NewPool(2, n, processorFunc(func(context.Context, Job) {
		panic("boom")
	}))
	for range n {
		p.TrySubmit(Job{})
	}
	p.Start(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := p.Panics(); got != n {
		t.Errorf("Panics() = %d, want %d", got, n)
	}
}
