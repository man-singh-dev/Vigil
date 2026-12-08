package ingest

import (
	"context"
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
