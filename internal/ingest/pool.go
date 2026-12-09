package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

type Job struct {
	Heartbeat  *model.Heartbeat
	Event      *model.Event
	ReceivedAt time.Time
}

type Processor interface {
	Process(ctx context.Context, j Job)
}

type Pool struct {
	jobs    chan Job
	workers int
	proc    Processor
	wg      sync.WaitGroup
	panics  atomic.Int64

	mu     sync.RWMutex
	closed bool
}

func NewPool(workers, queueSize int, p Processor) *Pool {
	if workers < 1 {
		panic(fmt.Sprintf("ingest: workers must be at least 1, got %d", workers))
	}
	if queueSize < 1 {
		panic(fmt.Sprintf("ingest: queueSize must be at least 1, got %d", queueSize))
	}
	return &Pool{
		jobs:    make(chan Job, queueSize),
		workers: workers,
		proc:    p,
	}
}

func (p *Pool) Start(ctx context.Context) {
	p.wg.Add(p.workers)
	for range p.workers {
		go func() {
			defer p.wg.Done()
			p.work(ctx)
		}()
	}
}

func (p *Pool) work(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case j, ok := <-p.jobs:
			if !ok {
				return
			}
			p.process(ctx, j)
		}
	}
}

func (p *Pool) process(ctx context.Context, j Job) {
	defer func() {
		if r := recover(); r != nil {
			p.panics.Add(1)
			slog.Error("processor panicked", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	p.proc.Process(ctx, j)
}

func (p *Pool) TrySubmit(j Job) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return false
	}
	select {
	case p.jobs <- j:
		return true
	default:
		return false
	}
}

func (p *Pool) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.jobs)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Pool) Len() int { return len(p.jobs) }

func (p *Pool) Cap() int { return cap(p.jobs) }

func (p *Pool) Panics() int64 { return p.panics.Load() }
