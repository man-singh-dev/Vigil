// Package ingest queues incoming heartbeats and events for a pool of workers.
package ingest

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

// Job is one unit of work. Exactly one of Heartbeat or Event is set
type Job struct {
	Heartbeat  *model.Heartbeat
	Event      *model.Event
	ReceivedAt time.Time
}

// Processor handles jobs taken from the queue
type Processor interface {
	Process(ctx context.Context, j Job)
}

// Pool is a bounded job queue drained by a fixed number of workers
type Pool struct {
	jobs    chan Job
	workers int
	proc    Processor
	wg      sync.WaitGroup

	// mu makes TrySubmit's closed check and send atomic with respect to Shutdown's close, so a send can never hit a closed channel
	mu     sync.RWMutex
	closed bool
}

// NewPool returns a Pool with the given worker count and queue capacity. It panics if either is less than 1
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

// Start launches the workers. They exit when ctx is canceled (without draining)or after Shutdown, once the queue is empty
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
			p.proc.Process(ctx, j)
		}
	}
}

// TrySubmit queues j without blocking. It returns false if the queue is full or the pool is shut down so callers can reject the request instead of piling up goroutines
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

// Shutdown stops accepting jobs and waits for the workers to finish the queue It returns ctx.Err() if ctx expires first. It is safe to call more than once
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

// Len returns the number of jobs waiting in the queue
func (p *Pool) Len() int { return len(p.jobs) }

// Cap returns the queue capacity
func (p *Pool) Cap() int { return cap(p.jobs) }
