// Package ingest queues incoming heartbeats and events for a pool of workers.
package ingest

import (
	"context"
	"fmt"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

// Job is one unit of work exactly one of Heartbeat or Event is set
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
}

// NewPool returns a Pool with the given worker count and queue capacity it panics if either is less than 1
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

// Start launches the workersthey stop when ctx is canceled
func (p *Pool) Start(ctx context.Context) {
	for range p.workers {
		go p.work(ctx)
	}
}

func (p *Pool) work(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-p.jobs:
			p.proc.Process(ctx, j)
		}
	}
}

// TrySubmit queues j without blocking It returns false if the queue is full so callers can reject the request instead of piling up goroutines
func (p *Pool) TrySubmit(j Job) bool {
	select {
	case p.jobs <- j:
		return true
	default:
		return false
	}
}

// Len returns the number of jobs waiting in the queue
func (p *Pool) Len() int { return len(p.jobs) }
// Cap returns the queue capacity
func (p *Pool) Cap() int { return cap(p.jobs) }
