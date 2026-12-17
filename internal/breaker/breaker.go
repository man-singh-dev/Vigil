// Package breaker stops calls to a failing dependency for a cooldown, then lets one trial call through
package breaker

import (
	"fmt"
	"sync"
	"time"
)

// State is the position of a Breaker
type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return fmt.Sprintf("State(%d)", int(s))
	}
}

// Breaker opens after threshold failures in a row and stays open for cooldown; it is safe for concurrent use
type Breaker struct {
	threshold int
	cooldown  time.Duration
	now       func() time.Time
	onChange  func(from, to State)

	mu       sync.Mutex
	state    State
	failures int
	openedAt time.Time
}

// New returns a closed Breaker; onChange runs after the lock is released so it can call back into the Breaker without deadlocking
func New(threshold int, cooldown time.Duration, now func() time.Time, onChange func(from, to State)) *Breaker {
	if threshold < 1 {
		panic(fmt.Sprintf("breaker: threshold must be at least 1, got %d", threshold))
	}
	if cooldown <= 0 {
		panic(fmt.Sprintf("breaker: cooldown must be positive, got %v", cooldown))
	}
	if now == nil {
		panic("breaker: now must not be nil")
	}
	return &Breaker{threshold: threshold, cooldown: cooldown, now: now, onChange: onChange}
}

// Allow reports whether a call may go ahead; after the cooldown exactly one caller gets true as the trial call
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	switch b.state {
	case Closed:
		b.mu.Unlock()
		return true
	case Open:
		if b.now().Sub(b.openedAt) >= b.cooldown {
			b.state = HalfOpen
			b.mu.Unlock()
			b.notify(Open, HalfOpen)
			return true
		}
	}
	b.mu.Unlock()
	return false
}

// Success records a successful call and closes the Breaker
func (b *Breaker) Success() {
	b.mu.Lock()
	from := b.state
	b.state = Closed
	b.failures = 0
	b.mu.Unlock()
	b.notify(from, Closed)
}

// Failure opens the Breaker after threshold failures in a row, or at once if the trial call failed
func (b *Breaker) Failure() {
	b.mu.Lock()
	from := b.state
	switch b.state {
	case Closed:
		b.failures++
		if b.failures >= b.threshold {
			b.open()
		}
	case HalfOpen:
		b.open()
	}
	to := b.state
	b.mu.Unlock()
	b.notify(from, to)
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// open must be called with mu held
func (b *Breaker) open() {
	b.state = Open
	b.openedAt = b.now()
	b.failures = 0
}

func (b *Breaker) notify(from, to State) {
	if from != to && b.onChange != nil {
		b.onChange(from, to)
	}
}
