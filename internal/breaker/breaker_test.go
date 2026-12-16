package breaker

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	threshold = 3
	cooldown  = 10 * time.Second
)

var fixedNow = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

type fakeClock struct {
	t time.Time
}

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestBreaker() (*Breaker, *fakeClock) {
	c := &fakeClock{t: fixedNow}
	return New(threshold, cooldown, c.now, nil), c
}

func failN(b *Breaker, n int) {
	for range n {
		b.Failure()
	}
}

func TestNewPanics(t *testing.T) {
	now := func() time.Time { return fixedNow }
	tests := []struct {
		name      string
		threshold int
		cooldown  time.Duration
		now       func() time.Time
	}{
		{name: "zero threshold", threshold: 0, cooldown: time.Second, now: now},
		{name: "zero cooldown", threshold: 1, cooldown: 0, now: now},
		{name: "negative cooldown", threshold: 1, cooldown: -time.Second, now: now},
		{name: "nil clock", threshold: 1, cooldown: time.Second, now: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("New did not panic")
				}
			}()
			New(tt.threshold, tt.cooldown, tt.now, nil)
		})
	}
}

func TestStateString(t *testing.T) {
	tests := []struct {
		state State
		want  string
	}{
		{Closed, "closed"},
		{Open, "open"},
		{HalfOpen, "half-open"},
		{State(7), "State(7)"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.state.String(); got != tt.want {
				t.Errorf("String() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestBreakerStartsClosed(t *testing.T) {
	b, _ := newTestBreaker()
	if got := b.State(); got != Closed {
		t.Errorf("State = %v, want %v", got, Closed)
	}
	if !b.Allow() {
		t.Error("Allow = false on a new breaker")
	}
}

func TestBreakerCountsConsecutiveFailures(t *testing.T) {
	tests := []struct {
		name      string
		ops       string
		wantState State
	}{
		{name: "one below threshold", ops: "ff", wantState: Closed},
		{name: "success resets the count", ops: "ffsff", wantState: Closed},
		{name: "threshold reached", ops: "fff", wantState: Open},
		{name: "threshold after a reset", ops: "ffsfff", wantState: Open},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, _ := newTestBreaker()
			for _, op := range tt.ops {
				if op == 'f' {
					b.Failure()
				} else {
					b.Success()
				}
			}
			if got := b.State(); got != tt.wantState {
				t.Errorf("State = %v, want %v", got, tt.wantState)
			}
		})
	}
}

func TestBreakerOpenUntilCooldown(t *testing.T) {
	b, c := newTestBreaker()
	failN(b, threshold)

	if b.Allow() {
		t.Error("Allow = true right after opening")
	}
	c.advance(cooldown - time.Nanosecond)
	if b.Allow() {
		t.Error("Allow = true just before the cooldown ended")
	}
	if got := b.State(); got != Open {
		t.Fatalf("State = %v, want %v", got, Open)
	}

	c.advance(time.Nanosecond)
	if !b.Allow() {
		t.Fatal("first Allow after the cooldown = false, want the trial call")
	}
	if got := b.State(); got != HalfOpen {
		t.Errorf("State = %v, want %v", got, HalfOpen)
	}
	if b.Allow() {
		t.Error("second Allow in half-open = true, want false while the trial is in flight")
	}
}

func TestBreakerHalfOpenOutcome(t *testing.T) {
	t.Run("success closes", func(t *testing.T) {
		b, c := newTestBreaker()
		failN(b, threshold)
		c.advance(cooldown)
		b.Allow()

		b.Success()
		if got := b.State(); got != Closed {
			t.Errorf("State = %v, want %v", got, Closed)
		}
		if !b.Allow() {
			t.Error("Allow = false after closing")
		}
	})

	t.Run("failure reopens for a full cooldown", func(t *testing.T) {
		b, c := newTestBreaker()
		failN(b, threshold)
		c.advance(cooldown)
		b.Allow()

		c.advance(3 * time.Second)
		b.Failure()
		if got := b.State(); got != Open {
			t.Fatalf("State = %v, want %v", got, Open)
		}
		c.advance(cooldown - time.Nanosecond)
		if b.Allow() {
			t.Error("Allow = true before a full cooldown from the failed trial")
		}
		c.advance(time.Nanosecond)
		if !b.Allow() {
			t.Error("Allow = false after a full cooldown from the failed trial")
		}
	})
}

func TestBreakerOnChange(t *testing.T) {
	type change struct{ from, to State }
	var got []change
	c := &fakeClock{t: fixedNow}
	var b *Breaker
	b = New(threshold, cooldown, c.now, func(from, to State) {
		// Calling back into the breaker would deadlock if onChange ran under the lock.
		if s := b.State(); s != to {
			t.Errorf("State() in onChange = %v, want %v", s, to)
		}
		got = append(got, change{from, to})
	})

	b.Success()
	failN(b, threshold)
	failN(b, 2)
	c.advance(cooldown)
	b.Allow()
	b.Failure()
	c.advance(cooldown)
	b.Allow()
	b.Success()

	want := []change{
		{Closed, Open},
		{Open, HalfOpen},
		{HalfOpen, Open},
		{Open, HalfOpen},
		{HalfOpen, Closed},
	}
	if !slices.Equal(got, want) {
		t.Errorf("changes = %v, want %v", got, want)
	}
}

func TestBreakerOneTrialCall(t *testing.T) {
	const goroutines = 50
	b, c := newTestBreaker()
	failN(b, threshold)
	c.advance(cooldown)

	var allowed atomic.Int64
	var wg sync.WaitGroup
	begin := make(chan struct{})
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-begin
			if b.Allow() {
				allowed.Add(1)
			}
		}()
	}
	close(begin)
	wg.Wait()

	if got := allowed.Load(); got != 1 {
		t.Errorf("%d goroutines got the trial call, want exactly 1", got)
	}
	if got := b.State(); got != HalfOpen {
		t.Errorf("State = %v, want %v", got, HalfOpen)
	}
}

func TestBreakerConcurrentUse(t *testing.T) {
	const (
		goroutines = 20
		perG       = 200
	)
	var changes atomic.Int64
	// Threshold 1 makes the first Failure always open the breaker, whatever the
	// scheduling. The real clock with a tiny cooldown lets it go half-open during the run.
	b := New(1, time.Microsecond, time.Now, func(from, to State) { changes.Add(1) })

	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perG {
				switch (g + i) % 3 {
				case 0:
					b.Allow()
				case 1:
					b.Success()
				case 2:
					b.Failure()
				}
				_ = b.State()
			}
		}()
	}
	wg.Wait()

	if got := b.State(); got < Closed || got > HalfOpen {
		t.Errorf("State = %v, want a valid state", got)
	}
	if changes.Load() == 0 {
		t.Error("no state changes happened, so the test exercised nothing")
	}
}
