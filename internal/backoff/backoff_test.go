package backoff

import (
	"testing"
	"time"
)

func TestDelay(t *testing.T) {
	const (
		base = 100 * time.Millisecond
		max  = 2 * time.Second
	)
	tests := []struct {
		name    string
		base    time.Duration
		max     time.Duration
		attempt int
		wantMin time.Duration
		wantMax time.Duration
	}{
		{name: "first attempt", base: base, max: max, attempt: 0, wantMin: base, wantMax: base * 3 / 2},
		{name: "doubles per attempt", base: base, max: max, attempt: 2, wantMin: 4 * base, wantMax: 6 * base},
		{name: "capped at max", base: base, max: max, attempt: 10, wantMin: max, wantMax: max * 3 / 2},
		{name: "huge attempt does not overflow", base: base, max: max, attempt: 1000, wantMin: max, wantMax: max * 3 / 2},
		{name: "base above max", base: 5 * time.Second, max: max, attempt: 0, wantMin: max, wantMax: max * 3 / 2},
		{name: "zero base", base: 0, max: max, attempt: 3, wantMin: 0, wantMax: 0},
		{name: "negative base", base: -base, max: max, attempt: 1000, wantMin: 0, wantMax: 0},
		{name: "zero max", base: base, max: 0, attempt: 3, wantMin: 0, wantMax: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Jitter is random, so sample enough times to hit both ends of the range.
			for range 200 {
				got := Delay(tt.base, tt.max, tt.attempt)
				if got < tt.wantMin || got > tt.wantMax {
					t.Fatalf("Delay(%v, %v, %d) = %v, want between %v and %v", tt.base, tt.max, tt.attempt, got, tt.wantMin, tt.wantMax)
				}
			}
		})
	}
}

func TestDelayNeverExceedsCap(t *testing.T) {
	const max = 2 * time.Second
	for attempt := range 100 {
		if got := Delay(time.Millisecond, max, attempt); got > max*3/2 {
			t.Errorf("Delay at attempt %d = %v, want at most %v", attempt, got, max*3/2)
		}
	}
}
