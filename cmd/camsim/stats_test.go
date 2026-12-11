package main

import (
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	var oneToTen []time.Duration
	for i := 1; i <= 10; i++ {
		oneToTen = append(oneToTen, time.Duration(i)*time.Millisecond)
	}
	tests := []struct {
		name   string
		sorted []time.Duration
		p      float64
		want   time.Duration
	}{
		{"p50", oneToTen, 50, 5 * time.Millisecond},
		{"p90", oneToTen, 90, 9 * time.Millisecond},
		{"p99", oneToTen, 99, 10 * time.Millisecond},
		{"p100 is the max", oneToTen, 100, 10 * time.Millisecond},
		{"p0 is the min", oneToTen, 0, 1 * time.Millisecond},
		{"single value", []time.Duration{7 * time.Millisecond}, 99, 7 * time.Millisecond},
		{"empty", nil, 50, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := percentile(tt.sorted, tt.p); got != tt.want {
				t.Errorf("percentile(%v)=%v,want %v", tt.p, got, tt.want)
			}
		})
	}
}
