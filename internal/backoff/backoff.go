// Package backoff computes how long to wait before retrying a failed operation
package backoff

import (
	"math/rand/v2"
	"time"
)

// Delay doubles base per attempt up to max and adds up to half again as jitter so clients that failed together don't retry together; it returns 0 if base or max is not positive
func Delay(base, max time.Duration, attempt int) time.Duration {
	if base <= 0 || max <= 0 {
		return 0
	}
	d := base
	// doubling in a loop instead of base<<attempt stops at the cap, so a large attempt can't overflow into a negative duration
	for range attempt {
		if d >= max/2 {
			d = max
			break
		}
		d *= 2
	}
	d = min(d, max)
	return d + rand.N(d/2+1)
}
