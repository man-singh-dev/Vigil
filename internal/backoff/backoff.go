// Package backoff computes how long to wait before retrying a failed operation.
package backoff

import (
	"math/rand/v2"
	"time"
)

// Delay returns the wait before retry number attempt, counting from 0: base doubled
// once per attempt and capped at max, plus up to half of that as random jitter so
// clients that failed together don't retry together. It returns 0 if base or max is
// not positive.
func Delay(base, max time.Duration, attempt int) time.Duration {
	if base <= 0 || max <= 0 {
		return 0
	}
	d := base
	// Doubling in a loop instead of base<<attempt stops at the cap, so a large
	// attempt can't overflow into a negative duration.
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
