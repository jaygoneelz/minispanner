// Package truetime provides a simulated TrueTime clock. Instead of a single
// timestamp, Now reports an interval [earliest, latest] that is guaranteed to
// contain the true time, mirroring the API Spanner builds commit-wait on.
package truetime

import (
	"sync"
	"time"
)

// Clock is a simulated TrueTime clock backed by the local wall clock. The
// uncertainty bound is adjustable so tests and chaos injection can widen or
// narrow the interval at runtime. A Clock is safe for concurrent use.
type Clock struct {
	mu          sync.RWMutex
	uncertainty time.Duration
}

// NewClock returns a Clock with zero uncertainty.
func NewClock() *Clock {
	return &Clock{}
}

// Now returns an interval [earliest, latest] around the current wall-clock
// time, extending uncertainty on each side.
func (c *Clock) Now() (earliest, latest time.Time) {
	c.mu.RLock()
	u := c.uncertainty
	c.mu.RUnlock()

	now := time.Now()
	return now.Add(-u), now.Add(u)
}

// SetUncertainty sets the half-width of the interval returned by Now. Negative
// values are treated as zero.
func (c *Clock) SetUncertainty(d time.Duration) {
	if d < 0 {
		d = 0
	}
	c.mu.Lock()
	c.uncertainty = d
	c.mu.Unlock()
}

// Uncertainty returns the clock's current uncertainty half-width, as last
// set by SetUncertainty (zero by default). It exists mainly for a caller
// that needs to widen uncertainty temporarily and restore the prior value
// afterward — see internal/chaos.Harness.InjectSkew.
func (c *Clock) Uncertainty() time.Duration {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.uncertainty
}
