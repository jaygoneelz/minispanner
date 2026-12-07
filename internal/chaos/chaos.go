// Package chaos provides a harness for injecting network and clock faults
// into a running cluster, and for recording the resulting operation history
// for later consistency checking.
package chaos

import (
	"sync"
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/truetime"
)

// Harness injects chaos (network partitions and clock skew) into a running
// cluster. It is safe for concurrent use.
type Harness struct {
	transport *raft.InProcessTransport

	skewMu sync.Mutex
	skews  map[*truetime.Clock]*skewState
}

// skewState tracks an active skew injection on one clock. baseline is the
// uncertainty from before the first of any overlapping injections; gen
// identifies the latest injection, whose timer alone may revert.
type skewState struct {
	baseline time.Duration
	gen      uint64
}

// NewHarness returns a Harness that injects partitions through transport.
func NewHarness(transport *raft.InProcessTransport) *Harness {
	return &Harness{transport: transport, skews: make(map[*truetime.Clock]*skewState)}
}

// InjectPartition partitions a and b immediately, then automatically heals
// them after d. The heal runs on its own timer and does not block the
// caller.
func (h *Harness) InjectPartition(a, b string, d time.Duration) {
	h.transport.Partition(a, b)
	time.AfterFunc(d, func() {
		h.transport.Heal(a, b)
	})
}

// InjectSkew widens clock's uncertainty to d, then reverts it after d. If
// another injection on the same clock is still active, the new one replaces
// it: the earlier timer becomes a no-op, and the clock reverts to the
// uncertainty it had before the first injection.
func (h *Harness) InjectSkew(clock *truetime.Clock, d time.Duration) {
	h.skewMu.Lock()
	st, active := h.skews[clock]
	if !active {
		st = &skewState{baseline: clock.Uncertainty()}
		h.skews[clock] = st
	}
	st.gen++
	gen := st.gen
	clock.SetUncertainty(d)
	h.skewMu.Unlock()

	time.AfterFunc(d, func() {
		h.skewMu.Lock()
		defer h.skewMu.Unlock()
		if cur, ok := h.skews[clock]; ok && cur == st && cur.gen == gen {
			clock.SetUncertainty(st.baseline)
			delete(h.skews, clock)
		}
	})
}
