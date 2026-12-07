// Package chaos provides a harness for injecting network and clock faults
// into a running cluster, and for recording the resulting operation history
// for later consistency checking.
package chaos

import (
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/truetime"
)

// Harness injects chaos (network partitions and clock skew) into a running
// cluster. It is safe for concurrent use.
type Harness struct {
	transport *raft.InProcessTransport
}

// NewHarness returns a Harness that injects partitions through transport.
func NewHarness(transport *raft.InProcessTransport) *Harness {
	return &Harness{transport: transport}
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

// InjectSkew widens clock's uncertainty bound to d, simulating a node whose
// TrueTime uncertainty has grown (e.g. due to a slow or drifting local
// oscillator), then automatically reverts it back to whatever uncertainty
// clock had immediately before this call, after d — mirroring
// InjectPartition's auto-heal, on its own timer that does not block the
// caller.
//
// This used to leave the widened uncertainty in place forever: every
// subsequent commit-wait on that clock would keep paying the widened delay
// indefinitely, with no way back short of restarting the process — on the
// dashboard, one click of its Skew button permanently slowed every future
// PUT on that node (see Review Focus finding I4). Capturing and restoring
// the prior value (rather than hardcoding a revert to zero) means stacked
// or repeated skew injections against the same clock behave reasonably:
// the most recent call's revert restores what was in effect right before
// it, not an assumed baseline.
func (h *Harness) InjectSkew(clock *truetime.Clock, d time.Duration) {
	prevUncertainty := clock.Uncertainty()
	clock.SetUncertainty(d)
	time.AfterFunc(d, func() {
		clock.SetUncertainty(prevUncertainty)
	})
}
