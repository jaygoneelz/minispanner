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
// oscillator). node identifies which cluster member clock belongs to, for
// callers that want to log or correlate injected faults; InjectSkew itself
// only needs the clock.
func (h *Harness) InjectSkew(node string, clock *truetime.Clock, d time.Duration) {
	clock.SetUncertainty(d)
}
