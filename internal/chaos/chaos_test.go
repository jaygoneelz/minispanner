package chaos

import (
	"testing"
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/truetime"
)

func newTestCluster(ids ...string) (map[string]*raft.RaftNode, *raft.InProcessTransport) {
	nodes := make(map[string]*raft.RaftNode, len(ids))
	for _, id := range ids {
		var peers []string
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		nodes[id] = raft.NewRaftNode(id, peers, nil)
	}
	transport := raft.NewInProcessTransport(nodes)
	return nodes, transport
}

// TestInjectPartition_AutoHealsAfterDuration partitions a two-node cluster
// before either node starts its election timer. While partitioned, neither
// node can win the majority (2 of 2) it needs, so elections keep failing.
// Once the injected partition auto-heals, the next election round should
// succeed and produce a leader.
func TestInjectPartition_AutoHealsAfterDuration(t *testing.T) {
	nodes, transport := newTestCluster("A", "B")
	h := NewHarness(transport)

	h.InjectPartition("A", "B", 150*time.Millisecond)

	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	// While still partitioned, no node should manage to become leader: a
	// majority of 2 requires both nodes to agree, and no RequestVote can be
	// delivered across the partition.
	time.Sleep(100 * time.Millisecond)
	if nodes["A"].Role() == raft.Leader || nodes["B"].Role() == raft.Leader {
		t.Fatalf("expected no leader while partitioned, got A=%v B=%v", nodes["A"].Role(), nodes["B"].Role())
	}

	// Give the partition time to auto-heal and a subsequent election round
	// to complete.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if nodes["A"].Role() == raft.Leader || nodes["B"].Role() == raft.Leader {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected a leader to emerge after the partition healed, got A=%v B=%v", nodes["A"].Role(), nodes["B"].Role())
}

func TestInjectSkew_WidensClockUncertainty(t *testing.T) {
	_, transport := newTestCluster("A")
	h := NewHarness(transport)
	clock := truetime.NewClock()

	h.InjectSkew(clock, 200*time.Millisecond)

	earliest, latest := clock.Now()
	if got := latest.Sub(earliest); got != 400*time.Millisecond {
		t.Fatalf("expected uncertainty window of 400ms (±200ms), got %v", got)
	}
}

// TestInjectSkew_AutoRevertsAfterDuration is the regression test for Review
// Focus finding I4: InjectSkew used to widen uncertainty permanently, so a
// single call (e.g. one click of the dashboard's Skew button) slowed every
// future commit-wait on that clock forever, with no way back short of a
// process restart.
func TestInjectSkew_AutoRevertsAfterDuration(t *testing.T) {
	_, transport := newTestCluster("A")
	h := NewHarness(transport)
	clock := truetime.NewClock()
	clock.SetUncertainty(5 * time.Millisecond)

	h.InjectSkew(clock, 50*time.Millisecond)
	if got := clock.Uncertainty(); got != 50*time.Millisecond {
		t.Fatalf("expected uncertainty widened to 50ms immediately, got %v", got)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if clock.Uncertainty() == 5*time.Millisecond {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected uncertainty to auto-revert to its prior value (5ms), still at %v", clock.Uncertainty())
}
