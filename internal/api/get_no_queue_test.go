package api

import (
	"net/http"
	"testing"
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
	"minispanner/internal/txn"
)

// TestGet_DoesNotQueueBehindSlowWrite confirms that gating the default-as_of
// GET path on AwaitReadyForRead does not make GETs wait behind a write stuck
// in Coordinator.execMu. A write whose proposal can never reach quorum (its
// peer is partitioned off) blocks inside ExecutePut's proposeAndWait for up
// to 5 seconds, holding execMu the whole time. If AwaitReadyForRead took
// execMu, every concurrent GET would stall behind it for that same several
// seconds; since it doesn't, GETs issued during that window must return
// almost immediately.
func TestGet_DoesNotQueueBehindSlowWrite(t *testing.T) {
	nodes := map[string]*raft.RaftNode{
		"A": raft.NewRaftNode("A", []string{"B"}, nil),
		"B": raft.NewRaftNode("B", []string{"A"}, nil),
	}
	transport := raft.NewInProcessTransport(nodes)
	for _, n := range nodes {
		n.Start()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.Stop()
		}
	})

	var leader *raft.RaftNode
	deadline := time.Now().Add(3 * time.Second)
	for leader == nil && time.Now().Before(deadline) {
		for _, n := range nodes {
			if n.Role() == raft.Leader {
				leader = n
			}
		}
		if leader == nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if leader == nil {
		t.Fatal("no leader elected within deadline")
	}

	store := storage.NewMVCCStore()
	clock := truetime.NewClock()
	clock.SetUncertainty(time.Millisecond)
	coord := txn.NewCoordinator(leader, store, clock)
	s := NewServer(store, coord)
	h := s.Handler()

	// Warm up: let the leader apply its own term's no-op and a first write so
	// AwaitReadyForRead's own barrier is already satisfied before we measure
	// GET latency — the thing under test is queuing behind execMu, not the
	// ordinary readiness wait.
	if _, err := coord.ExecutePut("warmup", []byte("v")); err != nil {
		t.Fatalf("warmup ExecutePut: %v", err)
	}

	// Cut the leader off from its only peer, so the next write can never
	// reach quorum and blocks in proposeAndWait, holding execMu, until its
	// internal 5s timeout.
	var peer string
	for id := range nodes {
		if nodes[id] != leader {
			peer = id
		}
	}
	var leaderID string
	for id, n := range nodes {
		if n == leader {
			leaderID = id
		}
	}
	transport.Partition(leaderID, peer)

	stuckDone := make(chan struct{})
	go func() {
		defer close(stuckDone)
		_, _ = coord.ExecutePut("stuck-key", []byte("v")) // never commits; times out ~5s later
	}()
	// Give the stuck write time to register as c.pending and be holding
	// execMu before we start timing GETs against it.
	time.Sleep(50 * time.Millisecond)

	const n = 20
	maxLatency := time.Duration(0)
	for i := 0; i < n; i++ {
		start := time.Now()
		rec := doRequest(t, h, http.MethodGet, "/kv/warmup", nil)
		latency := time.Since(start)
		if latency > maxLatency {
			maxLatency = latency
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /kv/warmup returned %d, body %q", rec.Code, rec.Body.String())
		}
	}

	const budget = 500 * time.Millisecond
	if maxLatency > budget {
		t.Fatalf("GET latency %v exceeded %v budget while a write was stuck in execMu — GETs appear to be queuing behind writes", maxLatency, budget)
	}
	t.Logf("max GET latency while a write was stuck in execMu: %v (budget %v)", maxLatency, budget)

	select {
	case <-stuckDone:
	case <-time.After(10 * time.Second):
		t.Fatal("stuck write never returned")
	}
}
