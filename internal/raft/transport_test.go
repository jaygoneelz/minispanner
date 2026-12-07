package raft

import (
	"testing"
	"time"
)

func newTestCluster(ids ...string) (map[string]*RaftNode, *InProcessTransport) {
	nodes := make(map[string]*RaftNode, len(ids))
	for _, id := range ids {
		var peers []string
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		nodes[id] = NewRaftNode(id, peers, nil)
	}
	transport := NewInProcessTransport(nodes)
	return nodes, transport
}

func TestPartition_BlocksMessagesBetweenPartitionedNodes(t *testing.T) {
	nodes, transport := newTestCluster("A", "B")

	transport.Partition("A", "B")

	if _, err := nodes["A"].transport.Send("B", RequestVoteArgs{Term: 1, CandidateID: "A"}); err == nil {
		t.Fatalf("expected Send A->B to fail while partitioned")
	}
	if _, err := nodes["B"].transport.Send("A", RequestVoteArgs{Term: 1, CandidateID: "B"}); err == nil {
		t.Fatalf("expected Send B->A to fail while partitioned (partition is symmetric)")
	}
}

func TestHeal_RestoresMessageDelivery(t *testing.T) {
	nodes, transport := newTestCluster("A", "B")

	transport.Partition("A", "B")
	if _, err := nodes["A"].transport.Send("B", RequestVoteArgs{Term: 1, CandidateID: "A"}); err == nil {
		t.Fatalf("expected Send to fail while partitioned")
	}

	transport.Heal("A", "B")

	reply, err := nodes["A"].transport.Send("B", RequestVoteArgs{Term: 1, CandidateID: "A"})
	if err != nil {
		t.Fatalf("expected Send to succeed after Heal, got err %v", err)
	}
	if r, ok := reply.(RequestVoteReply); !ok || !r.VoteGranted {
		t.Fatalf("expected vote granted after heal, got %+v", reply)
	}
}

func TestDelay_DelaysDelivery(t *testing.T) {
	nodes, transport := newTestCluster("A", "B")

	transport.Delay("A", "B", 50*time.Millisecond)

	start := time.Now()
	_, err := nodes["A"].transport.Send("B", RequestVoteArgs{Term: 1, CandidateID: "A"})
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("expected Send to succeed (just delayed), got err %v", err)
	}
	if elapsed < 50*time.Millisecond {
		t.Fatalf("expected delivery to take at least 50ms, took %v", elapsed)
	}
}

func TestMajorityPartition_MajoritySideKeepsCommitting_MinoritySideStalls(t *testing.T) {
	nodes, transport := newTestCluster("A", "B", "C")

	commitsA := make(chan LogEntry, 16)
	commitsC := make(chan LogEntry, 16)
	nodes["A"].OnCommit(func(e LogEntry) { commitsA <- e })
	nodes["C"].OnCommit(func(e LogEntry) { commitsC <- e })

	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	// Partition C alone from A and B: the majority side (A, B) should still
	// be able to elect a leader and commit entries; C, alone, should never
	// become leader or commit anything on its own.
	transport.Partition("A", "C")
	transport.Partition("B", "C")

	var leader *RaftNode
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range []string{"A", "B"} {
			if nodes[id].Role() == Leader {
				leader = nodes[id]
				break
			}
		}
		if leader != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil {
		t.Fatalf("expected A or B to become leader within the deadline")
	}

	if _, _, ok := leader.Propose([]byte("majority-command")); !ok {
		t.Fatalf("expected Propose on leader to succeed")
	}

	// A newly elected leader also proposes its own no-op entry on election
	// (see raft.go's proposeNoOpAsLeader), so commitsA may see that commit
	// before "majority-command"'s; drain until the specific entry this test
	// cares about shows up, rather than treating any commit as proof.
	deadline = time.Now().Add(2 * time.Second)
	found := false
	for time.Now().Before(deadline) && !found {
		select {
		case e := <-commitsA:
			if string(e.Command) == "majority-command" {
				found = true
			}
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !found {
		t.Fatalf("expected majority side to commit the proposed entry")
	}

	if nodes["C"].Role() == Leader {
		t.Fatalf("expected C to never become leader while partitioned alone")
	}
	select {
	case e := <-commitsC:
		t.Fatalf("expected C to commit nothing while partitioned alone, got %+v", e)
	default:
	}
}

// TestIdleCluster_LeaderHeartbeatPreventsSpuriousElections proves the
// heartbeat fix: with a stable leader and zero Propose calls, waiting well
// past one election-timeout window must not cause the leader to lose
// leadership or its term to climb. Before the fix, no periodic
// AppendEntries was ever sent while idle, so every follower's election
// timer eventually fired unopposed and the term climbed repeatedly.
func TestIdleCluster_LeaderHeartbeatPreventsSpuriousElections(t *testing.T) {
	nodes, _ := newTestCluster("A", "B", "C")

	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	var leader *RaftNode
	var leaderID string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for id, n := range nodes {
			if n.Role() == Leader {
				leader = n
				leaderID = id
				break
			}
		}
		if leader != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil {
		t.Fatalf("expected a leader to be elected within the deadline")
	}
	termAfterElection := leader.CurrentTerm()

	// Wait well past one election-timeout window (2-3x electionTimeoutMax)
	// with zero Propose calls. A correct implementation's leader heartbeats
	// keep resetting every follower's timer, so nothing should change.
	time.Sleep(3 * electionTimeoutMax)

	if nodes[leaderID].Role() != Leader {
		t.Fatalf("expected %s to still be leader after an idle period, got role %v", leaderID, nodes[leaderID].Role())
	}
	if got := nodes[leaderID].CurrentTerm(); got != termAfterElection {
		t.Fatalf("expected term to stay at %d through an idle period (no spurious elections), got %d", termAfterElection, got)
	}
}
