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

	var commitMu [3]struct{}
	_ = commitMu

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

	select {
	case <-commitsA:
	case <-time.After(2 * time.Second):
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
