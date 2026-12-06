package raft

import (
	"errors"
	"testing"
	"time"
)

// fakeTransport routes RequestVote RPCs directly to in-memory nodes, acting
// as a stand-in for the real transport implemented in a later task.
type fakeTransport struct {
	nodes map[string]*RaftNode
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{nodes: make(map[string]*RaftNode)}
}

func (t *fakeTransport) register(n *RaftNode) {
	t.nodes[n.id] = n
}

func (t *fakeTransport) Send(to string, rpc any) (any, error) {
	n, ok := t.nodes[to]
	if !ok {
		return nil, errors.New("fakeTransport: unknown node " + to)
	}
	switch r := rpc.(type) {
	case RequestVoteArgs:
		return n.HandleRequestVote(r), nil
	default:
		return nil, errors.New("fakeTransport: unsupported rpc")
	}
}

func TestRequestVote_GrantsWhenTermHigherAndLogUpToDate(t *testing.T) {
	n := NewRaftNode("A", nil, newFakeTransport())

	reply := n.HandleRequestVote(RequestVoteArgs{
		Term:        1,
		CandidateID: "B",
	})

	if !reply.VoteGranted {
		t.Fatalf("expected vote granted, got %+v", reply)
	}
	if reply.Term != 1 {
		t.Fatalf("expected reply term 1, got %d", reply.Term)
	}
	if n.CurrentTerm() != 1 {
		t.Fatalf("expected node term 1, got %d", n.CurrentTerm())
	}
}

func TestRequestVote_RejectsWhenTermLower(t *testing.T) {
	n := NewRaftNode("A", nil, newFakeTransport())

	// Bump the node's term up via an earlier RequestVote.
	n.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: "B"})

	reply := n.HandleRequestVote(RequestVoteArgs{Term: 3, CandidateID: "C"})

	if reply.VoteGranted {
		t.Fatalf("expected vote rejected for lower term, got %+v", reply)
	}
	if reply.Term != 5 {
		t.Fatalf("expected reply term 5, got %d", reply.Term)
	}
}

func TestRequestVote_OnlyOneVotePerTerm(t *testing.T) {
	n := NewRaftNode("A", nil, newFakeTransport())

	first := n.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "B"})
	if !first.VoteGranted {
		t.Fatalf("expected first vote granted, got %+v", first)
	}

	second := n.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "C"})
	if second.VoteGranted {
		t.Fatalf("expected second vote in same term rejected, got %+v", second)
	}
	if second.Term != 1 {
		t.Fatalf("expected reply term 1, got %d", second.Term)
	}

	// A different candidate in a later term can still get the vote.
	third := n.HandleRequestVote(RequestVoteArgs{Term: 2, CandidateID: "C"})
	if !third.VoteGranted {
		t.Fatalf("expected vote granted in new term, got %+v", third)
	}
}

func TestElection_SingleCandidateBecomesLeaderWithMajority(t *testing.T) {
	transport := newFakeTransport()

	a := NewRaftNode("A", []string{"B", "C"}, transport)
	b := NewRaftNode("B", []string{"A", "C"}, transport)
	c := NewRaftNode("C", []string{"A", "B"}, transport)

	transport.register(a)
	transport.register(b)
	transport.register(c)

	a.startElection()

	if a.Role() != Leader {
		t.Fatalf("expected candidate A to become leader, got role %v", a.Role())
	}
	if b.Role() != Follower {
		t.Fatalf("expected B to remain follower, got role %v", b.Role())
	}
	if c.Role() != Follower {
		t.Fatalf("expected C to remain follower, got role %v", c.Role())
	}
	if a.CurrentTerm() != 1 {
		t.Fatalf("expected term 1, got %d", a.CurrentTerm())
	}
	if b.CurrentTerm() != 1 || c.CurrentTerm() != 1 {
		t.Fatalf("expected followers to adopt term 1, got B=%d C=%d", b.CurrentTerm(), c.CurrentTerm())
	}
}

func TestStartStop_DoesNotHang(t *testing.T) {
	n := NewRaftNode("A", nil, newFakeTransport())
	n.Start()
	n.Start() // second call is a no-op
	time.Sleep(10 * time.Millisecond)
	n.Stop()
	n.Stop() // second call must not panic
}
