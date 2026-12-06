package raft

import (
	"sync"
	"testing"
	"time"
)

func TestAppendEntries_RejectsOnLogMismatch(t *testing.T) {
	n := NewRaftNode("A", nil, newFakeTransport())

	// Node has an empty log (PrevLogIndex 0 always matches), so first
	// give it one entry at index 1, term 1.
	reply := n.HandleAppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     "L",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      []LogEntry{{Term: 1, Index: 1, Command: []byte("a")}},
	})
	if !reply.Success {
		t.Fatalf("expected initial append to succeed, got %+v", reply)
	}

	// Now claim a PrevLogIndex/PrevLogTerm that doesn't match what the
	// node has at index 1 (term 1): say prev index 1, term 2.
	reply2 := n.HandleAppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     "L",
		PrevLogIndex: 1,
		PrevLogTerm:  2,
		Entries:      []LogEntry{{Term: 1, Index: 2, Command: []byte("b")}},
	})
	if reply2.Success {
		t.Fatalf("expected append rejected on log mismatch, got %+v", reply2)
	}

	// A PrevLogIndex beyond the end of the log must also be rejected.
	reply3 := n.HandleAppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     "L",
		PrevLogIndex: 5,
		PrevLogTerm:  1,
		Entries:      nil,
	})
	if reply3.Success {
		t.Fatalf("expected append rejected on out-of-range prev log index, got %+v", reply3)
	}
}

func TestPropose_ReplicatesToMajorityThenCommits(t *testing.T) {
	transport := newFakeTransport()

	a := NewRaftNode("A", []string{"B", "C"}, transport)
	b := NewRaftNode("B", []string{"A", "C"}, transport)
	c := NewRaftNode("C", []string{"A", "B"}, transport)

	transport.register(a)
	transport.register(b)
	transport.register(c)

	var mu sync.Mutex
	var committed []LogEntry
	a.OnCommit(func(e LogEntry) {
		mu.Lock()
		defer mu.Unlock()
		committed = append(committed, e)
	})

	a.startElection()
	if a.Role() != Leader {
		t.Fatalf("expected A to become leader, got role %v", a.Role())
	}

	index, term, isLeader := a.Propose([]byte("set x=1"))
	if !isLeader {
		t.Fatalf("expected Propose to report leader")
	}
	if index != 1 || term != 1 {
		t.Fatalf("expected index=1 term=1, got index=%d term=%d", index, term)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(committed) != 1 {
		t.Fatalf("expected 1 committed entry, got %d", len(committed))
	}
	if string(committed[0].Command) != "set x=1" {
		t.Fatalf("expected committed command %q, got %q", "set x=1", committed[0].Command)
	}
	if committed[0].Index != 1 || committed[0].Term != 1 {
		t.Fatalf("expected committed entry index=1 term=1, got %+v", committed[0])
	}

	// Followers must also have replicated and applied the entry.
	for _, n := range []*RaftNode{b, c} {
		n.mu.Lock()
		gotIndex := n.log.lastIndex()
		gotCommit := n.commitIndex
		n.mu.Unlock()
		if gotIndex != 1 {
			t.Fatalf("expected follower log to have the entry, got lastIndex=%d", gotIndex)
		}
		if gotCommit != 1 {
			t.Fatalf("expected follower commitIndex=1, got %d", gotCommit)
		}
	}
}

// TestLeaderCrashAfterMajorityReplication_EntryPreservedByNewLeader is the
// most important test in this package: a leader that replicates an entry
// to a majority and then crashes before acking the client must not lose
// that entry. A subsequently elected new leader must still have it, and
// it must still become committed.
func TestLeaderCrashAfterMajorityReplication_EntryPreservedByNewLeader(t *testing.T) {
	transport := newFakeTransport()

	a := NewRaftNode("A", []string{"B", "C"}, transport)
	b := NewRaftNode("B", []string{"A", "C"}, transport)
	c := NewRaftNode("C", []string{"A", "B"}, transport)

	transport.register(a)
	transport.register(b)
	transport.register(c)

	var mu sync.Mutex
	var committed []LogEntry
	b.OnCommit(func(e LogEntry) {
		mu.Lock()
		defer mu.Unlock()
		committed = append(committed, e)
	})

	// A becomes leader of term 1.
	a.startElection()
	if a.Role() != Leader {
		t.Fatalf("expected A to become leader, got role %v", a.Role())
	}

	// Partition C before the propose, so the entry only reaches B: a
	// majority of {A, B, C} (2 of 3), but not all nodes. The client is
	// never told the Propose succeeded (we never even look at its return
	// values) before the leader crashes.
	transport.setBlocked("C", true)

	a.Propose([]byte("set x=1"))

	b.mu.Lock()
	bLastIndex := b.log.lastIndex()
	b.mu.Unlock()
	if bLastIndex != 1 {
		t.Fatalf("expected B to have replicated the entry, got lastIndex=%d", bLastIndex)
	}

	c.mu.Lock()
	cLastIndex := c.log.lastIndex()
	c.mu.Unlock()
	if cLastIndex != 0 {
		t.Fatalf("expected C to NOT have the entry (it was partitioned), got lastIndex=%d", cLastIndex)
	}

	// The leader now crashes, before acking the client. Simulate this by
	// discarding it entirely: unblock C and remove A from the transport
	// so no RPC can ever reach it again.
	transport.setBlocked("C", false)
	transport.mu.Lock()
	delete(transport.nodes, "A")
	transport.mu.Unlock()

	// Force a new election among the survivors. C, with the shorter log,
	// must not be able to win against B.
	c.startElection()
	if c.Role() == Leader {
		t.Fatalf("expected C (stale log) to NOT win the election against B")
	}

	b.startElection()
	if b.Role() != Leader {
		t.Fatalf("expected B (up-to-date log) to become the new leader, got role %v", b.Role())
	}

	// The entry must still be present in the new leader's log.
	b.mu.Lock()
	preserved := b.log.entriesFrom(1)
	b.mu.Unlock()
	if len(preserved) != 1 || string(preserved[0].Command) != "set x=1" {
		t.Fatalf("expected new leader B to still have the entry, got %+v", preserved)
	}

	// Committing it: the new leader proposes a new entry in its own
	// term. Once that entry replicates to a majority, Raft's commitment
	// rule lets commitIndex jump past it, which also commits everything
	// before it in the log -- including the entry from the old leader
	// (whether or not it was already marked committed before the crash).
	b.Propose([]byte("noop"))

	mu.Lock()
	defer mu.Unlock()
	if len(committed) < 1 {
		t.Fatalf("expected at least the preserved entry to be committed, got %+v", committed)
	}
	first := committed[0]
	if string(first.Command) != "set x=1" {
		t.Fatalf("expected first committed entry to be the preserved one, got %+v", first)
	}
	if first.Term != 1 {
		t.Fatalf("expected preserved entry to keep its original term 1, got %d", first.Term)
	}

	var sawNoop bool
	for _, e := range committed {
		if string(e.Command) == "noop" {
			sawNoop = true
		}
	}
	if !sawNoop {
		t.Fatalf("expected the new leader's own entry to also commit, got %+v", committed)
	}
}

// TestOnCommit_ConcurrentCommitAdvances_DeliveredInOrder guards against a
// specific concurrency bug: two commit-advancing events racing each other
// (here, two overlapping AppendEntries deliveries to the same follower)
// must never deliver entries to OnCommit out of index order, even if the
// callback for an earlier entry happens to run slowly.
func TestOnCommit_ConcurrentCommitAdvances_DeliveredInOrder(t *testing.T) {
	n := NewRaftNode("F", nil, newFakeTransport())

	// Seed index 1 into the follower's log without committing it yet.
	seed := n.HandleAppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     "L",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      []LogEntry{{Term: 1, Index: 1, Command: []byte("e1")}},
		LeaderCommit: 0,
	})
	if !seed.Success {
		t.Fatalf("expected seed append to succeed, got %+v", seed)
	}

	var mu sync.Mutex
	var order []uint64
	n.OnCommit(func(e LogEntry) {
		// Make the callback for the earlier entry slow, so that without
		// serialization a faster-delivered later entry would overtake it.
		if string(e.Command) == "e1" {
			time.Sleep(50 * time.Millisecond)
		}
		mu.Lock()
		order = append(order, e.Index)
		mu.Unlock()
	})

	entry2 := LogEntry{Term: 1, Index: 2, Command: []byte("e2")}

	var wg sync.WaitGroup
	wg.Add(2)

	// Round A: a heartbeat-style AppendEntries that only advances
	// LeaderCommit to cover index 1 (no new entries).
	go func() {
		defer wg.Done()
		n.HandleAppendEntries(AppendEntriesArgs{
			Term:         1,
			LeaderID:     "L",
			PrevLogIndex: 1,
			PrevLogTerm:  1,
			Entries:      nil,
			LeaderCommit: 1,
		})
	}()

	// Round B: appends index 2 and commits up through it. This races
	// directly against round A's commit-and-apply of index 1.
	go func() {
		defer wg.Done()
		n.HandleAppendEntries(AppendEntriesArgs{
			Term:         1,
			LeaderID:     "L",
			PrevLogIndex: 1,
			PrevLogTerm:  1,
			Entries:      []LogEntry{entry2},
			LeaderCommit: 2,
		})
	}()

	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	for i := 1; i < len(order); i++ {
		if order[i] <= order[i-1] {
			t.Fatalf("expected OnCommit indices strictly increasing, got %v", order)
		}
	}
	if len(order) == 0 {
		t.Fatalf("expected at least one commit callback to fire")
	}
	if order[len(order)-1] != 2 {
		t.Fatalf("expected index 2 to eventually be committed, got %v", order)
	}
}
