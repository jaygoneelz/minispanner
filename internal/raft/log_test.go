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

	// Index 1 is the no-op every new leader appends, so this lands at 2.
	index, term, isLeader := a.Propose([]byte("set x=1"))
	if !isLeader {
		t.Fatalf("expected Propose to report leader")
	}
	if index != 2 || term != 1 {
		t.Fatalf("expected index=2 term=1 (index 1 is the leader's own election no-op), got index=%d term=%d", index, term)
	}

	// Propose only waits for the entry to be durable on the leader; it
	// replicates to peers and advances the commit index in the
	// background, so the assertions below poll for that to catch up
	// instead of checking immediately.
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		done := len(committed) >= 2
		mu.Unlock()
		if done || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(committed) != 2 {
		t.Fatalf("expected 2 committed entries (the election no-op, then set x=1), got %d: %+v", len(committed), committed)
	}
	if string(committed[0].Command) != string(noOpCommand) {
		t.Fatalf("expected first committed entry to be the leader's own election no-op, got %q", committed[0].Command)
	}
	if string(committed[1].Command) != "set x=1" {
		t.Fatalf("expected second committed command %q, got %q", "set x=1", committed[1].Command)
	}
	if committed[1].Index != 2 || committed[1].Term != 1 {
		t.Fatalf("expected committed entry index=2 term=1, got %+v", committed[1])
	}

	// Followers must also have replicated and applied both entries. Both
	// facts are already implied by the OnCommit wait above (a majority of
	// {A, B, C} must include at least one of B or C), but with only 3
	// nodes replication to the remaining peer is typically just as fast,
	// so poll here too rather than assume it has caught up.
	for _, n := range []*RaftNode{b, c} {
		deadline := time.Now().Add(2 * time.Second)
		for {
			n.mu.Lock()
			gotIndex := n.log.lastIndex()
			gotCommit := n.commitIndex
			n.mu.Unlock()
			if (gotIndex == 2 && gotCommit == 2) || time.Now().After(deadline) {
				if gotIndex != 2 {
					t.Fatalf("expected follower log to have both entries, got lastIndex=%d", gotIndex)
				}
				if gotCommit != 2 {
					t.Fatalf("expected follower commitIndex=2, got %d", gotCommit)
				}
				break
			}
			time.Sleep(time.Millisecond)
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

	// A becomes leader of term 1 and replicates its no-op to B and C at
	// index 1; "set x=1", proposed after C is partitioned, lands at index 2
	// on B only.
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

	// Propose only waits for the entry to be durable on the leader, not
	// for replication to B, so poll for B to catch up instead of checking
	// immediately.
	var bLastIndex uint64
	deadline := time.Now().Add(2 * time.Second)
	for {
		b.mu.Lock()
		bLastIndex = b.log.lastIndex()
		b.mu.Unlock()
		if bLastIndex == 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if bLastIndex != 2 {
		t.Fatalf("expected B to have replicated both entries (election no-op + set x=1), got lastIndex=%d", bLastIndex)
	}

	c.mu.Lock()
	cLastIndex := c.log.lastIndex()
	c.mu.Unlock()
	if cLastIndex != 1 {
		t.Fatalf("expected C to have only the pre-partition election no-op (not set x=1), got lastIndex=%d", cLastIndex)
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

	// The entry must still be present in the new leader's log. (B's log also
	// carries the pre-crash election no-op at index 1, and, since
	// b.startElection() above already made B leader, its own fresh
	// election no-op at a later index; this test only cares that "set x=1"
	// itself survived somewhere in there.)
	b.mu.Lock()
	preserved := b.log.entriesFrom(1)
	b.mu.Unlock()
	foundSetX1 := false
	for _, e := range preserved {
		if string(e.Command) == "set x=1" {
			foundSetX1 = true
		}
	}
	if !foundSetX1 {
		t.Fatalf("expected new leader B to still have the entry, got %+v", preserved)
	}

	// b.startElection() (above) itself already proposes and replicates its
	// own election no-op the moment B becomes leader, which, per Raft's
	// commitment rule, already commits everything up through it, including
	// the still-uncommitted "set x=1" entry from the old leader. The test's
	// own explicit b.Propose below is kept as an additional, independent
	// current-term entry to also observe committing.
	b.Propose([]byte("test-marker"))

	// As above, Propose returns before replication/commit finishes, so
	// poll until both entries this test cares about have been observed
	// via OnCommit.
	deadline = time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		var haveSetX1, haveMarker bool
		for _, e := range committed {
			switch string(e.Command) {
			case "set x=1":
				haveSetX1 = true
			case "test-marker":
				haveMarker = true
			}
		}
		done := haveSetX1 && haveMarker
		mu.Unlock()
		if done || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()

	var sawSetX1, sawMarker bool
	var setX1Term uint64
	for _, e := range committed {
		switch string(e.Command) {
		case "set x=1":
			sawSetX1 = true
			setX1Term = e.Term
		case "test-marker":
			sawMarker = true
		}
	}
	if !sawSetX1 {
		t.Fatalf("expected the preserved pre-crash entry to be committed, got %+v", committed)
	}
	if setX1Term != 1 {
		t.Fatalf("expected preserved entry to keep its original term 1, got %d", setX1Term)
	}
	if !sawMarker {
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
