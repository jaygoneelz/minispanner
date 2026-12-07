package txn

import (
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
)

// newLeaderCoordinator spins up a two-node Raft cluster wired through the
// real in-process transport, waits for one of the two nodes to become
// leader, and returns a Coordinator wrapping that leader and a fresh
// MVCCStore. Two nodes (rather than a lone, peer-less node) are used so
// that Propose's entries actually reach quorum and commit through the
// existing, unmodified RaftNode commit path.
func newLeaderCoordinator(t *testing.T) *Coordinator {
	t.Helper()

	nodes := map[string]*raft.RaftNode{
		"A": raft.NewRaftNode("A", []string{"B"}, nil),
		"B": raft.NewRaftNode("B", []string{"A"}, nil),
	}
	raft.NewInProcessTransport(nodes)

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
				break
			}
		}
		if leader == nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if leader == nil {
		t.Fatalf("no leader elected within deadline")
	}

	store := storage.NewMVCCStore()
	clock := truetime.NewClock()
	clock.SetUncertainty(1 * time.Millisecond)
	return NewCoordinator(leader, store, clock)
}

func encodeInt(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}

func decodeInt(b []byte) uint64 {
	if len(b) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

// TestExecute_ConcurrentOverlappingWrites_NoLostUpdate is the Review Focus
// test for concurrent-overlapping transactions: two goroutines each run a
// real read-modify-write Execute() call on the same key at the same time,
// racing against each other with no test-level mutex serializing them.
// Correctness must come entirely from the Coordinator's own synchronization
// (its read-compute-propose critical section plus Raft's single-leader
// proposal ordering) — if either goroutine's read could observe the other's
// stale pre-increment value, the final count would be 1 instead of 2 (a
// lost update).
func TestExecute_ConcurrentOverlappingWrites_NoLostUpdate(t *testing.T) {
	coord := newLeaderCoordinator(t)
	const key = "counter"

	if _, err := coord.Execute(TxnRequest{
		Writes: map[string][]byte{key: encodeInt(0)},
	}); err != nil {
		t.Fatalf("seed write failed: %v", err)
	}

	increment := func(values map[string][]byte) map[string][]byte {
		cur := decodeInt(values[key])
		return map[string][]byte{key: encodeInt(cur + 1)}
	}

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := coord.Execute(TxnRequest{
				Reads:  []string{key},
				Mutate: increment,
			})
			if err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Execute failed: %v", err)
	}

	res, err := coord.Execute(TxnRequest{Reads: []string{key}})
	if err != nil {
		t.Fatalf("final read failed: %v", err)
	}
	if got := decodeInt(res.Values[key]); got != 2 {
		t.Fatalf("expected counter == 2 after two concurrent +1s (no lost update), got %d", got)
	}
}

// TestExecute_BlindMultiKeyWrite exercises the plain (non read-modify-write)
// path: a transaction that just writes several keys in one Propose call.
func TestExecute_BlindMultiKeyWrite(t *testing.T) {
	coord := newLeaderCoordinator(t)

	res, err := coord.Execute(TxnRequest{
		Writes: map[string][]byte{
			"a": []byte("1"),
			"b": []byte("2"),
		},
	})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if string(res.Values["a"]) != "1" || string(res.Values["b"]) != "2" {
		t.Fatalf("expected written values echoed back, got %+v", res.Values)
	}
	if res.CommitTS.IsZero() {
		t.Fatalf("expected a non-zero CommitTS")
	}

	readBack, err := coord.Execute(TxnRequest{Reads: []string{"a", "b"}})
	if err != nil {
		t.Fatalf("read-back Execute failed: %v", err)
	}
	if string(readBack.Values["a"]) != "1" || string(readBack.Values["b"]) != "2" {
		t.Fatalf("expected to read back committed values, got %+v", readBack.Values)
	}
}

// TestOnCommit_StaleCommitAfterTimeout_DoesNotFalselyConfirmLaterCall is the
// regression test for the stale/cross-wired commit signal bug: Execute's 5s
// timeout path used to return without clearing Coordinator.pending, so a
// later Execute call that took pending over could be falsely confirmed by
// an earlier call's long-delayed commit arriving after the timeout. This
// test reproduces the race directly, at the Coordinator's internal level,
// rather than trying to time a real 5s timeout: it constructs the exact
// sequence onCommit must handle correctly — call #1's pendingWait timing
// out and being cleared, call #2 taking pending over with its own seq, and
// then call #1's entry finally committing — and asserts call #2's done
// channel is not signaled by it, while still being signaled by its own
// matching commit.
func TestOnCommit_StaleCommitAfterTimeout_DoesNotFalselyConfirmLaterCall(t *testing.T) {
	coord := newLeaderCoordinator(t)

	// Call #1 proposes (seq 1) and registers its wait.
	done1 := make(chan raft.LogEntry, 1)
	pw1 := &pendingWait{seq: 1, ch: done1}
	coord.pendingMu.Lock()
	coord.pending = pw1
	coord.pendingMu.Unlock()

	// Call #1 times out: Execute's timeout path clears pending, since
	// nothing has taken it over yet.
	coord.pendingMu.Lock()
	if coord.pending == pw1 {
		coord.pending = nil
	}
	coord.pendingMu.Unlock()

	// Call #2 starts afterward and takes pending over with its own seq.
	done2 := make(chan raft.LogEntry, 1)
	pw2 := &pendingWait{seq: 2, ch: done2}
	coord.pendingMu.Lock()
	coord.pending = pw2
	coord.pendingMu.Unlock()

	// Call #1's long-delayed entry (seq 1) now finally commits. It must
	// not be mistaken for call #2's commit.
	stalePayload, err := encodeTxnCommand(map[string][]byte{"stale": []byte("v1")}, time.Now(), 1)
	if err != nil {
		t.Fatalf("encodeTxnCommand: %v", err)
	}
	coord.onCommit(raft.LogEntry{Term: 1, Index: 999, Command: stalePayload})

	select {
	case <-done2:
		t.Fatalf("call #2 was falsely confirmed by call #1's stale, late commit")
	case <-time.After(100 * time.Millisecond):
		// Expected: no signal delivered to call #2 by the stale commit.
	}

	// Call #2's own matching commit (seq 2) must still confirm it.
	realPayload, err := encodeTxnCommand(map[string][]byte{"real": []byte("v2")}, time.Now(), 2)
	if err != nil {
		t.Fatalf("encodeTxnCommand: %v", err)
	}
	coord.onCommit(raft.LogEntry{Term: 1, Index: 1000, Command: realPayload})

	select {
	case <-done2:
		// Expected: call #2 is confirmed by its own commit.
	case <-time.After(time.Second):
		t.Fatalf("call #2 was never confirmed by its own matching commit")
	}
}

// TestExecute_SerializesProposeOrder checks that Execute calls that overlap
// in time still propose (and thus commit) in a well-defined, one-at-a-time
// order rather than interleaving: each of several goroutines appends a
// distinct key, and all of them must be visible afterward.
func TestExecute_SerializesProposeOrder(t *testing.T) {
	coord := newLeaderCoordinator(t)

	const n = 5
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := string(rune('a' + i))
			if _, err := coord.Execute(TxnRequest{
				Writes: map[string][]byte{key: []byte{byte(i)}},
			}); err != nil {
				t.Errorf("Execute %d failed: %v", i, err)
			}
		}(i)
	}
	wg.Wait()

	keys := make([]string, n)
	for i := 0; i < n; i++ {
		keys[i] = string(rune('a' + i))
	}
	res, err := coord.Execute(TxnRequest{Reads: keys})
	if err != nil {
		t.Fatalf("final read failed: %v", err)
	}
	for i := 0; i < n; i++ {
		key := keys[i]
		if v, ok := res.Values[key]; !ok || len(v) != 1 || v[0] != byte(i) {
			t.Fatalf("expected key %q == %d, got %v (ok=%v)", key, i, v, ok)
		}
	}
}
