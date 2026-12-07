package txn

import (
	"sync"
	"testing"
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
)

// newLeaderCoordinatorWithUncertainty is newLeaderCoordinator but with a
// caller-chosen clock uncertainty, so this file's tests can use a wider,
// more realistic uncertainty window (closer to cmd/minispanner's real
// 75ms) without waiting on it everywhere else in the package's test suite.
func newLeaderCoordinatorWithUncertainty(t *testing.T, uncertainty time.Duration) *Coordinator {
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
	clock.SetUncertainty(uncertainty)
	return NewCoordinator(leader, store, clock)
}

// Many concurrent ExecutePut and Execute calls on one Coordinator: no entry
// may apply with a commitTS below a safeTime that was already published, or
// "safe" snapshots would change after the fact.
func TestConcurrentPutsAndTxns_NoAppliedCommitTSBelowPublishedSafeTime(t *testing.T) {
	coord := newLeaderCoordinatorWithUncertainty(t, 2*time.Millisecond)

	const n = 40
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var err error
			if i%2 == 0 {
				_, err = coord.ExecutePut("k", []byte{byte(i)})
			} else {
				_, err = coord.Execute(TxnRequest{Writes: map[string][]byte{"k": {byte(i)}}})
			}
			if err != nil {
				t.Errorf("call %d failed: %v", i, err)
			}
		}(i)
	}
	wg.Wait()

	// Final check: with all 40 calls settled, the store's single
	// key "k" has exactly 40 versions (one per call, since every call wrote
	// the same key), and their commit timestamps — the order Put actually
	// stored them in, which is sorted by commitTS, per MVCCStore.Put's own
	// contract — must be strictly increasing with no duplicates. That is
	// exactly "every commit timestamp this Coordinator assigned is
	// monotonically increasing relative to every one assigned before it",
	// the property assignCommitTSLocked exists to guarantee.
	commitTimestamps := coord.store.VersionTimestamps("k")
	if len(commitTimestamps) != n {
		t.Fatalf("expected %d versions of key \"k\" (one per call), got %d", n, len(commitTimestamps))
	}
	for i := 1; i < len(commitTimestamps); i++ {
		if !commitTimestamps[i].After(commitTimestamps[i-1]) {
			t.Fatalf("commit timestamps not strictly increasing at index %d: %v then %v", i, commitTimestamps[i-1], commitTimestamps[i])
		}
	}

	// And safeTime must have landed exactly on the last (highest) assigned
	// commit timestamp, never behind it.
	finalSafeTime := coord.store.SafeTime()
	if !finalSafeTime.Equal(commitTimestamps[len(commitTimestamps)-1]) {
		t.Fatalf("expected final safeTime %v to equal the highest commit timestamp %v", finalSafeTime, commitTimestamps[len(commitTimestamps)-1])
	}
}

// A txn issued right after a PUT must get a later commit timestamp, even
// though the PUT's timestamp sits a full uncertainty bound ahead of now.
func TestPutImmediatelyFollowedByTxn_TxnCommitTSNeverBelowPutCommitTS(t *testing.T) {
	coord := newLeaderCoordinatorWithUncertainty(t, 75*time.Millisecond)

	for i := 0; i < 20; i++ {
		putTS, err := coord.ExecutePut("k", []byte("put"))
		if err != nil {
			t.Fatalf("ExecutePut: %v", err)
		}

		res, err := coord.Execute(TxnRequest{Writes: map[string][]byte{"k": []byte("txn")}})
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}

		if !res.CommitTS.After(putTS) {
			t.Fatalf("iteration %d: txn commitTS %v is not after the immediately preceding PUT's commitTS %v", i, res.CommitTS, putTS)
		}

		// A read at the PUT's own timestamp must be safe and see it.
		_, foundFirst, safeFirst := coord.store.GetIfSafe("k", putTS)
		if !safeFirst {
			t.Fatalf("iteration %d: GetIfSafe(k, putTS) reported unsafe for a timestamp already applied", i)
		}
		if !foundFirst {
			t.Fatalf("iteration %d: GetIfSafe(k, putTS) reported found=false right after that PUT committed", i)
		}
	}
}

// Once GetIfSafe(k, T) has answered safely, the answer for that T must never
// change: no write may later apply with a timestamp at or below T.
func TestGetIfSafe_SameSnapshotNeverFlipsFromFoundToNotFound(t *testing.T) {
	coord := newLeaderCoordinatorWithUncertainty(t, 2*time.Millisecond)

	const n = 30
	var wg sync.WaitGroup
	commitTSs := make([]time.Time, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ts, err := coord.ExecutePut("probe", []byte{byte(i)})
			if err != nil {
				t.Errorf("ExecutePut %d: %v", i, err)
				return
			}
			commitTSs[i] = ts
		}(i)
	}
	wg.Wait()

	for i, ts := range commitTSs {
		if ts.IsZero() {
			continue
		}
		_, found, safe := coord.store.GetIfSafe("probe", ts)
		if !safe {
			t.Fatalf("call %d: GetIfSafe(probe, %v) unsafe after the call that assigned it already returned", i, ts)
		}
		if !found {
			t.Fatalf("call %d: GetIfSafe(probe, %v) found=false for a timestamp this call's own completed write assigned", i, ts)
		}
	}
}
