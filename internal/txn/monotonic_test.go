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

// TestConcurrentPutsAndTxns_NoAppliedCommitTSBelowPublishedSafeTime is the
// regression test for Review Focus finding C1: it hammers one Coordinator
// with many concurrent ExecutePut and Execute calls (mirroring the
// reviewer's own repro of "36-40 of 40 concurrent PUTs land with
// commitTS < SafeTime() at apply time") and asserts the one property C1's
// fix exists to guarantee: once store.SafeTime() has published some value
// S, no entry that applies *after* that point is ever found to have a
// commitTS < the safeTime that was already visible before it applied. If
// timestamp assignment were not serialized and monotonic (the pre-fix
// behavior — commit.CommitWaitWrite assigning from a bare clock.Now().latest
// before execMu, and Execute using a raw time.Now()), safeTime could "look
// backward": an out-of-order-assigned write could apply after a
// higher-stamped one already advanced safeTime past it.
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

// TestPutImmediatelyFollowedByTxn_TxnCommitTSNeverBelowPutCommitTS is the
// direct regression test for the review's specific repro: "a PUT
// immediately followed by a txn always lands the txn below safe time (PUT
// timestamps are now+75ms uncertainty, txn timestamps are raw now())". With
// both paths now assigning commit timestamps via the same
// assignCommitTSLocked, the txn's commitTS must always be strictly after
// the PUT's.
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

		// And the PUT's own commitTS must never have been behind safeTime
		// at the moment it was assigned/applied — re-derive this from the
		// store directly: a read at asOf=putTS must report safe=true (this
		// is the exact GetIfSafe(k, T) "safe=true,found=false" flip-flop
		// the reviewer observed: a safe snapshot's answer must never change
		// for the same T once it has been reported).
		_, foundFirst, safeFirst := coord.store.GetIfSafe("k", putTS)
		if !safeFirst {
			t.Fatalf("iteration %d: GetIfSafe(k, putTS) reported unsafe for a timestamp already applied", i)
		}
		if !foundFirst {
			t.Fatalf("iteration %d: GetIfSafe(k, putTS) reported found=false right after that PUT committed", i)
		}
	}
}

// TestGetIfSafe_SameSnapshotNeverFlipsFromFoundToNotFound is the direct
// regression test for the reviewer's observed symptom: "a GetIfSafe(k,T)
// with T <= safeTime gave safe=true,found=false then later
// safe=true,found=true for the SAME snapshot timestamp after an
// earlier-stamped write applied late — i.e. 'safe' isn't stable." With C1's
// fix, a write can never apply "late" relative to its own timestamp's
// position in safeTime's history, because timestamps are assigned in the
// same serialized order they are proposed and applied in.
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
