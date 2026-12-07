// Package commit implements commit-wait on the write path: before a write is
// acknowledged, the caller blocks until TrueTime guarantees the assigned
// commit timestamp is truly in the past, giving external consistency.
package commit

import (
	"time"

	"minispanner/internal/truetime"
)

// pollInterval is how often CommitWaitWrite re-checks the clock's earliest
// bound while waiting out commit-wait.
const pollInterval = 2 * time.Millisecond

// CommitWaitWrite assigns a commit timestamp from clock.Now()'s latest bound,
// proposes it via propose, and then blocks until clock.Now()'s earliest bound
// exceeds the assigned commit timestamp before returning. This is Spanner's
// commit-wait: it ensures the commit timestamp is definitely in the past
// (under every possible true time within the clock's uncertainty window)
// before the write is acknowledged.
//
// CommitWaitWrite is kept as a standalone, independently testable building
// block (see commit_test.go), but internal/txn.Coordinator no longer calls
// it directly: a caller with its own serialization point and its own need
// for a timestamp monotonically increasing relative to its own prior
// assignments (not just relative to the wall clock) assigns the commit
// timestamp itself and calls WaitUntilPast separately, after proposing —
// see Coordinator.assignCommitTSLocked and the txn package's Execute/
// ExecutePut.
func CommitWaitWrite(clock *truetime.Clock, propose func(ts time.Time) error) error {
	_, latest := clock.Now()
	commitTS := latest

	if err := propose(commitTS); err != nil {
		return err
	}

	WaitUntilPast(clock, commitTS)
	return nil
}

// WaitUntilPast blocks until clock.Now()'s earliest bound is strictly after
// ts: the point at which ts is guaranteed, under every possible true time
// within the clock's uncertainty window, to be in the past. This is the
// waiting half of Spanner's commit-wait, factored out so a caller that
// assigns its own commit timestamp (rather than taking it fresh from
// clock.Now()'s latest bound, as CommitWaitWrite does) can still wait out
// the same uncertainty window before treating that timestamp as safely
// committed.
func WaitUntilPast(clock *truetime.Clock, ts time.Time) {
	for {
		earliest, _ := clock.Now()
		if earliest.After(ts) {
			return
		}
		time.Sleep(pollInterval)
	}
}
