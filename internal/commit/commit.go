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
func CommitWaitWrite(clock *truetime.Clock, propose func(ts time.Time) error) error {
	_, latest := clock.Now()
	commitTS := latest

	if err := propose(commitTS); err != nil {
		return err
	}

	for {
		earliest, _ := clock.Now()
		if earliest.After(commitTS) {
			return nil
		}
		time.Sleep(pollInterval)
	}
}
