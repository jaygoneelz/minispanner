package commit

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"minispanner/internal/truetime"
)

func TestCommitWait_BlocksUntilEarliestBoundExceedsCommitTimestamp(t *testing.T) {
	clock := truetime.NewClock()
	clock.SetUncertainty(50 * time.Millisecond)

	var proposedTS time.Time
	start := time.Now()
	err := CommitWaitWrite(clock, func(ts time.Time) error {
		proposedTS = ts
		return nil
	})
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("CommitWaitWrite returned error: %v", err)
	}
	if proposedTS.IsZero() {
		t.Fatal("propose was never called")
	}

	// With 50ms uncertainty, commitTS is ~50ms ahead of the propose-time wall
	// clock, and the wait must continue until earliest (now - 50ms) exceeds
	// it, i.e. until wall-clock time has advanced ~100ms past propose time.
	if elapsed < 80*time.Millisecond {
		t.Fatalf("CommitWaitWrite returned too soon: elapsed=%v, want >= ~100ms", elapsed)
	}

	earliest, _ := clock.Now()
	if !earliest.After(proposedTS) {
		t.Fatalf("earliest bound %v does not exceed commit timestamp %v after return", earliest, proposedTS)
	}
}

func TestCommitWait_WidenedUncertaintyMidCommit_WaitsLonger(t *testing.T) {
	clock := truetime.NewClock()
	clock.SetUncertainty(50 * time.Millisecond)

	var proposedTS time.Time
	done := make(chan error, 1)
	go func() {
		done <- CommitWaitWrite(clock, func(ts time.Time) error {
			proposedTS = ts
			return nil
		})
	}()

	// Give propose a moment to run, well before the original ~100ms wait
	// would have elapsed.
	time.Sleep(30 * time.Millisecond)

	select {
	case <-done:
		t.Fatal("CommitWaitWrite returned before widening uncertainty; test does not exercise a real mid-wait widen")
	default:
	}

	// Widen uncertainty mid-wait. This is a real SetUncertainty call made
	// while CommitWaitWrite is actively blocked, not a pre-set value: the
	// commit timestamp was fixed from the earlier, narrower uncertainty, but
	// the earliest bound now has to clear a much wider window before it can
	// exceed that fixed commit timestamp.
	clock.SetUncertainty(400 * time.Millisecond)

	// Immediately after widening, the function still must not have returned:
	// under the old 50ms uncertainty it would have finished by ~100ms after
	// propose, but the widen pushes the earliest bound back out, so at this
	// point (still well under the new required wait) it must still be
	// blocked.
	select {
	case <-done:
		t.Fatal("CommitWaitWrite returned immediately after widening uncertainty; widen had no effect on the wait")
	case <-time.After(50 * time.Millisecond):
	}

	// Eventually, once wall-clock time has advanced enough for the new,
	// wider earliest bound to exceed the original commit timestamp, it must
	// return.
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("CommitWaitWrite returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CommitWaitWrite never returned after enough time passed under widened uncertainty")
	}

	earliest, _ := clock.Now()
	if !earliest.After(proposedTS) {
		t.Fatalf("earliest bound %v does not exceed commit timestamp %v after return", earliest, proposedTS)
	}
}

func TestCommitWait_ProposeError_ReturnsImmediately(t *testing.T) {
	clock := truetime.NewClock()
	clock.SetUncertainty(5 * time.Second)

	wantErr := errors.New("propose failed")
	var called int32
	err := CommitWaitWrite(clock, func(ts time.Time) error {
		atomic.AddInt32(&called, 1)
		return wantErr
	})

	if !errors.Is(err, wantErr) {
		t.Fatalf("got error %v, want %v", err, wantErr)
	}
	if atomic.LoadInt32(&called) != 1 {
		t.Fatalf("propose called %d times, want 1", called)
	}
}
