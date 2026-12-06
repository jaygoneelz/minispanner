package truetime

import (
	"sync"
	"testing"
	"time"
)

func TestNow_ReturnsIntervalBoundingRealTime(t *testing.T) {
	c := NewClock()
	c.SetUncertainty(5 * time.Millisecond)

	before := time.Now()
	earliest, latest := c.Now()
	after := time.Now()

	// The true wall-clock time lies somewhere in [before, after]. The
	// returned interval must contain it, i.e. earliest <= true <= latest.
	// Since the true time is at least `before`, latest must reach it, and
	// since it is at most `after`, earliest must not exceed it.
	if latest.Before(before) {
		t.Fatalf("latest %v is before actual time lower bound %v", latest, before)
	}
	if earliest.After(after) {
		t.Fatalf("earliest %v is after actual time upper bound %v", earliest, after)
	}
	if earliest.After(latest) {
		t.Fatalf("earliest %v must not be after latest %v", earliest, latest)
	}
}

func TestNow_ZeroUncertaintyCollapsesInterval(t *testing.T) {
	c := NewClock()
	earliest, latest := c.Now()
	if !earliest.Equal(latest) {
		t.Fatalf("expected zero-width interval by default, got [%v, %v]", earliest, latest)
	}
}

func TestSetUncertainty_WidensInterval(t *testing.T) {
	c := NewClock()
	c.SetUncertainty(10 * time.Millisecond)

	earliest, latest := c.Now()
	width := latest.Sub(earliest)

	// Width should be about 2*uncertainty; allow slack for the two
	// time.Now() reads inside Now().
	if width < 20*time.Millisecond {
		t.Fatalf("interval width %v, want at least 20ms", width)
	}
	if width > 25*time.Millisecond {
		t.Fatalf("interval width %v, want about 20ms", width)
	}
}

func TestSetUncertainty_CanNarrowInterval(t *testing.T) {
	c := NewClock()
	c.SetUncertainty(50 * time.Millisecond)
	c.SetUncertainty(1 * time.Millisecond)

	earliest, latest := c.Now()
	if width := latest.Sub(earliest); width > 5*time.Millisecond {
		t.Fatalf("interval width %v after narrowing to 1ms, want <= 5ms", width)
	}
}

func TestSetUncertainty_NegativeIsClampedToZero(t *testing.T) {
	c := NewClock()
	c.SetUncertainty(-time.Second)

	earliest, latest := c.Now()
	if !earliest.Equal(latest) {
		t.Fatalf("negative uncertainty should yield zero width, got [%v, %v]", earliest, latest)
	}
}

func TestClock_ConcurrentSetAndNowIsSafe(t *testing.T) {
	c := NewClock()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				c.SetUncertainty(time.Duration(j%7) * time.Millisecond)
			}
		}(i)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				e, l := c.Now()
				if e.After(l) {
					t.Errorf("earliest %v after latest %v", e, l)
					return
				}
			}
		}()
	}
	wg.Wait()
}
