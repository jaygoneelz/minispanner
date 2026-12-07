package txn

import (
	"errors"
	"testing"
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
)

// threeNodeCluster is a fully wired A/B/C cluster where every node has its own
// store, clock and Coordinator registered before Start, as in cmd/minispanner.
type threeNodeCluster struct {
	ids       []string
	nodes     map[string]*raft.RaftNode
	transport *raft.InProcessTransport
	stores    map[string]*storage.MVCCStore
	clocks    map[string]*truetime.Clock
	coords    map[string]*Coordinator
}

func newThreeNodeCluster(t *testing.T, dataDir string, uncertainty time.Duration) *threeNodeCluster {
	t.Helper()
	c := &threeNodeCluster{
		ids:    []string{"A", "B", "C"},
		nodes:  map[string]*raft.RaftNode{},
		stores: map[string]*storage.MVCCStore{},
		clocks: map[string]*truetime.Clock{},
		coords: map[string]*Coordinator{},
	}
	for _, id := range c.ids {
		var peers []string
		for _, o := range c.ids {
			if o != id {
				peers = append(peers, o)
			}
		}
		n, err := raft.LoadRaftNode(id, peers, nil, dataDir)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = n
	}
	c.transport = raft.NewInProcessTransport(c.nodes)
	for _, id := range c.ids {
		c.stores[id] = storage.NewMVCCStore()
		c.clocks[id] = truetime.NewClock()
		c.clocks[id].SetUncertainty(uncertainty)
		c.coords[id] = NewCoordinator(c.nodes[id], c.stores[id], c.clocks[id])
	}
	for _, n := range c.nodes {
		n.Start()
	}
	t.Cleanup(c.stop)
	return c
}

func (c *threeNodeCluster) stop() {
	for _, n := range c.nodes {
		n.Stop()
	}
}

func (c *threeNodeCluster) waitLeader(t *testing.T, exclude string) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			if id != exclude && c.nodes[id].Role() == raft.Leader {
				return id
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("no leader elected within deadline")
	return ""
}

func increment(vals map[string][]byte) map[string][]byte {
	return map[string][]byte{"ctr": encodeInt(decodeInt(vals["ctr"]) + 1)}
}

// executeRetrying retries only the errors a client is told to retry: the node
// still catching up after election, or a lost leadership race.
func executeRetrying(t *testing.T, c *Coordinator, req TxnRequest) TxnResult {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		r, err := c.Execute(req)
		if err == nil {
			return r
		}
		if !errors.Is(err, ErrLeaderNotReady) || time.Now().After(deadline) {
			t.Fatalf("execute: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The old leader's clock runs far ahead (1s uncertainty), so ctr=5 is
// committed at a timestamp the new leader's own clock has not reached yet.
// The new leader's increments must still be stamped after it, or reads at
// SafeTime() resolve to the older-looking ctr=5 and an increment vanishes.
func TestExecute_CrossLeaderTimestampRegression_NoLostUpdate(t *testing.T) {
	c := newThreeNodeCluster(t, t.TempDir(), 10*time.Millisecond)
	L := c.waitLeader(t, "")
	c.clocks[L].SetUncertainty(1 * time.Second)

	go c.coords[L].ExecutePut("ctr", encodeInt(5))

	deadline := time.Now().Add(5 * time.Second)
	for {
		applied := true
		for _, id := range c.ids {
			if _, found := c.stores[id].Get("ctr", c.stores[id].SafeTime()); !found {
				applied = false
			}
		}
		if applied {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ctr=5 never applied on every replica")
		}
		time.Sleep(time.Millisecond)
	}
	for _, id := range c.ids {
		if id != L {
			c.transport.Partition(L, id)
		}
	}

	N := c.waitLeader(t, L)
	for i := 0; i < 2; i++ {
		executeRetrying(t, c.coords[N], TxnRequest{Reads: []string{"ctr"}, Mutate: increment})
	}

	v, _, _ := c.stores[N].GetIfSafe("ctr", c.stores[N].SafeTime())
	if got := decodeInt(v); got != 7 {
		t.Fatalf("lost update: ctr=5 then two acknowledged increments on new leader %s, final ctr=%d, want 7", N, got)
	}
}

// The old leader commits ctr=2 while its link to F is slow, then is cut off
// before F learns the commit index. F wins the election holding ctr=2 in its
// log but not yet applied; its first transaction must not read ctr=1.
func TestExecute_NewLeaderDoesNotServeStaleReadsBeforeCatchup(t *testing.T) {
	c := newThreeNodeCluster(t, t.TempDir(), time.Millisecond)
	L := c.waitLeader(t, "")
	var F, X string
	for _, id := range c.ids {
		if id == L {
			continue
		}
		if F == "" {
			F = id
		} else {
			X = id
		}
	}

	if _, err := c.coords[L].ExecutePut("ctr", encodeInt(1)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	c.transport.Partition(L, X)
	c.transport.Delay(L, F, 30*time.Millisecond)
	go c.coords[L].Execute(TxnRequest{Reads: []string{"ctr"}, Mutate: increment})

	deadline := time.Now().Add(5 * time.Second)
	for {
		if v, _ := c.stores[L].Get("ctr", c.stores[L].SafeTime()); decodeInt(v) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("old leader never applied ctr=2")
		}
		time.Sleep(200 * time.Microsecond)
	}
	c.transport.Partition(L, F)

	N := c.waitLeader(t, L)
	r := executeRetrying(t, c.coords[N], TxnRequest{Reads: []string{"ctr"}, Mutate: increment})
	if got := decodeInt(r.Values["ctr"]); got != 3 {
		t.Fatalf("new leader %s wrote ctr=%d from a stale read, want 3", N, got)
	}
	final, _ := c.stores[N].Get("ctr", c.stores[N].SafeTime())
	if got := decodeInt(final); got != 3 {
		t.Fatalf("committed increment lost: final ctr=%d, want 3", got)
	}
}

// After a restart the new leader replays the persisted log when its no-op
// commits, and those entries carry Seq values a fresh Coordinator hands out
// again. Here the replay lands while the new leader's own first write is in
// flight and that write then fails to replicate. The write must not be
// acknowledged on the strength of an old entry with the same Seq.
func TestRestart_ReplayDoesNotFalselyMatchNewCoordinatorWait(t *testing.T) {
	dir := t.TempDir()
	c := newThreeNodeCluster(t, dir, time.Millisecond)
	L := c.waitLeader(t, "")
	for i := 0; i < 10; i++ {
		if _, err := c.coords[L].ExecutePut("k", []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(100 * time.Millisecond)
	c.stop()
	time.Sleep(50 * time.Millisecond)

	c = newThreeNodeCluster(t, dir, time.Millisecond)
	for _, a := range c.ids {
		for _, b := range c.ids {
			if a < b {
				c.transport.Delay(a, b, 30*time.Millisecond)
			}
		}
	}
	L = c.waitLeader(t, "")
	time.Sleep(5 * time.Millisecond) // the no-op is now in flight to both peers
	var B, C string
	for _, id := range c.ids {
		if id != L {
			if B == "" {
				B = id
			} else {
				C = id
			}
		}
	}
	// The no-op still reaches B and commits; anything sent from here on to B
	// is held long enough to be cut off below, and C is unreachable.
	c.transport.Delay(L, B, 500*time.Millisecond)
	c.transport.Partition(L, C)

	errCh := make(chan error, 1)
	go func() {
		_, err := c.coords[L].ExecutePut("after-restart", []byte("x"))
		errCh <- err
	}()
	time.Sleep(100 * time.Millisecond)
	c.transport.Partition(L, B)

	select {
	case err := <-errCh:
		if err != nil {
			return // refused or timed out: correct, the write never committed
		}
		store := c.stores[L]
		if _, found := store.Get("after-restart", store.SafeTime()); !found {
			t.Fatal("ExecutePut acknowledged a write that never committed (matched a replayed entry's Seq)")
		}
		if v, _ := store.Get("k", store.SafeTime()); len(v) != 1 || v[0] != 9 {
			t.Fatalf("replayed state wrong after restart: k=%v, want [9]", v)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("ExecutePut did not return")
	}
}

// The closed-timestamp loop must not add a log entry when a write advanced
// safe time within the last interval; on an idle cluster it still must.
func TestClosedTimestamp_SkipsRoundAfterRecentWrite(t *testing.T) {
	coord := newLeaderCoordinator(t)
	if _, err := coord.ExecutePut("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	before := coord.store.SafeTime()
	coord.maybeAdvanceClosedTimestamp(time.Hour)
	if got := coord.store.SafeTime(); !got.Equal(before) {
		t.Fatalf("advance proposed despite a write moments ago: safe time %v -> %v", before, got)
	}
	coord.maybeAdvanceClosedTimestamp(time.Nanosecond)
	if got := coord.store.SafeTime(); !got.After(before) {
		t.Fatalf("idle advance did not move safe time past %v", before)
	}
}
