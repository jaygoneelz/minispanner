package api

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
	"minispanner/internal/txn"
)

// apiThreeNodeCluster is the api package's own copy of the three-node,
// in-process-transport cluster internal/txn uses to reproduce a new leader's
// catch-up window (see internal/txn/leader_ready_test.go). It additionally
// wraps each node's store/coord in a Server, so the scenario can be driven
// through the real HTTP handler rather than the Coordinator directly.
type apiThreeNodeCluster struct {
	ids       []string
	nodes     map[string]*raft.RaftNode
	transport *raft.InProcessTransport
	stores    map[string]*storage.MVCCStore
	coords    map[string]*txn.Coordinator
	servers   map[string]*Server
}

func newAPIThreeNodeCluster(t *testing.T) *apiThreeNodeCluster {
	t.Helper()
	c := &apiThreeNodeCluster{
		ids:     []string{"A", "B", "C"},
		nodes:   map[string]*raft.RaftNode{},
		stores:  map[string]*storage.MVCCStore{},
		coords:  map[string]*txn.Coordinator{},
		servers: map[string]*Server{},
	}
	for _, id := range c.ids {
		var peers []string
		for _, o := range c.ids {
			if o != id {
				peers = append(peers, o)
			}
		}
		c.nodes[id] = raft.NewRaftNode(id, peers, nil)
	}
	c.transport = raft.NewInProcessTransport(c.nodes)
	for _, id := range c.ids {
		c.stores[id] = storage.NewMVCCStore()
		clock := truetime.NewClock()
		clock.SetUncertainty(time.Millisecond)
		c.coords[id] = txn.NewCoordinator(c.nodes[id], c.stores[id], clock)
		c.servers[id] = NewServer(c.stores[id], c.coords[id])
	}
	for _, n := range c.nodes {
		n.Start()
	}
	t.Cleanup(c.stop)
	return c
}

func (c *apiThreeNodeCluster) stop() {
	for _, n := range c.nodes {
		n.Stop()
	}
}

func (c *apiThreeNodeCluster) waitLeader(t *testing.T, exclude string) string {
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

// TestGet_DefaultAsOf_DoesNotServeStaleReadFromNewLeader reproduces the same
// scenario as internal/txn's TestExecute_NewLeaderDoesNotServeStaleReadsBeforeCatchup
// (old leader commits a write, is partitioned off before one follower learns
// the commit index, that follower wins the election holding the entry
// unapplied) but drives the read through the real HTTP GET /kv/{key} path,
// with no as_of, instead of calling the Coordinator directly. Before the fix,
// handleGet's default path read store.SafeTime() with no readiness gate, so a
// GET landing in the new leader's few-millisecond catch-up window could
// return the old, stale value with a 200 instead of either waiting for
// catch-up or refusing with a 503.
func TestGet_DefaultAsOf_DoesNotServeStaleReadFromNewLeader(t *testing.T) {
	c := newAPIThreeNodeCluster(t)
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

	if _, err := c.coords[L].ExecutePut("ctr", []byte("1")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)

	c.transport.Partition(L, X)
	c.transport.Delay(L, F, 30*time.Millisecond)
	go c.coords[L].ExecutePut("ctr", []byte("2"))

	deadline := time.Now().Add(5 * time.Second)
	for {
		if v, _ := c.stores[L].Get("ctr", c.stores[L].SafeTime()); string(v) == "2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("old leader never applied ctr=2")
		}
		time.Sleep(200 * time.Microsecond)
	}
	// Cut the old leader off entirely; F and X must now elect among
	// themselves, with F holding ctr=2 in its log but not yet applied.
	c.transport.Partition(L, F)

	N := c.waitLeader(t, L)
	h := c.servers[N].Handler()

	// Fire the GET as soon as the new leader is visible. AwaitReadyForRead
	// (called from handleGet before it reads SafeTime()) must block out any
	// window where SafeTime() would still resolve to the stale ctr=1, so this
	// single request must end either in the correct, caught-up value or a 503
	// — never a 200 with the old value.
	rec := doRequest(t, h, http.MethodGet, "/kv/ctr", nil)
	switch rec.Code {
	case http.StatusOK:
		var resp getResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decoding GET response: %v", err)
		}
		if !resp.Found || string(resp.Value) != "2" {
			t.Fatalf("stale GET from new leader %s: found=%v value=%q, want ctr=2", N, resp.Found, resp.Value)
		}
	case http.StatusServiceUnavailable:
		// Correct: the new leader refused rather than serving a stale read.
	default:
		t.Fatalf("GET /kv/ctr on new leader %s returned unexpected status %d, body %q", N, rec.Code, rec.Body.String())
	}

	// A follow-up request, once the leader has had time to finish catching
	// up, must succeed with the committed value — proving the first request
	// (whichever outcome it hit) wasn't masking a permanently broken leader.
	deadline = time.Now().Add(5 * time.Second)
	for {
		rec = doRequest(t, h, http.MethodGet, "/kv/ctr", nil)
		if rec.Code == http.StatusOK {
			var resp getResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decoding GET response: %v", err)
			}
			if resp.Found && string(resp.Value) == "2" {
				break
			}
			t.Fatalf("GET on caught-up leader %s: found=%v value=%q, want ctr=2", N, resp.Found, resp.Value)
		}
		if time.Now().After(deadline) {
			t.Fatalf("new leader %s never became ready to serve ctr=2", N)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
