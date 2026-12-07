// Command minispanner runs a single-process, three-node MiniSpanner cluster:
// each node is a RaftNode + TrueTime Clock + MVCCStore + txn.Coordinator,
// wired to its peers through one in-process transport, with the HTTP+JSON
// client API and the operator dashboard served together on one http.Server.
//
// Per the spec's Section 7 deployment model, all three simulated nodes run
// as goroutines in this one binary; inter-node RPCs go through
// raft.InProcessTransport (not real sockets), which is also what lets the
// chaos harness drop/delay specific node pairs deterministically.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"minispanner/internal/api"
	"minispanner/internal/chaos"
	"minispanner/internal/dashboard"
	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
	"minispanner/internal/txn"
)

// clockUncertainty is the simulated TrueTime half-width applied to every
// node's Clock. truetime.NewClock defaults to zero uncertainty, which makes
// commit.CommitWaitWrite a no-op (it waits until earliest > commit_ts, and
// with zero uncertainty earliest == latest == commit_ts already). 75ms is a
// plausible simulated clock-uncertainty bound for this demo: large enough
// that commit-wait is visibly doing something (and that the dashboard's
// clock-skew injection control has real room to widen it further), small
// enough that it doesn't make every write feel sluggish.
const clockUncertainty = 75 * time.Millisecond

// closedTimestampInterval is how often each node's Coordinator proposes a
// closed-timestamp advance when it is leader (see
// Coordinator.RunClosedTimestampLoop). Chosen well under the Raft election
// timeout (150-300ms) so it never meaningfully competes with real traffic,
// but frequent enough that an idle cluster's default GET (as_of defaulting
// to SafeTime(), see api.Server.handleGet) never looks more than about
// 200ms + the clock's uncertainty stale.
const closedTimestampInterval = 200 * time.Millisecond

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address for the API + dashboard")
	reportPath := flag.String("report", "report/latest.json", "path to the CI-produced verification report (Task 15/16)")
	dataDir := flag.String("data-dir", "", "directory Raft persistence reads/writes its per-node state files in (empty: the process's working directory)")
	flag.Parse()

	ids := []string{"A", "B", "C"}

	// RaftNode and InProcessTransport are circularly dependent: a node needs
	// a Transport to be constructed, but InProcessTransport needs the full
	// node map to wire each node's transport field. This is resolved the
	// same way the raft/api/txn/dashboard/chaos test suites all do it (see
	// e.g. internal/api/server_test.go's newTestServer): construct every
	// RaftNode with a nil transport first, then hand the completed map to
	// NewInProcessTransport, which back-fills each node's transport.
	//
	// Each node is loaded via raft.LoadRaftNode (not raft.NewRaftNode)
	// against dataDir, so a previously persisted term/vote/log is actually
	// restored on restart — closing the other half of Review Focus finding
	// C3 (persistence was written on every operation but never read back).
	nodes := make(map[string]*raft.RaftNode, len(ids))
	for _, id := range ids {
		var peers []string
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		n, err := raft.LoadRaftNode(id, peers, nil, *dataDir)
		if err != nil {
			log.Fatalf("minispanner: loading persisted state for node %s from %q: %v", id, *dataDir, err)
		}
		nodes[id] = n
	}
	transport := raft.NewInProcessTransport(nodes)
	harness := chaos.NewHarness(transport)

	// One MVCCStore and one TrueTime Clock per node: each node applies its
	// own committed entries to its own store (see below), and the
	// dashboard's clock-skew injection and replication-lag reporting both
	// need a real, independent Clock/Store per node rather than one shared
	// instance.
	stores := make(map[string]*storage.MVCCStore, len(ids))
	clocks := make(map[string]*truetime.Clock, len(ids))
	for _, id := range ids {
		stores[id] = storage.NewMVCCStore()
		clock := truetime.NewClock()
		clock.SetUncertainty(clockUncertainty)
		clocks[id] = clock
	}

	// Every node gets its own txn.Coordinator, which claims that node's
	// single OnCommit slot (see internal/txn's Coordinator doc comment) and
	// applies every committed entry — transactions and single-key PUTs
	// alike — to that node's own MVCCStore in Raft's own commit order. This
	// isn't just the leader: a follower that later becomes leader (after a
	// crash or partition heals) needs its own Coordinator already wired up
	// and its own store already caught up, so every node is symmetric here.
	// Each node also gets its own api.Server wrapping that same
	// node/store/coordinator/clock, so a request can be served by whichever
	// node is currently leader.
	coords := make(map[string]*txn.Coordinator, len(ids))
	apiServers := make(map[string]*api.Server, len(ids))
	for _, id := range ids {
		coord := txn.NewCoordinator(nodes[id], stores[id], clocks[id])
		coords[id] = coord
		apiServers[id] = api.NewServer(stores[id], coord)
	}

	for _, n := range nodes {
		n.Start()
	}

	// Each node's Coordinator periodically advances its own replica's
	// closed timestamp (MVCCStore.safeTime) even without a real write —
	// a no-op on any node that isn't currently leader (see
	// Coordinator.maybeAdvanceClosedTimestamp). This is Review Focus
	// finding C2's fix: without it, safeTime only ever moves on a real
	// write, so GET's default as_of (this replica's own SafeTime(), see
	// api.Server.handleGet) would go stale indefinitely on an idle cluster,
	// and the dashboard's per-node replication-lag figure would grow
	// unboundedly even on a healthy cluster.
	closedTSStop := make(chan struct{})
	defer close(closedTSStop)
	for _, coord := range coords {
		go coord.RunClosedTimestampLoop(closedTimestampInterval, closedTSStop)
	}

	log.Printf("waiting for initial leader election among %v", ids)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		leaderFound := false
		for _, n := range nodes {
			if n.Role() == raft.Leader {
				leaderFound = true
				break
			}
		}
		if leaderFound {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for id, n := range nodes {
		if n.Role() == raft.Leader {
			log.Printf("initial leader: %s (term %d)", id, n.CurrentTerm())
		}
	}

	dash := dashboard.NewDashboardServer(nodes, stores, clocks, harness)
	dash.SetReportPath(*reportPath)

	// The client API's PUT/GET/txn handlers only work against the current
	// Raft leader (writes must Propose through it; reads could in principle
	// go to any replica, but routing every request through the leader keeps
	// this demo's HTTP surface simple). Since the leader can change at any
	// time (election, crash, partition), leaderAPIHandler picks whichever
	// node currently reports Role() == Leader at request time — the same
	// pattern Task 17's throwaway test harness used — rather than binding
	// the API permanently to whichever node happened to win the initial
	// election.
	leaderAPIHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var best string
		var bestTerm uint64
		for _, id := range ids {
			if nodes[id].Role() == raft.Leader && nodes[id].CurrentTerm() >= bestTerm {
				best = id
				bestTerm = nodes[id].CurrentTerm()
			}
		}
		if best == "" {
			http.Error(w, "no leader available", http.StatusServiceUnavailable)
			return
		}
		apiServers[best].Handler().ServeHTTP(w, r)
	})

	// Both the client API and the dashboard (state/report/chaos controls
	// plus its static frontend) are served on one mux behind one
	// http.Server, per the brief's Step 1 and the spec's Section 7
	// single-binary deployment model. The three explicit API patterns are
	// registered first; dash.Handler()'s own bare "/" pattern (serving the
	// dashboard's four endpoints plus its embedded static frontend) only
	// ever matches requests none of them claimed.
	mux := http.NewServeMux()
	mux.Handle("/kv/", leaderAPIHandler)
	mux.Handle("/txn", leaderAPIHandler)
	mux.Handle("/", dash.Handler())

	srv := &http.Server{
		Addr:    *addr,
		Handler: mux,
		// Review Focus finding I4: a public HTTP server with no timeouts at
		// all is vulnerable to a slow-client denial-of-service (a connection
		// that opens and then sends/reads at a trickle, tying up a goroutine
		// and a file descriptor indefinitely). These bound the worst case
		// without affecting any real request this demo's API makes, which
		// all complete in well under a second even under injected chaos.
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	log.Printf("minispanner listening on %s (report path: %s)", *addr, *reportPath)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("minispanner: server error: %v", err)
	}
}
