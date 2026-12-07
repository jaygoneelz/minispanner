// Package dashboard implements MiniSpanner's operator-facing HTTP API: a
// read-only view of cluster state and the latest CI verification report,
// plus endpoints for manually injecting chaos (partitions, clock skew) into
// a running cluster for demos and exploration.
package dashboard

import (
	"encoding/json"
	"net/http"
	"os"
	"time"

	"minispanner/internal/chaos"
	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
)

// defaultReportPath is where report/latest.json lives relative to the
// binary's working directory, per Task 15: CI commits the combined
// verification report there.
const defaultReportPath = "report/latest.json"

// DashboardServer serves cluster state, the latest verification report, and
// chaos-injection endpoints for a running MiniSpanner cluster.
//
// Constructor signature: the brief lists
// NewDashboardServer(nodes []*raft.RaftNode, harness *chaos.Harness). A bare
// slice of nodes loses the one thing every other handler here needs to key
// off of — each node's string ID (RaftNode.id is unexported, and there is no
// exported getter: every other package that wires up a cluster, e.g.
// internal/chaos's and internal/api's own tests, does so with a
// map[string]*raft.RaftNode precisely so callers never lose track of which
// node is which). GET /dashboard/state has to report per-node role/term
// keyed by node ID, and POST /dashboard/chaos/partition has to validate the
// two node names a caller supplies against real cluster members, so nodes is
// a map[string]*raft.RaftNode here instead of a slice.
//
// Two more parameters were added for the same reason, following Task 11's
// precedent of extending a brief's listed constructor signature rather than
// having the server construct dependencies it has no way to build itself:
//
//   - stores map[string]*storage.MVCCStore: GET /dashboard/state reports a
//     replication-lag figure per node (see nodeState's doc comment for the
//     exact definition), which requires each node's own MVCCStore.SafeTime —
//     nothing upstream of this task hands DashboardServer a store any other
//     way.
//   - clocks map[string]*truetime.Clock: POST /dashboard/chaos/skew calls
//     chaos.Harness.InjectSkew(node string, clock *truetime.Clock, d
//     time.Duration), which needs the *truetime.Clock belonging to the named
//     node. Mirrors Task 11's Server, which added a *truetime.Clock
//     constructor parameter for the same reason (nothing upstream produces
//     one the server could otherwise reach).
type DashboardServer struct {
	nodes   map[string]*raft.RaftNode
	stores  map[string]*storage.MVCCStore
	clocks  map[string]*truetime.Clock
	harness *chaos.Harness

	reportPath string
}

// NewDashboardServer creates a DashboardServer. nodes, stores and clocks
// must share the same keys (one entry per cluster member, keyed by node
// ID); harness is the chaos.Harness wired to the same cluster's transport.
// The report path defaults to "report/latest.json" (relative to the
// binary's working directory) and can be overridden with SetReportPath,
// e.g. in tests, to point at a fixture.
func NewDashboardServer(nodes map[string]*raft.RaftNode, stores map[string]*storage.MVCCStore, clocks map[string]*truetime.Clock, harness *chaos.Harness) *DashboardServer {
	return &DashboardServer{
		nodes:      nodes,
		stores:     stores,
		clocks:     clocks,
		harness:    harness,
		reportPath: defaultReportPath,
	}
}

// SetReportPath overrides the path GET /dashboard/report reads from.
func (s *DashboardServer) SetReportPath(path string) {
	s.reportPath = path
}

// Handler returns the server's http.Handler, routing the dashboard's four
// endpoints.
func (s *DashboardServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /dashboard/state", s.handleState)
	mux.HandleFunc("GET /dashboard/report", s.handleReport)
	mux.HandleFunc("POST /dashboard/chaos/partition", s.handleChaosPartition)
	mux.HandleFunc("POST /dashboard/chaos/skew", s.handleChaosSkew)
	return mux
}

// nodeState is one cluster member's reported state.
//
// ReplicationLag is the time elapsed since that node's MVCCStore last
// advanced its safe-read watermark (time.Since(store.SafeTime())), in
// milliseconds. The brief leaves the exact lag formula to judgment; this one
// was chosen because it directly answers the operator-facing question this
// endpoint exists for — "how far behind real time can this node's reads be
// trusted as of right now?" — without needing a second node's state as a
// reference point, unlike e.g. "my safeTime minus the leader's safeTime",
// which breaks down whenever the leader itself is unreachable (the case an
// operator most wants visibility into during a partition). A healthy,
// actively-committing node reports a small, roughly constant lag (dominated
// by commit-wait and propagation delay); a node that has stopped advancing
// safeTime (e.g. partitioned from the leader) shows this value grow
// unboundedly over time, which is the signal an operator is looking for.
type nodeState struct {
	Role             string `json:"role"`
	Term             uint64 `json:"term"`
	ReplicationLagMS int64  `json:"replication_lag_ms"`
}

func (s *DashboardServer) handleState(w http.ResponseWriter, r *http.Request) {
	out := make(map[string]nodeState, len(s.nodes))
	for id, n := range s.nodes {
		lag := int64(0)
		if store, ok := s.stores[id]; ok {
			lag = time.Since(store.SafeTime()).Milliseconds()
		}
		out[id] = nodeState{
			Role:             n.Role().String(),
			Term:             n.CurrentTerm(),
			ReplicationLagMS: lag,
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// handleReport serves report/latest.json's raw bytes as-is, so the response
// is guaranteed byte-identical to what CI produced: it is never
// unmarshaled/re-marshaled here, since that could silently reorder fields,
// change number formatting, or drop unknown ones.
func (s *DashboardServer) handleReport(w http.ResponseWriter, r *http.Request) {
	data, err := os.ReadFile(s.reportPath)
	if err != nil {
		if os.IsNotExist(err) {
			http.Error(w, "report not found", http.StatusNotFound)
			return
		}
		http.Error(w, "failed to read report: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(data)
}

// partitionRequest is POST /dashboard/chaos/partition's request body.
// Duration is a Go duration string (e.g. "500ms", "2s"), parsed with
// time.ParseDuration.
type partitionRequest struct {
	NodeA    string `json:"node_a"`
	NodeB    string `json:"node_b"`
	Duration string `json:"duration"`
}

func (s *DashboardServer) handleChaosPartition(w http.ResponseWriter, r *http.Request) {
	var req partitionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if _, ok := s.nodes[req.NodeA]; !ok {
		http.Error(w, "unknown node_a: "+req.NodeA, http.StatusBadRequest)
		return
	}
	if _, ok := s.nodes[req.NodeB]; !ok {
		http.Error(w, "unknown node_b: "+req.NodeB, http.StatusBadRequest)
		return
	}
	d, err := time.ParseDuration(req.Duration)
	if err != nil {
		http.Error(w, "invalid duration: "+err.Error(), http.StatusBadRequest)
		return
	}
	s.harness.InjectPartition(req.NodeA, req.NodeB, d)
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

// skewRequest is POST /dashboard/chaos/skew's request body. Duration is a Go
// duration string, parsed with time.ParseDuration, and becomes the named
// node's clock's new uncertainty half-width (see
// truetime.Clock.SetUncertainty).
type skewRequest struct {
	Node     string `json:"node"`
	Duration string `json:"duration"`
}

func (s *DashboardServer) handleChaosSkew(w http.ResponseWriter, r *http.Request) {
	var req skewRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}
	clock, ok := s.clocks[req.Node]
	if !ok {
		http.Error(w, "unknown node: "+req.Node, http.StatusBadRequest)
		return
	}
	d, err := time.ParseDuration(req.Duration)
	if err != nil {
		http.Error(w, "invalid duration: "+err.Error(), http.StatusBadRequest)
		return
	}
	s.harness.InjectSkew(req.Node, clock, d)
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
