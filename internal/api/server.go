// Package api implements MiniSpanner's HTTP+JSON client API: the spec's
// PUT /kv/{key}, GET /kv/{key}?as_of=<RFC3339> and POST /txn endpoints.
package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"minispanner/internal/commit"
	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
	"minispanner/internal/txn"
)

// errNotLeader is returned internally when a PUT's propose callback finds
// the wrapped RaftNode is not currently the leader.
var errNotLeader = errors.New("api: raft node is not the leader")

// Server implements the HTTP+JSON client API on top of a single Raft group.
//
// Clock sourcing: the spec's task brief lists NewServer's signature as
// taking (node, store, coord) only, but the PUT handler needs a
// *truetime.Clock to drive commit.CommitWaitWrite (Task 8), and nothing
// upstream of this task produces one the server could otherwise reach. This
// implementation adds *truetime.Clock as a fourth constructor parameter
// rather than having Server construct its own clock internally, so that a
// caller wiring up a real cluster can share one Clock (and its uncertainty
// bound) across every node's API server, and so tests can inject a
// low-uncertainty Clock to keep commit-wait fast.
//
// Applying PUT writes directly, bypassing RaftNode.OnCommit: a PUT's write
// is encoded with storage.EncodePutCommand and driven through
// RaftNode.Propose (inside the CommitWaitWrite callback below), exactly as
// the task brief describes, so it is replicated through the Raft log like
// any other write. However, RaftNode exposes only a single OnCommit
// callback slot, and txn.NewCoordinator claims that slot for its own
// txnCommand decoding/apply/signaling the moment coord is constructed —
// before NewServer ever runs. If the PUT path relied on that same OnCommit
// callback to apply its putCommand-encoded entries to the MVCCStore (as
// storage.MVCCStore.Apply is designed to do), those entries would instead
// reach the Coordinator's onCommit, which decodes them as txnCommand values;
// gob's decoder does not error on a putCommand-shaped payload decoded as a
// txnCommand (mismatched fields simply come back zero-valued), so the
// Coordinator would silently treat every PUT as a no-op write-set — the
// value would never reach the store, and MVCCStore.safeTime (which only
// advances inside Apply) would never move either, making every subsequent
// GetIfSafe call look unsafe.
//
// To get a working PUT path without modifying the storage or txn packages
// (out of this task's scope) or re-registering OnCommit out from under the
// Coordinator (which would silently break every POST /txn call waiting on
// its own commit signal), the PUT handler calls store.Apply directly,
// synchronously, with the same encoded command it just drove through
// Propose, once CommitWaitWrite confirms the propose succeeded. This keeps
// the entry's effect on this replica (value + safeTime) correct and
// immediately visible to a subsequent GET on the same server, while the
// Propose call still gives the write its place in the replicated log.
type Server struct {
	node  *raft.RaftNode
	store *storage.MVCCStore
	coord *txn.Coordinator
	clock *truetime.Clock
}

// NewServer creates a Server. node is used to propose single-key PUT writes
// (see the Server doc comment for how those are applied); store serves GET
// reads via GetIfSafe; coord executes POST /txn requests; clock drives
// commit-wait for PUT.
func NewServer(node *raft.RaftNode, store *storage.MVCCStore, coord *txn.Coordinator, clock *truetime.Clock) *Server {
	return &Server{node: node, store: store, coord: coord, clock: clock}
}

// Handler returns the server's http.Handler, routing the spec's three
// client API endpoints.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /kv/{key}", s.handlePut)
	mux.HandleFunc("GET /kv/{key}", s.handleGet)
	mux.HandleFunc("POST /txn", s.handleTxn)
	return mux
}

// putRequest is the PUT /kv/{key} request body. Value is JSON-marshaled as
// base64 by encoding/json's default []byte handling.
type putRequest struct {
	Value []byte `json:"value"`
}

// putResponse is the PUT /kv/{key} response body.
type putResponse struct {
	CommitTS time.Time `json:"commit_ts"`
}

// getResponse is the GET /kv/{key} response body.
type getResponse struct {
	Value []byte `json:"value"`
	Found bool   `json:"found"`
}

// txnRequestBody is the POST /txn request body: a direct JSON rendering of
// txn.TxnRequest's Reads/Writes fields (Mutate has no JSON representation
// and is never set by this handler).
type txnRequestBody struct {
	Reads  []string          `json:"reads"`
	Writes map[string][]byte `json:"writes"`
}

// txnResponseBody is the POST /txn response body.
type txnResponseBody struct {
	Values   map[string][]byte `json:"values"`
	CommitTS time.Time         `json:"commit_ts"`
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	var req putRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}

	var (
		commitTS time.Time
		payload  []byte
		index    uint64
		term     uint64
	)
	err := commit.CommitWaitWrite(s.clock, func(ts time.Time) error {
		commitTS = ts
		p, encErr := storage.EncodePutCommand(key, req.Value, ts)
		if encErr != nil {
			return encErr
		}
		idx, t, isLeader := s.node.Propose(p)
		if !isLeader {
			return errNotLeader
		}
		payload, index, term = p, idx, t
		return nil
	})
	if err != nil {
		if errors.Is(err, errNotLeader) {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// See the Server doc comment: applied directly rather than relying on
	// RaftNode's single OnCommit slot, which the Coordinator already owns.
	s.store.Apply(raft.LogEntry{Term: term, Index: index, Command: payload})

	writeJSON(w, http.StatusOK, putResponse{CommitTS: commitTS})
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	asOf := time.Now()
	if raw := r.URL.Query().Get("as_of"); raw != "" {
		parsed, err := parseAsOf(raw)
		if err != nil {
			http.Error(w, "invalid as_of: "+err.Error(), http.StatusBadRequest)
			return
		}
		asOf = parsed
	}

	value, found, safe := s.store.GetIfSafe(key, asOf)
	if !safe {
		http.Error(w, "as_of is ahead of this replica's safe time", http.StatusServiceUnavailable)
		return
	}

	writeJSON(w, http.StatusOK, getResponse{Value: value, Found: found})
}

func (s *Server) handleTxn(w http.ResponseWriter, r *http.Request) {
	var req txnRequestBody
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}

	result, err := s.coord.Execute(txn.TxnRequest{Reads: req.Reads, Writes: req.Writes})
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	writeJSON(w, http.StatusOK, txnResponseBody{Values: result.Values, CommitTS: result.CommitTS})
}

// parseAsOf parses an as_of query parameter, accepting both RFC3339Nano
// (fractional seconds) and plain RFC3339 timestamps.
func parseAsOf(raw string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC3339, raw)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
