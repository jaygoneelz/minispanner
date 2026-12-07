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
// PUT goes through the Coordinator, not a direct Apply: RaftNode exposes
// only a single OnCommit callback slot, and txn.NewCoordinator claims that
// slot for its own command decoding/apply/signaling the moment coord is
// constructed — before NewServer ever runs. An earlier version of this
// handler proposed a storage.EncodePutCommand-encoded entry through node
// directly and then called store.Apply on it itself, synchronously, from
// the HTTP handler's own goroutine, once CommitWaitWrite confirmed the
// propose succeeded. That bypassed the Coordinator's OnCommit and Raft's
// serialized, in-log-order commit delivery entirely: two concurrent PUTs'
// direct-Apply calls could land out of commit order, letting
// MVCCStore.safeTime advance past an entry that had not actually been
// applied yet — defeating the very stale-read refusal GetIfSafe exists to
// provide. It also relied on the Coordinator silently no-op'ing a command
// shape it was never meant to decode (gob's lenient decoding leaves
// mismatched fields zero-valued instead of erroring), rather than on any
// real structural guarantee.
//
// This handler instead calls coord.ExecutePut, which proposes the write
// through the Coordinator's own execMu-serialized, Seq-stamped commit path
// and applies it exclusively inside the Coordinator's single OnCommit
// callback, in Raft's own commit order — the same path POST /txn already
// used. The handler no longer touches store or node.Propose directly at
// all.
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

	var commitTS time.Time
	err := commit.CommitWaitWrite(s.clock, func(ts time.Time) error {
		commitTS = ts
		return s.coord.ExecutePut(key, req.Value, ts)
	})
	if err != nil {
		if errors.Is(err, txn.ErrNotLeader) {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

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
