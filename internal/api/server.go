// Package api implements MiniSpanner's HTTP+JSON client API: the spec's
// PUT /kv/{key}, GET /kv/{key}?as_of=<RFC3339> and POST /txn endpoints.
package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"minispanner/internal/storage"
	"minispanner/internal/txn"
)

// Server implements the HTTP+JSON client API on top of a single Raft group.
//
// PUT goes through the Coordinator, not a direct Apply: RaftNode exposes
// only a single OnCommit callback slot, and txn.NewCoordinator claims that
// slot for its own command decoding/apply/signaling the moment coord is
// constructed — before NewServer ever runs. An earlier version of this
// handler proposed a storage.EncodePutCommand-encoded entry through node
// directly and then called store.Apply on it itself, synchronously, from
// the HTTP handler's own goroutine, once commit-wait confirmed the propose
// succeeded. That bypassed the Coordinator's OnCommit and Raft's
// serialized, in-log-order commit delivery entirely: two concurrent PUTs'
// direct-Apply calls could land out of commit order, letting
// MVCCStore.safeTime advance past an entry that had not actually been
// applied yet — defeating the very stale-read refusal GetIfSafe exists to
// provide. It also relied on the Coordinator silently no-op'ing a command
// shape it was never meant to decode (gob's lenient decoding leaves
// mismatched fields zero-valued instead of erroring), rather than on any
// real structural guarantee.
//
// This handler instead calls coord.ExecutePut, which assigns the commit
// timestamp itself (TrueTime-sourced and monotonic relative to every other
// timestamp this Coordinator has assigned — see
// txn.Coordinator.assignCommitTSLocked), proposes the write through the
// Coordinator's own execMu-serialized, Seq-stamped commit path, applies it
// exclusively inside the Coordinator's single OnCommit callback (in Raft's
// own commit order, the same path POST /txn already used), and waits out
// commit-wait before returning. The handler never touches node.Propose,
// store.Apply, or a *truetime.Clock directly at all — Coordinator owns the
// whole write path, including the clock it assigns timestamps from.
type Server struct {
	store *storage.MVCCStore
	coord *txn.Coordinator
}

// NewServer creates a Server. store serves GET reads via GetIfSafe; coord
// executes PUT /kv/{key} and POST /txn requests (including assigning and
// commit-waiting their timestamps).
func NewServer(store *storage.MVCCStore, coord *txn.Coordinator) *Server {
	return &Server{store: store, coord: coord}
}

// maxRequestBodyBytes caps the size of a PUT or txn request body this
// server will read, via http.MaxBytesReader. Without a limit, an
// unauthenticated client could send an arbitrarily large body and force the
// server to buffer all of it in json.Decode before rejecting anything,
// which is an easy, cheap denial-of-service vector for a public HTTP API
// like this one's. 8 MiB comfortably covers any plausible demo payload
// (values are typically a few bytes to a few KB) while bounding worst-case
// memory per request.
const maxRequestBodyBytes = 8 << 20 // 8 MiB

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

	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	var req putRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body (or body too large): "+err.Error(), http.StatusBadRequest)
		return
	}
	if key == "" {
		http.Error(w, "key must not be empty", http.StatusBadRequest)
		return
	}

	commitTS, err := s.coord.ExecutePut(key, req.Value)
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

// handleGet serves GET /kv/{key}?as_of=<RFC3339>. When as_of is omitted, it
// defaults to this replica's own store.SafeTime() — the most recent
// snapshot it can certify as fully applied — rather than wall-clock
// time.Now().
//
// Defaulting to time.Now() (the original behavior) meant a GET with no
// explicit as_of was refused with 503 far more often than a client would
// reasonably expect: by the time any PUT's commit-wait returns, safeTime
// (== that write's own commitTS) is already at least one clock-uncertainty
// window behind wall-clock "now" — commit-wait only returns once wall-clock
// time has passed commitTS + uncertainty, so "now" at any later instant,
// including the very next request, is already further ahead still. In
// practice this made a bare GET immediately following a PUT fail 503 every
// time (see Review Focus finding C2), including in the CI chaos-export
// history, where every recorded read had ok=false and Elle's check ran over
// zero successful reads — making "zero violations" prove nothing.
//
// Defaulting to SafeTime() instead changes the unqualified GET's contract
// from "the value as of this exact instant" (which a single-replica demo
// with simulated clock uncertainty cannot serve promptly without either
// this default or a client willing to wait) to "the most recent value this
// replica can certify" — always honest (GetIfSafe can never refuse
// asOf == SafeTime(), since asOf is never *after* SafeTime() in that case)
// and, given internal/txn's periodic closed-timestamp advance
// (Coordinator.RunClosedTimestampLoop), never more than one advance
// interval stale even on an idle cluster. A caller that genuinely needs a
// specific instant (e.g. read-your-writes against a precise commit_ts from
// an earlier PUT response) still passes as_of explicitly, and still gets a
// real 503 if that instant is ahead of what this replica has caught up to.
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	asOf := s.store.SafeTime()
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
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	var req txnRequestBody
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body (or body too large): "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(req.Reads) == 0 && len(req.Writes) == 0 {
		http.Error(w, "txn must have at least one read or write key", http.StatusBadRequest)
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
