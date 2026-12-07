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
// All writes (PUT and POST /txn) go through the Coordinator, which assigns
// commit timestamps, applies commits in Raft order, and waits out
// commit-wait; the handlers never touch Raft or the clock directly.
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
		if errors.Is(err, txn.ErrNotLeader) || errors.Is(err, txn.ErrLeaderNotReady) {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, putResponse{CommitTS: commitTS})
}

// handleGet serves GET /kv/{key}?as_of=<RFC3339>. Without as_of it reads at
// this replica's SafeTime(): the latest snapshot it can certify as fully
// applied, which the closed-timestamp loop keeps close to wall-clock time
// even when idle. Before taking that default SafeTime(), it waits for this
// leader's own readiness barrier (the same one PUT and txn Execute wait on),
// since a newly elected leader's SafeTime() can otherwise look current while
// it is still a few milliseconds into applying entries earlier leaders
// committed — serving a stale read. An explicit as_of is never gated this
// way: it only ever reads what GetIfSafe already proves is safe against
// SafeTime(), so there's nothing for the barrier to protect there. An
// explicit as_of ahead of SafeTime() still gets a 503 rather than a possibly
// stale value.
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	raw := r.URL.Query().Get("as_of")
	if raw == "" {
		if err := s.coord.AwaitReadyForRead(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
	}

	asOf := s.store.SafeTime()
	if raw != "" {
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
