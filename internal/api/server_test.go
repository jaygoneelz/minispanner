package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
	"minispanner/internal/txn"
)

// newTestServer spins up a two-node Raft cluster wired through the real
// in-process transport (mirroring internal/txn's newLeaderCoordinator), waits
// for a leader, and returns a Server wrapping it together with a fresh
// MVCCStore, Coordinator and a low-uncertainty Clock (so commit-wait in
// tests resolves in milliseconds rather than seconds).
func newTestServer(t *testing.T) *Server {
	t.Helper()

	nodes := map[string]*raft.RaftNode{
		"A": raft.NewRaftNode("A", []string{"B"}, nil),
		"B": raft.NewRaftNode("B", []string{"A"}, nil),
	}
	raft.NewInProcessTransport(nodes)

	for _, n := range nodes {
		n.Start()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.Stop()
		}
	})

	var leader *raft.RaftNode
	deadline := time.Now().Add(3 * time.Second)
	for leader == nil && time.Now().Before(deadline) {
		for _, n := range nodes {
			if n.Role() == raft.Leader {
				leader = n
				break
			}
		}
		if leader == nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if leader == nil {
		t.Fatalf("no leader elected within deadline")
	}

	store := storage.NewMVCCStore()
	coord := txn.NewCoordinator(leader, store)
	clock := truetime.NewClock()
	clock.SetUncertainty(5 * time.Millisecond)

	return NewServer(leader, store, coord, clock)
}

func doRequest(t *testing.T, h http.Handler, method, target string, body any) *httptest.ResponseRecorder {
	t.Helper()

	var reader *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshaling request body: %v", err)
		}
		reader = bytes.NewReader(b)
	} else {
		reader = bytes.NewReader(nil)
	}

	req := httptest.NewRequest(method, target, reader)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestPut_Returns200AndValueIsReadable(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()

	rec := doRequest(t, h, http.MethodPut, "/kv/foo", putRequest{Value: []byte("hello")})
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT returned %d, body %q", rec.Code, rec.Body.String())
	}

	var putResp putResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &putResp); err != nil {
		t.Fatalf("decoding PUT response: %v", err)
	}
	if putResp.CommitTS.IsZero() {
		t.Fatalf("expected a non-zero commit_ts in PUT response")
	}

	asOf := putResp.CommitTS.Format(time.RFC3339Nano)
	rec = doRequest(t, h, http.MethodGet, "/kv/foo?as_of="+asOf, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET returned %d, body %q", rec.Code, rec.Body.String())
	}

	var getResp getResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &getResp); err != nil {
		t.Fatalf("decoding GET response: %v", err)
	}
	if !getResp.Found {
		t.Fatalf("expected found=true, got %+v", getResp)
	}
	if string(getResp.Value) != "hello" {
		t.Fatalf("expected value %q, got %q", "hello", getResp.Value)
	}
}

func TestGet_WithAsOf_ReturnsVersionAtThatTime(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()

	rec1 := doRequest(t, h, http.MethodPut, "/kv/foo", putRequest{Value: []byte("v1")})
	if rec1.Code != http.StatusOK {
		t.Fatalf("first PUT returned %d, body %q", rec1.Code, rec1.Body.String())
	}
	var put1 putResponse
	if err := json.Unmarshal(rec1.Body.Bytes(), &put1); err != nil {
		t.Fatalf("decoding first PUT response: %v", err)
	}

	rec2 := doRequest(t, h, http.MethodPut, "/kv/foo", putRequest{Value: []byte("v2")})
	if rec2.Code != http.StatusOK {
		t.Fatalf("second PUT returned %d, body %q", rec2.Code, rec2.Body.String())
	}
	var put2 putResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &put2); err != nil {
		t.Fatalf("decoding second PUT response: %v", err)
	}

	rec := doRequest(t, h, http.MethodGet, "/kv/foo?as_of="+put1.CommitTS.Format(time.RFC3339Nano), nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET as_of=t1 returned %d, body %q", rec.Code, rec.Body.String())
	}
	var got1 getResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got1); err != nil {
		t.Fatalf("decoding GET(t1) response: %v", err)
	}
	if !got1.Found || string(got1.Value) != "v1" {
		t.Fatalf("GET as_of=t1: expected v1, got %+v", got1)
	}

	rec = doRequest(t, h, http.MethodGet, "/kv/foo?as_of="+put2.CommitTS.Format(time.RFC3339Nano), nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET as_of=t2 returned %d, body %q", rec.Code, rec.Body.String())
	}
	var got2 getResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got2); err != nil {
		t.Fatalf("decoding GET(t2) response: %v", err)
	}
	if !got2.Found || string(got2.Value) != "v2" {
		t.Fatalf("GET as_of=t2: expected v2, got %+v", got2)
	}
}

func TestGet_AsOfAheadOfSafeTime_Returns503(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()

	future := time.Now().Add(1 * time.Hour).Format(time.RFC3339Nano)
	rec := doRequest(t, h, http.MethodGet, "/kv/anykey?as_of="+future, nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for as_of ahead of safe time, got %d, body %q", rec.Code, rec.Body.String())
	}
}

func TestTxn_PostsMultiKeyReadWrite(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()

	writeReq := txnRequestBody{
		Writes: map[string][]byte{
			"a": []byte("1"),
			"b": []byte("2"),
		},
	}
	rec := doRequest(t, h, http.MethodPost, "/txn", writeReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /txn (write) returned %d, body %q", rec.Code, rec.Body.String())
	}
	var writeResp txnResponseBody
	if err := json.Unmarshal(rec.Body.Bytes(), &writeResp); err != nil {
		t.Fatalf("decoding txn write response: %v", err)
	}
	if string(writeResp.Values["a"]) != "1" || string(writeResp.Values["b"]) != "2" {
		t.Fatalf("expected echoed written values, got %+v", writeResp.Values)
	}
	if writeResp.CommitTS.IsZero() {
		t.Fatalf("expected non-zero commit_ts")
	}

	readReq := txnRequestBody{Reads: []string{"a", "b"}}
	rec = doRequest(t, h, http.MethodPost, "/txn", readReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /txn (read) returned %d, body %q", rec.Code, rec.Body.String())
	}
	var readResp txnResponseBody
	if err := json.Unmarshal(rec.Body.Bytes(), &readResp); err != nil {
		t.Fatalf("decoding txn read response: %v", err)
	}
	if string(readResp.Values["a"]) != "1" || string(readResp.Values["b"]) != "2" {
		t.Fatalf("expected to read back committed values, got %+v", readResp.Values)
	}
}
