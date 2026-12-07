package chaos

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"minispanner/internal/api"
	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
	"minispanner/internal/txn"
)

// ciHistoryPath is the fixed location TestChaosSuite_ExportsHistoryForCI
// writes its exported history to. It is relative to this package's
// directory (internal/chaos), which is also `go test`'s working directory
// when the CI workflow runs
// `go test ./internal/chaos/... -run TestChaosSuite_ExportsHistoryForCI`
// from the repo root, so the workflow can read it back at
// internal/chaos/history.json.
const ciHistoryPath = "history.json"

// ciMetaPath is written alongside ciHistoryPath with fault-injection
// metadata that Recorder.ExportJSON's history-array shape has no room for
// (see history.go's doc comment: that shape is load-bearing for Task 14's
// checker and must not change). The CI combine step reads this file for
// the report's partitionsInjected field.
const ciMetaPath = "history_meta.json"

type ciMeta struct {
	PartitionsInjected int `json:"partitionsInjected"`
	SkewEventsInjected int `json:"skewEventsInjected"`
}

// ciCluster is a 3-node Raft cluster with a real MVCCStore, Coordinator and
// Clock wired to the elected leader's api.Server, mirroring
// internal/api/server_test.go's newTestServer but with three nodes so a
// single injected partition between two followers cannot cost the cluster
// its quorum.
type ciCluster struct {
	nodes     map[string]*raft.RaftNode
	leaderID  string
	transport *raft.InProcessTransport
	clock     *truetime.Clock
	server    *api.Server
	coord     *txn.Coordinator
}

func newCICluster(t *testing.T) *ciCluster {
	t.Helper()

	ids := []string{"A", "B", "C"}
	nodes := make(map[string]*raft.RaftNode, len(ids))
	for _, id := range ids {
		var peers []string
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		nodes[id] = raft.NewRaftNode(id, peers, nil)
	}
	transport := raft.NewInProcessTransport(nodes)

	for _, n := range nodes {
		n.Start()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.Stop()
		}
	})

	var leader *raft.RaftNode
	var leaderID string
	deadline := time.Now().Add(3 * time.Second)
	for leader == nil && time.Now().Before(deadline) {
		for id, n := range nodes {
			if n.Role() == raft.Leader {
				leader = n
				leaderID = id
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
	clock := truetime.NewClock()
	clock.SetUncertainty(5 * time.Millisecond)
	coord := txn.NewCoordinator(leader, store, clock)

	return &ciCluster{
		nodes:     nodes,
		leaderID:  leaderID,
		transport: transport,
		clock:     clock,
		server:    api.NewServer(store, coord),
		coord:     coord,
	}
}

// doPut performs a PUT /kv/{key} against the cluster's HTTP handler and
// records the resulting Operation.
func doPut(rec *Recorder, h http.Handler, key string, value []byte) {
	start := time.Now()
	body, _ := json.Marshal(map[string][]byte{"value": value})
	req := httptest.NewRequest(http.MethodPut, "/kv/"+key, bytes.NewReader(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	end := time.Now()

	rec.Record(Operation{
		Type:  "write",
		Key:   key,
		Value: value,
		Start: start,
		End:   end,
		Ok:    w.Code == http.StatusOK,
	})
}

// doGet performs a GET /kv/{key} against the cluster's HTTP handler and
// records the resulting Operation. The read value comes back base64-decoded
// by encoding/json's handling of getResponse.Value.
func doGet(rec *Recorder, h http.Handler, key string) {
	start := time.Now()
	req := httptest.NewRequest(http.MethodGet, "/kv/"+key, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	end := time.Now()

	var value []byte
	ok := w.Code == http.StatusOK
	if ok {
		var resp struct {
			Value []byte `json:"value"`
			Found bool   `json:"found"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err == nil {
			value = resp.Value
			ok = resp.Found
		} else {
			ok = false
		}
	}

	rec.Record(Operation{
		Type:  "read",
		Key:   key,
		Value: value,
		Start: start,
		End:   end,
		Ok:    ok,
	})
}

// doTxn performs a POST /txn write against the cluster's HTTP handler,
// recording one Operation per key written.
func doTxn(rec *Recorder, h http.Handler, writes map[string][]byte) {
	start := time.Now()
	body, _ := json.Marshal(map[string]any{"writes": writes})
	req := httptest.NewRequest(http.MethodPost, "/txn", bytes.NewReader(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	end := time.Now()
	ok := w.Code == http.StatusOK

	for key, value := range writes {
		rec.Record(Operation{
			Type:  "write",
			Key:   key,
			Value: value,
			Start: start,
			End:   end,
			Ok:    ok,
		})
	}
}

// TestChaosSuite_ExportsHistoryForCI runs a representative load (gets, puts
// and a multi-key transaction) against a 3-node cluster while injecting one
// network partition and one clock-skew event, then exports the recorded
// operation history to a fixed path (ciHistoryPath) for the CI pipeline's
// TLC and Elle checks (Task 15, steps 1-2) to pick up, alongside a small
// metadata file (ciMetaPath) recording how many faults were injected, which
// history.json's own shape (Task 12) has no field for.
func TestChaosSuite_ExportsHistoryForCI(t *testing.T) {
	cluster := newCICluster(t)
	harness := NewHarness(cluster.transport)
	rec := &Recorder{}
	h := cluster.server.Handler()

	// Run the same closed-timestamp advance loop main.go wires up in the
	// real binary (see C2/internal/txn.Coordinator.RunClosedTimestampLoop):
	// without it, this cluster's safeTime would only ever move on a real
	// write, and since this exported history (and the CI Elle check that
	// consumes it) is the thing that caught C2's vacuous-reads bug in the
	// first place, the test fixture needs to exercise the real fix, not a
	// hand-tuned workaround.
	stopClosedTS := make(chan struct{})
	defer close(stopClosedTS)
	go cluster.coord.RunClosedTimestampLoop(20*time.Millisecond, stopClosedTS)

	// Seed data so the subsequent reads have something to observe.
	for i := 0; i < 3; i++ {
		doPut(rec, h, fmt.Sprintf("seed-%d", i), []byte(fmt.Sprintf("v%d", i)))
	}

	// Inject one partition between two followers (never the leader), so the
	// representative load keeps committing through the auto-heal window
	// instead of racing the cluster's loss of quorum.
	var followers []string
	for id := range cluster.nodes {
		if id != cluster.leaderID {
			followers = append(followers, id)
		}
	}
	if len(followers) < 2 {
		t.Fatalf("expected at least two followers, got %v", followers)
	}
	harness.InjectPartition(followers[0], followers[1], 100*time.Millisecond)
	partitionsInjected := 1

	// Baseline: time a put before any skew is injected, at the cluster's
	// original 5ms uncertainty, so we have something to compare the skewed
	// put against below.
	baselineStart := time.Now()
	doPut(rec, h, "skew-baseline", []byte("before"))
	baselineElapsed := time.Since(baselineStart)

	// Widen cluster.clock's uncertainty directly — the same Clock instance
	// wired into cluster.server (via api.NewServer) and so into every PUT's
	// commit-wait — rather than through harness.InjectSkew: InjectSkew now
	// auto-reverts after its given duration (Review Focus finding I4), using
	// that same duration as both the new uncertainty and how long it stays
	// in effect, which would revert this skew partway through the very wait
	// this test measures below. harness.InjectSkew's own auto-revert
	// behavior is covered directly by internal/chaos/chaos_test.go instead;
	// this test only needs a real, sustained widened uncertainty to prove
	// skew genuinely slows commit-wait on real traffic (unlike widening an
	// unconnected, throwaway Clock that no in-flight request ever reads
	// from).
	cluster.clock.SetUncertainty(250 * time.Millisecond)
	skewEventsInjected := 1

	// Prove the skew had a real, observable effect: commit-wait blocks until
	// the clock's earliest bound passes the commit timestamp (the latest
	// bound at propose time), so widening uncertainty to 250ms roughly
	// doubles that wait to ~500ms. Assert the skewed put takes meaningfully
	// longer than the baseline and clears an absolute floor, so this is a
	// real timing assertion and not a coincidence of scheduler noise.
	skewedStart := time.Now()
	doPut(rec, h, "skew-during", []byte("after"))
	skewedElapsed := time.Since(skewedStart)
	t.Logf("commit-wait duration: baseline(5ms uncertainty)=%s skewed(250ms uncertainty)=%s", baselineElapsed, skewedElapsed)
	if skewedElapsed < 400*time.Millisecond {
		t.Fatalf("expected skewed put's commit-wait to take at least 400ms (250ms uncertainty roughly doubles commit-wait), got %s", skewedElapsed)
	}
	if skewedElapsed < 3*baselineElapsed {
		t.Fatalf("expected skewed put (%s) to take at least 3x the baseline put (%s), skew injection had no measurable effect", skewedElapsed, baselineElapsed)
	}

	// Representative load: interleaved puts, gets and a multi-key txn,
	// running across the injected partition's lifetime and the still-active
	// skew, so the exported history also reflects it.
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("key-%d", i)
		doPut(rec, h, key, []byte(fmt.Sprintf("value-%d", i)))
		doGet(rec, h, key)
	}
	doTxn(rec, h, map[string][]byte{"txn-a": []byte("1"), "txn-b": []byte("2")})
	doGet(rec, h, "txn-a")
	doGet(rec, h, "txn-b")

	// Let the partition's auto-heal timer fire before the test (and its
	// cluster) tears down.
	time.Sleep(150 * time.Millisecond)

	// Regression guard for C2: a history with zero successful reads makes
	// Elle's consistency check vacuous (it is then only ever checking write
	// ordering), so assert directly on the recorded operations that this
	// never silently regresses back to that state.
	successfulReads := 0
	for _, op := range rec.ops {
		if op.Type == "read" && op.Ok {
			successfulReads++
		}
	}
	if successfulReads == 0 {
		t.Fatalf("exported history has zero successful reads; Elle's check would be vacuous (see Review Focus finding C2)")
	}
	t.Logf("exported history has %d successful read(s) out of %d total ops", successfulReads, len(rec.ops))

	if err := rec.ExportJSON(ciHistoryPath); err != nil {
		t.Fatalf("exporting history: %v", err)
	}

	meta := ciMeta{PartitionsInjected: partitionsInjected, SkewEventsInjected: skewEventsInjected}
	metaData, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		t.Fatalf("marshaling chaos metadata: %v", err)
	}
	if err := os.WriteFile(ciMetaPath, metaData, 0o644); err != nil {
		t.Fatalf("writing chaos metadata: %v", err)
	}

	abs, _ := filepath.Abs(ciHistoryPath)
	t.Logf("exported CI history to %s", abs)
}
