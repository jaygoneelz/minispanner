# MiniSpanner Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a small, correctness-verified distributed key-value store implementing Google Spanner's core ideas (Raft consensus, simulated TrueTime, MVCC, externally consistent transactions), with independent formal and empirical verification (TLA+/TLC and Jepsen's Elle) and a live demo dashboard.

**Architecture:** A 3-node Raft cluster runs as goroutines in a single Go binary, communicating over an in-process transport that the chaos harness can partition or delay deterministically. Each node layers a TrueTime clock and an MVCC store on top of its Raft log. A CI pipeline runs chaos scenarios, records operation histories, and checks them with TLC (design-level) and Elle (implementation-level); the dashboard displays the latest CI-generated report alongside a live, separately-triggered interactive demo.

**Tech Stack:** Go (core system), TLA+ / TLC (formal spec), Clojure + Jepsen's Elle library (empirical consistency checking), plain HTML/JS dashboard, GitHub Actions (CI), Fly.io (deployment).

**Spec:** `docs/superpowers/specs/2026-12-06-minispanner-design.md`

## Global Constraints

- Go for all core system code; single shard (one Raft group) for this MVP — multi-shard/2PC is out of scope.
- 3-node Raft cluster; nodes are goroutines in one binary communicating over an in-process transport, not real sockets.
- Client API is HTTP+JSON only, not gRPC: `PUT /kv/{key}`, `GET /kv/{key}?as_of=<ts>`, `POST /txn`.
- No bespoke linearizability checker is written. Correctness verification uses only TLA+/TLC (design) and Jepsen's Elle (implementation), both run in CI against every commit — never live inside the deployed service.
- Deployment is a single always-on Go binary on Fly.io's free tier.
- Out of scope for this plan (do not build): multi-shard transactions/2PC, live cluster membership changes, 5-node/configurable fault tolerance.

## Review Focus

- Leader crashes after replicating an entry to a majority but before acking the client — a new leader must preserve that entry; the write must not be lost or silently reordered. (Task 3)
- A network partition that still leaves a majority (e.g. 2-of-3 nodes isolated from the third) — the majority side must keep committing writes while the minority side correctly stalls rather than serving incorrect data. (Task 4)
- Clock uncertainty widened mid-commit (simulated clock skew) — the leader's commit-wait must wait out the wider bound rather than ack early and violate external consistency. (Task 8)
- A follower asked to serve a stale read "as of" a timestamp it has not yet caught up to — it must refuse or delay, never silently serve an older, wrong value as if it were current. (Task 9)
- Two concurrent transactions touching overlapping keys — the single-shard coordinator must serialize them so neither produces a lost update. (Task 10)

---

## File Structure

```
minispanner/
  go.mod
  cmd/minispanner/main.go            - entrypoint: starts 3 in-process nodes + dashboard/API server
  internal/raft/
    raft.go / raft_test.go           - RaftNode: term, role, election
    log.go / log_test.go             - log replication, AppendEntries, commit index
    persist.go / persist_test.go     - durable state (term, vote, log) + crash recovery
    transport.go / transport_test.go - Transport interface + chaos-capable InProcessTransport
  internal/truetime/
    truetime.go / truetime_test.go   - TrueTimeClock: Now(), SetSkew()
  internal/storage/
    mvcc.go / mvcc_test.go           - versioned KV, safe-time computation, stale reads
  internal/commit/
    commit.go / commit_test.go       - commit-wait on the write path
  internal/txn/
    txn.go / txn_test.go             - multi-key read-write transaction coordinator
  internal/api/
    server.go / server_test.go       - HTTP handlers for PUT/GET/txn
  internal/chaos/
    chaos.go / chaos_test.go         - partition/skew injection controls
    history.go / history_test.go     - operation history recorder + JSON export
  internal/dashboard/
    server.go / server_test.go       - cluster-state JSON API + report reader
    static/index.html, app.js, styles.css
  verification/
    minispanner.tla, minispanner.cfg - TLA+ spec + TLC config
    elle/project.clj, elle/check.clj - Clojure harness invoking Elle on a history file
  .github/workflows/verify.yml       - CI: run chaos suite -> history.json -> TLC + Elle -> report/latest.json
  fly.toml, Dockerfile
  README.md
```

---

### Task 1: Project scaffold and CI skeleton

**Files:**
- Create: `go.mod`, `cmd/minispanner/main.go`, `.github/workflows/verify.yml`

**Interfaces:**
- Produces: a compiling module (`module minispanner`) and a `main()` that prints a startup message and exits 0; a CI workflow that runs `go build ./...` and `go test ./...` on every push.

- [ ] **Step 1: Initialize the Go module**

Run: `go mod init minispanner`

- [ ] **Step 2: Write `cmd/minispanner/main.go`**

A `main()` that prints `"minispanner: scaffold ok"` and returns. No logic yet — later tasks replace this body.

- [ ] **Step 3: Write `.github/workflows/verify.yml`**

A GitHub Actions workflow triggered on push, running `go build ./...` then `go test ./...` on a `ubuntu-latest` runner with Go installed via `actions/setup-go`.

- [ ] **Step 4: Verify locally**

Run: `go build ./... && go test ./...`
Expected: builds with no errors, no tests yet to run.

- [ ] **Step 5: Commit**

```bash
git add go.mod cmd .github
git commit -m "chore: project scaffold and CI skeleton"
```

---

### Task 2: Raft leader election

**Files:**
- Create: `internal/raft/raft.go`, `internal/raft/raft_test.go`

**Interfaces:**
- Produces: `type RaftNode struct { ... }`, `func NewRaftNode(id string, peers []string, transport Transport) *RaftNode`, `func (n *RaftNode) CurrentTerm() uint64`, `func (n *RaftNode) Role() Role` (`Follower`/`Candidate`/`Leader`), `func (n *RaftNode) Start()` (begins election-timeout loop), `type RequestVoteArgs struct { Term uint64; CandidateID string; LastLogIndex, LastLogTerm uint64 }`, `type RequestVoteReply struct { Term uint64; VoteGranted bool }`, `func (n *RaftNode) HandleRequestVote(args RequestVoteArgs) RequestVoteReply`.
- Consumes: `Transport` interface from Task 4 — define the interface here as a forward declaration (`type Transport interface { Send(to string, rpc any) (any, error) }`); Task 4 implements it.

- [ ] **Step 1: Write failing tests for term and vote invariants**

```go
func TestRequestVote_GrantsWhenTermHigherAndLogUpToDate(t *testing.T) { ... }
func TestRequestVote_RejectsWhenTermLower(t *testing.T) { ... }
func TestRequestVote_OnlyOneVotePerTerm(t *testing.T) { ... }
func TestElection_SingleCandidateBecomesLeaderWithMajority(t *testing.T) { ... }
```

Assertions: a node votes at most once per term (second `RequestVote` for the same term from a different candidate returns `VoteGranted: false`); a node with a higher term always rejects; a 3-node cluster with one candidate and two followers converges to exactly one leader.

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/raft/... -run TestRequestVote -v`
Expected: FAIL (undefined: RaftNode)

- [ ] **Step 3: Implement `RaftNode` leader election**

Standard Raft election: randomized election timeout, increment term and vote for self on timeout, request votes from peers, become leader on majority. One line only: use `time.Timer` with a randomized duration in a fixed range (e.g. 150-300ms equivalent, exact constant your choice) to avoid split-vote livelock.

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/raft/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/raft
git commit -m "feat(raft): leader election"
```

---

### Task 3: Raft log replication and commit safety

**Files:**
- Create: `internal/raft/log.go`, `internal/raft/log_test.go`
- Modify: `internal/raft/raft.go` (wire in log state)

**Interfaces:**
- Consumes: `RaftNode` from Task 2.
- Produces: `type LogEntry struct { Term uint64; Index uint64; Command []byte }`, `func (n *RaftNode) Propose(command []byte) (index uint64, term uint64, isLeader bool)`, `type AppendEntriesArgs struct { Term uint64; LeaderID string; PrevLogIndex, PrevLogTerm uint64; Entries []LogEntry; LeaderCommit uint64 }`, `type AppendEntriesReply struct { Term uint64; Success bool }`, `func (n *RaftNode) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply`, `func (n *RaftNode) OnCommit(fn func(LogEntry))` (registers the apply callback Task 7 uses).

- [ ] **Step 1: Write failing tests for replication and the Review Focus leader-crash case**

```go
func TestAppendEntries_RejectsOnLogMismatch(t *testing.T) { ... }
func TestPropose_ReplicatesToMajorityThenCommits(t *testing.T) { ... }
func TestLeaderCrashAfterMajorityReplication_EntryPreservedByNewLeader(t *testing.T) {
    // propose an entry, let it replicate to 2-of-3 nodes, kill the leader
    // before it acks the client, force a new election, assert the entry
    // is still present and committed in the new leader's log
}
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/raft/... -run TestAppendEntries -v`
Expected: FAIL

- [ ] **Step 3: Implement log replication**

Standard Raft `AppendEntries`: log matching via `PrevLogIndex`/`PrevLogTerm`, truncate conflicting suffixes, advance `commitIndex` once an entry is replicated on a majority, invoke the registered `OnCommit` callback for each newly committed entry in order.

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/raft/... -v`
Expected: PASS, including the leader-crash test

- [ ] **Step 5: Commit**

```bash
git add internal/raft
git commit -m "feat(raft): log replication and commit safety"
```

---

### Task 4: In-process transport with chaos injection

**Files:**
- Create: `internal/raft/transport.go`, `internal/raft/transport_test.go`

**Interfaces:**
- Produces: `type Transport interface { Send(to string, rpc any) (any, error) }`, `type InProcessTransport struct { ... }`, `func NewInProcessTransport(nodes map[string]*RaftNode) *InProcessTransport`, `func (t *InProcessTransport) Partition(a, b string)`, `func (t *InProcessTransport) Heal(a, b string)`, `func (t *InProcessTransport) Delay(a, b string, d time.Duration)`.
- Consumes: `RaftNode.HandleRequestVote` / `HandleAppendEntries` from Tasks 2-3.

- [ ] **Step 1: Write failing tests, including the Review Focus majority-partition case**

```go
func TestPartition_BlocksMessagesBetweenPartitionedNodes(t *testing.T) { ... }
func TestHeal_RestoresMessageDelivery(t *testing.T) { ... }
func TestMajorityPartition_MajoritySideKeepsCommitting_MinoritySideStalls(t *testing.T) {
    // 3-node cluster, partition node C alone from A and B
    // assert A/B (majority) can still Propose and commit
    // assert C cannot become leader or commit anything alone
}
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/raft/... -run TestPartition -v`
Expected: FAIL

- [ ] **Step 3: Implement `InProcessTransport`**

`Send` looks up the target node's handler and calls it directly (in-process, no real network); a partition set (pairs currently blocked) causes `Send` to return an error immediately instead of delivering; `Delay` wraps delivery in a `time.Sleep` before calling the handler.

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/raft/... -v`
Expected: PASS, including the majority-partition test

- [ ] **Step 5: Commit**

```bash
git add internal/raft
git commit -m "feat(raft): chaos-capable in-process transport"
```

---

### Task 5: Raft persistence and crash recovery

**Files:**
- Create: `internal/raft/persist.go`, `internal/raft/persist_test.go`

**Interfaces:**
- Consumes: `RaftNode` state from Tasks 2-3.
- Produces: `func (n *RaftNode) Persist() error`, `func LoadRaftNode(id string, peers []string, transport Transport) (*RaftNode, error)` (restores term, vote, and log from disk if present).

- [ ] **Step 1: Write failing test**

```go
func TestRestart_PreservesTermVoteAndLog(t *testing.T) {
    // persist a node with a known term, vote, and committed entries
    // reload it via LoadRaftNode
    // assert term, vote, and log entries match exactly
}
```

- [ ] **Step 2: Run test, verify it fails**

Run: `go test ./internal/raft/... -run TestRestart -v`
Expected: FAIL

- [ ] **Step 3: Implement persistence**

Write term, voted-for, and log entries to a local file (JSON is fine at this scale) on every state change that Raft requires to be durable before replying to an RPC; `LoadRaftNode` reads it back if present, otherwise starts fresh.

- [ ] **Step 4: Run test, verify it passes**

Run: `go test ./internal/raft/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/raft
git commit -m "feat(raft): persistence and crash recovery"
```

---

### Task 6: Simulated TrueTime clock

**Files:**
- Create: `internal/truetime/truetime.go`, `internal/truetime/truetime_test.go`

**Interfaces:**
- Produces: `type Clock struct { ... }`, `func NewClock() *Clock`, `func (c *Clock) Now() (earliest, latest time.Time)`, `func (c *Clock) SetUncertainty(d time.Duration)`.

- [ ] **Step 1: Write failing tests**

```go
func TestNow_ReturnsIntervalBoundingRealTime(t *testing.T) {
    // assert earliest <= actual wall-clock time <= latest
}
func TestSetUncertainty_WidensInterval(t *testing.T) { ... }
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/truetime/... -v`
Expected: FAIL

- [ ] **Step 3: Implement `Clock`**

`Now()` returns `(time.Now().Add(-uncertainty), time.Now().Add(uncertainty))`; `SetUncertainty` updates the stored bound. One line: guard the uncertainty field with a mutex since chaos injection (Task 12) changes it concurrently with reads.

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/truetime/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/truetime
git commit -m "feat(truetime): simulated TrueTime clock"
```

---

### Task 7: MVCC storage layer

**Files:**
- Create: `internal/storage/mvcc.go`, `internal/storage/mvcc_test.go`

**Interfaces:**
- Consumes: `raft.LogEntry` from Task 3 (via `RaftNode.OnCommit`); `truetime.Clock` from Task 6.
- Produces: `type MVCCStore struct { ... }`, `func NewMVCCStore() *MVCCStore`, `func (s *MVCCStore) Apply(entry raft.LogEntry)` (registered as the `OnCommit` callback), `func (s *MVCCStore) Get(key string, asOf time.Time) (value []byte, found bool)`, `func (s *MVCCStore) Put(key string, value []byte, commitTS time.Time)`.

- [ ] **Step 1: Write failing tests**

```go
func TestGet_ReturnsLatestVersionAtOrBeforeTimestamp(t *testing.T) { ... }
func TestGet_IgnoresVersionsAfterRequestedTimestamp(t *testing.T) { ... }
func TestPut_NeverOverwritesPriorVersion(t *testing.T) { ... }
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/storage/... -v`
Expected: FAIL

- [ ] **Step 3: Implement `MVCCStore`**

Per-key slice (or sorted map) of `(commitTS, value)` pairs, append-only; `Get` binary-searches for the latest entry with `commitTS <= asOf`.

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/storage/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/storage
git commit -m "feat(storage): MVCC versioned key-value store"
```

---

### Task 8: Commit-wait on the write path

**Files:**
- Create: `internal/commit/commit.go`, `internal/commit/commit_test.go`

**Interfaces:**
- Consumes: `truetime.Clock.Now()` from Task 6; `RaftNode.Propose` from Task 3.
- Produces: `func CommitWaitWrite(clock *truetime.Clock, propose func(ts time.Time) error) error` — assigns a commit timestamp from `clock.Now()`'s latest bound, proposes it, then blocks until `clock.Now()`'s earliest bound exceeds the assigned commit timestamp before returning.

- [ ] **Step 1: Write failing tests, including the Review Focus clock-skew case**

```go
func TestCommitWait_BlocksUntilEarliestBoundExceedsCommitTimestamp(t *testing.T) { ... }
func TestCommitWait_WidenedUncertaintyMidCommit_WaitsLonger(t *testing.T) {
    // start a commit-wait, then call clock.SetUncertainty with a larger value
    // mid-wait; assert the function has not yet returned, and only returns
    // once Now().earliest truly exceeds the commit timestamp under the new bound
}
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/commit/... -v`
Expected: FAIL

- [ ] **Step 3: Implement `CommitWaitWrite`**

Poll `clock.Now()` in a short loop (e.g. every few milliseconds) until `earliest > commitTS`, then return; the commit timestamp itself is taken from `Now()`'s `latest` bound at propose time so it already accounts for uncertainty at that moment.

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/commit/... -v`
Expected: PASS, including the widened-uncertainty case

- [ ] **Step 5: Commit**

```bash
git add internal/commit
git commit -m "feat(commit): commit-wait for external consistency"
```

---

### Task 9: Safe-time computation and follower stale reads

**Files:**
- Modify: `internal/storage/mvcc.go` (add safe-time tracking)
- Create: `internal/storage/safetime_test.go`

**Interfaces:**
- Consumes: `truetime.Clock`, `MVCCStore.Apply` from Tasks 6-7.
- Produces: `func (s *MVCCStore) SafeTime() time.Time` (the latest timestamp this replica is certain it has fully applied), `func (s *MVCCStore) GetIfSafe(key string, asOf time.Time) (value []byte, found, safe bool)`.

- [ ] **Step 1: Write failing test for the Review Focus stale-read case**

```go
func TestGetIfSafe_RefusesReadAheadOfSafeTime(t *testing.T) {
    // apply entries only up to commitTS=T1; request GetIfSafe(key, asOf=T2) where T2 > T1
    // assert safe == false and no value is returned as if it were current
}
func TestGetIfSafe_ServesReadAtOrBeforeSafeTime(t *testing.T) { ... }
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/storage/... -run TestGetIfSafe -v`
Expected: FAIL

- [ ] **Step 3: Implement safe-time tracking**

Track the commit timestamp of the most recently applied entry as `safeTime`; `GetIfSafe` returns `safe: false` whenever `asOf > safeTime`, otherwise delegates to `Get`.

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/storage/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/storage
git commit -m "feat(storage): safe-time computation for stale reads"
```

---

### Task 10: Multi-key transaction coordinator

**Files:**
- Create: `internal/txn/txn.go`, `internal/txn/txn_test.go`

**Interfaces:**
- Consumes: `RaftNode.Propose`, `MVCCStore` from Tasks 3, 7.
- Produces: `type TxnRequest struct { Reads []string; Writes map[string][]byte }`, `type TxnResult struct { Values map[string][]byte; CommitTS time.Time }`, `func (c *Coordinator) Execute(req TxnRequest) (TxnResult, error)` — serializes the whole read-write set through a single `Propose` call so the Raft log order is the transaction order.

- [ ] **Step 1: Write failing test for the Review Focus concurrent-overlap case**

```go
func TestExecute_ConcurrentOverlappingWrites_NoLostUpdate(t *testing.T) {
    // two goroutines each run a read-modify-write Execute() on the same key concurrently
    // assert the final value reflects both increments (e.g. two +1s land as +2),
    // not one silently overwriting the other
}
```

- [ ] **Step 2: Run test, verify it fails**

Run: `go test ./internal/txn/... -v`
Expected: FAIL

- [ ] **Step 3: Implement `Coordinator.Execute`**

Encode the whole transaction (reads + writes) as a single opaque command proposed through `RaftNode.Propose`; because a single Raft group has one leader serializing all proposals, encoding the entire txn as one log entry is what prevents interleaving — the leader reads current `MVCCStore` state, computes the writes, and proposes the resulting write-set atomically.

- [ ] **Step 4: Run test, verify it passes**

Run: `go test ./internal/txn/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/txn
git commit -m "feat(txn): single-shard multi-key transaction coordinator"
```

---

### Task 11: HTTP API server

**Files:**
- Create: `internal/api/server.go`, `internal/api/server_test.go`

**Interfaces:**
- Consumes: `MVCCStore.GetIfSafe`, `commit.CommitWaitWrite`, `txn.Coordinator.Execute` from Tasks 7-10.
- Produces: `func NewServer(node *raft.RaftNode, store *storage.MVCCStore, coord *txn.Coordinator) *Server`, `func (s *Server) Handler() http.Handler` routing `PUT /kv/{key}`, `GET /kv/{key}?as_of=<RFC3339>`, `POST /txn` exactly as named in the spec.

- [ ] **Step 1: Write failing tests**

```go
func TestPut_Returns200AndValueIsReadable(t *testing.T) { ... }
func TestGet_WithAsOf_ReturnsVersionAtThatTime(t *testing.T) { ... }
func TestGet_AsOfAheadOfSafeTime_Returns503(t *testing.T) { ... }
func TestTxn_PostsMultiKeyReadWrite(t *testing.T) { ... }
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/api/... -v`
Expected: FAIL

- [ ] **Step 3: Implement the HTTP handlers**

Standard `net/http` handlers; `GET` with `as_of` ahead of safe time returns HTTP 503 (not stale data) matching the `GetIfSafe` `safe: false` case from Task 9.

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/api/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/api
git commit -m "feat(api): HTTP+JSON client API"
```

---

### Task 12: Chaos harness and operation history recorder

**Files:**
- Create: `internal/chaos/chaos.go`, `internal/chaos/chaos_test.go`, `internal/chaos/history.go`, `internal/chaos/history_test.go`

**Interfaces:**
- Consumes: `raft.InProcessTransport` from Task 4.
- Produces: `type Harness struct { ... }`, `func (h *Harness) InjectPartition(a, b string, d time.Duration)`, `func (h *Harness) InjectSkew(node string, clock *truetime.Clock, d time.Duration)`; `type Operation struct { Type string; Key string; Value []byte; Start, End time.Time; Ok bool }`, `type Recorder struct { ... }`, `func (r *Recorder) Record(op Operation)`, `func (r *Recorder) ExportJSON(path string) error`.

- [ ] **Step 1: Write failing tests**

```go
func TestInjectPartition_AutoHealsAfterDuration(t *testing.T) { ... }
func TestRecorder_ExportsValidJSONHistory(t *testing.T) { ... }
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/chaos/... -v`
Expected: FAIL

- [ ] **Step 3: Implement `Harness` and `Recorder`**

`InjectPartition` calls `transport.Partition`, starts a timer that calls `transport.Heal` after `d`; `ExportJSON` writes the recorded operations in the field shape Task 14's Clojure harness expects (document the exact JSON shape here as a comment, since Task 14 depends on it unchanged).

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/chaos/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/chaos
git commit -m "feat(chaos): partition/skew injection and history recording"
```

---

### Task 13: TLA+ specification and TLC check

**Files:**
- Create: `verification/minispanner.tla`, `verification/minispanner.cfg`

**Interfaces:**
- Produces: a TLA+ spec modeling the Raft + TrueTime safety properties below, checkable by TLC with no code dependency on the Go implementation.

- [ ] **Step 1: Write the TLA+ spec**

Model: a fixed small set of nodes (3), each with a term and role; actions for `RequestVote`, `BecomeLeader`, `AppendEntries`, `Commit`. Safety invariants to assert: `ElectionSafety` (at most one leader per term), `LogMatching` (if two logs have an entry with the same index and term, all preceding entries are identical), `LeaderCompleteness` (a committed entry appears in the log of every future leader).

- [ ] **Step 2: Write `minispanner.cfg`**

TLC config: `INIT Init`, `NEXT Next`, invariants list (`ElectionSafety`, `LogMatching`, `LeaderCompleteness`), small constant bounds (e.g. 3 nodes, log length up to 4) so model checking completes quickly.

- [ ] **Step 3: Run TLC locally**

Run: `tlc verification/minispanner.tla -config verification/minispanner.cfg`
Expected: "Model checking completed. No error has been found." (states explored count will be printed)

- [ ] **Step 4: Commit**

```bash
git add verification/minispanner.tla verification/minispanner.cfg
git commit -m "feat(verify): TLA+ spec of Raft+TrueTime safety properties"
```

---

### Task 14: Elle integration (Clojure harness)

**Files:**
- Create: `verification/elle/project.clj`, `verification/elle/check.clj`

**Interfaces:**
- Consumes: the JSON history shape defined in Task 12 (`Operation` fields: `Type`, `Key`, `Value`, `Start`, `End`, `Ok`).
- Produces: a Clojure script invocable as `clojure -M verification/elle/check.clj <history.json> <report.json>` that reads the history, converts it into Elle's expected operation format, runs Elle's single-key consistency checker, and writes `{commit, opCount, partitionsInjected, violations: [...]}` to `report.json`.

- [ ] **Step 1: Write `project.clj` with the `elle` dependency**

Standard Leiningen/`project.clj` (or `deps.edn`) declaring a dependency on `jepsen-io/elle`.

- [ ] **Step 2: Write `check.clj`**

Reads the JSON history file, maps each `Operation` to Elle's expected map shape (`:type`, `:f`, `:value`, `:process`, `:time`), calls Elle's single-key consistency checker, writes the result (pass/fail plus any anomalies) as `report.json`.

- [ ] **Step 3: Run against a known-good sample history**

Run: `clojure -M verification/elle/check.clj testdata/sample-history.json /tmp/report.json`
Expected: `report.json` contains `violations: []` for a history with no injected faults

- [ ] **Step 4: Run against a deliberately broken sample history**

Create a hand-crafted history with an obvious consistency violation (e.g. a read that couldn't have happened given the write order); assert `check.clj` reports a non-empty `violations` list for it. This proves the checker actually checks something rather than always passing.

- [ ] **Step 5: Commit**

```bash
git add verification/elle
git commit -m "feat(verify): Elle-based consistency checking of real histories"
```

---

### Task 15: CI verification pipeline

**Files:**
- Modify: `.github/workflows/verify.yml`

**Interfaces:**
- Consumes: Task 12's chaos test suite (produces a history JSON), Task 13's TLC check, Task 14's `check.clj`.
- Produces: a CI job that, on every push, runs the chaos test suite to produce `history.json`, runs TLC against `minispanner.tla`, runs `check.clj` against `history.json`, and writes a combined `report/latest.json` (commit SHA, op count, partitions injected, TLC result, Elle violations) as a committed or uploaded artifact that Task 16 reads.

- [ ] **Step 1: Add a chaos-suite test that exports a history file**

In `internal/chaos`, add `TestChaosSuite_ExportsHistoryForCI` which runs a representative load (gets/puts/txns) with at least one injected partition and one skew event, then calls `ExportJSON` to a fixed path CI can pick up.

- [ ] **Step 2: Extend the workflow**

Add steps: install Java + Clojure CLI + TLA+ tools on the runner; run `go test ./internal/chaos/... -run TestChaosSuite_ExportsHistoryForCI`; run TLC; run `check.clj`; combine results into `report/latest.json`; commit or upload it as a build artifact.

- [ ] **Step 3: Verify the workflow runs end-to-end**

Run: trigger the workflow (push to a branch) and confirm `report/latest.json` is produced with the expected fields.

- [ ] **Step 4: Commit**

```bash
git add .github/workflows/verify.yml
git commit -m "ci: full verification pipeline (TLC + Elle) on every push"
```

---

### Task 16: Dashboard backend (cluster state + report API)

**Files:**
- Create: `internal/dashboard/server.go`, `internal/dashboard/server_test.go`

**Interfaces:**
- Consumes: `RaftNode` (role, term per node), `MVCCStore.SafeTime`, `report/latest.json` from Task 15.
- Produces: `func NewDashboardServer(nodes []*raft.RaftNode, harness *chaos.Harness) *DashboardServer`, HTTP endpoints `GET /dashboard/state` (JSON: per-node role/term/replication lag), `GET /dashboard/report` (serves `report/latest.json` as-is), `POST /dashboard/chaos/partition`, `POST /dashboard/chaos/skew` (wired to `Harness`).

- [ ] **Step 1: Write failing tests**

```go
func TestState_ReportsCurrentLeaderAndTerm(t *testing.T) { ... }
func TestReport_ServesLatestJSONFileUnmodified(t *testing.T) { ... }
func TestChaosPartition_TriggersHarnessInjectPartition(t *testing.T) { ... }
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `go test ./internal/dashboard/... -v`
Expected: FAIL

- [ ] **Step 3: Implement the handlers**

Straightforward JSON serialization of node state; `/dashboard/report` reads and returns the file written by CI; chaos endpoints call directly into the `Harness` methods from Task 12.

- [ ] **Step 4: Run tests, verify they pass**

Run: `go test ./internal/dashboard/... -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/dashboard
git commit -m "feat(dashboard): cluster-state and verification-report API"
```

---

### Task 17: Dashboard frontend and live benchmark

**Files:**
- Create: `internal/dashboard/static/index.html`, `internal/dashboard/static/app.js`, `internal/dashboard/static/styles.css`

**Interfaces:**
- Consumes: `/dashboard/state`, `/dashboard/report`, `/dashboard/chaos/*` from Task 16; `PUT`/`GET`/`POST /txn` from Task 11.

- [ ] **Step 1: Build the static page**

Sections: cluster topology (node boxes, current leader highlighted, term shown, polling `/dashboard/state`), a "Run benchmark" button that fires concurrent `PUT`/`GET` requests from the browser and plots P50/P99 latency and throughput live, "Inject partition" / "Inject clock skew" buttons calling the chaos endpoints, and a verification panel rendering `/dashboard/report`'s fields (commit SHA, op count, TLC result, Elle violations).

- [ ] **Step 2: Manual verification**

Run the server locally, open the dashboard in a browser, click "Run benchmark," confirm the latency/throughput chart updates; click "Inject partition," confirm the topology view reflects it and the benchmark's latency visibly spikes and recovers after healing.

- [ ] **Step 3: Commit**

```bash
git add internal/dashboard/static
git commit -m "feat(dashboard): live topology, benchmark, and chaos controls UI"
```

---

### Task 18: Wire up `main.go` and deployment

**Files:**
- Modify: `cmd/minispanner/main.go`
- Create: `Dockerfile`, `fly.toml`, `README.md`

**Interfaces:**
- Consumes: every package above.

- [ ] **Step 1: Wire `main.go`**

Construct 3 `RaftNode`s sharing an `InProcessTransport`, wrap each with an `MVCCStore` and `TrueTimeClock`, build the `txn.Coordinator` and `api.Server`, build the `dashboard.DashboardServer` and serve both on one `http.Server`.

- [ ] **Step 2: Write `Dockerfile`**

Multi-stage build: `golang:1.23` builder stage running `go build`, minimal runtime stage (e.g. `gcr.io/distroless/base` or `alpine`) copying the binary and `internal/dashboard/static`.

- [ ] **Step 3: Write `fly.toml`**

Single service, internal port matching the Go server's listen port, `auto_stop_machines = false` (always-on, per the spec's free-tier always-on requirement).

- [ ] **Step 4: Deploy and verify**

Run: `fly deploy`
Expected: service reachable at its `.fly.dev` URL; dashboard loads; benchmark and chaos buttons work against the live deployment.

- [ ] **Step 5: Write `README.md`**

Architecture diagram (reuse the spec's ASCII diagram), the trade-offs table from the spec's Section 8, link to the live dashboard, link to the GitHub repo, one paragraph explaining the TLA+ + Elle verification story and linking to a recent `report/latest.json`.

- [ ] **Step 6: Commit**

```bash
git add cmd Dockerfile fly.toml README.md
git commit -m "feat: wire up full system, deploy to Fly.io, write README"
```

---

## Self-Review

**1. Spec coverage:** Raft consensus (Tasks 2-5), TrueTime (Task 6), MVCC (Task 7), commit-wait (Task 8), safe-time stale reads (Task 9), transactions (Task 10), HTTP API (Task 11), chaos harness (Task 12), TLA+ (Task 13), Elle (Task 14), CI pipeline (Task 15), dashboard backend (Task 16) and frontend (Task 17), deployment and README (Task 18). All spec sections (3 through 8) have an owning task. No gaps found.

**2. Step scan:** Checked each task's steps against "exactly one reasonable thing." Task 10's implementation step originally risked under-specifying how atomicity is achieved; added the one-line note that encoding the whole txn as a single `Propose` call is what prevents interleaving, since that's a decision the spec implies but doesn't spell out. No other steps left a load-bearing decision unstated.

**3. Type consistency:** Traced `RaftNode.Propose` (Task 3) through to Task 8's `commit.CommitWaitWrite` and Task 10's `txn.Coordinator.Execute`, both of which consume it with the same signature. `MVCCStore.GetIfSafe` (Task 9) is consumed with matching fields by Task 11's `GET` handler. `chaos.Operation`'s JSON field names (Task 12) are referenced verbatim by Task 14's `check.clj` mapping — flagged explicitly in Task 12's implementation step as a cross-task contract, since a silent rename would break Task 14 without either task's own tests catching it.

**4. Review Focus:** All five items have an owning task and an explicit test (leader-crash -> Task 3; majority-partition -> Task 4; clock-skew mid-commit -> Task 8; stale-read refusal -> Task 9; concurrent-overlap -> Task 10).

**5. Proportion:** This plan is long because the spec itself describes a large system (18 tasks across consensus, time, storage, transactions, two independent verification tools, a UI, and deployment) — not because any single task over-specifies. Code blocks are limited to test signatures/assertions and interface declarations; every implementation step is a signature plus a one-line approach note, not a transcript of the solution.
