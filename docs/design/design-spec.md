# MiniSpanner — Design Spec

Date: 2026-12-06
Status: Approved for implementation planning (pending final sign-off)

## 1. Purpose

MiniSpanner is a portfolio project built to stand out in applications to
Google, Meta, Amazon, and Microsoft for internship, graduate, and
mid-to-senior software engineering roles. Rather than inventing a novel
product, it deliberately builds a small, correctness-verified version of a
real, famous, named system — Google's Spanner — because FAANG-style hiring
explicitly rewards documented architecture trade-offs, handled failure
modes, and real scale/correctness metrics over originality for its own
sake (see "Rationale" below for sourcing).

The differentiator is not "I built a database." It's "I built a small
consensus-based database and then proved it stays correct under injected
network partitions and clock skew, using the same formal-methods practice
Amazon publicly says it uses for DynamoDB and S3, plus the same
open-source checker (Jepsen's Elle) the industry uses to certify real
databases."

## 2. Rationale (sourced)

- FAANG hiring guidance explicitly penalizes tutorial-clone projects and
  rewards "architecture decisions and trade-offs," "failure modes
  handled," and real scale metrics (throughput, P99/P95 latency, data
  volume) over project quantity or novelty alone.
  Source: FAANG Software Engineer Resume Guide 2026 (mirrorcv.com)
- Amazon Web Services has a long-standing, publicly documented practice
  of using TLA+ formal specification and the TLC model checker to verify
  the safety of distributed systems (including DynamoDB and S3) before
  trusting their implementations.
  Source: "Use of Formal Methods at Amazon Web Services," Newcombe, Rath,
  et al. (lamport.azurewebsites.net/tla/formal-methods-amazon.pdf)
- Jepsen is the industry-standard distributed-systems correctness testing
  project; a "Jepsen tested" report is treated as a credibility badge by
  real database vendors (MongoDB, CockroachDB, etcd, and others). Its
  open-source checker, Elle, is a black-box transactional consistency
  checker that explicitly supports single-key consistency models.
  Source: jepsen-io/elle (github.com/jepsen-io/elle)
- Google's Spanner paper (TrueTime + Paxos/Raft-style replication for
  externally consistent distributed transactions) is one of the most
  widely cited and respected systems papers in the industry, and its
  core ideas (consensus replication, bounded-uncertainty clocks) underlie
  systems at Meta (TAO), Amazon (DynamoDB), and Microsoft (Cosmos DB)
  as well as Google — making it broadly relevant across all four target
  companies, not just one.

## 3. Scope

### In scope (MVP)

- A single Raft consensus group (3 nodes) implemented from scratch in Go:
  leader election, log replication, crash-recovery safety.
- A simulated TrueTime clock per node: `Now() -> (earliest, latest)` with
  a configurable, live-adjustable uncertainty bound.
- An MVCC key-value store: every write appends a new timestamped version;
  reads can request the latest value as of a given timestamp.
- Commit-wait on the write path for correctness; TrueTime-backed "safe
  time" computation on followers so any replica can serve a stale-but-
  consistent read without going through the leader (see Section 5 for
  why this, not cross-shard ordering, is TrueTime's load-bearing job at
  this scope).
- A chaos-testing harness: inject network partitions (drop/delay
  messages between specific nodes) and widen/skew simulated clock
  uncertainty, both controllable live via the dashboard.
- Two independent correctness-verification paths (not one bespoke,
  self-graded checker):
  - A TLA+ specification of the Raft + TrueTime protocol's core safety
    properties, model-checked with TLC.
  - Real operation histories collected from live chaos-test runs, fed
    through Jepsen's Elle library (used as-is; this project does not
    reimplement Elle) to check single-key consistency.
- A web dashboard: live cluster topology and leader/term state,
  per-node replication lag, a benchmark control that generates load and
  charts real P50/P99 latency and throughput, partition/clock-skew
  injection controls, and a panel surfacing the TLA+ and Elle
  verification results from the most recent runs.
- Deployment as a single always-on Go service (all three simulated nodes
  plus the dashboard in one process, chaos injected at the network-call
  layer) on Fly.io's free tier, linked from the public GitHub repo and
  the portfolio site.

### Explicitly out of scope (v2 / future work, documented as such)

- Multi-shard data model with cross-shard distributed transactions
  (two-phase commit across Raft groups) — Spanner's hardest and most
  distinctive feature, deferred because it roughly doubles the project's
  complexity and the MVP's single-shard scope is sufficient to
  demonstrate the core consensus + TrueTime + verification story
  honestly.
- Live cluster membership changes (adding/removing nodes without
  downtime).
- Configurable fault tolerance beyond a fixed 3-node majority
  (e.g. a 5-node cluster tolerating two failures).

## 4. High-level architecture

```
            +-------------+
 clients -->|  Gateway/API |  (HTTP+JSON; translates to internal RPC)
            +------+------+
                    |
        +-----------+-----------+
        v           v           v
   +---------+ +---------+ +---------+
   | Node A  | | Node B  | | Node C  |   each node =
   | Raft    | | Raft    | | Raft    |   Raft + TrueTime + MVCC Store
   | TrueTime|<+>TrueTime|<+>TrueTime|
   | MVCC    | | MVCC    | | MVCC    |
   +---------+ +---------+ +---------+
        ^                         ^
        |                         |
   +----+-------------------------+----+
   |     Chaos harness (partitions,     |
   |     clock-skew injection)          |
   +-------------------------------------+
                    |
                    v
         +----------------------+
         |  Dashboard + bench    |  (live cluster view, metrics,
         |  (web UI)              |   TLA+/Elle verification status)
         +----------------------+
```

Write path: client -> gateway -> Raft leader -> replicate to majority ->
leader assigns commit timestamp via `TT.Now()` -> commit-wait until
`earliest > commit_ts` -> ack client.

Read path: client specifies "now" or a past timestamp -> any replica
that has computed a "safe time" >= the requested timestamp can serve it
directly, without contacting the leader.

## 5. API, data model, and service boundaries

**API**: plain HTTP+JSON, chosen over gRPC for demoability (curl-able,
dashboard-friendly) given the API surface is small. Three endpoints:
`PUT /kv/{key}`, `GET /kv/{key}?as_of=<ts>`, `POST /txn` (multi-key
read-write within the single shard).

**Data model**: each key stores an append-only version chain,
`(key, commit_ts) -> value`. Writes never overwrite in place; `Get`
at a timestamp is a lookup for the latest version at or before that
timestamp. This is what makes consistent snapshot reads possible.

**Service boundaries** (four components, each independently testable):

- `RaftNode`: leader election, log replication, crash recovery. Knows
  nothing about transactions or time; replicates opaque log entries.
- `TrueTimeClock`: exposes `Now()` and `SetSkew(duration)` for chaos
  injection. Knows nothing about Raft or storage.
- `MVCCStore`: applies committed log entries to the version chain,
  serves point-in-time reads, computes per-replica "safe time."
  Depends only on RaftNode's committed log.
- `Dashboard/Bench`: a pure observer. Reads cluster state and metrics
  and issues chaos commands only through the same client API everyone
  else uses — never touches internal state directly.

**Why TrueTime matters even at single-shard scope**: within one Raft
group, the leader already serializes every write into a single log, so
log order alone matches real-world causality — commit-wait across a
single group is not, by itself, load-bearing for correctness. What *is*
load-bearing at this scope is safe stale reads: a follower answering
"read as of timestamp T" must be certain, without asking the leader,
that it has seen every write that could possibly carry a commit
timestamp <= T. That certainty is computed from the follower's own
TrueTime bounds and its replication lag. This is documented explicitly
in the README so it reads as a deliberate scope decision, not an
oversight.

## 6. Verification strategy

Two independent, complementary verification paths, both producing
artifacts that are shown live in the dashboard and cited in the README:

1. **TLA+ specification + TLC model checking** — a formal model of the
   Raft + TrueTime protocol's safety properties (e.g. "no two leaders
   in the same term," "a committed entry is never lost or reordered"),
   checked exhaustively by TLC against small configurations. This
   verifies the *design*, independent of implementation bugs.
2. **Jepsen's Elle, run against real execution histories, in CI** — the
   chaos harness logs every operation and its real-time ordering during
   a test run (including runs with injected partitions and clock skew);
   that history is fed into Elle (used as-is, a small Go <-> Clojure/JVM
   integration harness translates histories into Elle's expected
   format) to check single-key consistency. This verifies the real
   implementation's behavior under real injected faults, graded by a
   tool this project did not write.

Both checks run as CI steps against every commit, not live inside the
deployed service. This matters operationally, not just stylistically:
bundling a JVM into the production container to shell out to Elle on
demand would add meaningful image size, memory, and cold-start cost that
the free-tier deployment (Section 7) isn't sized for, and it conflates
two genuinely different things — the interactive demo (a visitor
triggering a real partition and watching the live cluster degrade and
recover) and correctness verification (inherently a batch operation,
which is also how real Jepsen reports work). CI writes a small JSON
report (commit SHA, operation count, partitions injected, violations
found) that the deployed dashboard reads and displays statically. The
interactive "inject partition" control in the dashboard is unaffected —
visitors still get the live, real-time demo — it simply isn't what's
being Elle-checked in that moment. "Every commit is formally verified"
is both a more honest and a stronger claim than "verified whenever
someone happens to click a button."

No bespoke, self-written linearizability checker is built — that was
considered and explicitly rejected as a scope risk (general linearizability
checking is NP-hard; reimplementing something like Porcupine/Knossos from
scratch risked becoming its own multi-week project) and as a credibility
risk (a checker you wrote yourself grading your own system is a weaker
claim than being checked by the tool the industry already trusts).

## 7. Deployment

All three simulated Raft nodes and the dashboard/API server run as a
single Go binary. Each node is a separate goroutine with its own RaftNode,
TrueTimeClock, and MVCCStore instance; inter-node RPCs go through an
in-process simulated transport (not real sockets) so the chaos harness can
drop, delay, or reorder specific messages deterministically — a standard
approach for demoing multi-node behavior on one host without requiring
real separate machines or OS-level network manipulation. Deployed as a single always-on service on
Fly.io's free tier (chosen over Node-oriented free hosts researched
earlier in this project's planning, since a compiled Go binary has none
of the cold-start/sleep-on-idle problems that affected the Node-based
options). Public GitHub repo linked from the portfolio site and the repo
README.

## 8. Trade-offs summary (for the README)

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Consensus algorithm | Raft | Paxos | Equivalent safety guarantees, far more implementable correctly solo |
| Shard scope | Single-shard MVP | Multi-shard + 2PC | Keeps the MVP honest about what's actually built; multi-shard is documented as explicit future work |
| API transport | HTTP+JSON | gRPC | Demoability (curl-able, dashboard-friendly) over enterprise polish |
| Correctness checking | TLA+ + Elle (existing, trusted tools) | Bespoke linearizability checker | Avoids NP-hard reimplementation risk and self-grading; independently credible |
| Hosting | Single Go binary, Fly.io free tier | Multi-service Node stack | No cold-start/sleep issues; simpler ops for a single compiled binary |

## 9. What's revisited as this grows

If this project were to grow beyond portfolio scope: multi-shard
transactions (2PC) would be the first addition, since it's Spanner's
most distinctive and hardest feature and the single biggest thing
separating this from a "distributed KV store" and a genuine "Spanner."
Live membership changes and configurable fault tolerance (5-node
clusters) would follow. The verification strategy (TLA+ + Elle) is
designed to scale with that growth rather than be replaced.
