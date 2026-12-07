# MiniSpanner

A small, correctness-verified, Spanner-inspired distributed key-value store:
Raft consensus, a simulated TrueTime clock, an MVCC store, single-shard
multi-key transactions, a chaos-injection harness, and two independent
correctness-verification paths (TLA+/TLC and Jepsen's Elle) — all served
from one Go binary with a live operator dashboard.

This project exists to demonstrate the things FAANG-style hiring for
gameplay/backend/distributed-systems roles explicitly rewards: documented
architecture trade-offs, handled failure modes, and real correctness
evidence, built on the same formal-methods practice AWS publicly uses for
DynamoDB/S3 and the same Jepsen/Elle tooling the industry uses to certify
real databases — not a novel product, and not a tutorial clone. See
`docs/superpowers/specs/2026-12-06-minispanner-design.md` for the full
design spec.

## Architecture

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

**Write path:** client -> gateway -> Raft leader -> replicate to majority ->
leader assigns commit timestamp via `TT.Now()` -> commit-wait until
`earliest > commit_ts` -> ack client.

**Read path:** client specifies "now" or a past timestamp -> any replica
whose computed "safe time" >= the requested timestamp can serve it
directly, without contacting the leader.

All three simulated Raft nodes run as goroutines in one process, wired
through an in-process simulated transport (not real sockets) so the chaos
harness can deterministically drop, delay, or reorder messages between
specific node pairs — this is what `cmd/minispanner/main.go` wires up. The
HTTP+JSON client API (`PUT /kv/{key}`, `GET /kv/{key}?as_of=<ts>`,
`POST /txn`) and the operator dashboard are served together on one
`http.Server`; API requests are routed to whichever node currently reports
itself as Raft leader, since leadership can move after an election, a
crash, or a healed partition.

## Trade-offs

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Consensus algorithm | Raft | Paxos | Equivalent safety guarantees, far more implementable correctly solo |
| Shard scope | Single-shard MVP | Multi-shard + 2PC | Keeps the MVP honest about what's actually built; multi-shard is documented as explicit future work |
| API transport | HTTP+JSON | gRPC | Demoability (curl-able, dashboard-friendly) over enterprise polish |
| Correctness checking | TLA+ + Elle (existing, trusted tools) | Bespoke linearizability checker | Avoids NP-hard reimplementation risk and self-grading; independently credible |
| Hosting | Single Go binary, Fly.io free tier | Multi-service Node stack | No cold-start/sleep issues; simpler ops for a single compiled binary |

Out of scope for this MVP, and documented as such rather than left silent:
multi-shard cross-shard transactions (2PC), live cluster membership
changes, and fault tolerance beyond a fixed 3-node majority. See the design
spec's Section 9 for what would be added first if this project grew beyond
portfolio scope.

## Correctness verification

MiniSpanner is checked by two independent, complementary tools rather than
one bespoke, self-graded checker — building a general linearizability
checker from scratch was explicitly rejected as both an NP-hard scope risk
and a weaker credibility claim than being checked by tools the industry
already trusts:

1. **TLA+ + TLC** (`verification/minispanner.tla`, `verification/minispanner.cfg`):
   a formal model of the Raft + TrueTime protocol's core safety properties
   (no two leaders in the same term; a committed entry is never lost or
   reordered), checked exhaustively against small configurations. This
   verifies the *design*, independent of implementation bugs.
2. **Jepsen's Elle** (`verification/elle/check.clj`), run in CI against real
   operation histories recorded by the chaos harness during live test runs
   — including runs with injected partitions and clock skew — checking
   single-key consistency on the actual implementation's behavior under
   real injected faults.

Both run as CI steps on every push (not live inside the deployed service —
see the design spec's Section 6 for why bundling a JVM into the production
container to run Elle on demand is both unnecessary ops weight and a
conflation of two different things: the live interactive demo versus batch
correctness verification). CI writes the result to `report/latest.json`,
which the running dashboard reads straight off disk and serves at
`GET /dashboard/report` and in its verification panel. Its fields:

- `commit` — the git commit the report was produced against
- `opCount` — operations recorded in the history Elle checked
- `partitionsInjected` — how many partitions were injected during that run
- `tlcResult` — `"pass"` or `"fail"` from the TLC model-checking run
- `elleViolations` — any consistency violations Elle found (empty = none)

The copy committed at `report/latest.json` as of this README was produced
from commit `62ab7210a062587161e08a04e5e7ad9a555313c3`: 29 operations, 1
partition injected, TLC passing, zero Elle violations.

## Running it

### `go run` — verified by hand, directly on the real binary

```bash
go run ./cmd/minispanner
# or, built first:
go build -o minispanner ./cmd/minispanner && ./minispanner
```

Flags: `-addr` (default `:8080`), `-report` (path to the verification
report, default `report/latest.json`, relative to the working directory).

This exact path was actually run in this sandbox — `go build -o
/tmp/minispanner-bin ./cmd/minispanner`, then the binary was started and
exercised live with `curl` — and confirmed working end to end:

- a 3-node cluster elects a leader on startup (`B`, term 1, in the verified
  run)
- `GET /` serves the embedded dashboard frontend
- `GET /dashboard/state` reports live per-node role/term/replication-lag
  for all three nodes (confirming followers apply commits too, not just the
  leader)
- `GET /dashboard/report` serves `report/latest.json`'s real contents
- `PUT /kv/{key}` commits a write and returns its `commit_ts`; `GET
  /kv/{key}?as_of=<that commit_ts>` reads it back; a `GET` with an `as_of`
  far in the future correctly returns `503` (ahead of this replica's safe
  time)
- `POST /txn` commits a multi-key read-write transaction and returns the
  merged read+write values and its own `commit_ts`
- `POST /dashboard/chaos/partition` and `POST /dashboard/chaos/skew`
  successfully inject a partition and clock skew into the live cluster, an
  unknown node name is rejected with `400`, and a write still succeeds
  immediately afterward (the injected partition doesn't touch the
  already-elected leader's path to a majority)

See `.superpowers/sdd/2026-12-06-minispanner/task-18-report.md` for the
exact commands and raw responses.

### Docker — written and self-reviewed, **not run here**

```bash
docker build -t minispanner .
docker run -p 8080:8080 minispanner
```

The `docker` CLI exists in this project's build sandbox, but no Docker
daemon is reachable there, so `docker build`/`docker run` could not actually
be executed or verified as part of this task — the multi-stage `Dockerfile`
was written carefully and reviewed line-by-line instead (see the Dockerfile
report linked above for that review). **Run and verify the Docker build
yourself** with your own Docker installation before trusting it in
production.

### Fly.io — **not deployed**

`fly.toml` is written and ready, but deploying it requires a Fly.io account
and credentials this sandbox does not have (the same category of gap as the
Docker daemon above). To deploy it yourself:

```bash
fly launch --no-deploy   # first time only, to create/claim the app
fly deploy
```

Once deployed, the dashboard would be reachable at the app's `.fly.dev`
URL — fill that in here once you've deployed it, and link the GitHub repo
once it's pushed. Neither has been done as part of this task; no live URL
is claimed above because none has actually been stood up.

## Repository layout

- `cmd/minispanner/` — the single binary that wires up and serves the
  whole system (this task).
- `internal/raft/` — Raft consensus (leader election, log replication,
  crash recovery).
- `internal/truetime/` — the simulated TrueTime clock.
- `internal/storage/` — the MVCC key-value store and safe-time computation.
- `internal/commit/` — commit-wait on the write path.
- `internal/txn/` — the multi-key transaction coordinator.
- `internal/api/` — the HTTP+JSON client API.
- `internal/chaos/` — the partition/clock-skew injection harness and
  history recording.
- `internal/dashboard/` — the operator dashboard's backend API and
  embedded frontend.
- `verification/` — the TLA+ spec and the Elle consistency checker.
- `report/latest.json` — the latest CI verification report, read live by
  the dashboard.
