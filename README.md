# MiniSpanner

A small, correctness-verified, Spanner-inspired distributed key-value store:
Raft consensus, a simulated TrueTime clock, an MVCC store, single-shard
multi-key transactions, a chaos-injection harness, and two independent
correctness-verification paths (TLA+/TLC and Jepsen's Elle) — all served
from one Go binary with a live operator dashboard.

**Live demo: https://minispanner.onrender.com** (free-tier hosting, so the
first load after a while idle can take up to a minute to wake up).

![Live dashboard: a 3-node cluster takes a benchmark load, has its leader partitioned away mid-run, and recovers through a new election without the client ever seeing an inconsistent read.](docs/media/dashboard-demo.gif)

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

**Write path:** client -> gateway -> Raft leader's Coordinator assigns a
commit timestamp (`TT.Now()`'s latest bound, raised if needed to stay
strictly after every timestamp already applied, including ones assigned by
earlier leaders) -> propose and replicate to majority -> commit-wait until
`earliest > commit_ts` -> ack client.

The commit timestamp is assigned before replication, not after. That's
what fixes the order writes are proposed and applied in. Replication and
commit-wait's uncertainty-clearing then happen concurrently with other
writes assigning their own timestamps, not one write at a time.

**Leader readiness:** every new leader appends a no-op as the first entry
of its term. Until that no-op has been applied locally, the leader's store
may still be missing writes its predecessor committed. So every path that
would otherwise trust this leader's state waits on that same barrier
(`AwaitReadyForRead`/`awaitReadyLocked`) and returns `503` ("leader not yet
ready") instead of serving stale state: `PUT`, `POST /txn`'s `Execute`, the
closed-timestamp-advance loop, and the default-as_of `GET` path (a `GET`
with no `as_of` query param). That last one closes a gap the others left
open: without it, a newly elected leader's `SafeTime()` could look current
while it was still a few milliseconds into applying entries an earlier
leader committed, and such a `GET` would return stale data instead of
waiting or refusing.

An explicit `as_of` is never gated this way. It only reads what
`GetIfSafe` already proves safe against `SafeTime()`, so the barrier has
nothing to add there, and gating it would only cost latency for no reason.
The wait also doesn't compete with writes for the Coordinator's
write-serialization lock (`execMu`) — reads and writes never queue behind
each other, only behind this leader catching up. In practice the window is
a few milliseconds after an election; callers wait up to 2s before getting
the error.

**Read path:** client specifies a past timestamp, or omits one entirely to
get the leader's own most recent safe snapshot (gated by leader readiness,
above). All client requests (reads included) are routed to whichever node
currently reports itself as Raft leader — see "All three simulated Raft
nodes..." below — rather than being served by an arbitrary replica; what
varies per-request is only the requested timestamp, which the leader
refuses (`503`) if its own computed "safe time" hasn't caught up to it yet.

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
| Hosting | Single Go binary, deployed to Render's free tier | Multi-service Node stack | Simpler ops for a single compiled binary; the trade-off is the free tier's own cold-start sleep, noted below |

Out of scope for this MVP, and documented as such rather than left silent:
multi-shard cross-shard transactions (2PC), live cluster membership
changes, and fault tolerance beyond a fixed 3-node majority. See the design
spec's Section 9 for what would be added first if this project grew beyond
portfolio scope.

## Correctness verification

MiniSpanner is checked by two independent, complementary tools rather than
one bespoke, self-graded checker. Building a general linearizability
checker from scratch was rejected early: it's an NP-hard scope risk, and
being checked by tools the industry already trusts is a stronger claim
than grading your own homework.

1. **TLA+ + TLC** (`verification/minispanner.tla`, `verification/minispanner.cfg`):
   a formal model of **Raft's own core safety properties** (no two leaders
   in the same term; a committed entry is never lost or reordered), checked
   exhaustively against small configurations. The model is Raft-only — it
   has no notion of TrueTime, commit timestamps, or safe time at all, so it
   says nothing about the TrueTime/commit-wait/MVCC layer built on top of
   Raft; that layer's correctness is instead exercised by Elle, below, and
   by this package's own Go tests. It also replicates a follower's whole
   log in one atomic step rather than modeling the real, incremental
   AppendEntries RPC — see the `AppendEntries` action's own comment in the
   `.tla` file for why that's a smaller, simplified state space rather than
   a conservative superset of the real protocol. So treat it as a useful,
   exhaustively-checked model of the protocol's design, not a proof
   covering every interleaving the real implementation can reach.
2. **Jepsen's Elle** (`verification/elle/check.clj`), run in CI against real
   operation histories recorded by the chaos harness during live test runs
   — including runs with injected partitions and clock skew — checking
   single-key consistency on the actual implementation's behavior under
   real injected faults. The exported history includes genuinely
   successful reads (not just writes): an earlier version of this pipeline
   had every recorded read fail (every `GET` landed ahead of the serving
   replica's safe time and was refused with `503`), which made Elle's
   "zero violations" result vacuous — it was only ever checking write
   ordering. `internal/chaos`'s CI-export test now asserts its exported
   history contains at least one successful read, so that gap can't
   silently regress.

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
from commit `3d70a3228f1fd1382b3f0ce201c8378d8a2f58b7`: 29 operations (12
of them successful reads — see the Elle paragraph above for why that
specific count matters), 1 partition injected, TLC passing, zero Elle
violations. CI will overwrite this with a fresher copy on the next push
(see the workflow's commit-back step below), so by the time you're reading
this the committed file may point at a later commit than the one named
here; that's expected.

## Running it

### `go run` — verified by hand, directly on the real binary

```bash
go run ./cmd/minispanner
# or, built first:
go build -o minispanner ./cmd/minispanner && ./minispanner
```

Flags: `-addr` (default `:8080`), `-report` (path to the verification
report, default `report/latest.json`, relative to the working directory),
`-data-dir` (directory Raft persistence reads/writes its per-node state
files in; default `""`, meaning the working directory — the Docker image
passes `-data-dir=/data`, a directory it has already created and chowned
to its non-root runtime user, since a root-owned working directory used to
make the binary panic on its first persist attempt there).

This exact path has been run and exercised live with `curl`:

- a 3-node cluster elects a leader on startup
- `GET /` serves the embedded dashboard frontend
- `GET /dashboard/state` reports live per-node role/term/replication-lag
  for all three nodes (confirming followers apply commits too, not just the
  leader)
- `GET /dashboard/report` serves `report/latest.json`'s real contents
- `PUT /kv/{key}` commits a write and returns its `commit_ts`; `GET
  /kv/{key}` with no `as_of` returns that replica's current safe snapshot;
  `GET /kv/{key}?as_of=<that commit_ts>` reads the write back at its exact
  timestamp; a `GET` with an explicit `as_of` far in the future correctly
  returns `503` (ahead of this replica's safe time)
- `POST /txn` commits a multi-key read-write transaction and returns the
  merged read+write values and its own `commit_ts`
- `POST /dashboard/chaos/partition` and `POST /dashboard/chaos/skew`
  successfully inject a partition and clock skew into the live cluster, an
  unknown node name is rejected with `400`, a duration over 5 minutes is
  rejected with `400`, the injected skew reverts on its own once its
  duration elapses, and a write still succeeds immediately afterward (the
  injected partition doesn't touch the already-elected leader's path to a
  majority)
- restarting the binary against the same `-data-dir` restores each node's
  persisted term, vote, and log; the key/value data itself comes back once
  a new leader is elected and its election no-op entry (see "Write path"
  above) drives Raft's normal commit-and-apply path over the whole
  restored log, replaying every previously committed write into the
  MVCCStore. Verified directly: PUT a key, hard-kill the process (`kill
  -9`), restart it against the same `-data-dir`, and `GET` it back —
  confirmed working end to end, not just by code inspection

See "Known limitations" below for what persistence does and does not
cover.

### Docker — written and self-reviewed, **not run here**

```bash
docker build -t minispanner .
docker run -p 8080:8080 minispanner
```

No Docker daemon is available in this environment, so `docker build`/
`docker run` themselves have not been executed end to end here. The
specific failure mode this Dockerfile exists to avoid — the binary
panicking on its first Raft persistence write when run as a non-root user
against a root-owned working directory — has been verified directly with
`setpriv`, simulating that exact non-root/non-owned-directory scenario
without needing the daemon (see "Known limitations" below for the
details). **Run and verify the full Docker build yourself** with your own
Docker installation before trusting it in production.

### Live demo

**https://minispanner.onrender.com** — the real 3-node cluster, deployed from
this repo's `Dockerfile` on Render's free tier. It's a free instance, so it
spins down after 15 minutes of inactivity; the first request after that can
take up to a minute to wake it back up. Everything in this README — the
leader election, the chaos injection buttons, the benchmark, the verification
panel — is live on that URL, not a mockup.

`fly.toml` is also still here for anyone who'd rather run this on Fly.io
instead (`fly launch --no-deploy` then `fly deploy`), but Render is what's
actually running the demo above.

## Repository layout

- `cmd/minispanner/` — the single binary that wires up and serves the
  whole system.
- `internal/raft/` — Raft consensus: leader election, log replication, and
  crash recovery of each node's own term/vote/log (not its MVCC key/value
  data directly — see "Known limitations" below for exactly what that
  does and does not cover).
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
- `docs/design/` — the original design spec and implementation plan this
  project was built from.

## Known limitations

Documented deliberately, rather than left as something a reader has to
discover by reading the code closely:

- **Crash recovery covers Raft state, not a snapshot of the MVCC store.**
  `-data-dir` persists each node's term, vote, and log entries; it does not
  separately snapshot `MVCCStore`'s key/value data. On restart, previously
  committed writes come back only once a new leader is elected and its
  election no-op entry drives Raft's normal commit-and-apply path back over
  the restored log, replaying each entry into the store. This has been
  verified directly (PUT, hard-kill, restart, GET), not just read off the
  code — but it does mean recovery depends on that replay actually running
  to completion, not on a point-in-time snapshot being loaded instantly.
- **No log compaction or snapshotting.** The Raft log and the MVCC store
  both keep every entry/version forever; nothing truncates or compacts
  them. Heartbeats do not touch disk, but every log entry is persisted on
  every node, and an idle leader still adds one closed-timestamp entry —
  measured at roughly every ~4 seconds in practice (the 2s loop skips a
  round whenever safe time is already recent enough), i.e. about
  20,000-26,000 entries and 4-5MB a day. Measured persist cost by
  log size: 2MB → 28ms, 14MB → 72ms, 48MB →
  279ms — all while holding the node's main lock, which will eventually
  push persist time past the 150-300ms election timeout and reintroduce
  the same spurious-election problem the leader heartbeat fix solved, just
  from a different cause, the longer a cluster runs. Out of scope to fully
  fix here (a real compaction/snapshot mechanism is a substantial addition
  for a portfolio-scope project), but worth knowing before running this
  for a long-lived demo rather than a short one. In practice, restart the
  binary if a demo cluster has been running continuously for more than
  about a week; at ~4-5MB/day per node the log stays small well past that,
  but it's a cheap habit against the unbounded growth above.
- **`Propose` waits for every peer's reply, not just a majority.** A
  write's latency is bounded by its slowest replica, not the median one —
  under injected network delay, one slow or unreachable peer slows every
  write, even though Raft only needs a majority to commit. A small,
  well-contained fix (return once a majority replies, let the remaining
  replication finish in the background) is plausible but has not been made
  here.
- **No fsync on persisted writes.** `persistLocked` writes and renames the
  state file but never calls `fsync`, so a write that's acknowledged can
  still be lost to an OS-level crash (power loss, kernel panic) that a
  clean process restart would survive. Adding `fsync` would directly trade
  against the log-growth persist-cost limitation just above (fsync is not
  free), so it has been left out rather than added without weighing that
  cost.
