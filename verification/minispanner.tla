---------------------------- MODULE minispanner ----------------------------
(***************************************************************************)
(* A bounded TLA+ model of the safety core of Raft leader election and log  *)
(* replication, as used by MiniSpanner. This model is independent of the   *)
(* Go implementation: it captures the protocol's state machine abstractly  *)
(* (no network message queues, no RPC retries) so that TLC can exhaustively *)
(* explore a small configuration and check the three safety invariants:    *)
(*                                                                         *)
(*   ElectionSafety      - at most one leader per term.                    *)
(*   LogMatching         - if two logs share an entry (same index, same    *)
(*                         term) then every preceding entry is identical.  *)
(*   LeaderCompleteness  - any entry committed by some leader appears in   *)
(*                         the log of every node that is currently (and    *)
(*                         therefore, since this holds at every reachable  *)
(*                         state, every future) a leader.                  *)
(***************************************************************************)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Node,           \* the fixed set of cluster nodes (model value set, e.g. {n1, n2, n3})
    Nil,            \* sentinel meaning "voted for nobody"
    MaxTerm,        \* upper bound on currentTerm, to keep the state space finite
    MaxLogLen       \* upper bound on log length, to keep the state space finite

VARIABLES
    currentTerm,    \* currentTerm[n]: latest term node n has seen
    state,          \* state[n]: "Follower" | "Candidate" | "Leader"
    votedFor,       \* votedFor[n]: node n voted for in currentTerm[n], or Nil
    votesGranted,   \* votesGranted[n]: set of nodes that have voted for n in currentTerm[n]
    log,            \* log[n]: sequence of terms, one per log entry, in n's log
    commitIndex,    \* commitIndex[n]: highest log index n (as leader) believes committed
    committed       \* committed: set of [index |-> i, term |-> t] records ever committed
                     \* by any leader; monotonically grows, used to check
                     \* LeaderCompleteness against the whole history.

vars == <<currentTerm, state, votedFor, votesGranted, log, commitIndex, committed>>

Min(a, b) == IF a <= b THEN a ELSE b

Quorum == {Q \in SUBSET Node : 2 * Cardinality(Q) > Cardinality(Node)}

LastLogIndex(n) == Len(log[n])
LastLogTerm(n)  == IF Len(log[n]) = 0 THEN 0 ELSE log[n][Len(log[n])]

\* Raft's up-to-date comparison used by the voting restriction: candidate n's
\* log must be at least as up-to-date as voter m's log for m to grant its vote.
LogOk(n, m) ==
    \/ LastLogTerm(n) > LastLogTerm(m)
    \/ /\ LastLogTerm(n) = LastLogTerm(m)
       /\ LastLogIndex(n) >= LastLogIndex(m)

TypeOK ==
    /\ currentTerm \in [Node -> 0..MaxTerm]
    /\ state \in [Node -> {"Follower", "Candidate", "Leader"}]
    /\ votedFor \in [Node -> Node \cup {Nil}]
    /\ votesGranted \in [Node -> SUBSET Node]
    /\ log \in [Node -> Seq(1..MaxTerm)]
    /\ commitIndex \in [Node -> 0..MaxLogLen]
    /\ committed \subseteq [index: 1..MaxLogLen, term: 1..MaxTerm]

----------------------------------------------------------------------------
\* Initial state: every node is a follower, in term 0, with an empty log.

Init ==
    /\ currentTerm  = [n \in Node |-> 0]
    /\ state        = [n \in Node |-> "Follower"]
    /\ votedFor     = [n \in Node |-> Nil]
    /\ votesGranted = [n \in Node |-> {}]
    /\ log          = [n \in Node |-> <<>>]
    /\ commitIndex  = [n \in Node |-> 0]
    /\ committed    = {}

----------------------------------------------------------------------------
\* Actions

\* A follower or candidate times out waiting for a leader and starts a new
\* election: it increments its term, becomes a candidate, and votes for
\* itself.
Timeout(n) ==
    /\ state[n] \in {"Follower", "Candidate"}
    /\ currentTerm[n] < MaxTerm
    /\ currentTerm'  = [currentTerm  EXCEPT ![n] = @ + 1]
    /\ state'        = [state        EXCEPT ![n] = "Candidate"]
    /\ votedFor'     = [votedFor     EXCEPT ![n] = n]
    /\ votesGranted' = [votesGranted EXCEPT ![n] = {n}]
    /\ UNCHANGED <<log, commitIndex, committed>>

\* Node n discovers a higher term (from any RPC exchange with m) and steps
\* down to follower in that term. This models the "if RPC request or
\* response contains term > currentTerm, convert to follower" rule common to
\* RequestVote and AppendEntries.
UpdateTerm(n, m) ==
    /\ currentTerm[n] < currentTerm[m]
    /\ currentTerm'  = [currentTerm  EXCEPT ![n] = currentTerm[m]]
    /\ state'        = [state        EXCEPT ![n] = "Follower"]
    /\ votedFor'     = [votedFor     EXCEPT ![n] = Nil]
    /\ votesGranted' = [votesGranted EXCEPT ![n] = {}]
    /\ UNCHANGED <<log, commitIndex, committed>>

\* Candidate n requests a vote from m; m grants it if it is still in n's
\* term, hasn't voted for someone else this term, and n's log is at least as
\* up-to-date as m's (the safety-critical voting restriction).
RequestVote(n, m) ==
    /\ n # m
    /\ state[n] = "Candidate"
    /\ currentTerm[m] = currentTerm[n]
    /\ votedFor[m] \in {Nil, n}
    /\ LogOk(n, m)
    /\ votedFor'     = [votedFor     EXCEPT ![m] = n]
    /\ votesGranted' = [votesGranted EXCEPT ![n] = @ \cup {m}]
    /\ UNCHANGED <<currentTerm, state, log, commitIndex, committed>>

\* Candidate n, having collected votes from a quorum (including itself),
\* becomes leader for currentTerm[n].
BecomeLeader(n) ==
    /\ state[n] = "Candidate"
    /\ votesGranted[n] \in Quorum
    /\ state' = [state EXCEPT ![n] = "Leader"]
    /\ UNCHANGED <<currentTerm, votedFor, votesGranted, log, commitIndex, committed>>

\* A client submits a command to leader n, which appends it to its own log
\* as a new entry stamped with its current term.
ClientRequest(n) ==
    /\ state[n] = "Leader"
    /\ Len(log[n]) < MaxLogLen
    /\ log' = [log EXCEPT ![n] = Append(@, currentTerm[n])]
    /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted, commitIndex, committed>>

\* Leader n replicates its log to follower m via AppendEntries. We model the
\* RPC at the granularity of "m's log becomes n's log" in one atomic step,
\* rather than tracking per-follower nextIndex/matchIndex and sending one
\* entry at a time.
\*
\* This is a simplifying abstraction, not a safe (conservative) over-
\* approximation: it is a reduced model of the real protocol, not a superset
\* of it. The real, incremental AppendEntries RPC can produce states this
\* step never reaches at all — a follower whose log already shares a longer
\* matching suffix with the leader's before this RPC, a stale or reordered
\* RPC arriving after a later one, or m crashing and restarting mid-
\* replication with some of n's entries already durable and others not. A
\* whole-log overwrite collapses all of that into a single step, so the
\* state space TLC explores here is strictly smaller than the real
\* protocol's, not larger. That means a safety property TLC confirms on this
\* model is real, useful evidence about the protocol's core commit/election
\* logic, but it is not by itself a proof that the full, real incremental
\* protocol — with its much larger space of partial-replication, reordering,
\* and crash/restart interleavings — can never violate that property; those
\* paths are exactly where a real implementation bug (as opposed to a
\* protocol-design bug) is most likely to live, and this model does not
\* exercise them. m must first be caught up to n's term (otherwise
\* UpdateTerm applies first).
AppendEntries(n, m) ==
    /\ n # m
    /\ state[n] = "Leader"
    /\ currentTerm[m] = currentTerm[n]
    /\ log' = [log EXCEPT ![m] = log[n]]
    /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted, commitIndex, committed>>

\* Leader n advances its commit index by one entry once that entry is
\* present, with a matching term, on a quorum of nodes. Critically, n may
\* only directly commit an entry from its OWN current term (the Raft rule
\* from Section 5.4.2 / Figure 8 of the Raft paper): a leader must never
\* conclude an older-term entry is committed purely by counting replicas of
\* that entry, because a later, competing leader elected in the meantime
\* (who never saw that entry) may already be in power and would not be
\* bound by it. Once an entry from the leader's current term is safely
\* committed this way, every entry at or before it in n's log is committed
\* too (Log Matching guarantees the same quorum agrees with n on that whole
\* prefix).
Commit(n) ==
    /\ state[n] = "Leader"
    /\ commitIndex[n] < Len(log[n])
    /\ LET newIndex == commitIndex[n] + 1
           entryTerm == log[n][newIndex]
           ReplicatedBy == {m \in Node : /\ Len(log[m]) >= newIndex
                                          /\ log[m][newIndex] = entryTerm}
       IN  /\ entryTerm = currentTerm[n]
           /\ ReplicatedBy \in Quorum
           /\ commitIndex' = [commitIndex EXCEPT ![n] = newIndex]
           /\ committed'   = committed \cup
                                {[index |-> i, term |-> log[n][i]] : i \in 1..newIndex}
    /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted, log>>

Next ==
    \/ \E n \in Node : Timeout(n) \/ BecomeLeader(n) \/ ClientRequest(n) \/ Commit(n)
    \/ \E n, m \in Node : RequestVote(n, m) \/ AppendEntries(n, m) \/ UpdateTerm(n, m)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Safety invariants

\* At most one leader per term.
ElectionSafety ==
    \A n, m \in Node :
        (state[n] = "Leader" /\ state[m] = "Leader" /\ currentTerm[n] = currentTerm[m])
            => n = m

\* If two logs have an entry with the same index and the same term, then the
\* logs are identical in all preceding entries. Since log[n][i] stores the
\* term of the entry at index i, "log[n][i] = log[m][i]" already means "same
\* term at the same index".
LogMatching ==
    \A n, m \in Node :
        \A i \in 1..Min(Len(log[n]), Len(log[m])) :
            (log[n][i] = log[m][i]) => (\A j \in 1..(i - 1) : log[n][j] = log[m][j])

\* Any entry committed in term c.term appears in the log of every leader of
\* that term or a later one (Raft's actual Leader Completeness Property, as
\* in the Raft paper: "if a log entry is committed in a given term, then
\* that entry will be present in the logs of the leaders for all
\* higher-numbered terms"). The entry's own term is included because the
\* leader that committed it necessarily already has it. A leader whose term
\* is lower than c.term is a stale leader that has not yet learned of a
\* later election (it cannot be a "future" leader relative to c, and it is
\* harmless: it can never get a quorum of acks from nodes that have since
\* moved to a higher term). Because this is checked as an ordinary state
\* invariant at every reachable state, and committed only grows, this also
\* means every node that becomes a leader of term >= c.term in the future
\* still has c in its log.
LeaderCompleteness ==
    \A n \in Node :
        \A c \in committed :
            (state[n] = "Leader" /\ currentTerm[n] >= c.term) =>
                /\ Len(log[n]) >= c.index
                /\ log[n][c.index] = c.term

=============================================================================
