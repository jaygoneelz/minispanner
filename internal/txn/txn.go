// Package txn implements a multi-key transaction coordinator on top of a
// single Raft group and its MVCCStore: the whole read-write set of a
// transaction is encoded as one opaque command and driven through a single
// RaftNode.Propose call, so the Raft log's commit order becomes the
// transaction order.
package txn

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"sync"
	"time"

	"minispanner/internal/raft"
	"minispanner/internal/storage"
)

// errNotLeader is returned by Execute when the wrapped RaftNode is not
// currently the leader, so it cannot Propose.
var errNotLeader = errors.New("txn: coordinator's raft node is not the leader")

// TxnRequest describes one multi-key transaction.
type TxnRequest struct {
	// Reads lists keys whose current value is read, inside the same
	// atomic read-propose step as this transaction, and returned in
	// TxnResult.Values.
	Reads []string

	// Writes is the write-set to commit, as final key/value pairs. Used
	// as-is unless Mutate is set.
	Writes map[string][]byte

	// Mutate, when set, replaces Writes: it is called with the current
	// values of the keys in Reads (read moments earlier, inside the same
	// locked read-compute-propose critical section) and its return value
	// becomes the write-set that gets proposed. This is what makes a
	// genuine read-modify-write transaction (e.g. an increment) safe
	// under concurrent Execute calls — the read and the write it informs
	// are one atomic unit relative to every other Execute call on this
	// Coordinator, not two separate round trips a concurrent transaction
	// could interleave with.
	Mutate func(values map[string][]byte) map[string][]byte
}

// TxnResult is the outcome of a committed transaction: the values read (for
// Reads) merged with the values just written (for Writes/Mutate's result),
// and the commit timestamp assigned to the write-set.
type TxnResult struct {
	Values   map[string][]byte
	CommitTS time.Time
}

// txnCommand is the wire encoding, via encoding/gob, for a transaction's
// resolved write-set, carried in a raft.LogEntry's Command field. It is the
// Coordinator's own format — deliberately not storage.EncodePutCommand's
// single-key putCommand encoding — because one txnCommand carries an entire
// multi-key write-set as a single log entry, which is what makes the whole
// transaction atomic with respect to Raft's log order.
type txnCommand struct {
	Writes   map[string][]byte
	CommitTS time.Time

	// Seq is the Coordinator-assigned sequence number of the Execute call
	// that produced this command. It lets onCommit tell which waiting
	// Execute call (if any) a committed entry actually belongs to, instead
	// of assuming it belongs to whichever call happens to be in
	// Coordinator.pending when the commit arrives. See pendingWait and
	// onCommit.
	Seq uint64
}

func encodeTxnCommand(writes map[string][]byte, commitTS time.Time, seq uint64) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(txnCommand{Writes: writes, CommitTS: commitTS, Seq: seq}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeTxnCommand(command []byte) (writes map[string][]byte, commitTS time.Time, seq uint64, err error) {
	var cmd txnCommand
	if err := gob.NewDecoder(bytes.NewReader(command)).Decode(&cmd); err != nil {
		return nil, time.Time{}, 0, err
	}
	return cmd.Writes, cmd.CommitTS, cmd.Seq, nil
}

// Coordinator executes multi-key transactions against a single Raft group
// and the MVCCStore its commits feed.
//
// Synchronization design:
//
//  1. execMu serializes the whole "read current MVCCStore state, compute
//     the write-set, Propose it" sequence of one Execute call end to end
//     against every other Execute call on this Coordinator. This is
//     necessary in addition to Raft's own log ordering: Raft only orders
//     *proposals*, not the reads that precede them. Without execMu, two
//     concurrent Execute calls could both read the same pre-write value,
//     both compute a write based on it, and both propose — Raft would
//     commit both entries in some order, but the second would still
//     silently overwrite the first's result with a write computed from
//     stale state (a lost update). Serializing read+compute+propose
//     closes that window: whichever Execute call proposes second does so
//     only after the first's write has already been applied to the
//     MVCCStore it just read from.
//
//  2. RaftNode.Propose does not block until its entry commits — it only
//     appends to the leader's log and returns. The Coordinator needs its
//     own way to learn when *its* proposed command has actually been
//     applied. It registers itself as the RaftNode's single OnCommit
//     callback (onCommit below), which both applies the committed
//     write-set to the MVCCStore and signals completion. Because execMu
//     guarantees at most one Execute call has an outstanding Propose at a
//     time on this Coordinator, a single "pending" completion slot
//     (rather than a map keyed by log index) is sufficient to track who is
//     currently waiting. The pending channel is registered *before*
//     Propose is called, since — especially in a small, fast in-process
//     cluster — the commit (and so the OnCommit callback) can complete
//     before Propose itself returns.
//
//     execMu only serializes the *start* of each Execute call relative to
//     the next one's read+compute+propose step; it does not bound how
//     long a proposed entry can take to actually commit. In particular,
//     Execute's own wait for commit has a 5s timeout, and on timeout it
//     returns (releasing execMu) without knowing whether its proposal will
//     ever commit. If it simply left `pending` pointing at its own
//     channel, a later Execute call would overwrite `pending` with its
//     own, and if the *first* call's entry then committed — arbitrarily
//     later, long after both calls have moved on — onCommit would
//     deliver that stale commit into whatever channel `pending` currently
//     holds, falsely confirming a completely unrelated Execute call that
//     never actually got its own write committed. Clearing `pending` on
//     timeout (mirroring the not-leader path) narrows this but does not
//     close it: the stale commit can still arrive *after* a second call
//     has already taken `pending` over. So each registered wait also
//     carries the Seq of the specific txnCommand it is waiting for
//     (pendingWait below), and onCommit only ever signals a wait whose Seq
//     matches the committed entry's decoded Seq — a late/wrong-identity
//     commit for a different call is detected and dropped instead of
//     being trusted.
//
//  3. commit.CommitWaitWrite (Task 8) is not used here: that helper waits
//     out TrueTime uncertainty so a commit timestamp is safe to treat as
//     externally-consistent "in the past" before acknowledging a write.
//     That is a property about cross-replica visibility of a timestamp,
//     orthogonal to this task's concern (no interleaving within a single
//     coordinator's proposals). Execute instead assigns CommitTS from the
//     wall clock at propose time, which is enough to order writes within
//     this Coordinator's single, execMu-serialized stream.
type Coordinator struct {
	node  *raft.RaftNode
	store *storage.MVCCStore

	// execMu is the read-compute-propose critical section described
	// above.
	execMu sync.Mutex

	// pending describes the one Execute call currently waiting on its own
	// Propose to commit, if any. It is guarded by pendingMu rather than
	// execMu because it is written from Execute's goroutine but read and
	// cleared from onCommit, which Raft may invoke on a different
	// goroutine.
	pendingMu sync.Mutex
	pending   *pendingWait

	// nextSeq assigns each Execute call's txnCommand a unique, increasing
	// sequence number (pendingWait.seq / txnCommand.Seq). It is only ever
	// read or incremented while execMu is held, so it needs no separate
	// lock.
	nextSeq uint64
}

// pendingWait is the Execute call currently waiting for its own proposed
// command to commit: ch is the channel onCommit signals on a match, and seq
// is the txnCommand.Seq that identifies exactly which call's command this
// is. onCommit must check seq before signaling ch, rather than assuming
// whatever is in Coordinator.pending belongs to the commit it just saw.
type pendingWait struct {
	seq uint64
	ch  chan raft.LogEntry
}

// NewCoordinator creates a Coordinator that proposes through node and
// applies committed write-sets to store. It registers itself as node's
// OnCommit callback, taking over that single callback slot — register it
// before Start()ing node (per RaftNode.OnCommit's own contract), and do not
// separately register store.Apply as OnCommit: Coordinator applies writes
// to store itself, using its own multi-key command encoding instead of
// storage.EncodePutCommand/Apply's single-key one.
func NewCoordinator(node *raft.RaftNode, store *storage.MVCCStore) *Coordinator {
	c := &Coordinator{node: node, store: store}
	node.OnCommit(c.onCommit)
	return c
}

// onCommit is the RaftNode's OnCommit callback: it decodes entry.Command as
// a txnCommand, applies its write-set to the MVCCStore, and — only if
// c.pending is currently waiting for exactly this command's Seq — signals
// that Execute call. A commit whose Seq does not match the current
// c.pending (e.g. a late commit for a call that already timed out and was
// superseded by a later one) is applied to the store like any other commit,
// but is not treated as confirmation of whatever call happens to be
// pending now.
func (c *Coordinator) onCommit(entry raft.LogEntry) {
	writes, commitTS, seq, err := decodeTxnCommand(entry.Command)
	if err == nil {
		for key, value := range writes {
			c.store.Put(key, value, commitTS)
		}
	}

	c.pendingMu.Lock()
	var ch chan raft.LogEntry
	if err == nil && c.pending != nil && c.pending.seq == seq {
		ch = c.pending.ch
		c.pending = nil
	}
	c.pendingMu.Unlock()

	if ch != nil {
		ch <- entry
	}
}

// Execute runs req as a single transaction: it reads the current value of
// every key in req.Reads, computes the write-set (req.Mutate(values) if
// Mutate is set, otherwise req.Writes), and proposes the whole write-set as
// one opaque command through a single RaftNode.Propose call, waiting for it
// to commit before returning.
func (c *Coordinator) Execute(req TxnRequest) (TxnResult, error) {
	c.execMu.Lock()
	defer c.execMu.Unlock()

	asOf := time.Now()
	values := make(map[string][]byte, len(req.Reads))
	for _, key := range req.Reads {
		if value, found := c.store.Get(key, asOf); found {
			values[key] = value
		}
	}

	writes := req.Writes
	if req.Mutate != nil {
		writes = req.Mutate(values)
	}

	// Assign the commit timestamp after the read, and strictly after it,
	// so that a subsequent Get(asOf=commitTS) is guaranteed to observe
	// this write.
	commitTS := time.Now()
	if !commitTS.After(asOf) {
		commitTS = asOf.Add(time.Nanosecond)
	}

	c.nextSeq++
	seq := c.nextSeq

	payload, err := encodeTxnCommand(writes, commitTS, seq)
	if err != nil {
		return TxnResult{}, fmt.Errorf("txn: encoding command: %w", err)
	}

	done := make(chan raft.LogEntry, 1)
	pw := &pendingWait{seq: seq, ch: done}
	c.pendingMu.Lock()
	c.pending = pw
	c.pendingMu.Unlock()

	index, _, isLeader := c.node.Propose(payload)
	if !isLeader {
		c.pendingMu.Lock()
		if c.pending == pw {
			c.pending = nil
		}
		c.pendingMu.Unlock()
		return TxnResult{}, errNotLeader
	}

	select {
	case <-done:
		// Commit observed: onCommit only signals done after matching this
		// call's Seq against the committed entry's decoded Seq, so this is
		// necessarily the commit of the entry just proposed at index, not
		// some other call's stale or unrelated commit.
	case <-time.After(5 * time.Second):
		// This call is giving up on waiting, but its proposed entry may
		// still commit later. Clear pending only if it is still this
		// call's own wait (nothing has taken it over yet) so a later
		// Execute call gets a clean slot; either way, once this call's
		// entry does eventually commit, onCommit's Seq check (not this
		// clear) is what prevents it from being mistaken for some other,
		// later call's commit.
		c.pendingMu.Lock()
		if c.pending == pw {
			c.pending = nil
		}
		c.pendingMu.Unlock()
		return TxnResult{}, fmt.Errorf("txn: timed out waiting for log index %d to commit", index)
	}

	for key, value := range writes {
		values[key] = value
	}

	return TxnResult{Values: values, CommitTS: commitTS}, nil
}
