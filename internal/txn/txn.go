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

// ErrNotLeader is returned by Execute and ExecutePut when the wrapped
// RaftNode is not currently the leader, so it cannot Propose. Exported so
// callers outside this package (e.g. internal/api's PUT handler) can
// recognize it with errors.Is and map it to a "not leader" response rather
// than a generic failure.
var ErrNotLeader = errors.New("txn: coordinator's raft node is not the leader")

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

// commandKind tags which of the two command shapes a raft.LogEntry's Command
// carries, so the Coordinator's single OnCommit callback (onCommit) can
// dispatch each committed entry to the right decode/apply logic before
// touching its payload.
//
// This tag exists because of a real bug it closes: internal/api's PUT
// handler used to encode single-key writes with storage.EncodePutCommand
// and apply them directly via MVCCStore.Apply from the HTTP handler's own
// goroutine, entirely outside this Coordinator's OnCommit callback and
// Raft's serialized, in-log-order commit delivery. That meant two concurrent
// PUTs could have their direct-Apply calls land out of commit order, letting
// MVCCStore.safeTime advance past an entry that had not actually been
// applied yet — the exact property GetIfSafe's stale-read refusal depends
// on. The only reason that direct-Apply path didn't also corrupt txn
// commits by misdecoding is an accident of gob's lenient decoding: a
// putCommand-shaped payload decoded as a txnCommand simply comes back with
// Writes nil and Seq zero instead of an error, so it silently became a
// no-op write-set rather than panicking or corrupting data — not a
// structural guard, and it would have broken silently had either struct's
// shape ever drifted.
//
// The fix is to give every command this Coordinator proposes (plain PUTs
// included — see EncodePutCommand and ExecutePut) an explicit kind tag and
// route all of them through this one shared OnCommit callback, so
// application only ever happens via Raft's serialized commit delivery, never
// via a second, caller-driven Apply path.
type commandKind uint8

const (
	kindTxn commandKind = 1
	kindPut commandKind = 2
)

// envelope is the outer wire encoding for every command this Coordinator
// proposes. Kind says how to decode Payload; decoding Payload is only ever
// attempted after Kind has been checked, so a txnCommand and a putCommand —
// structurally different gob messages — can never be confused for one
// another the way a tagless payload could be.
type envelope struct {
	Kind    commandKind
	Payload []byte
}

func encodeEnvelope(kind commandKind, payload []byte) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(envelope{Kind: kind, Payload: payload}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeEnvelope(command []byte) (envelope, error) {
	var e envelope
	if err := gob.NewDecoder(bytes.NewReader(command)).Decode(&e); err != nil {
		return envelope{}, err
	}
	return e, nil
}

// txnCommand is the wire encoding, via encoding/gob, for a transaction's
// resolved write-set, carried (wrapped in an envelope tagged kindTxn) in a
// raft.LogEntry's Command field. It is the Coordinator's own format —
// deliberately not storage.EncodePutCommand's single-key putCommand encoding
// — because one txnCommand carries an entire multi-key write-set as a
// single log entry, which is what makes the whole transaction atomic with
// respect to Raft's log order.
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

// encodeTxnCommand encodes writes/commitTS/seq as a txnCommand and wraps it
// in an envelope tagged kindTxn, ready to hand to RaftNode.Propose.
func encodeTxnCommand(writes map[string][]byte, commitTS time.Time, seq uint64) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(txnCommand{Writes: writes, CommitTS: commitTS, Seq: seq}); err != nil {
		return nil, err
	}
	return encodeEnvelope(kindTxn, buf.Bytes())
}

// decodeTxnCommandPayload decodes an envelope's Payload (already known to be
// kindTxn) as a txnCommand.
func decodeTxnCommandPayload(payload []byte) (writes map[string][]byte, commitTS time.Time, seq uint64, err error) {
	var cmd txnCommand
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&cmd); err != nil {
		return nil, time.Time{}, 0, err
	}
	return cmd.Writes, cmd.CommitTS, cmd.Seq, nil
}

// putCommand is the wire encoding for a single-key PUT proposed through this
// Coordinator (see EncodePutCommand/ExecutePut), wrapped in an envelope
// tagged kindPut. It carries its own Seq for the same reason txnCommand
// does: so onCommit can match a committed PUT to the specific ExecutePut
// call waiting for it.
type putCommand struct {
	Key      string
	Value    []byte
	CommitTS time.Time
	Seq      uint64
}

// EncodePutCommand encodes a single-key put as a command this Coordinator's
// OnCommit callback can apply: tagged kindPut so onCommit's dispatcher
// routes it to the plain-put apply path instead of attempting (and, per
// gob's lenient decoding, silently failing) to decode it as a txnCommand.
// ExecutePut is the normal way to drive a put through this encoding and
// Propose it; EncodePutCommand is exported mainly so tests can construct a
// put entry directly, the way the txn package's own tests construct
// txnCommand entries with encodeTxnCommand.
func EncodePutCommand(key string, value []byte, commitTS time.Time, seq uint64) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(putCommand{Key: key, Value: value, CommitTS: commitTS, Seq: seq}); err != nil {
		return nil, err
	}
	return encodeEnvelope(kindPut, buf.Bytes())
}

// decodePutCommandPayload decodes an envelope's Payload (already known to be
// kindPut) as a putCommand.
func decodePutCommandPayload(payload []byte) (key string, value []byte, commitTS time.Time, seq uint64, err error) {
	var cmd putCommand
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&cmd); err != nil {
		return "", nil, time.Time{}, 0, err
	}
	return cmd.Key, cmd.Value, cmd.CommitTS, cmd.Seq, nil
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
// before Start()ing node (per RaftNode.OnCommit's own contract). Do not
// separately register store.Apply as OnCommit, and do not Apply a command to
// store anywhere outside this callback: every command this Coordinator
// proposes (both multi-key transactions via Execute and single-key PUTs via
// ExecutePut) must be applied exactly once, here, in Raft's own serialized
// commit order — see commandKind's doc comment for why a second, caller-
// driven Apply path is unsafe.
func NewCoordinator(node *raft.RaftNode, store *storage.MVCCStore) *Coordinator {
	c := &Coordinator{node: node, store: store}
	node.OnCommit(c.onCommit)
	return c
}

// onCommit is the RaftNode's single OnCommit callback, shared by every
// command this Coordinator proposes. It decodes entry.Command's envelope,
// dispatches on Kind to recover a (writes, commitTS, seq) triple — a
// txnCommand's own write-set for kindTxn, or a single key/value pair for
// kindPut — applies that write-set to the MVCCStore, and — only if
// c.pending is currently waiting for exactly this command's Seq — signals
// the Execute or ExecutePut call waiting on it. A commit whose Seq does not
// match the current c.pending (e.g. a late commit for a call that already
// timed out and was superseded by a later one) is still applied to the
// store like any other commit, but is not treated as confirmation of
// whatever call happens to be pending now.
//
// Raft invokes OnCommit once per committed entry, strictly in log order
// (see raft.RaftNode's serialized OnCommit delivery), which is what makes it
// safe for applyWrites to advance MVCCStore.safeTime here: by the time any
// later entry's onCommit runs, every earlier entry — including this one —
// has already been applied.
func (c *Coordinator) onCommit(entry raft.LogEntry) {
	env, err := decodeEnvelope(entry.Command)
	if err != nil {
		return
	}

	var writes map[string][]byte
	var commitTS time.Time
	var seq uint64

	switch env.Kind {
	case kindTxn:
		w, ts, s, derr := decodeTxnCommandPayload(env.Payload)
		if derr != nil {
			return
		}
		writes, commitTS, seq = w, ts, s
	case kindPut:
		key, value, ts, s, derr := decodePutCommandPayload(env.Payload)
		if derr != nil {
			return
		}
		writes, commitTS, seq = map[string][]byte{key: value}, ts, s
	default:
		return
	}

	c.applyWrites(writes, commitTS)

	c.pendingMu.Lock()
	var ch chan raft.LogEntry
	if c.pending != nil && c.pending.seq == seq {
		ch = c.pending.ch
		c.pending = nil
	}
	c.pendingMu.Unlock()

	if ch != nil {
		ch <- entry
	}
}

// applyWrites applies writes to the MVCCStore through storage.MVCCStore.Apply
// (not Put directly), one key at a time, so that MVCCStore.safeTime advances
// to commitTS as part of the very same call that makes each value visible —
// the atomicity Apply already provides for a single-key write, reused here
// for however many keys one committed entry carries. It is only ever called
// from onCommit, so it inherits onCommit's in-log-order guarantee.
func (c *Coordinator) applyWrites(writes map[string][]byte, commitTS time.Time) {
	for key, value := range writes {
		// Re-encoding through storage.EncodePutCommand and Apply (rather
		// than calling store.Put directly and bumping safeTime by hand)
		// deliberately reuses Task 9's own safeTime-advancement logic
		// instead of a second copy of it living in this package.
		encoded, err := storage.EncodePutCommand(key, value, commitTS)
		if err != nil {
			// storage.EncodePutCommand only fails encoding a
			// string/[]byte/time.Time with gob, which cannot happen in
			// practice; skip rather than panic the Raft apply path,
			// mirroring Apply's own drop-on-decode-error behavior.
			continue
		}
		c.store.Apply(raft.LogEntry{Command: encoded})
	}
}

// proposeAndWait proposes payload (already encoded and tagged with seq),
// registers the pendingWait onCommit will match against, and blocks until
// onCommit signals that exact seq's commit, the propose call reports this
// node is not the leader, or 5s pass without a matching commit. It is the
// shared propose-register-wait machinery behind both Execute and
// ExecutePut; see the Coordinator doc comment for why a single pending slot
// (rather than one per in-flight call) is sufficient, and why the Seq check
// in onCommit is still needed on top of it.
//
// Callers must hold execMu across their own read/compute step and this call,
// exactly as Execute always has: proposeAndWait only serializes commit
// *observation* via the single pending slot, not the read-compute-propose
// race execMu exists to prevent.
func (c *Coordinator) proposeAndWait(payload []byte, seq uint64) error {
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
		return ErrNotLeader
	}

	select {
	case <-done:
		// Commit observed: onCommit only signals done after matching this
		// call's Seq against the committed entry's decoded Seq, so this is
		// necessarily the commit of the entry just proposed at index, not
		// some other call's stale or unrelated commit.
		return nil
	case <-time.After(5 * time.Second):
		// This call is giving up on waiting, but its proposed entry may
		// still commit later. Clear pending only if it is still this
		// call's own wait (nothing has taken it over yet) so a later
		// call gets a clean slot; either way, once this call's entry does
		// eventually commit, onCommit's Seq check (not this clear) is
		// what prevents it from being mistaken for some other, later
		// call's commit.
		c.pendingMu.Lock()
		if c.pending == pw {
			c.pending = nil
		}
		c.pendingMu.Unlock()
		return fmt.Errorf("txn: timed out waiting for log index %d to commit", index)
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

	if err := c.proposeAndWait(payload, seq); err != nil {
		return TxnResult{}, err
	}

	for key, value := range writes {
		values[key] = value
	}

	return TxnResult{Values: values, CommitTS: commitTS}, nil
}

// ExecutePut proposes a single-key write at commitTS through this
// Coordinator's shared commit path — the same execMu-serialized, Seq-stamped
// proposeAndWait machinery Execute uses, dispatched through the same single
// OnCommit callback — instead of a caller applying the write to the
// MVCCStore itself once Propose succeeds. A nil return means entry has
// actually been applied to the store (value and safeTime both), because
// proposeAndWait only returns once onCommit has signaled this exact call's
// Seq; a caller that gets a nil error is guaranteed a subsequent Get/
// GetIfSafe on this store observes the write.
//
// This is what Task 11's PUT handler must use instead of encoding with
// storage.EncodePutCommand and calling store.Apply directly after Propose:
// doing so bypassed this Coordinator's OnCommit entirely, letting concurrent
// PUTs apply (and so advance safeTime) out of commit order. ExecutePut
// closes that gap by giving every PUT the same single, serialized
// application path transactions already had.
func (c *Coordinator) ExecutePut(key string, value []byte, commitTS time.Time) error {
	c.execMu.Lock()
	defer c.execMu.Unlock()

	c.nextSeq++
	seq := c.nextSeq

	payload, err := EncodePutCommand(key, value, commitTS, seq)
	if err != nil {
		return fmt.Errorf("txn: encoding put command: %w", err)
	}

	return c.proposeAndWait(payload, seq)
}
