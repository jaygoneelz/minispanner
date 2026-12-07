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

	"minispanner/internal/commit"
	"minispanner/internal/raft"
	"minispanner/internal/storage"
	"minispanner/internal/truetime"
)

// ErrNotLeader is returned when the Coordinator's RaftNode is not the leader.
var ErrNotLeader = errors.New("txn: coordinator's raft node is not the leader")

// ErrLeaderNotReady is returned while a newly elected leader is still
// applying entries committed by earlier leaders. It is transient: the caller
// should retry shortly.
var ErrLeaderNotReady = errors.New("txn: leader not yet ready (still applying earlier entries), retry shortly")

// TxnRequest describes one multi-key transaction.
type TxnRequest struct {
	// Reads lists keys whose current value is read, inside the same
	// atomic read-propose step as this transaction, and returned in
	// TxnResult.Values.
	Reads []string

	// Writes is the write-set to commit, as final key/value pairs. Used
	// as-is unless Mutate is set.
	Writes map[string][]byte

	// Mutate, when set, replaces Writes: it receives the values read for
	// Reads and returns the write-set, all inside the same critical section
	// as the propose, so read-modify-write transactions cannot interleave.
	Mutate func(values map[string][]byte) map[string][]byte
}

// TxnResult is the outcome of a committed transaction: the values read (for
// Reads) merged with the values just written (for Writes/Mutate's result),
// and the commit timestamp assigned to the write-set.
type TxnResult struct {
	Values   map[string][]byte
	CommitTS time.Time
}

// commandKind tags the shape of a command's payload so onCommit decodes each
// committed entry with the right decoder. Every command this Coordinator
// proposes, plain PUTs included, is tagged and applied only through onCommit,
// in Raft's commit order.
type commandKind uint8

const (
	kindTxn     commandKind = 1
	kindPut     commandKind = 2
	kindAdvance commandKind = 3
)

// envelope is the outer wire encoding for every command this Coordinator
// proposes; Kind says how to decode Payload.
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

// txnCommand carries a transaction's whole write-set in one log entry, which
// is what makes the transaction atomic with respect to Raft's log order.
type txnCommand struct {
	Writes   map[string][]byte
	CommitTS time.Time

	// Seq identifies the call that proposed this command; see pendingWait.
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

// putCommand is a single-key PUT proposed by ExecutePut.
type putCommand struct {
	Key      string
	Value    []byte
	CommitTS time.Time
	Seq      uint64
}

// EncodePutCommand encodes a single-key put, tagged kindPut, as onCommit
// expects it. ExecutePut is the normal way to propose one; this is exported
// so tests can build put entries directly.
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

// advanceCommand is a closed-timestamp advance: no writes, just a CommitTS
// that every replica applies to its MVCCStore.safeTime. See
// Coordinator.maybeAdvanceClosedTimestamp.
type advanceCommand struct {
	CommitTS time.Time
	Seq      uint64
}

func encodeAdvanceCommand(commitTS time.Time, seq uint64) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(advanceCommand{CommitTS: commitTS, Seq: seq}); err != nil {
		return nil, err
	}
	return encodeEnvelope(kindAdvance, buf.Bytes())
}

func decodeAdvanceCommandPayload(payload []byte) (commitTS time.Time, seq uint64, err error) {
	var cmd advanceCommand
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&cmd); err != nil {
		return time.Time{}, 0, err
	}
	return cmd.CommitTS, cmd.Seq, nil
}

// Coordinator executes multi-key transactions against a single Raft group
// and the MVCCStore its commits feed.
//
// execMu serializes each call's whole read-compute-propose-wait sequence, so
// a read-modify-write can never be computed from state another in-flight
// call is about to change. Raft orders proposals, not the reads before them.
//
// Leader readiness: a newly elected leader's store may still be missing
// entries earlier leaders committed until its own no-op (the first entry of
// its term) has been applied. Every call waits for that before reading,
// assigning a timestamp, or proposing (see awaitReadyLocked), and then
// proposes only in that same term (RaftNode.ProposeInTerm). A caller that
// only reads (the HTTP API's default-as_of GET) waits on the same barrier
// through AwaitReadyForRead instead, which checks the identical state but
// does not take execMu, since a read has no need to queue behind execMu's
// write serialization.
//
// Commit timestamps come from assignCommitTSLocked: TrueTime-sourced, and
// strictly greater than both every timestamp this Coordinator assigned
// before and the store's SafeTime(), which after the readiness barrier
// covers every timestamp an earlier leader committed.
type Coordinator struct {
	node  *raft.RaftNode
	store *storage.MVCCStore
	clock *truetime.Clock

	execMu         sync.Mutex
	lastAssignedTS time.Time // guarded by execMu
	nextSeq        uint64    // guarded by execMu

	// pending is the one call waiting on its proposal to commit. It is read
	// and cleared from onCommit, which runs on Raft's apply goroutine.
	pendingMu sync.Mutex
	pending   *pendingWait
}

// leaderReadyTimeout bounds how long a call waits for a new leader to catch
// up before returning ErrLeaderNotReady.
const leaderReadyTimeout = 2 * time.Second

// pendingWait identifies the entry a call is waiting for. onCommit signals ch
// only for an entry that matches all of:
//
//   - seq: this Coordinator's sequence number for the call;
//   - term, and index > floor: the entry was proposed in the term whose
//     readiness the call checked, after that term's no-op. Entries replayed
//     from earlier terms (e.g. a persisted log after restart, carrying Seq
//     values a fresh Coordinator reuses) can never match;
//   - index, once Propose has returned it.
type pendingWait struct {
	seq   uint64
	term  uint64
	floor uint64
	index uint64
	ch    chan raft.LogEntry
}

// NewCoordinator creates a Coordinator that proposes through node and applies
// committed commands to store. It takes over node's single OnCommit slot, so
// create it before node.Start() and do not apply commands to store anywhere
// else.
func NewCoordinator(node *raft.RaftNode, store *storage.MVCCStore, clock *truetime.Clock) *Coordinator {
	c := &Coordinator{node: node, store: store, clock: clock}
	node.OnCommit(c.onCommit)
	return c
}

// onCommit applies one committed entry to the store and, if it is the entry
// the pending call is waiting for, signals that call. Raft delivers entries
// one at a time in log order while holding its applyMu, so this must not call
// back into any RaftNode method that takes applyMu.
func (c *Coordinator) onCommit(entry raft.LogEntry) {
	env, err := decodeEnvelope(entry.Command)
	if err != nil {
		return
	}

	var seq uint64
	switch env.Kind {
	case kindTxn:
		writes, ts, s, derr := decodeTxnCommandPayload(env.Payload)
		if derr != nil {
			return
		}
		c.applyWrites(writes, ts)
		seq = s
	case kindPut:
		key, value, ts, s, derr := decodePutCommandPayload(env.Payload)
		if derr != nil {
			return
		}
		c.applyWrites(map[string][]byte{key: value}, ts)
		seq = s
	case kindAdvance:
		ts, s, derr := decodeAdvanceCommandPayload(env.Payload)
		if derr != nil {
			return
		}
		c.store.AdvanceSafeTime(ts)
		seq = s
	default:
		return
	}

	c.pendingMu.Lock()
	var ch chan raft.LogEntry
	if pw := c.pending; pw != nil && pw.seq == seq && pw.term == entry.Term && entry.Index > pw.floor &&
		(pw.index == 0 || pw.index == entry.Index) {
		ch = pw.ch
		c.pending = nil
	}
	c.pendingMu.Unlock()

	if ch != nil {
		ch <- entry
	}
}

// applyWrites applies each write through MVCCStore.Apply so safeTime advances
// together with the value becoming visible.
func (c *Coordinator) applyWrites(writes map[string][]byte, commitTS time.Time) {
	for key, value := range writes {
		encoded, err := storage.EncodePutCommand(key, value, commitTS)
		if err != nil {
			continue
		}
		c.store.Apply(raft.LogEntry{Command: encoded})
	}
}

// leaderState is the outcome of a non-blocking readiness check.
func (c *Coordinator) leaderState() (floor, term uint64, err error) {
	index, term, isLeader, ready := c.node.LeaderReady()
	switch {
	case !isLeader:
		return 0, 0, ErrNotLeader
	case !ready:
		return 0, 0, ErrLeaderNotReady
	}
	return index, term, nil
}

// awaitReadyLocked waits, up to leaderReadyTimeout, until this node is a
// leader that has applied its current term's no-op. It returns that no-op's
// index and term. The caller must hold execMu.
func (c *Coordinator) awaitReadyLocked() (floor, term uint64, err error) {
	deadline := time.Now().Add(leaderReadyTimeout)
	for {
		floor, term, err = c.leaderState()
		if err != ErrLeaderNotReady || time.Now().After(deadline) {
			return floor, term, err
		}
		time.Sleep(time.Millisecond)
	}
}

// AwaitReadyForRead waits, up to leaderReadyTimeout, until this node is a
// leader that has applied its current term's no-op, the same readiness bar
// every write already waits on. It exists for the default-as_of GET path:
// that read must not be served from a newly elected leader's SafeTime()
// during its few-millisecond catch-up window, but it also must not queue
// behind execMu, since reads shouldn't wait on writes. It returns ErrNotLeader
// or ErrLeaderNotReady (on timeout) exactly as leaderState/awaitReadyLocked
// do, just without taking execMu or returning the floor/term a propose needs.
func (c *Coordinator) AwaitReadyForRead() error {
	deadline := time.Now().Add(leaderReadyTimeout)
	for {
		_, _, err := c.leaderState()
		if err != ErrLeaderNotReady || time.Now().After(deadline) {
			return err
		}
		time.Sleep(time.Millisecond)
	}
}

// proposeAndWait proposes payload in term and blocks until onCommit confirms
// that exact entry, the node is no longer leader of term, or 5s pass. The
// caller must hold execMu and have obtained floor/term from awaitReadyLocked.
func (c *Coordinator) proposeAndWait(payload []byte, seq, floor, term uint64) error {
	done := make(chan raft.LogEntry, 1)
	pw := &pendingWait{seq: seq, term: term, floor: floor, ch: done}
	// Registered before Propose: the entry can commit before Propose returns.
	c.pendingMu.Lock()
	c.pending = pw
	c.pendingMu.Unlock()

	index, _, isLeader := c.node.ProposeInTerm(payload, term)
	if !isLeader {
		c.clearPending(pw)
		return ErrNotLeader
	}

	c.pendingMu.Lock()
	if c.pending == pw {
		pw.index = index
	}
	c.pendingMu.Unlock()

	select {
	case <-done:
		return nil
	case <-time.After(5 * time.Second):
		// The entry may still commit later; the match rules in onCommit keep
		// it from confirming any other call.
		c.clearPending(pw)
		return fmt.Errorf("txn: timed out waiting for log index %d to commit", index)
	}
}

func (c *Coordinator) clearPending(pw *pendingWait) {
	c.pendingMu.Lock()
	if c.pending == pw {
		c.pending = nil
	}
	c.pendingMu.Unlock()
}

// assignCommitTSLocked returns the next commit timestamp: the clock's latest
// bound, raised if needed to stay strictly after both the last timestamp
// this Coordinator assigned and the store's SafeTime(). The second floor
// matters after a leader change, when an earlier leader (possibly with a
// clock running ahead) committed entries this Coordinator never stamped.
// The caller must hold execMu and have passed awaitReadyLocked.
func (c *Coordinator) assignCommitTSLocked() time.Time {
	_, ts := c.clock.Now()
	if safe := c.store.SafeTime(); !ts.After(safe) {
		ts = safe.Add(time.Nanosecond)
	}
	if !ts.After(c.lastAssignedTS) {
		ts = c.lastAssignedTS.Add(time.Nanosecond)
	}
	c.lastAssignedTS = ts
	return ts
}

// Execute runs req as one transaction: it reads every key in req.Reads,
// computes the write-set (req.Mutate(values) if set, else req.Writes), and
// commits it as a single Raft entry, returning after commit-wait.
//
// Reads are served at store.SafeTime(), which after awaitReadyLocked
// reflects every entry committed before this call, by this leader or any
// earlier one.
func (c *Coordinator) Execute(req TxnRequest) (TxnResult, error) {
	c.execMu.Lock()

	floor, term, err := c.awaitReadyLocked()
	if err != nil {
		c.execMu.Unlock()
		return TxnResult{}, err
	}

	asOf := c.store.SafeTime()
	values := make(map[string][]byte, len(req.Reads))
	for _, key := range req.Reads {
		if value, found, safe := c.store.GetIfSafe(key, asOf); safe && found {
			values[key] = value
		}
	}

	writes := req.Writes
	if req.Mutate != nil {
		writes = req.Mutate(values)
	}

	commitTS := c.assignCommitTSLocked()
	c.nextSeq++
	seq := c.nextSeq

	payload, err := encodeTxnCommand(writes, commitTS, seq)
	if err != nil {
		c.execMu.Unlock()
		return TxnResult{}, fmt.Errorf("txn: encoding command: %w", err)
	}

	err = c.proposeAndWait(payload, seq, floor, term)
	c.execMu.Unlock()
	if err != nil {
		return TxnResult{}, err
	}

	// Commit-wait runs outside execMu: timestamp order is already fixed.
	commit.WaitUntilPast(c.clock, commitTS)

	for key, value := range writes {
		values[key] = value
	}
	return TxnResult{Values: values, CommitTS: commitTS}, nil
}

// ExecutePut commits a single-key write and returns its commit timestamp
// after commit-wait. A nil error means the write is applied to this store
// and its timestamp is definitely in the past.
func (c *Coordinator) ExecutePut(key string, value []byte) (time.Time, error) {
	c.execMu.Lock()

	floor, term, err := c.awaitReadyLocked()
	if err != nil {
		c.execMu.Unlock()
		return time.Time{}, err
	}

	commitTS := c.assignCommitTSLocked()
	c.nextSeq++
	seq := c.nextSeq

	payload, err := EncodePutCommand(key, value, commitTS, seq)
	if err != nil {
		c.execMu.Unlock()
		return time.Time{}, fmt.Errorf("txn: encoding put command: %w", err)
	}

	err = c.proposeAndWait(payload, seq, floor, term)
	c.execMu.Unlock()
	if err != nil {
		return time.Time{}, err
	}

	commit.WaitUntilPast(c.clock, commitTS)
	return commitTS, nil
}

// maybeAdvanceClosedTimestamp proposes a write-free entry that moves every
// replica's safeTime forward, so an idle cluster's safe time keeps up with
// wall-clock time. It does nothing unless this node is a ready leader, and
// skips the round if safeTime is already less than minGap old (a real write
// advanced it recently).
func (c *Coordinator) maybeAdvanceClosedTimestamp(minGap time.Duration) {
	if c.node.Role() != raft.Leader {
		return
	}

	c.execMu.Lock()
	floor, term, err := c.leaderState()
	if err != nil || time.Since(c.store.SafeTime()) < minGap {
		c.execMu.Unlock()
		return
	}

	commitTS := c.assignCommitTSLocked()
	c.nextSeq++
	seq := c.nextSeq

	payload, err := encodeAdvanceCommand(commitTS, seq)
	if err == nil {
		err = c.proposeAndWait(payload, seq, floor, term)
	}
	c.execMu.Unlock()
	if err == nil {
		commit.WaitUntilPast(c.clock, commitTS)
	}
}

// RunClosedTimestampLoop calls maybeAdvanceClosedTimestamp every interval
// until stopCh is closed. Run one per node, alongside RaftNode.Start.
func (c *Coordinator) RunClosedTimestampLoop(interval time.Duration, stopCh <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			c.maybeAdvanceClosedTimestamp(interval)
		}
	}
}
