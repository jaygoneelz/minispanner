// Package storage implements MiniSpanner's MVCC key-value store: an
// append-only, versioned store that serves reads as-of a given timestamp.
package storage

import (
	"bytes"
	"encoding/gob"
	"sort"
	"sync"
	"time"

	"minispanner/internal/raft"
)

// putCommand is the wire encoding for a Put operation carried in a
// raft.LogEntry's Command field. It is encoded with encoding/gob: the
// store's only consumer is Apply, running in-process against entries this
// same binary produced, so gob's simplicity and built-in time.Time support
// outweigh cross-language portability concerns that would favor something
// like JSON or protobuf.
type putCommand struct {
	Key      string
	Value    []byte
	CommitTS time.Time
}

// version is one (commitTS, value) pair in a key's history.
type version struct {
	commitTS time.Time
	value    []byte
}

// MVCCStore is an in-memory, append-only, multi-version key-value store.
// Each key maps to a slice of versions ordered by increasing commit
// timestamp. Reads are served as-of a caller-supplied timestamp, returning
// the latest version committed at or before it; writes only ever append a
// new version and never mutate or remove an existing one.
type MVCCStore struct {
	mu       sync.RWMutex
	data     map[string][]version
	safeTime time.Time
}

// NewMVCCStore returns an empty MVCCStore.
func NewMVCCStore() *MVCCStore {
	return &MVCCStore{data: make(map[string][]version)}
}

// Put appends a new version of key, committed at commitTS, to the store.
// Versions for a key are kept ordered by commitTS; Put never overwrites or
// removes a version already present; a Put is appended at its sorted
// position among existing versions for the key.
func (s *MVCCStore) Put(key string, value []byte, commitTS time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	versions := s.data[key]
	i := sort.Search(len(versions), func(i int) bool {
		return versions[i].commitTS.After(commitTS)
	})
	versions = append(versions, version{})
	copy(versions[i+1:], versions[i:])
	versions[i] = version{commitTS: commitTS, value: value}
	s.data[key] = versions
}

// Get returns the value of key as of asOf: the value from the latest
// version with commitTS <= asOf. found is false if no such version exists
// (the key was never written, or only has versions after asOf).
func (s *MVCCStore) Get(key string, asOf time.Time) (value []byte, found bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	versions := s.data[key]
	if len(versions) == 0 {
		return nil, false
	}

	// Find the first version with commitTS > asOf; the answer, if any, is
	// the one just before it.
	i := sort.Search(len(versions), func(i int) bool {
		return versions[i].commitTS.After(asOf)
	})
	if i == 0 {
		return nil, false
	}
	return versions[i-1].value, true
}

// Apply decodes entry.Command as a putCommand and applies it to the store.
//
// A RaftNode exposes only a single OnCommit callback slot, and in this
// system that slot is claimed by internal/txn.Coordinator (not Apply
// directly): Coordinator decodes its own envelope format and calls Apply
// itself, once per key, inside its own OnCommit callback — see
// Coordinator.applyWrites. Apply still runs with RaftNode's internal
// applyMu lock held (RaftNode invokes OnCommit, which invokes Coordinator's
// callback, which invokes Apply, all before applyMu is released), so the
// same constraint applies transitively: nothing in this call chain may call
// back into a RaftNode method that itself needs applyMu (Propose,
// HandleAppendEntries, etc.) — doing so deadlocks. Apply only touches
// MVCCStore's own internal state (via Put).
func (s *MVCCStore) Apply(entry raft.LogEntry) {
	var cmd putCommand
	dec := gob.NewDecoder(bytes.NewReader(entry.Command))
	if err := dec.Decode(&cmd); err != nil {
		// A malformed command should never reach the committed log in
		// practice; since Apply has no error return (it is an OnCommit
		// callback), there is nothing sensible to do but drop it rather
		// than panic the Raft apply loop.
		return
	}
	s.Put(cmd.Key, cmd.Value, cmd.CommitTS)

	s.mu.Lock()
	if cmd.CommitTS.After(s.safeTime) {
		s.safeTime = cmd.CommitTS
	}
	s.mu.Unlock()
}

// VersionTimestamps returns the commit timestamps of every version stored
// for key, in the same increasing order Put maintains them in. It exists
// mainly to let tests assert directly on version ordering/uniqueness (see
// internal/txn's monotonic-timestamp regression tests for Review Focus
// finding C1) without reaching into MVCCStore's unexported fields.
func (s *MVCCStore) VersionTimestamps(key string) []time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	versions := s.data[key]
	out := make([]time.Time, len(versions))
	for i, v := range versions {
		out[i] = v.commitTS
	}
	return out
}

// AdvanceSafeTime moves safeTime forward to ts, if ts is later than the
// current safeTime, without writing any key version. This is what lets a
// "closed timestamp" advance — a committed log entry carrying no writes at
// all (see internal/txn's Coordinator.maybeAdvanceClosedTimestamp) — push
// safeTime forward on an otherwise-idle replica, exactly the way a real
// write's Apply already does as a side effect of applying its version.
func (s *MVCCStore) AdvanceSafeTime(ts time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ts.After(s.safeTime) {
		s.safeTime = ts
	}
}

// SafeTime returns the commit timestamp of the most recently applied entry:
// the latest timestamp this replica is certain it has fully applied. A read
// as-of any timestamp at or before SafeTime is guaranteed to observe every
// write this replica has committed up to that point.
func (s *MVCCStore) SafeTime() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.safeTime
}

// GetIfSafe returns the value of key as of asOf, refusing the read if asOf
// is ahead of this replica's safe time: serving it would risk missing a
// write that has already committed elsewhere but not yet reached this
// replica. safe is false whenever asOf is after SafeTime(), in which case
// value and found carry no meaning (no value is returned as if it were
// current). Otherwise GetIfSafe delegates to Get.
func (s *MVCCStore) GetIfSafe(key string, asOf time.Time) (value []byte, found, safe bool) {
	if asOf.After(s.SafeTime()) {
		return nil, false, false
	}
	value, found = s.Get(key, asOf)
	return value, found, true
}

// EncodePutCommand encodes a Put operation into the gob-encoded form Apply
// expects in a raft.LogEntry's Command field. Callers that propose Put
// operations through Raft use this to build the entry payload.
func EncodePutCommand(key string, value []byte, commitTS time.Time) ([]byte, error) {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(putCommand{Key: key, Value: value, CommitTS: commitTS}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
