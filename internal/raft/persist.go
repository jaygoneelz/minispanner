package raft

import (
	"encoding/json"
	"fmt"
	"os"
)

// persistedState is the on-disk representation of the parts of a RaftNode's
// state that Raft requires to be durable: currentTerm, votedFor, and the
// log. Losing any of these across a restart can violate Raft's safety
// guarantees -- e.g. a node forgetting it already voted in a term and
// voting again, or a leader forgetting an entry it already told followers
// (and possibly a client) it had. commitIndex/lastApplied are deliberately
// not persisted: they are safely recomputed through normal AppendEntries
// traffic after rejoining the cluster.
type persistedState struct {
	CurrentTerm uint64     `json:"currentTerm"`
	VotedFor    string     `json:"votedFor"`
	Log         []LogEntry `json:"log"`
}

func persistFilePath(id string) string {
	return fmt.Sprintf("minispanner-raft-%s.json", id)
}

// Persist writes the node's current term, vote, and log entries to disk.
func (n *RaftNode) Persist() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.persistLocked()
}

// persistLocked does the actual write. The caller must hold n.mu, and must
// call it (and handle a returned error, e.g. by treating it as fatal)
// before letting any change it just made to currentTerm, votedFor, or the
// log be observed outside this node -- in particular before returning an
// RPC reply, and before a leader lets a Propose's entry go out over the
// transport. A write that happened but was never persisted, followed by a
// crash, is exactly the scenario this task exists to prevent.
func (n *RaftNode) persistLocked() error {
	state := persistedState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log.entries,
	}

	data, err := json.Marshal(state)
	if err != nil {
		return err
	}

	path := persistFilePath(n.id)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	// Rename is atomic on the same filesystem, so a crash mid-write never
	// leaves a corrupt or partially-written file at path: readers either
	// see the old complete state or the new complete state, never a mix.
	return os.Rename(tmp, path)
}

// LoadRaftNode creates a RaftNode for id, restoring currentTerm, votedFor,
// and the log from disk if a file persisted by a previous Persist call
// exists, or starting fresh (the same as NewRaftNode) if it doesn't.
func LoadRaftNode(id string, peers []string, transport Transport) (*RaftNode, error) {
	n := NewRaftNode(id, peers, transport)

	data, err := os.ReadFile(persistFilePath(id))
	if err != nil {
		if os.IsNotExist(err) {
			return n, nil
		}
		return nil, err
	}

	var state persistedState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("raft: corrupt persisted state for %q: %w", id, err)
	}

	n.currentTerm = state.CurrentTerm
	n.votedFor = state.VotedFor
	n.log.entries = state.Log

	return n, nil
}
