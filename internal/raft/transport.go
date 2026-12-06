package raft

import (
	"fmt"
	"sync"
	"time"
)

// InProcessTransport routes RPCs directly between in-memory RaftNode
// instances (no real sockets), and supports deterministic chaos injection:
// partitioning specific node pairs, healing them, and delaying delivery
// between specific node pairs.
//
// NewInProcessTransport wires itself as the Transport for every node passed
// to it, so it must be called before any of those nodes are Start()ed.
type InProcessTransport struct {
	nodes map[string]*RaftNode

	mu          sync.RWMutex
	partitioned map[pairKey]bool
	delays      map[pairKey]time.Duration
}

// pairKey identifies an unordered pair of node IDs: chaos between A and B
// applies regardless of which of the two is sending.
type pairKey struct{ a, b string }

func newPairKey(a, b string) pairKey {
	if a > b {
		a, b = b, a
	}
	return pairKey{a, b}
}

// NewInProcessTransport creates a transport routing between nodes, and sets
// it as the Transport each node in nodes uses to send RPCs.
func NewInProcessTransport(nodes map[string]*RaftNode) *InProcessTransport {
	t := &InProcessTransport{
		nodes:       nodes,
		partitioned: make(map[pairKey]bool),
		delays:      make(map[pairKey]time.Duration),
	}
	for id, n := range nodes {
		n.transport = &perNodeTransport{from: id, parent: t}
	}
	return t
}

// Partition blocks message delivery between a and b, in both directions,
// until Heal is called for the same pair.
func (t *InProcessTransport) Partition(a, b string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.partitioned[newPairKey(a, b)] = true
}

// Heal restores message delivery between a and b.
func (t *InProcessTransport) Heal(a, b string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.partitioned, newPairKey(a, b))
}

// Delay makes messages between a and b (in either direction) wait d before
// being delivered. A zero duration clears any delay for the pair.
func (t *InProcessTransport) Delay(a, b string, d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if d <= 0 {
		delete(t.delays, newPairKey(a, b))
		return
	}
	t.delays[newPairKey(a, b)] = d
}

// isPartitioned reports whether a and b are currently partitioned from each
// other.
func (t *InProcessTransport) isPartitioned(a, b string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.partitioned[newPairKey(a, b)]
}

// delayFor returns the configured delay between a and b, if any.
func (t *InProcessTransport) delayFor(a, b string) time.Duration {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.delays[newPairKey(a, b)]
}

// send delivers rpc from the node identified by from to the node identified
// by to, unless the pair is currently partitioned.
func (t *InProcessTransport) send(from, to string, rpc any) (any, error) {
	if t.isPartitioned(from, to) {
		return nil, fmt.Errorf("transport: %s and %s are partitioned", from, to)
	}

	if d := t.delayFor(from, to); d > 0 {
		time.Sleep(d)
	}

	// Re-check after any delay: a partition or heal may have happened while
	// this message was in flight, and the partition is what should decide
	// delivery.
	if t.isPartitioned(from, to) {
		return nil, fmt.Errorf("transport: %s and %s are partitioned", from, to)
	}

	n, ok := t.nodes[to]
	if !ok {
		return nil, fmt.Errorf("transport: unknown node %s", to)
	}

	switch r := rpc.(type) {
	case RequestVoteArgs:
		return n.HandleRequestVote(r), nil
	case AppendEntriesArgs:
		return n.HandleAppendEntries(r), nil
	default:
		return nil, fmt.Errorf("transport: unsupported rpc type %T", rpc)
	}
}

// perNodeTransport is the Transport a single RaftNode sees: the shared
// InProcessTransport, fixed to that node's own ID as the sender.
type perNodeTransport struct {
	from   string
	parent *InProcessTransport
}

func (p *perNodeTransport) Send(to string, rpc any) (any, error) {
	return p.parent.send(p.from, to, rpc)
}
