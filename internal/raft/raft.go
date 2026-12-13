// Package raft implements Raft consensus for a small cluster: leader
// election, log replication and commit, periodic leader heartbeats, and
// crash-recoverable persistence of each node's term, vote, and log.
package raft

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Role is a Raft node's current role in the cluster.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

const (
	electionTimeoutMin = 150 * time.Millisecond
	electionTimeoutMax = 300 * time.Millisecond

	// heartbeatInterval is how often a leader sends an otherwise-empty
	// AppendEntries to each peer when it has nothing new to replicate.
	// Per the Raft paper, this must be well under the election timeout so
	// followers' timers reliably get reset before they fire.
	heartbeatInterval = 50 * time.Millisecond
)

// noOpCommand is appended as the first entry of every leadership term (see
// becomeLeaderLocked). A leader may only commit entries from its own term
// (Raft §5.4.2), so earlier-term entries it inherited become committed, and
// get applied, only once this no-op commits. LeaderReady reports when that
// has happened.
//
// It is an opaque byte string that OnCommit callbacks fail to decode as any
// of their own command kinds, so they skip it.
var noOpCommand = []byte("minispanner:raft-noop")

// Transport is how a RaftNode sends RPCs to peers. InProcessTransport is the
// real implementation; tests also use a fake.
type Transport interface {
	Send(to string, rpc any) (any, error)
}

// RequestVoteArgs is the RequestVote RPC's arguments.
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

// RequestVoteReply is the RequestVote RPC's reply.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs is the AppendEntries RPC's arguments.
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

// AppendEntriesReply is the AppendEntries RPC's reply.
type AppendEntriesReply struct {
	Term    uint64
	Success bool
}

// RaftNode is one node in a Raft cluster, implementing leader election and
// log replication.
type RaftNode struct {
	id        string
	peers     []string
	transport Transport

	mu          sync.Mutex
	currentTerm uint64
	votedFor    string
	role        Role

	log         *raftLog
	commitIndex uint64
	lastApplied uint64
	onCommit    func(LogEntry)

	// appliedIndex is the highest index whose OnCommit callback has returned.
	// lastApplied runs ahead of it while applyUpTo is delivering a batch.
	appliedIndex atomic.Uint64

	// noOpIndex/noOpTerm locate the no-op appended when this node last
	// became leader.
	noOpIndex uint64
	noOpTerm  uint64

	// applyMu serializes applyUpTo end-to-end (bookkeeping *and* the
	// OnCommit callback invocations), so that commit-advancing events
	// racing each other (concurrent Propose calls on a leader, or
	// overlapping AppendEntries deliveries on a follower) can never
	// deliver entries to OnCommit out of index order. n.mu alone is not
	// enough for this: it serializes the index bookkeeping, but releasing
	// it before invoking the callback (required, since the callback must
	// not run with the node's own lock held) leaves the callback
	// invocations themselves free to interleave.
	applyMu sync.Mutex

	// nextIndex/matchIndex are leader-only state, reinitialized whenever
	// this node becomes leader.
	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	started  bool
	resetCh  chan struct{}
	stopCh   chan struct{}
	stopOnce sync.Once

	// dataDir is the directory persistLocked writes this node's persisted
	// state file to (and LoadRaftNode reads it back from). Empty means the
	// process's current working directory, matching this node's historical
	// behavior. Set via LoadRaftNode; a plain NewRaftNode leaves it empty.
	dataDir string
}

// NewRaftNode creates a Raft node in the Follower role.
func NewRaftNode(id string, peers []string, transport Transport) *RaftNode {
	return &RaftNode{
		id:        id,
		peers:     peers,
		transport: transport,
		role:      Follower,
		log:       newRaftLog(),
		resetCh:   make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
	}
}

// OnCommit registers fn to be called, in log order, for every entry that
// becomes committed. It is not safe to call concurrently with the node
// committing entries; register it before Start.
func (n *RaftNode) OnCommit(fn func(LogEntry)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.onCommit = fn
}

// CurrentTerm returns the node's current term.
func (n *RaftNode) CurrentTerm() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

// Role returns the node's current role.
func (n *RaftNode) Role() Role {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role
}

// Start begins the node's election-timeout loop. Calling it more than once
// is a no-op.
func (n *RaftNode) Start() {
	n.mu.Lock()
	if n.started {
		n.mu.Unlock()
		return
	}
	n.started = true
	n.mu.Unlock()
	go n.runLoop()
}

// Stop ends the election-timeout loop started by Start. It is safe to call
// more than once, and safe to call without a prior Start.
func (n *RaftNode) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopCh)
	})
}

func (n *RaftNode) runLoop() {
	// The heartbeat ticker is independent of the election timer below: its
	// case neither reads nor resets the election timer, so a tick never
	// extends or restarts a follower's own timeout. It is what lets a
	// leader with nothing to Propose still send periodic empty
	// AppendEntries to every peer (via the normal
	// broadcastToPeers/replicateToPeer machinery), which in turn is what
	// keeps followers' election timers getting reset via signalReset in
	// HandleAppendEntries. Tied to runLoop's lifetime, it stops as soon as
	// this node is stopped, and a tick is simply a no-op whenever the node
	// isn't currently leader.
	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()

	timer := time.NewTimer(randomElectionTimeout())
	defer timer.Stop()

	for {
		select {
		case <-timer.C:
			n.mu.Lock()
			role := n.role
			n.mu.Unlock()
			if role != Leader {
				go n.startElection()
			}
			timer.Reset(randomElectionTimeout())
		case <-n.resetCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(randomElectionTimeout())
		case <-heartbeat.C:
			n.mu.Lock()
			role := n.role
			term := n.currentTerm
			peers := append([]string(nil), n.peers...)
			n.mu.Unlock()
			if role == Leader {
				go n.broadcastToPeers(peers, term)
			}
		case <-n.stopCh:
			return
		}
	}
}

func randomElectionTimeout() time.Duration {
	span := int64(electionTimeoutMax - electionTimeoutMin)
	return electionTimeoutMin + time.Duration(rand.Int63n(span))
}

func (n *RaftNode) signalReset() {
	select {
	case n.resetCh <- struct{}{}:
	default:
	}
}

// startElection runs one election attempt: increment term, vote for self,
// request votes from every peer, and become leader on a majority. It blocks
// until every peer has replied or the attempt is superseded.
func (n *RaftNode) startElection() {
	n.mu.Lock()
	if n.role == Leader {
		n.mu.Unlock()
		return
	}
	n.role = Candidate
	n.currentTerm++
	term := n.currentTerm
	n.votedFor = n.id
	lastLogIndex := n.log.lastIndex()
	lastLogTerm := n.log.lastTerm()
	peers := append([]string(nil), n.peers...)
	// Persist the new term and self-vote before any RequestVote goes out:
	// a crash after sending but before persisting could make this node
	// forget it already voted for itself in this term.
	if err := n.persistLocked(); err != nil {
		n.mu.Unlock()
		panic(fmt.Sprintf("raft: failed to persist state: %v", err))
	}
	n.mu.Unlock()

	votes := 1
	total := len(peers) + 1
	majority := total/2 + 1

	if votes >= majority {
		n.mu.Lock()
		if n.role == Candidate && n.currentTerm == term {
			n.becomeLeaderLocked()
		}
		n.mu.Unlock()
		return
	}

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	var wg sync.WaitGroup
	becameLeaderInLoop := false
	for _, peer := range peers {
		peer := peer
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := n.transport.Send(peer, args)
			if err != nil {
				return
			}
			reply, ok := resp.(RequestVoteReply)
			if !ok {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if reply.Term > n.currentTerm {
				n.stepDownLocked(reply.Term)
				return
			}
			if n.role != Candidate || n.currentTerm != term {
				return // stale reply from a superseded election
			}
			if reply.VoteGranted {
				votes++
				if votes >= majority {
					n.becomeLeaderLocked()
					becameLeaderInLoop = true
				}
			}
		}()
	}
	wg.Wait()

	if becameLeaderInLoop {
		n.broadcastToPeers(peers, term)
	}
}

// becomeLeaderLocked transitions the node to Leader, resets per-peer
// replication state, and appends (and persists) this term's no-op as the
// term's first entry, so no client command can land ahead of it. The caller
// must hold n.mu and broadcast to peers after releasing it.
func (n *RaftNode) becomeLeaderLocked() {
	n.role = Leader
	n.noOpIndex = n.log.lastIndex() + 1
	n.noOpTerm = n.currentTerm
	n.log.append(LogEntry{Term: n.currentTerm, Index: n.noOpIndex, Command: noOpCommand})
	if err := n.persistLocked(); err != nil {
		panic(fmt.Sprintf("raft: failed to persist state: %v", err))
	}
	n.nextIndex = make(map[string]uint64, len(n.peers))
	n.matchIndex = make(map[string]uint64, len(n.peers))
	for _, p := range n.peers {
		n.nextIndex[p] = n.noOpIndex
		n.matchIndex[p] = 0
	}
}

// stepDownLocked adopts a higher term seen in an RPC reply and persists it.
// The caller must hold n.mu.
func (n *RaftNode) stepDownLocked(term uint64) {
	n.currentTerm = term
	n.role = Follower
	n.votedFor = ""
	if err := n.persistLocked(); err != nil {
		panic(fmt.Sprintf("raft: failed to persist state: %v", err))
	}
}

// LeaderReady reports whether this node is leader and has applied every
// entry through its current term's no-op, i.e. its state machine reflects
// everything any earlier leader committed. index and term identify that
// no-op; they are meaningful only when isLeader is true. It takes only n.mu,
// never applyMu.
func (n *RaftNode) LeaderReady() (index, term uint64, isLeader, ready bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader || n.noOpTerm != n.currentTerm {
		return 0, 0, false, false
	}
	return n.noOpIndex, n.noOpTerm, true, n.appliedIndex.Load() >= n.noOpIndex
}

// HandleRequestVote handles an incoming RequestVote RPC.
func (n *RaftNode) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	changed := false
	if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.votedFor = ""
		n.role = Follower
		changed = true
	}

	reply := RequestVoteReply{Term: n.currentTerm}

	lastLogTerm := n.log.lastTerm()
	lastLogIndex := n.log.lastIndex()
	logUpToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if (n.votedFor == "" || n.votedFor == args.CandidateID) && logUpToDate {
		if n.votedFor != args.CandidateID {
			changed = true
		}
		n.votedFor = args.CandidateID
		reply.VoteGranted = true
		n.signalReset()
	}

	// Term and vote must be durable before the candidate can count this
	// reply, or a restart could grant a second vote in the same term.
	if changed {
		if err := n.persistLocked(); err != nil {
			panic(fmt.Sprintf("raft: failed to persist state: %v", err))
		}
	}

	return reply
}

// Propose appends command to the leader's log, persists it, and kicks off
// replication to every peer in the background before returning. It does
// not wait for any peer's reply: a write's latency is therefore bounded by
// the leader's own local append and persist, not by its slowest (or an
// unreachable) replica. Replication and commit-index advancement happen
// asynchronously; Raft only ever needs a majority of replicas to commit,
// so the remaining peers simply catch up in the background. It returns
// isLeader=false (and zero index/term) if this node is not currently the
// leader.
//
// A successful return does not by itself mean the entry is committed: the
// caller (or a later round of replication) learns that by observing the
// OnCommit callback fire for this index, or by checking commit state.
func (n *RaftNode) Propose(command []byte) (index uint64, term uint64, isLeader bool) {
	return n.propose(command, 0)
}

// ProposeInTerm is Propose, but refuses (isLeader=false) unless this node is
// leader of exactly wantTerm. A caller that decided what to propose based on
// state it read while leader of wantTerm uses this so the entry cannot land
// in a later term whose leadership it never checked.
func (n *RaftNode) ProposeInTerm(command []byte, wantTerm uint64) (index uint64, term uint64, isLeader bool) {
	return n.propose(command, wantTerm)
}

func (n *RaftNode) propose(command []byte, wantTerm uint64) (index uint64, term uint64, isLeader bool) {
	n.mu.Lock()
	if n.role != Leader || (wantTerm != 0 && n.currentTerm != wantTerm) {
		n.mu.Unlock()
		return 0, 0, false
	}
	term = n.currentTerm
	index = n.log.lastIndex() + 1
	n.log.append(LogEntry{Term: term, Index: index, Command: command})
	// Persist the new entry before it goes out to any peer: otherwise a
	// crash right after replicating (but before persisting) could make
	// the leader forget an entry a follower already has and has acted on.
	if err := n.persistLocked(); err != nil {
		n.mu.Unlock()
		panic(fmt.Sprintf("raft: failed to persist state: %v", err))
	}
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	// Fire-and-forget: the caller gets the entry's index/term as soon as
	// it's durable locally, not once every peer (or even a majority) has
	// replicated it. maybeAdvanceCommit (invoked from replicateToPeer as
	// each peer replies) advances the commit index and fires OnCommit the
	// moment a majority has replicated, independent of this call's return.
	go n.broadcastToPeers(peers, term)

	return index, term, true
}

// replicateToPeer sends AppendEntries to peer, retrying with a
// decremented nextIndex on a log-mismatch rejection until it succeeds, the
// peer reports a higher term, or this node is no longer the leader of
// term. On success it updates matchIndex/nextIndex for peer and attempts
// to advance the commit index.
func (n *RaftNode) replicateToPeer(peer string, term uint64) {
	for {
		n.mu.Lock()
		if n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		ni := n.nextIndex[peer]
		if ni == 0 {
			ni = 1
		}
		prevIndex := ni - 1
		prevTerm, _ := n.log.termAt(prevIndex)
		entries := n.log.entriesFrom(ni)
		args := AppendEntriesArgs{
			Term:         term,
			LeaderID:     n.id,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: n.commitIndex,
		}
		n.mu.Unlock()

		resp, err := n.transport.Send(peer, args)
		if err != nil {
			return
		}
		reply, ok := resp.(AppendEntriesReply)
		if !ok {
			return
		}

		n.mu.Lock()
		if reply.Term > n.currentTerm {
			n.stepDownLocked(reply.Term)
			n.mu.Unlock()
			return
		}
		if n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}

		if reply.Success {
			newMatch := prevIndex + uint64(len(entries))
			if newMatch > n.matchIndex[peer] {
				n.matchIndex[peer] = newMatch
			}
			n.nextIndex[peer] = newMatch + 1
			n.mu.Unlock()
			n.maybeAdvanceCommit(term)
			return
		}

		// Log mismatch: back off one index and retry.
		if n.nextIndex[peer] > 1 {
			n.nextIndex[peer]--
		}
		n.mu.Unlock()
	}
}

// maybeAdvanceCommit recomputes the commit index from matchIndex, per
// Raft's commitment rule: commitIndex may advance to N only if a majority
// of nodes (including the leader itself) have replicated up to N, and the
// entry at N was created in the leader's current term (this is what
// prevents a leader from committing, and thus exposing, an entry from an
// earlier term before it is safely implied by a current-term commit).
// Newly committed entries are applied, in order, via the OnCommit
// callback.
// TODO: maybeAdvanceCommit is only ever invoked from replicateToPeer, once
// per peer reply. A leader with zero peers (a lone, peer-less node) has
// nothing to call replicateToPeer for, so it never calls this and can never
// advance its commit index, even though it trivially holds a majority (of
// one) by itself. Tests work around this today by running a 2-node cluster
// instead of a single node.
func (n *RaftNode) maybeAdvanceCommit(term uint64) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return
	}

	matched := make([]uint64, 0, len(n.peers)+1)
	matched = append(matched, n.log.lastIndex()) // the leader always matches its own log
	for _, p := range n.peers {
		matched = append(matched, n.matchIndex[p])
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i] > matched[j] })
	majority := len(matched)/2 + 1
	N := matched[majority-1]

	if N <= n.commitIndex {
		n.mu.Unlock()
		return
	}
	entryTerm, ok := n.log.termAt(N)
	if !ok || entryTerm != n.currentTerm {
		n.mu.Unlock()
		return
	}

	n.commitIndex = N
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	n.applyUpTo(N)

	// Followers only learn the new commit index via LeaderCommit on a
	// later AppendEntries. Push one now so they apply the entry promptly
	// instead of waiting for the next unrelated Propose or heartbeat.
	n.broadcastToPeers(peers, term)
}

// broadcastToPeers runs replicateToPeer against every peer concurrently
// and waits for all of them to finish (or give up).
func (n *RaftNode) broadcastToPeers(peers []string, term uint64) {
	var wg sync.WaitGroup
	for _, peer := range peers {
		peer := peer
		wg.Add(1)
		go func() {
			defer wg.Done()
			n.replicateToPeer(peer, term)
		}()
	}
	wg.Wait()
}

// collectToApplyLocked returns the entries strictly after lastApplied up
// to and including upTo. The caller must hold n.mu.
func (n *RaftNode) collectToApplyLocked(upTo uint64) []LogEntry {
	if upTo <= n.lastApplied {
		return nil
	}
	entries := n.log.entriesFrom(n.lastApplied + 1)
	count := upTo - n.lastApplied
	if uint64(len(entries)) > count {
		entries = entries[:count]
	}
	return entries
}

// applyUpTo advances lastApplied to upTo (if it isn't already there or
// past it) and invokes the OnCommit callback, in increasing index order,
// for every newly-applied entry. The whole operation (reading the
// current lastApplied, computing the entries to deliver, advancing
// lastApplied, and running the callback for each entry) happens under
// applyMu, so at most one call to applyUpTo is ever doing this at a time
// across the whole node. That is what guarantees OnCommit never observes
// entries out of index order, even when two commit-advancing events (two
// concurrent Propose calls on a leader, or two overlapping AppendEntries
// deliveries on a follower) race each other to call it.
func (n *RaftNode) applyUpTo(upTo uint64) {
	n.applyMu.Lock()
	defer n.applyMu.Unlock()

	n.mu.Lock()
	if upTo <= n.lastApplied {
		n.mu.Unlock()
		return
	}
	entries := n.collectToApplyLocked(upTo)
	n.lastApplied = upTo
	onCommit := n.onCommit
	n.mu.Unlock()

	for _, e := range entries {
		if onCommit != nil {
			onCommit(e)
		}
		n.appliedIndex.Store(e.Index)
	}
}

// HandleAppendEntries handles an incoming AppendEntries RPC: standard
// Raft log matching (reject on PrevLogIndex/PrevLogTerm mismatch),
// truncation of conflicting suffixes, appending new entries, and
// advancing this node's commit index from LeaderCommit.
func (n *RaftNode) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()

	if args.Term < n.currentTerm {
		reply := AppendEntriesReply{Term: n.currentTerm, Success: false}
		n.mu.Unlock()
		return reply
	}

	changed := false
	if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.votedFor = ""
		changed = true
	}
	n.role = Follower
	n.signalReset()

	if !n.log.matches(args.PrevLogIndex, args.PrevLogTerm) {
		if changed {
			if err := n.persistLocked(); err != nil {
				n.mu.Unlock()
				panic(fmt.Sprintf("raft: failed to persist state: %v", err))
			}
		}
		reply := AppendEntriesReply{Term: n.currentTerm, Success: false}
		n.mu.Unlock()
		return reply
	}

	insertIndex := args.PrevLogIndex + 1
	for i, e := range args.Entries {
		idx := insertIndex + uint64(i)
		if t, ok := n.log.termAt(idx); ok {
			if t == e.Term {
				continue // already present and matching
			}
			n.log.truncateFrom(idx)
		}
		n.log.append(e)
		changed = true
	}

	// The leader may count Success=true toward a majority, so any term or
	// log change must be durable before replying. Heartbeats and
	// re-deliveries change nothing and skip the write.
	if changed {
		if err := n.persistLocked(); err != nil {
			n.mu.Unlock()
			panic(fmt.Sprintf("raft: failed to persist state: %v", err))
		}
	}

	lastNewIndex := args.PrevLogIndex + uint64(len(args.Entries))

	newCommit := uint64(0)
	if args.LeaderCommit > n.commitIndex {
		newCommit = args.LeaderCommit
		if lastNewIndex < newCommit {
			newCommit = lastNewIndex
		}
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
		} else {
			newCommit = 0
		}
	}

	term := n.currentTerm
	n.mu.Unlock()

	if newCommit > 0 {
		n.applyUpTo(newCommit)
	}

	return AppendEntriesReply{Term: term, Success: true}
}
