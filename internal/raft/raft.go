// Package raft implements leader election for a small Raft-based cluster.
package raft

import (
	"math/rand"
	"sync"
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
)

// Transport is how a RaftNode sends RPCs to peers. The real (in-process,
// chaos-capable) implementation lives in a later task; tests use a fake.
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

// RaftNode is one node in a Raft cluster. It currently implements leader
// election only; log replication and persistence come later.
type RaftNode struct {
	id        string
	peers     []string
	transport Transport

	mu          sync.Mutex
	currentTerm uint64
	votedFor    string
	role        Role

	// lastLogIndex/lastLogTerm describe this node's log tail. There is no
	// log yet, so they stay at their zero values until a later task wires
	// them up to real log storage.
	lastLogIndex uint64
	lastLogTerm  uint64

	started  bool
	resetCh  chan struct{}
	stopCh   chan struct{}
	stopOnce sync.Once
}

// NewRaftNode creates a Raft node in the Follower role.
func NewRaftNode(id string, peers []string, transport Transport) *RaftNode {
	return &RaftNode{
		id:        id,
		peers:     peers,
		transport: transport,
		role:      Follower,
		resetCh:   make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
	}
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
	for {
		timer := time.NewTimer(randomElectionTimeout())
		select {
		case <-timer.C:
			n.mu.Lock()
			role := n.role
			n.mu.Unlock()
			if role != Leader {
				go n.startElection()
			}
		case <-n.resetCh:
			if !timer.Stop() {
				<-timer.C
			}
		case <-n.stopCh:
			timer.Stop()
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
	lastLogIndex := n.lastLogIndex
	lastLogTerm := n.lastLogTerm
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	votes := 1
	total := len(peers) + 1
	majority := total/2 + 1

	if votes >= majority {
		n.mu.Lock()
		if n.role == Candidate && n.currentTerm == term {
			n.role = Leader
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
				n.currentTerm = reply.Term
				n.role = Follower
				n.votedFor = ""
				return
			}
			if n.role != Candidate || n.currentTerm != term {
				return // stale reply from a superseded election
			}
			if reply.VoteGranted {
				votes++
				if votes >= majority {
					n.role = Leader
				}
			}
		}()
	}
	wg.Wait()
}

// HandleRequestVote handles an incoming RequestVote RPC.
func (n *RaftNode) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.votedFor = ""
		n.role = Follower
	}

	reply := RequestVoteReply{Term: n.currentTerm}

	logUpToDate := args.LastLogTerm > n.lastLogTerm ||
		(args.LastLogTerm == n.lastLogTerm && args.LastLogIndex >= n.lastLogIndex)

	if (n.votedFor == "" || n.votedFor == args.CandidateID) && logUpToDate {
		n.votedFor = args.CandidateID
		reply.VoteGranted = true
		n.signalReset()
	}

	return reply
}
