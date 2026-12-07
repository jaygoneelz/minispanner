package raft

import (
	"os"
	"path/filepath"
	"testing"
)

// withTempPersistDir runs the test with cwd set to a fresh temp directory,
// since persisted files are named by node id in the current directory.
func withTempPersistDir(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get cwd: %v", err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("failed to chdir: %v", err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(cwd); err != nil {
			t.Fatalf("failed to restore cwd: %v", err)
		}
	})
}

func TestRestart_PreservesTermVoteAndLog(t *testing.T) {
	withTempPersistDir(t)

	transport := newFakeTransport()
	n := NewRaftNode("A", []string{"B", "C"}, transport)
	transport.register(n)

	n.mu.Lock()
	n.currentTerm = 3
	n.votedFor = "B"
	n.log.append(LogEntry{Term: 1, Index: 1, Command: []byte("set x=1")})
	n.log.append(LogEntry{Term: 2, Index: 2, Command: []byte("set y=2")})
	n.log.append(LogEntry{Term: 3, Index: 3, Command: []byte("set z=3")})
	n.mu.Unlock()

	if err := n.Persist(); err != nil {
		t.Fatalf("Persist failed: %v", err)
	}

	loaded, err := LoadRaftNode("A", []string{"B", "C"}, transport, "")
	if err != nil {
		t.Fatalf("LoadRaftNode failed: %v", err)
	}

	loaded.mu.Lock()
	defer loaded.mu.Unlock()

	if loaded.currentTerm != 3 {
		t.Fatalf("expected currentTerm=3, got %d", loaded.currentTerm)
	}
	if loaded.votedFor != "B" {
		t.Fatalf("expected votedFor=B, got %q", loaded.votedFor)
	}

	entries := loaded.log.entriesFrom(1)
	if len(entries) != 3 {
		t.Fatalf("expected 3 log entries, got %d: %+v", len(entries), entries)
	}
	want := []struct {
		term  uint64
		index uint64
		cmd   string
	}{
		{1, 1, "set x=1"},
		{2, 2, "set y=2"},
		{3, 3, "set z=3"},
	}
	for i, w := range want {
		if entries[i].Term != w.term || entries[i].Index != w.index || string(entries[i].Command) != w.cmd {
			t.Fatalf("entry %d mismatch: got %+v, want %+v", i, entries[i], w)
		}
	}
}

// Persist must write to (and LoadRaftNode read from) dataDir, not the
// working directory. This test deliberately does NOT
// chdir (unlike withTempPersistDir), proving the file lands under dataDir
// even while cwd is left wherever the test binary's cwd already was.
func TestPersist_UsesDataDirNotCWD(t *testing.T) {
	dataDir := t.TempDir()

	transport := newFakeTransport()
	n := NewRaftNode("A", nil, transport)
	transport.register(n)
	n.dataDir = dataDir

	n.mu.Lock()
	n.currentTerm = 7
	n.votedFor = "A"
	n.mu.Unlock()

	if err := n.Persist(); err != nil {
		t.Fatalf("Persist failed: %v", err)
	}

	if _, err := os.Stat(persistFilePath(dataDir, "A")); err != nil {
		t.Fatalf("expected persisted file under dataDir, stat failed: %v", err)
	}

	loaded, err := LoadRaftNode("A", nil, transport, dataDir)
	if err != nil {
		t.Fatalf("LoadRaftNode failed: %v", err)
	}
	if loaded.CurrentTerm() != 7 {
		t.Fatalf("expected currentTerm=7 restored from dataDir, got %d", loaded.CurrentTerm())
	}
}

// A data directory that doesn't exist yet (the first-ever startup against a
// freshly mounted volume, say) must be created rather than making Persist
// fail or panic.
func TestPersist_CreatesMissingDataDir(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "nested", "data")

	transport := newFakeTransport()
	n := NewRaftNode("A", nil, transport)
	transport.register(n)
	n.dataDir = dataDir

	if err := n.Persist(); err != nil {
		t.Fatalf("Persist failed to create missing data dir: %v", err)
	}
	if _, err := os.Stat(persistFilePath(dataDir, "A")); err != nil {
		t.Fatalf("expected persisted file under newly created dataDir: %v", err)
	}
}

func TestLoadRaftNode_NoPersistedFile_StartsFresh(t *testing.T) {
	withTempPersistDir(t)

	n, err := LoadRaftNode("fresh-node", nil, newFakeTransport(), "")
	if err != nil {
		t.Fatalf("LoadRaftNode failed: %v", err)
	}
	if n.CurrentTerm() != 0 {
		t.Fatalf("expected fresh node to start at term 0, got %d", n.CurrentTerm())
	}
	if n.log.lastIndex() != 0 {
		t.Fatalf("expected fresh node to start with an empty log, got lastIndex=%d", n.log.lastIndex())
	}
}

// A node that grants a vote and then crashes before doing
// anything else must not grant a second, conflicting vote in the same term
// after restarting.
func TestHandleRequestVote_PersistsBeforeReplying(t *testing.T) {
	withTempPersistDir(t)

	transport := newFakeTransport()
	n := NewRaftNode("A", nil, transport)
	transport.register(n)

	reply := n.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "B"})
	if !reply.VoteGranted {
		t.Fatalf("expected vote granted, got %+v", reply)
	}

	// Simulate a crash: a brand-new node reloads whatever was persisted.
	restarted, err := LoadRaftNode("A", nil, transport, "")
	if err != nil {
		t.Fatalf("LoadRaftNode failed: %v", err)
	}
	if restarted.CurrentTerm() != 1 {
		t.Fatalf("expected persisted term=1, got %d", restarted.CurrentTerm())
	}

	reply2 := restarted.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "C"})
	if reply2.VoteGranted {
		t.Fatalf("expected restarted node to refuse a conflicting vote in the same term, got %+v", reply2)
	}
}

// TestHandleAppendEntries_PersistsLogBeforeReplying guards the other half
// of the safety property: entries a follower has already acknowledged to
// the leader (by replying Success) must survive a crash.
func TestHandleAppendEntries_PersistsLogBeforeReplying(t *testing.T) {
	withTempPersistDir(t)

	transport := newFakeTransport()
	n := NewRaftNode("A", nil, transport)
	transport.register(n)

	reply := n.HandleAppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     "L",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      []LogEntry{{Term: 1, Index: 1, Command: []byte("a")}},
	})
	if !reply.Success {
		t.Fatalf("expected append to succeed, got %+v", reply)
	}

	restarted, err := LoadRaftNode("A", nil, transport, "")
	if err != nil {
		t.Fatalf("LoadRaftNode failed: %v", err)
	}
	if restarted.log.lastIndex() != 1 {
		t.Fatalf("expected restarted node to have the acknowledged entry, got lastIndex=%d", restarted.log.lastIndex())
	}
	if restarted.CurrentTerm() != 1 {
		t.Fatalf("expected persisted term=1, got %d", restarted.CurrentTerm())
	}
}

// Heartbeats (no entries, same term) and re-deliveries of entries already in
// the log change nothing durable, so they must not rewrite the state file.
// Otherwise every 50ms heartbeat rewrites the whole log on every follower.
func TestPersist_HeartbeatOnlyAppendEntriesDoesNotRewriteState(t *testing.T) {
	dir := t.TempDir()
	transport := newFakeTransport()
	n, err := LoadRaftNode("A", nil, transport, dir)
	if err != nil {
		t.Fatal(err)
	}
	transport.register(n)

	entries := []LogEntry{{Term: 1, Index: 1, Command: []byte("a")}}
	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "L", Entries: entries}); !r.Success {
		t.Fatalf("append failed: %+v", r)
	}
	path := persistFilePath(dir, "A")
	if err := os.Remove(path); err != nil {
		t.Fatalf("expected a persisted state file after accepting an entry: %v", err)
	}

	heartbeats := []AppendEntriesArgs{
		{Term: 1, LeaderID: "L", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 1},
		{Term: 1, LeaderID: "L", PrevLogIndex: 0, PrevLogTerm: 0, Entries: entries, LeaderCommit: 1},
		{Term: 1, LeaderID: "L", PrevLogIndex: 5, PrevLogTerm: 1},
	}
	for _, hb := range heartbeats {
		n.HandleAppendEntries(hb)
		if _, err := os.Stat(path); err == nil {
			t.Fatalf("AppendEntries with no durable change rewrote the state file: %+v", hb)
		}
	}
	n.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "Z", LastLogIndex: 0, LastLogTerm: 0})
	if _, err := os.Stat(path); err == nil {
		t.Fatal("a rejected same-term RequestVote rewrote the state file")
	}

	n.HandleAppendEntries(AppendEntriesArgs{Term: 2, LeaderID: "L", PrevLogIndex: 1, PrevLogTerm: 1})
	if _, err := os.Stat(path); err != nil {
		t.Fatal("a term change from a heartbeat must still be persisted")
	}
}
