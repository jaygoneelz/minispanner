package raft

// LogEntry is one entry in a Raft log.
type LogEntry struct {
	Term    uint64
	Index   uint64
	Command []byte
}

// raftLog is an in-memory Raft log. It is 1-indexed: entries[0] is a
// sentinel with Index 0, Term 0, representing "before the first real
// entry," so PrevLogIndex 0 always matches.
type raftLog struct {
	entries []LogEntry
}

func newRaftLog() *raftLog {
	return &raftLog{entries: []LogEntry{{Term: 0, Index: 0}}}
}

// lastIndex returns the index of the last entry in the log (0 if empty).
func (l *raftLog) lastIndex() uint64 {
	return l.entries[len(l.entries)-1].Index
}

// lastTerm returns the term of the last entry in the log (0 if empty).
func (l *raftLog) lastTerm() uint64 {
	return l.entries[len(l.entries)-1].Term
}

// termAt returns the term of the entry at index, and whether the log has
// an entry there at all.
func (l *raftLog) termAt(index uint64) (uint64, bool) {
	if index > l.lastIndex() {
		return 0, false
	}
	return l.entries[index].Term, true
}

// append adds an entry to the end of the log. The caller must ensure
// e.Index == lastIndex()+1.
func (l *raftLog) append(e LogEntry) {
	l.entries = append(l.entries, e)
}

// entriesFrom returns a copy of the entries starting at index (inclusive).
// It returns nil if index is past the end of the log.
func (l *raftLog) entriesFrom(index uint64) []LogEntry {
	if index == 0 {
		index = 1
	}
	if index > l.lastIndex() {
		return nil
	}
	out := make([]LogEntry, len(l.entries)-int(index))
	copy(out, l.entries[index:])
	return out
}

// truncateFrom discards entries at and after index, keeping the log a
// contiguous prefix.
func (l *raftLog) truncateFrom(index uint64) {
	if index == 0 {
		index = 1
	}
	if index <= l.lastIndex() {
		l.entries = l.entries[:index]
	}
}

// matches reports whether the log has an entry at index whose term is
// term. Index 0 always matches (it is the sentinel start of the log).
func (l *raftLog) matches(index, term uint64) bool {
	if index == 0 {
		return true
	}
	t, ok := l.termAt(index)
	if !ok {
		return false
	}
	return t == term
}
