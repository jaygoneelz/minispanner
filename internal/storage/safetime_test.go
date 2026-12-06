package storage

import (
	"testing"
	"time"

	"minispanner/internal/raft"
)

func TestGetIfSafe_RefusesReadAheadOfSafeTime(t *testing.T) {
	s := NewMVCCStore()
	t1 := time.Unix(100, 0)
	t2 := time.Unix(200, 0)

	cmd, err := EncodePutCommand("k", []byte("v1"), t1)
	if err != nil {
		t.Fatalf("EncodePutCommand: %v", err)
	}
	s.Apply(raft.LogEntry{Command: cmd})

	value, found, safe := s.GetIfSafe("k", t2)
	if safe {
		t.Fatalf("expected safe == false for asOf %v ahead of safeTime %v", t2, t1)
	}
	if found || value != nil {
		t.Fatalf("expected no value returned as current when unsafe, got value=%q found=%v", value, found)
	}
}

func TestGetIfSafe_ServesReadAtOrBeforeSafeTime(t *testing.T) {
	s := NewMVCCStore()
	t1 := time.Unix(100, 0)
	t2 := time.Unix(200, 0)

	cmd1, err := EncodePutCommand("k", []byte("v1"), t1)
	if err != nil {
		t.Fatalf("EncodePutCommand: %v", err)
	}
	s.Apply(raft.LogEntry{Command: cmd1})

	cmd2, err := EncodePutCommand("k", []byte("v2"), t2)
	if err != nil {
		t.Fatalf("EncodePutCommand: %v", err)
	}
	s.Apply(raft.LogEntry{Command: cmd2})

	value, found, safe := s.GetIfSafe("k", t2)
	if !safe {
		t.Fatalf("expected safe == true for asOf %v at safeTime %v", t2, t2)
	}
	if !found {
		t.Fatalf("expected found")
	}
	if string(value) != "v2" {
		t.Fatalf("got %q, want %q", value, "v2")
	}

	value, found, safe = s.GetIfSafe("k", t1)
	if !safe {
		t.Fatalf("expected safe == true for asOf %v before safeTime %v", t1, t2)
	}
	if !found {
		t.Fatalf("expected found")
	}
	if string(value) != "v1" {
		t.Fatalf("got %q, want %q", value, "v1")
	}
}
