package storage

import (
	"testing"
	"time"
)

func TestGet_ReturnsLatestVersionAtOrBeforeTimestamp(t *testing.T) {
	s := NewMVCCStore()
	t1 := time.Unix(100, 0)
	t2 := time.Unix(200, 0)
	t3 := time.Unix(300, 0)

	s.Put("k", []byte("v1"), t1)
	s.Put("k", []byte("v2"), t2)
	s.Put("k", []byte("v3"), t3)

	got, found := s.Get("k", t2)
	if !found {
		t.Fatalf("expected found")
	}
	if string(got) != "v2" {
		t.Fatalf("got %q, want %q", got, "v2")
	}

	got, found = s.Get("k", time.Unix(250, 0))
	if !found {
		t.Fatalf("expected found")
	}
	if string(got) != "v2" {
		t.Fatalf("got %q, want %q (latest at-or-before 250)", got, "v2")
	}

	got, found = s.Get("k", t3)
	if !found {
		t.Fatalf("expected found")
	}
	if string(got) != "v3" {
		t.Fatalf("got %q, want %q", got, "v3")
	}
}

func TestGet_IgnoresVersionsAfterRequestedTimestamp(t *testing.T) {
	s := NewMVCCStore()
	t1 := time.Unix(100, 0)
	t2 := time.Unix(200, 0)

	s.Put("k", []byte("v1"), t1)
	s.Put("k", []byte("v2"), t2)

	got, found := s.Get("k", time.Unix(150, 0))
	if !found {
		t.Fatalf("expected found")
	}
	if string(got) != "v1" {
		t.Fatalf("got %q, want %q (v2 is after requested ts)", got, "v1")
	}

	_, found = s.Get("k", time.Unix(50, 0))
	if found {
		t.Fatalf("expected not found before any version exists")
	}

	_, found = s.Get("missing", time.Unix(1000, 0))
	if found {
		t.Fatalf("expected not found for missing key")
	}
}

func TestPut_NeverOverwritesPriorVersion(t *testing.T) {
	s := NewMVCCStore()
	t1 := time.Unix(100, 0)
	t2 := time.Unix(200, 0)

	s.Put("k", []byte("v1"), t1)
	s.Put("k", []byte("v2"), t2)

	// The version at t1 must still be readable after a later version is
	// written — Put must append, never mutate or drop prior versions.
	got, found := s.Get("k", t1)
	if !found {
		t.Fatalf("expected found")
	}
	if string(got) != "v1" {
		t.Fatalf("got %q, want %q (prior version was overwritten)", got, "v1")
	}
}
