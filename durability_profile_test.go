package graphdb

import (
	"path/filepath"
	"testing"
	"time"
)

func TestDurabilityProfiles(t *testing.T) {
	// Strict profile forces per-commit fsync even if legacy NoSync is true.
	db, err := Open(filepath.Join(t.TempDir(), "strict"), Options{
		ShardCount: 1,
		NoSync:     true,
		Durability: DurabilityStrict,
	})
	if err != nil {
		t.Fatal(err)
	}
	if db.primaryShard().bdb().NoSync {
		t.Fatal("strict durability opened bbolt with NoSync=true")
	}
	if db.primaryShard().stopSync != nil {
		t.Fatal("strict durability started background sync goroutine")
	}
	db.Close()

	// Bounded profile enables NoSync and the background flush loop.
	db, err = Open(filepath.Join(t.TempDir(), "bounded"), Options{
		ShardCount:   1,
		NoSync:       false,
		Durability:   DurabilityBounded,
		SyncInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	s := db.primaryShard()
	if !s.bdb().NoSync {
		t.Fatal("bounded durability opened bbolt with NoSync=false")
	}
	if s.stopSync == nil || s.syncInterval != 25*time.Millisecond {
		t.Fatalf("bounded durability background sync not configured: stop=%v interval=%v", s.stopSync, s.syncInterval)
	}
	if _, err := db.AddNode(Props{"x": 1}); err != nil {
		t.Fatal(err)
	}
	// Give the 25ms flush loop a chance to run at least one tick.
	time.Sleep(80 * time.Millisecond)
	db.Close()

	// Legacy behavior is preserved when no profile is set.
	legacy, err := Open(filepath.Join(t.TempDir(), "legacy"), Options{ShardCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	if legacy.primaryShard().bdb().NoSync {
		t.Fatal("zero-value Options NoSync=false should stay strict")
	}
	legacy.Close()

	def, err := Open(filepath.Join(t.TempDir(), "default"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	if !def.primaryShard().bdb().NoSync {
		t.Fatal("DefaultOptions legacy NoSync=true behavior changed")
	}
	def.Close()
}

func TestParseDurabilityProfile(t *testing.T) {
	cases := map[string]DurabilityProfile{
		"":        DurabilityLegacy,
		"default": DurabilityLegacy,
		"strict":  DurabilityStrict,
		"SYNC":    DurabilityStrict,
		"bounded": DurabilityBounded,
		"nosync":  DurabilityBounded,
	}
	for in, want := range cases {
		got, err := ParseDurabilityProfile(in)
		if err != nil || got != want {
			t.Fatalf("ParseDurabilityProfile(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := ParseDurabilityProfile("sometimes"); err == nil {
		t.Fatal("expected error for invalid profile")
	}
	if _, err := Open(t.TempDir(), Options{ShardCount: 1, Durability: "weird"}); err == nil {
		t.Fatal("expected Open to reject invalid durability profile")
	}
}
