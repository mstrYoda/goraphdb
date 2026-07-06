package graphdb

import (
	"io"
	"testing"
)

// TestApplier_AppliedLSNPersistedAcrossRestart verifies that the applied LSN
// is persisted to disk so a follower can resume after restart instead of
// re-applying every entry from LSN 1.
//
// Regression for the count-divergence bug: before this fix, appliedLSN was a
// purely in-memory atomic. After a follower process restart, NewApplier
// returned appliedLSN=0, so the replication client requested fromLSN=1 and
// the leader re-streamed the entire WAL. Combined with the non-idempotent
// counter increments, this inflated follower counts on every restart.
func TestApplier_AppliedLSNPersistedAcrossRestart(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, _ := Open(leaderDir, Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer leader.Close()
	for i := 0; i < 5; i++ {
		if _, err := leader.AddNode(Props{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	entries := collectWAL(t, leader)
	if len(entries) != 5 {
		t.Fatalf("expected 5 WAL entries, got %d", len(entries))
	}

	// First follower session: apply all entries.
	follower1, _ := Open(followerDir, Options{ShardCount: 1, Role: "follower"})
	applier1 := NewApplier(follower1)
	for _, e := range entries {
		if err := applier1.Apply(e); err != nil {
			t.Fatalf("apply LSN %d: %v", e.LSN, err)
		}
	}
	if got := applier1.AppliedLSN(); got != 5 {
		t.Fatalf("after apply: appliedLSN=%d, want 5", got)
	}
	if got := follower1.NodeCount(); got != 5 {
		t.Fatalf("after apply: nodeCount=%d, want 5", got)
	}
	// Explicitly checkpoint the watermark to disk, then close.
	applier1.PersistAppliedLSN()
	if err := follower1.Close(); err != nil {
		t.Fatal(err)
	}

	// Second follower session on the SAME directory: NewApplier must load
	// the persisted appliedLSN so the follower resumes rather than re-applying.
	follower2, _ := Open(followerDir, Options{ShardCount: 1, Role: "follower"})
	defer follower2.Close()
	applier2 := NewApplier(follower2)

	if got := applier2.AppliedLSN(); got != 5 {
		t.Fatalf("after restart: appliedLSN=%d, want 5 (watermark must be persisted)", got)
	}

	// Replaying entries via Apply() must be a no-op (LSN guard skips them).
	for _, e := range entries {
		if err := applier2.Apply(e); err != nil {
			t.Fatalf("re-apply LSN %d: %v", e.LSN, err)
		}
	}
	if got := follower2.NodeCount(); got != 5 {
		t.Errorf("after re-apply post-restart: nodeCount=%d, want 5 (entries should be skipped)", got)
	}
}

// TestApplier_ResetLSNPersistsZero verifies that ResetLSN (called on failover
// to a new leader) persists 0 to disk, so a restart after failover starts
// fresh from the new leader's LSN space.
func TestApplier_ResetLSNPersistsZero(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, _ := Open(leaderDir, Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer leader.Close()
	for i := 0; i < 3; i++ {
		leader.AddNode(Props{"i": i})
	}
	entries := collectWAL(t, leader)

	follower, _ := Open(followerDir, Options{ShardCount: 1, Role: "follower"})
	applier := NewApplier(follower)
	for _, e := range entries {
		applier.Apply(e)
	}
	applier.PersistAppliedLSN()
	if got := applier.AppliedLSN(); got != 3 {
		t.Fatalf("appliedLSN=%d, want 3", got)
	}

	// Simulate failover: reset LSN and persist.
	applier.ResetLSN()
	applier.PersistAppliedLSN()
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: appliedLSN must be 0.
	follower2, _ := Open(followerDir, Options{ShardCount: 1, Role: "follower"})
	defer follower2.Close()
	applier2 := NewApplier(follower2)
	if got := applier2.AppliedLSN(); got != 0 {
		t.Errorf("after reset+restart: appliedLSN=%d, want 0", got)
	}
}

// TestApplier_SetAppliedLSNMonotonic verifies that SetAppliedLSN never moves
// the watermark backward. The replication client calls SetAppliedLSN from
// multiple worker goroutines with the contiguous LSN; without monotonic
// enforcement, a later-finishing worker could regress the watermark.
func TestApplier_SetAppliedLSNMonotonic(t *testing.T) {
	dir := t.TempDir()
	db, _ := Open(dir, Options{ShardCount: 1, Role: "follower"})
	defer db.Close()
	a := NewApplier(db)

	a.SetAppliedLSN(10)
	a.SetAppliedLSN(5) // must not regress
	if got := a.AppliedLSN(); got != 10 {
		t.Errorf("after SetAppliedLSN(5): appliedLSN=%d, want 10 (monotonic)", got)
	}
	a.SetAppliedLSN(15)
	if got := a.AppliedLSN(); got != 15 {
		t.Errorf("after SetAppliedLSN(15): appliedLSN=%d, want 15", got)
	}
}

// silence io import if not used elsewhere in this file's future edits.
var _ = io.EOF
