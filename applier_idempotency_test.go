package graphdb

import (
	"io"
	"testing"
)

// collectWAL reads all WAL entries from the given leader DB starting at LSN 1.
func collectWAL(t *testing.T, db *DB) []*WALEntry {
	t.Helper()
	reader, err := db.wal.NewReader(1)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer reader.Close()
	var entries []*WALEntry
	for {
		e, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("reader.Next: %v", err)
		}
		entries = append(entries, e)
	}
	return entries
}

// TestApplyOp_IdempotentCounts_AddNode verifies that re-applying the same
// AddNode entry via ApplyOp (as the replication client does on reconnect or
// restart) does NOT double-increment nodeCount. The bbolt Put is idempotent;
// the atomic counter must be too.
//
// Regression for the count-mismatch-on-3-nodes bug: when a follower reconnects
// or restarts, the leader re-streams entries that the follower may have already
// applied. ApplyOp has no LSN guard, so each re-apply used to bump nodeCount
// again, inflating the follower's count permanently.
func TestApplyOp_IdempotentCounts_AddNode(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, _ := Open(leaderDir, Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer leader.Close()

	leader.AddNode(Props{"name": "Alice"})
	leader.AddNode(Props{"name": "Bob"})
	entries := collectWAL(t, leader)
	if len(entries) != 2 {
		t.Fatalf("expected 2 WAL entries, got %d", len(entries))
	}

	follower, _ := Open(followerDir, Options{ShardCount: 1, Role: "follower"})
	defer follower.Close()
	applier := NewApplier(follower)

	// First apply — normal replication.
	for _, e := range entries {
		if err := applier.ApplyOp(e); err != nil {
			t.Fatalf("first ApplyOp LSN %d: %v", e.LSN, err)
		}
	}
	if got := follower.NodeCount(); got != 2 {
		t.Fatalf("after first apply: nodeCount=%d, want 2", got)
	}

	// Re-apply the SAME entries — simulates follower reconnect/restart where
	// the leader re-streams already-applied entries. Counts must NOT change.
	for _, e := range entries {
		if err := applier.ApplyOp(e); err != nil {
			t.Fatalf("second ApplyOp LSN %d: %v", e.LSN, err)
		}
	}
	if got := follower.NodeCount(); got != 2 {
		t.Errorf("after re-apply: nodeCount=%d, want 2 (re-apply must not double-count)", got)
	}

	// And a third time for good measure.
	for _, e := range entries {
		if err := applier.ApplyOp(e); err != nil {
			t.Fatalf("third ApplyOp LSN %d: %v", e.LSN, err)
		}
	}
	if got := follower.NodeCount(); got != 2 {
		t.Errorf("after third apply: nodeCount=%d, want 2", got)
	}
}

// TestApplyOp_IdempotentCounts_AddEdge verifies re-applying AddEdge entries
// does not double-increment edgeCount.
func TestApplyOp_IdempotentCounts_AddEdge(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, _ := Open(leaderDir, Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer leader.Close()

	id1, _ := leader.AddNode(Props{"name": "A"})
	id2, _ := leader.AddNode(Props{"name": "B"})
	leader.AddEdge(id1, id2, "KNOWS", nil)
	entries := collectWAL(t, leader)

	follower, _ := Open(followerDir, Options{ShardCount: 1, Role: "follower"})
	defer follower.Close()
	applier := NewApplier(follower)

	for _, e := range entries {
		if err := applier.ApplyOp(e); err != nil {
			t.Fatalf("first ApplyOp LSN %d: %v", e.LSN, err)
		}
	}
	if got := follower.EdgeCount(); got != 1 {
		t.Fatalf("after first apply: edgeCount=%d, want 1", got)
	}

	// Re-apply all entries (including the AddEdge) — edgeCount must stay 1.
	for _, e := range entries {
		if err := applier.ApplyOp(e); err != nil {
			t.Fatalf("second ApplyOp LSN %d: %v", e.LSN, err)
		}
	}
	if got := follower.EdgeCount(); got != 1 {
		t.Errorf("after re-apply: edgeCount=%d, want 1 (re-apply must not double-count)", got)
	}
}

// TestApplyOp_IdempotentCounts_DeleteNode verifies that re-applying a
// DeleteNode entry does NOT decrement nodeCount when the node is already
// gone. Before the fix, applyDeleteNode decremented unconditionally on
// err==nil, so each re-apply drove the counter further negative (wrapping
// to ~2^64).
func TestApplyOp_IdempotentCounts_DeleteNode(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, _ := Open(leaderDir, Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer leader.Close()

	id1, _ := leader.AddNode(Props{"name": "X"})
	if _, err := leader.AddNode(Props{"name": "Y"}); err != nil {
		t.Fatal(err)
	}
	leader.DeleteNode(id1)
	entries := collectWAL(t, leader)

	follower, _ := Open(followerDir, Options{ShardCount: 1, Role: "follower"})
	defer follower.Close()
	applier := NewApplier(follower)

	for _, e := range entries {
		if err := applier.ApplyOp(e); err != nil {
			t.Fatalf("first ApplyOp LSN %d: %v", e.LSN, err)
		}
	}
	if got := follower.NodeCount(); got != 1 {
		t.Fatalf("after first apply: nodeCount=%d, want 1 (only Y remains)", got)
	}

	// Re-apply ONLY the delete entry for id1 — it is already deleted. The
	// counter must NOT decrement again (would wrap to a huge number).
	delEntry := entries[len(entries)-1]
	for i := 0; i < 3; i++ {
		if err := applier.ApplyOp(delEntry); err != nil {
			t.Fatalf("re-apply delete LSN %d: %v", delEntry.LSN, err)
		}
	}
	if got := follower.NodeCount(); got != 1 {
		t.Errorf("after re-applying delete 3x: nodeCount=%d, want 1 (delete must not double-decrement)", got)
	}
}

// TestApplyOp_IdempotentCounts_DeleteEdge verifies that re-applying a
// DeleteEdge entry does not decrement edgeCount when the edge is already gone.
func TestApplyOp_IdempotentCounts_DeleteEdge(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, _ := Open(leaderDir, Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
	})
	defer leader.Close()

	id1, _ := leader.AddNode(Props{"name": "A"})
	id2, _ := leader.AddNode(Props{"name": "B"})
	eid, _ := leader.AddEdge(id1, id2, "LINK", nil)
	leader.DeleteEdge(eid)
	entries := collectWAL(t, leader)

	follower, _ := Open(followerDir, Options{ShardCount: 1, Role: "follower"})
	defer follower.Close()
	applier := NewApplier(follower)

	for _, e := range entries {
		if err := applier.ApplyOp(e); err != nil {
			t.Fatalf("first ApplyOp LSN %d: %v", e.LSN, err)
		}
	}
	if got := follower.EdgeCount(); got != 0 {
		t.Fatalf("after first apply: edgeCount=%d, want 0", got)
	}

	// Re-apply ONLY the delete entry — the edge is already gone. The counter
	// must NOT decrement again (would wrap to a huge number).
	delEntry := entries[len(entries)-1]
	for i := 0; i < 3; i++ {
		if err := applier.ApplyOp(delEntry); err != nil {
			t.Fatalf("re-apply delete LSN %d: %v", delEntry.LSN, err)
		}
	}
	if got := follower.EdgeCount(); got != 0 {
		t.Errorf("after re-applying delete 3x: edgeCount=%d, want 0 (delete must not double-decrement)", got)
	}
}
