package graphdb

import (
	"errors"
	"io"
	"log/slog"
	"testing"
)

// errWALTestFailure is a sentinel injected by tests to simulate a WAL append
// failure (e.g. disk full, closed WAL). It is compared with errors.Is.
var errWALTestFailure = errors.New("graphdb-test: simulated WAL append failure")

// TestWALAppend_ErrorPropagated verifies that when the WAL append fails
// (e.g. the WAL is closed, disk full, or the write syscall errors), the
// write API returns an error to the caller instead of silently swallowing
// it and committing a mutation that will never reach followers.
//
// Regression for the silent-write-drop bug: walAppend returned nothing and
// logged the error at Error level. The mutation was already in bbolt; the
// client got a success response; followers never received the entry. This
// caused permanent leader/follower count divergence with no signal.
//
// We simulate the failure by closing the WAL out-of-band (mimicking a
// disk fault or shutdown race). After the fix, AddNode on a leader with a
// closed WAL must return an error mentioning the WAL.
func TestWALAppend_ErrorPropagated(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// First write succeeds and lands in the WAL.
	if _, err := db.AddNode(Props{"name": "before"}); err != nil {
		t.Fatalf("AddNode before WAL close: %v", err)
	}

	// Close the WAL out-of-band. This simulates a disk fault or a shutdown
	// race where the WAL is torn down before the bbolt write path quiesces.
	// After this, db.wal.Append returns "WAL is closed".
	if err := db.wal.Close(); err != nil {
		t.Fatal(err)
	}

	// AddNode must now return an error, not a silent success.
	_, err = db.AddNode(Props{"name": "after"})
	if err == nil {
		t.Fatal("AddNode after WAL close returned nil — WAL append error was silently swallowed (mutation committed but never replicated)")
	}

	// The error must mention the WAL so the caller can tell replication broke.
	if !containsAny(err.Error(), "WAL", "wal", "replication", "log") {
		t.Errorf("AddNode error after WAL close does not mention WAL: %v", err)
	}

	// Clean up: nil out the WAL so Close() doesn't double-close it.
	db.wal = nil
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestWALAppend_NoWALStillSucceeds verifies that with the WAL disabled
// (EnableWAL=false), AddNode succeeds normally — the error path only
// triggers when the WAL is enabled AND the append fails.
func TestWALAppend_NoWALStillSucceeds(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{
		ShardCount: 1, EnableWAL: false, Role: "leader",
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.AddNode(Props{"name": "no-wal"}); err != nil {
		t.Fatalf("AddNode without WAL failed: %v", err)
	}
	if got := db.NodeCount(); got != 1 {
		t.Errorf("NodeCount=%d, want 1", got)
	}
}

// TestWALAppend_EdgeErrorPropagated verifies AddEdge also propagates WAL errors.
func TestWALAppend_EdgeErrorPropagated(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{
		ShardCount: 1, EnableWAL: true, WALNoSync: true, Role: "leader",
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	id1, _ := db.AddNode(Props{"name": "A"})
	id2, _ := db.AddNode(Props{"name": "B"})

	// Close WAL, then AddEdge should error.
	if err := db.wal.Close(); err != nil {
		t.Fatal(err)
	}

	_, err = db.AddEdge(id1, id2, "KNOWS", nil)
	if err == nil {
		t.Fatal("AddEdge after WAL close returned nil — WAL append error was silently swallowed")
	}
	if !containsAny(err.Error(), "WAL", "wal", "replication", "log") {
		t.Errorf("AddEdge error after WAL close does not mention WAL: %v", err)
	}

	db.wal = nil
	db.Close()
}

// containsAny reports whether s contains any of the substrings.
func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if len(s) >= len(sub) && (s == sub || indexOfSubstring(s, sub) >= 0) {
			return true
		}
	}
	return false
}

func indexOfSubstring(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// discardLogger returns a slog.Logger that writes to io.Discard, so tests
// don't spam stderr.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

var _ = errWALTestFailure // silence unused (kept for future failure-injection tests)
