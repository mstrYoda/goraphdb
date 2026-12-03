package graphdb

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

func fsmOpen(t *testing.T, dir string) *DB {
	t.Helper()
	if dir == "" {
		dir = t.TempDir()
	}
	db, err := Open(dir, Options{ShardCount: 1, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func mustCmd(t *testing.T, ops ...any) []byte {
	t.Helper()
	b, err := NewRaftCommand(ops...)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// logBuilder produces a Raft log with consecutive indexes.
type logBuilder struct {
	t       *testing.T
	entries []RaftEntry
}

func (l *logBuilder) add(ops ...any) uint64 {
	idx := uint64(len(l.entries) + 1)
	l.entries = append(l.entries, RaftEntry{Index: idx, Data: mustCmd(l.t, ops...)})
	return idx
}

func checksum(t *testing.T, db *DB) string {
	t.Helper()
	_, sum, err := db.StateChecksum()
	if err != nil {
		t.Fatal(err)
	}
	return sum
}

// randomLog builds a log of n random commands, some of which must fail
// validation (missing targets, unique violations, duplicate IDs).
func randomLog(t *testing.T, seed int64, n int) *logBuilder {
	r := rand.New(rand.NewSource(seed))
	l := &logBuilder{t: t}
	l.add(OpCreateUniqueConstraint, WALCreateUniqueConstraint{Label: "User", Property: "email"})
	l.add(OpCreateIndex, WALCreateIndex{PropName: "city"})
	var nextNode, nextEdge uint64 = 1, 1
	for i := 0; i < n; i++ {
		node := NodeID(r.Intn(int(nextNode)) + 1) // may not exist / may be deleted
		switch r.Intn(10) {
		case 0, 1:
			l.add(OpAddNode, WALAddNode{ID: NodeID(nextNode), Props: Props{"city": fmt.Sprint("c", r.Intn(4)), "n": i, "b": map[string]any{"x": i, "y": "z"}}})
			nextNode++
		case 2:
			l.add(OpAddNodeWithLabels, WALAddNodeWithLabels{ID: NodeID(nextNode), Labels: []string{"User", "X"},
				Props: Props{"email": fmt.Sprint("u", r.Intn(6), "@x"), "city": "c1"}})
			nextNode++
		case 3:
			l.add(OpAddEdge, WALAddEdge{ID: EdgeID(nextEdge), From: node, To: NodeID(r.Intn(int(nextNode)) + 1), Label: "KNOWS", Props: Props{"w": i}})
			nextEdge++
		case 4:
			l.add(OpUpdateNode, WALUpdateNode{ID: node, Props: Props{"city": fmt.Sprint("c", r.Intn(4)), "email": fmt.Sprint("u", r.Intn(6), "@x")}})
		case 5:
			l.add(OpDetachDeleteNode, WALDetachDeleteNode{ID: node})
		case 6:
			l.add(OpAddLabel, WALAddLabel{ID: node, Labels: []string{"User"}})
		case 7:
			l.add(OpDeleteEdge, WALDeleteEdge{ID: EdgeID(r.Intn(int(nextEdge)) + 1)})
		case 8:
			l.add(OpReserveIDs, WALReserveIDs{Nodes: 10, Edges: 10})
		case 9:
			l.add(OpAddNode, WALAddNode{ID: node, Props: Props{"dup": true}}) // duplicate ID → rejected
		}
		if i == n/2 {
			l.add(OpCreateCompositeIndex, WALCreateCompositeIndex{PropNames: []string{"city", "n"}})
		}
	}
	return l
}

// Same log, different batch boundaries → identical state.
func TestRaftFSM_DeterministicAcrossBatching(t *testing.T) {
	for seed := int64(1); seed <= 5; seed++ {
		l := randomLog(t, seed, 400)
		var sums []string
		var errCounts []int
		for _, batch := range []int{1, 7, 64, len(l.entries)} {
			db := fsmOpen(t, "")
			failed := 0
			for i := 0; i < len(l.entries); i += batch {
				end := min(i+batch, len(l.entries))
				for _, r := range db.ApplyRaftBatch(l.entries[i:end]) {
					if r.Err != nil {
						failed++
					}
				}
			}
			if got := db.RaftAppliedIndex(); got != uint64(len(l.entries)) {
				t.Fatalf("applied index = %d, want %d", got, len(l.entries))
			}
			sums = append(sums, checksum(t, db))
			errCounts = append(errCounts, failed)
			db.Close()
		}
		for i := 1; i < len(sums); i++ {
			if sums[i] != sums[0] || errCounts[i] != errCounts[0] {
				t.Fatalf("seed %d: batch layouts diverged: sums=%v rejected=%v", seed, sums, errCounts)
			}
		}
		if errCounts[0] == 0 {
			t.Fatalf("seed %d: log should contain rejected commands", seed)
		}
	}
}

// Restart replays from an earlier index: entries already applied are skipped,
// and the state equals a node that applied the log once.
func TestRaftFSM_ReplayAfterRestartIsExact(t *testing.T) {
	l := randomLog(t, 42, 300)
	ref := fsmOpen(t, "")
	ref.ApplyRaftBatch(l.entries)
	want := checksum(t, ref)
	ref.Close()

	dir := t.TempDir()
	db := fsmOpen(t, dir)
	db.ApplyRaftBatch(l.entries[:200])
	db.Close()

	db = fsmOpen(t, dir)
	defer db.Close()
	if got := db.RaftAppliedIndex(); got != 200 {
		t.Fatalf("applied index after restart = %d, want 200", got)
	}
	db.ApplyRaftBatch(l.entries[50:]) // Raft re-delivers from its last snapshot
	if got := checksum(t, db); got != want {
		t.Fatal("state after replay differs from single application")
	}
	ns, es := db.NodeCount(), db.EdgeCount()
	db.Close()
	db = fsmOpen(t, dir)
	if db.NodeCount() != ns || db.EdgeCount() != es {
		t.Fatalf("counts changed across restart: nodes %d→%d edges %d→%d", ns, db.NodeCount(), es, db.EdgeCount())
	}
}

// A rejected command in the middle of a batch must not affect its neighbours.
func TestRaftFSM_RejectedCommandIsolated(t *testing.T) {
	db := fsmOpen(t, "")
	defer db.Close()
	l := &logBuilder{t: t}
	l.add(OpCreateUniqueConstraint, WALCreateUniqueConstraint{Label: "U", Property: "e"})
	l.add(OpAddNodeWithLabels, WALAddNodeWithLabels{ID: 1, Labels: []string{"U"}, Props: Props{"e": "a"}})
	l.add(OpAddNodeWithLabels, WALAddNodeWithLabels{ID: 2, Labels: []string{"U"}, Props: Props{"e": "a"}}) // violates
	l.add(OpAddNode, WALAddNode{ID: 3, Props: Props{"k": 1}})
	l.add(OpAddEdge, WALAddEdge{ID: 1, From: 1, To: 99, Label: "R"}) // missing target
	l.add(OpAddEdge, WALAddEdge{ID: 2, From: 1, To: 3, Label: "R"})
	res := db.ApplyRaftBatch(l.entries)

	if !errors.Is(res[2].Err, ErrUniqueConstraintViolation) {
		t.Fatalf("entry 3: want unique violation, got %v", res[2].Err)
	}
	if !errors.Is(res[4].Err, ErrNotFound) {
		t.Fatalf("entry 5: want not found, got %v", res[4].Err)
	}
	for _, i := range []int{0, 1, 3, 5} {
		if res[i].Err != nil {
			t.Fatalf("entry %d rejected: %v", i+1, res[i].Err)
		}
	}
	if ok, _ := db.NodeExists(2); ok {
		t.Fatal("rejected node was written")
	}
	if db.NodeCount() != 2 || db.EdgeCount() != 1 {
		t.Fatalf("counts = %d nodes, %d edges; want 2, 1", db.NodeCount(), db.EdgeCount())
	}
	if ok, _ := db.HasEdge(1, 3); !ok {
		t.Fatal("edge after rejected command missing")
	}
}

// Deleting a node removes its edges in the same command; an edge proposed to
// a node deleted earlier in the log is rejected instead of dangling.
func TestRaftFSM_DetachDeleteNoDanglingEdges(t *testing.T) {
	db := fsmOpen(t, "")
	defer db.Close()
	l := &logBuilder{t: t}
	l.add(OpAddNode, WALAddNode{ID: 1})
	l.add(OpAddNode, WALAddNode{ID: 2})
	l.add(OpAddEdge, WALAddEdge{ID: 1, From: 1, To: 2, Label: "R"})
	l.add(OpAddEdge, WALAddEdge{ID: 2, From: 2, To: 2, Label: "SELF"})
	l.add(OpDetachDeleteNode, WALDetachDeleteNode{ID: 2})
	l.add(OpAddEdge, WALAddEdge{ID: 3, From: 1, To: 2, Label: "R"})
	res := db.ApplyRaftBatch(l.entries)
	if res[4].Err != nil {
		t.Fatal(res[4].Err)
	}
	if !errors.Is(res[5].Err, ErrNotFound) {
		t.Fatalf("edge to deleted node: got %v", res[5].Err)
	}
	if out, _ := db.OutEdges(1); len(out) != 0 {
		t.Fatalf("dangling edges: %v", out)
	}
	if db.EdgeCount() != 0 || db.NodeCount() != 1 {
		t.Fatalf("counts = %d nodes, %d edges", db.NodeCount(), db.EdgeCount())
	}
}

// ID blocks never overlap and start above IDs that already exist.
func TestRaftFSM_ReserveIDs(t *testing.T) {
	db := fsmOpen(t, "")
	defer db.Close()
	if _, err := db.AddNode(Props{"pre": true}); err != nil { // standalone data
		t.Fatal(err)
	}
	l := &logBuilder{t: t}
	l.add(OpReserveIDs, WALReserveIDs{Nodes: 100, Edges: 50})
	l.add(OpReserveIDs, WALReserveIDs{Nodes: 100, Edges: 50})
	res := db.ApplyRaftBatch(l.entries)
	if res[0].NodeIDStart != 2 || res[0].EdgeIDStart != 1 {
		t.Fatalf("first block = %d/%d", res[0].NodeIDStart, res[0].EdgeIDStart)
	}
	if res[1].NodeIDStart != 102 || res[1].EdgeIDStart != 51 {
		t.Fatalf("second block = %d/%d", res[1].NodeIDStart, res[1].EdgeIDStart)
	}
}

// An index with no entries yet must survive a restart; otherwise the
// restarted node stops indexing that property and diverges from its peers.
func TestRaftFSM_EmptyIndexSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	db := fsmOpen(t, dir)
	l := &logBuilder{t: t}
	l.add(OpCreateIndex, WALCreateIndex{PropName: "email"})
	l.add(OpCreateCompositeIndex, WALCreateCompositeIndex{PropNames: []string{"a", "b"}})
	db.ApplyRaftBatch(l.entries)
	db.Close()

	db = fsmOpen(t, dir)
	defer db.Close()
	l.add(OpAddNode, WALAddNode{ID: 1, Props: Props{"email": "x", "a": 1, "b": 2}})
	db.ApplyRaftBatch(l.entries[2:])
	if !db.HasIndex("email") {
		t.Fatal("index forgotten after restart")
	}
	nodes, err := db.FindByCompositeIndex(map[string]any{"a": 1, "b": 2})
	if err != nil || len(nodes) != 1 {
		t.Fatalf("composite lookup = %v, %v", nodes, err)
	}
}

func TestRaftFSM_RejectsMalformedCommands(t *testing.T) {
	db := fsmOpen(t, "")
	defer db.Close()
	res := db.ApplyRaftBatch([]RaftEntry{
		{Index: 1, Data: []byte("garbage")},
		{Index: 2, Data: mustCmd(t, OpCreateIndex, WALCreateIndex{PropName: "a"}, OpAddNode, WALAddNode{ID: 1})},
		{Index: 3, Data: mustCmd(t, OpAddNode, WALAddNode{ID: 1})},
	})
	if res[0].Err == nil || res[1].Err == nil || res[2].Err != nil {
		t.Fatalf("results: %v / %v / %v", res[0].Err, res[1].Err, res[2].Err)
	}
	if db.RaftAppliedIndex() != 3 {
		t.Fatalf("applied = %d", db.RaftAppliedIndex())
	}
}
