package graphdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

// A snapshot restored into another database reproduces the state exactly,
// including derived in-memory state (indexes, constraints, counts, applied
// index), and later log entries apply on top of it identically.
func TestRaftSnapshot_RestoreReproducesState(t *testing.T) {
	db, replica, l := raftPair(t)
	if err := db.CreateIndex("city"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateUniqueConstraint("User", "email"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		if _, err := db.Cypher(context.Background(), fmt.Sprintf(`CREATE (a:User {email: "u%d", city: "ist"})-[:R]->(b:Item {n: %d})`, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	sn, err := db.RaftSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, err := sn.WriteTo(&buf); err != nil {
		t.Fatal(err)
	}
	sn.Release()

	fresh := fsmOpen(t, "")
	defer fresh.Close()
	fresh.AddNode(Props{"junk": true}) // replaced entirely
	if err := fresh.RestoreRaftSnapshot(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}
	_, a, _ := db.StateChecksum()
	ap, b, _ := fresh.StateChecksum()
	if a != b || ap != db.RaftAppliedIndex() {
		t.Fatal("restored state differs")
	}
	if fresh.NodeCount() != 100 || fresh.EdgeCount() != 50 {
		t.Fatalf("restored counts %d/%d", fresh.NodeCount(), fresh.EdgeCount())
	}
	if n, _ := fresh.FindByProperty("city", "ist"); len(n) != 50 {
		t.Fatalf("restored index: %d", len(n))
	}
	// Continue the log on the restored node.
	l.replicas = append(l.replicas, fresh)
	if _, err := db.AddNodeWithLabels([]string{"User"}, Props{"email": "u1"}); !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("constraint: %v", err)
	}
	db.AddNode(Props{"after": 1})
	_, a, _ = db.StateChecksum()
	_, b, _ = fresh.StateChecksum()
	_, c, _ := replica.StateChecksum()
	if a != b || a != c {
		t.Fatal("diverged after restore")
	}
	if err := fresh.RestoreRaftSnapshot(bytes.NewReader([]byte("not a snapshot at all"))); !errors.Is(err, ErrBadSnapshot) {
		t.Fatalf("bad snapshot: %v", err)
	}
}

func TestMigrateToRaft_CopiesEverything(t *testing.T) {
	srcDir := t.TempDir()
	src, err := Open(srcDir, Options{ShardCount: 3, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	src.CreateIndex("k")
	src.CreateUniqueConstraint("P", "u")
	var ids []NodeID
	for i := 0; i < 12000; i++ { // > migrateBatch: several batches
		id, err := src.AddNodeWithLabels([]string{"P"}, Props{"u": i, "k": i % 7})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for i := 1; i < 6000; i++ {
		src.AddEdge(ids[i-1], ids[i], "N", Props{"i": i})
	}
	src.DeleteNode(ids[100]) // holes in the ID space survive
	wantNodes, wantEdges := src.NodeCount(), src.EdgeCount()
	src.Close()

	dstDir := filepath.Join(t.TempDir(), "dst")
	st, err := MigrateToRaft(srcDir, Options{}, dstDir)
	if err != nil {
		t.Fatal(err)
	}
	if st.Nodes != wantNodes || st.Edges != wantEdges || st.Shards != 3 {
		t.Fatalf("stats %+v, want %d nodes %d edges", st, wantNodes, wantEdges)
	}
	src, _ = Open(srcDir, Options{ShardCount: 3, NoSync: true})
	defer src.Close()
	dst, err := Open(dstDir, Options{ShardCount: 1, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	if !dst.RaftMigrated() || dst.NodeCount() != wantNodes || dst.EdgeCount() != wantEdges {
		t.Fatalf("dst: migrated=%v %d/%d", dst.RaftMigrated(), dst.NodeCount(), dst.EdgeCount())
	}
	for _, id := range []NodeID{ids[0], ids[5999], ids[11999]} {
		a, _ := src.GetNode(id)
		b, err := dst.GetNode(id)
		if err != nil || fmt.Sprint(a.Props, a.Labels) != fmt.Sprint(b.Props, b.Labels) {
			t.Fatalf("node %d: %v vs %v (%v)", id, a, b, err)
		}
	}
	if _, err := dst.GetNode(ids[100]); err == nil {
		t.Fatal("deleted node reappeared")
	}
	if n, _ := dst.FindByProperty("k", 3); len(n) != len(mustFind(t, src, "k", 3)) {
		t.Fatalf("index mismatch")
	}
	if !dst.HasUniqueConstraint("P", "u") {
		t.Fatal("constraint lost")
	}
	if _, err := MigrateToRaft(srcDir, Options{}, dstDir); err == nil {
		t.Fatal("migrated into a non-empty destination")
	}
}

func mustFind(t *testing.T, db *DB, k string, v any) []*Node {
	n, err := db.FindByProperty(k, v)
	if err != nil {
		t.Fatal(err)
	}
	return n
}
