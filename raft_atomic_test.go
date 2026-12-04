package graphdb

import (
	"context"
	"errors"
	"testing"
)

// dataCommands counts the log entries that are not ID reservations.
func dataCommands(t *testing.T, l *localLog) int {
	t.Helper()
	n := 0
	for _, e := range l.entries {
		cmd, err := decodeRaftCommand(e.Data)
		if err != nil {
			t.Fatal(err)
		}
		if cmd.Ops[0].Type != OpReserveIDs {
			n++
		}
	}
	return n
}

func sameState(t *testing.T, a, b *DB) {
	t.Helper()
	_, x, _ := a.StateChecksum()
	_, y, _ := b.StateChecksum()
	if x != y {
		t.Fatal("leader and replica diverged")
	}
}

func TestRaftTx_CommitIsOneCommand(t *testing.T) {
	db, replica, l := raftPair(t)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	a, _ := tx.AddNodeWithLabels([]string{"User"}, Props{"name": "a"})
	b, _ := tx.AddNode(Props{"name": "b"})
	if _, err := tx.AddEdge(a, b, "KNOWS", nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.UpdateNode(b, Props{"age": 3}); err != nil {
		t.Fatal(err)
	}
	if err := tx.AddLabel(b, "Admin"); err != nil {
		t.Fatal(err)
	}
	// The transaction reads its own writes; the database does not see them yet.
	n, err := tx.GetNode(b)
	if err != nil || n.Props["age"] != 3 || n.Props["name"] != "b" || len(n.Labels) != 1 {
		t.Fatalf("tx view of b: %+v %v", n, err)
	}
	if db.NodeCount() != 0 {
		t.Fatal("buffered transaction is visible before commit")
	}
	before := dataCommands(t, l)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := dataCommands(t, l) - before; got != 1 {
		t.Fatalf("commit proposed %d commands, want 1", got)
	}
	if db.NodeCount() != 2 || db.EdgeCount() != 1 || replica.NodeCount() != 2 {
		t.Fatalf("after commit: leader %d/%d replica %d", db.NodeCount(), db.EdgeCount(), replica.NodeCount())
	}
	if nb, _ := replica.GetNode(b); nb.Props["age"] == nil || len(nb.Labels) != 1 {
		t.Fatalf("replica b = %+v", nb)
	}
	sameState(t, db, replica)
}

func TestRaftTx_RollbackAppliesNothing(t *testing.T) {
	db, replica, l := raftPair(t)
	tx, _ := db.Begin()
	tx.AddNode(Props{"x": 1})
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("commit after rollback succeeded")
	}
	if db.NodeCount() != 0 || replica.NodeCount() != 0 || dataCommands(t, l) != 0 {
		t.Fatal("rolled back transaction left data")
	}
}

// A transaction whose commit is rejected by the state machine (a unique
// value was taken after the Tx read it) applies nothing — not even its
// earlier, valid operations.
func TestRaftTx_ConflictAppliesNothing(t *testing.T) {
	db, replica, _ := raftPair(t)
	if err := db.CreateUniqueConstraint("User", "email"); err != nil {
		t.Fatal(err)
	}
	keep, _ := db.AddNode(Props{"name": "keep"})

	tx, _ := db.Begin()
	if _, err := tx.AddNode(Props{"name": "first"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.UpdateNode(keep, Props{"touched": true}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.AddNodeWithLabels([]string{"User"}, Props{"email": "x@y"}); err != nil {
		t.Fatal(err)
	}
	// Concurrent writer takes the email first.
	if _, err := db.AddNodeWithLabels([]string{"User"}, Props{"email": "x@y"}); err != nil {
		t.Fatal(err)
	}
	err := tx.Commit()
	if !errors.Is(err, ErrTxConflict) || !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("commit: %v", err)
	}
	if db.NodeCount() != 2 {
		t.Fatalf("leader has %d nodes, want 2 (keep + concurrent)", db.NodeCount())
	}
	if n, _ := db.GetNode(keep); n.Props["touched"] != nil {
		t.Fatal("earlier op of a rejected transaction was applied")
	}
	sameState(t, db, replica)
}

func TestRaftTx_DeletedEndpointConflict(t *testing.T) {
	db, replica, _ := raftPair(t)
	a, _ := db.AddNode(Props{"n": "a"})
	b, _ := db.AddNode(Props{"n": "b"})
	tx, _ := db.Begin()
	c, _ := tx.AddNode(Props{"n": "c"})
	if _, err := tx.AddEdge(a, b, "R", nil); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteNode(b); err != nil { // concurrent delete
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("commit: %v", err)
	}
	if _, err := db.GetNode(c); err == nil {
		t.Fatal("node from rejected transaction exists")
	}
	if db.EdgeCount() != 0 {
		t.Fatal("edge from rejected transaction exists")
	}
	sameState(t, db, replica)
}

// A Cypher write query is one command: if any part fails, nothing exists.
func TestRaftCypher_CreateIsAtomic(t *testing.T) {
	db, replica, l := raftPair(t)
	ctx := context.Background()
	if err := db.CreateUniqueConstraint("User", "email"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Cypher(ctx, `CREATE (u:User {email: "taken"})`); err != nil {
		t.Fatal(err)
	}
	before := dataCommands(t, l)
	_, err := db.Cypher(ctx, `CREATE (a:Person {name: "a"})-[:KNOWS]->(b:User {email: "taken"})`)
	if !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("expected unique violation, got %v", err)
	}
	if db.NodeCount() != 1 || db.EdgeCount() != 0 || replica.NodeCount() != 1 {
		t.Fatalf("failed CREATE left data: leader %d nodes %d edges, replica %d nodes",
			db.NodeCount(), db.EdgeCount(), replica.NodeCount())
	}

	res, err := db.Cypher(ctx, `CREATE (a:Person {name: "a"})-[r:KNOWS]->(b:Person {name: "b"}) RETURN a, r, b`)
	if err != nil {
		t.Fatal(err)
	}
	if got := dataCommands(t, l) - before; got != 2 { // rejected + this one
		t.Fatalf("%d commands for two CREATE queries, want 2", got)
	}
	row := res.Rows[0]
	if row["a"].(*Node).Props["name"] != "a" || row["r"].(*Edge).Label != "KNOWS" {
		t.Fatalf("RETURN row = %v", row)
	}
	if db.NodeCount() != 3 || db.EdgeCount() != 1 {
		t.Fatalf("counts %d/%d", db.NodeCount(), db.EdgeCount())
	}
	sameState(t, db, replica)
}

func TestRaftCypher_SetIsAtomic(t *testing.T) {
	db, replica, _ := raftPair(t)
	ctx := context.Background()
	if err := db.CreateUniqueConstraint("User", "email"); err != nil {
		t.Fatal(err)
	}
	for _, e := range []string{"a", "b"} {
		if _, err := db.AddNodeWithLabels([]string{"User"}, Props{"email": e, "v": 0}); err != nil {
			t.Fatal(err)
		}
	}
	// Both rows get v=1, then both get the same email: the second clashes,
	// so neither v nor email changes anywhere.
	_, err := db.Cypher(ctx, `MATCH (u:User) SET u.v = 1, u.email = "same" RETURN u`)
	if !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("expected unique violation, got %v", err)
	}
	nodes, _ := db.FindByLabel("User")
	for _, n := range nodes {
		if n.Props["v"] != int8(0) && n.Props["v"] != 0 && n.Props["v"] != int64(0) {
			t.Fatalf("partial SET applied: %v", n.Props)
		}
	}
	if _, err := db.Cypher(ctx, `MATCH (u:User) SET u.v = 2 RETURN u`); err != nil {
		t.Fatal(err)
	}
	sameState(t, db, replica)
}

func TestRaftCypher_DeleteNodesAndEdges(t *testing.T) {
	db, replica, _ := raftPair(t)
	ctx := context.Background()
	if _, err := db.Cypher(ctx, `CREATE (a:T {n: 1})-[:R]->(b:T {n: 2})`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Cypher(ctx, `CREATE (c:T {n: 3})`); err != nil {
		t.Fatal(err)
	}
	// a and r are deleted, b too; deleting r after its endpoint is a no-op.
	if _, err := db.Cypher(ctx, `MATCH (a:T)-[r:R]->(b:T) DELETE a, r, b RETURN a, r, b`); err != nil {
		t.Fatal(err)
	}
	if db.NodeCount() != 1 || db.EdgeCount() != 0 {
		t.Fatalf("counts %d/%d, want 1/0", db.NodeCount(), db.EdgeCount())
	}
	if _, err := db.Cypher(ctx, `MERGE (x:T {n: 9}) ON CREATE SET x.fresh = true RETURN x`); err != nil {
		t.Fatal(err)
	}
	if n, _ := db.FindByLabel("T"); len(n) != 2 {
		t.Fatalf("MERGE: %d T nodes", len(n))
	}
	sameState(t, db, replica)
}

// The same Cypher statements outside Raft mode keep working.
func TestCypher_DeleteDedupStandalone(t *testing.T) {
	db := fsmOpen(t, "")
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Cypher(ctx, `CREATE (a:T {n: 1})-[:R]->(b:T {n: 2})`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Cypher(ctx, `MATCH (a:T)-[r:R]->(b:T) DELETE a, r, b RETURN a, r, b`); err != nil {
		t.Fatal(err)
	}
	if db.NodeCount() != 0 || db.EdgeCount() != 0 {
		t.Fatalf("counts %d/%d", db.NodeCount(), db.EdgeCount())
	}
}
