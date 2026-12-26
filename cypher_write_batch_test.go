package graphdb

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestStandaloneCypherCreateBatchesSingleTransaction(t *testing.T) {
	db := testDB(t)
	db.primaryShard().writeTxnCount.Store(0)

	res, err := db.Cypher(context.Background(),
		`CREATE (a:T {n: 1})-[:R {w: 2}]->(b:T {n: 2}) RETURN a.n, b.n`)
	if err != nil {
		t.Fatalf("CREATE failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["a.n"] != int64(1) || res.Rows[0]["b.n"] != int64(2) {
		t.Fatalf("CREATE rows = %v", res.Rows)
	}
	if txns := db.primaryShard().writeTxnCount.Load(); txns != 1 {
		t.Fatalf("CREATE used %d write transactions, want 1 (single atomic batch)", txns)
	}
	if db.NodeCount() != 2 || db.EdgeCount() != 1 {
		t.Fatalf("counts = %d nodes / %d edges, want 2/1", db.NodeCount(), db.EdgeCount())
	}
	edges, err := db.OutEdges(1)
	if err != nil || len(edges) != 1 || edges[0].Props["w"] != int64(2) {
		t.Fatalf("created edge = %+v, err %v", edges, err)
	}
}

func TestStandaloneCypherDeleteBatchesSingleTransaction(t *testing.T) {
	db := testDB(t)
	ids := make([]NodeID, 10)
	for i := range ids {
		id, err := db.AddNodeWithLabels([]string{"Del"}, Props{"i": int64(i)})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	for i := 0; i+1 < len(ids); i++ {
		if _, err := db.AddEdge(ids[i], ids[i+1], "R", nil); err != nil {
			t.Fatal(err)
		}
	}
	db.primaryShard().writeTxnCount.Store(0)

	res, err := db.Cypher(context.Background(), `MATCH (n:Del) DETACH DELETE n RETURN 1`)
	if err != nil {
		t.Fatalf("DELETE failed: %v", err)
	}
	if len(res.Rows) != len(ids) {
		t.Fatalf("DELETE rows = %d, want %d", len(res.Rows), len(ids))
	}
	if txns := db.primaryShard().writeTxnCount.Load(); txns != 1 {
		t.Fatalf("DELETE used %d write transactions, want 1", txns)
	}
	if db.NodeCount() != 0 || db.EdgeCount() != 0 {
		t.Fatalf("counts after delete = %d nodes / %d edges, want 0/0", db.NodeCount(), db.EdgeCount())
	}
}

func TestStandaloneCypherCreateAtomicOnUniqueViolation(t *testing.T) {
	db := testDB(t)
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
	_, err := db.Cypher(context.Background(),
		`CREATE (a:Person {name: "Dup"}), (b:Person {name: "Dup"})`)
	if !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("duplicate CREATE error = %v, want ErrUniqueConstraintViolation", err)
	}
	if db.NodeCount() != 0 {
		t.Fatalf("partial CREATE committed %d node(s)", db.NodeCount())
	}
}

func TestStandaloneCypherSetAtomicOnUniqueViolation(t *testing.T) {
	db := testDB(t)
	if err := db.CreateUniqueConstraint("User", "email"); err != nil {
		t.Fatal(err)
	}
	for i, email := range []string{"a@x", "b@x"} {
		if _, err := db.AddNodeWithLabels([]string{"User"}, Props{
			"name":  fmt.Sprintf("U%d", i),
			"email": email,
		}); err != nil {
			t.Fatal(err)
		}
	}
	_, err := db.Cypher(context.Background(),
		`MATCH (u:User) SET u.email = "same" RETURN u.name`)
	if !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("duplicate SET error = %v, want ErrUniqueConstraintViolation", err)
	}
	nodes, err := db.FindByLabel("User")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		if n.Props["email"] == "same" {
			t.Fatalf("partial SET committed: %+v", n.Props)
		}
	}
}

func TestStandaloneCypherDeleteNodeAndEdgeSameQuery(t *testing.T) {
	db := testDB(t)
	_, err := db.Cypher(context.Background(), `CREATE (a:T {n: 1})-[:R]->(b:T {n: 2})`)
	if err != nil {
		t.Fatal(err)
	}
	db.primaryShard().writeTxnCount.Store(0)
	if _, err := db.Cypher(context.Background(),
		`MATCH (a:T)-[r:R]->(b:T) DETACH DELETE a, r, b RETURN 1`); err != nil {
		t.Fatalf("DELETE node+edge failed: %v", err)
	}
	if txns := db.primaryShard().writeTxnCount.Load(); txns != 1 {
		t.Fatalf("DELETE node+edge used %d write transactions, want 1", txns)
	}
	if db.NodeCount() != 0 || db.EdgeCount() != 0 {
		t.Fatalf("counts = %d/%d, want 0/0", db.NodeCount(), db.EdgeCount())
	}
}
