package graphdb

import (
	"context"
	"errors"
	"testing"
)

func TestCypherBatchStandaloneSingleCommitAndResults(t *testing.T) {
	db := testDB(t)
	db.primaryShard().writeTxnCount.Store(0)
	results, err := db.CypherBatch(context.Background(), []string{
		`CREATE (a:Batch {name: "A"}) RETURN a.name`,
		`CREATE (b:Batch {name: "B"}) RETURN b.name`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0].Rows[0]["a.name"] != "A" || results[1].Rows[0]["b.name"] != "B" {
		t.Fatalf("results = %+v", results)
	}
	if txns := db.primaryShard().writeTxnCount.Load(); txns != 1 {
		t.Fatalf("CypherBatch used %d write transactions, want 1", txns)
	}
	if db.NodeCount() != 2 {
		t.Fatalf("node count = %d, want 2", db.NodeCount())
	}
	nodes, err := db.FindByLabel("Batch")
	if err != nil || len(nodes) != 2 {
		t.Fatalf("FindByLabel = %d nodes, err=%v", len(nodes), err)
	}
}

func TestCypherBatchAtomicRollbackOnError(t *testing.T) {
	db := testDB(t)
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
	_, err := db.CypherBatch(context.Background(), []string{
		`CREATE (a:Person {name: "Branch"}) RETURN a.name`,
		`CREATE (b:Person {name: "Branch"}) RETURN b.name`,
	})
	if !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("duplicate batch err = %v, want unique violation", err)
	}
	// Failed commit must not publish the first query's node.
	if db.NodeCount() != 0 {
		t.Fatalf("node count after rollback = %d, want 0", db.NodeCount())
	}
	if n, _ := db.FindByUniqueConstraint("Person", "name", "Branch"); n != nil {
		t.Fatalf("rolled-back node visible: %v", n)
	}

	// Parse error on a later query also prevents commit.
	_, err = db.CypherBatch(context.Background(), []string{
		`CREATE (a:Person {name: "ParseRollback"}) RETURN a.name`,
		`MATCH (p:Person RETURN p`,
	})
	if err == nil {
		t.Fatal("expected parse error")
	}
	if db.NodeCount() != 0 {
		t.Fatalf("node count after parse error = %d, want 0", db.NodeCount())
	}
}

func TestCypherBatchMixedReadsAndCommit(t *testing.T) {
	db := testDB(t)
	results, err := db.CypherBatch(context.Background(), []string{
		`CREATE (a:Person {name: "Mixed"}) RETURN a.name`,
		`MATCH (p:Person {name: "Mixed"}) RETURN p.name`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || len(results[0].Rows) != 1 {
		t.Fatalf("batch results = %+v", results)
	}
	if n, _ := db.FindByUniqueConstraint("Person", "name", "Mixed"); n != nil {
		t.Fatalf("no unique constraint expected, got %v", n)
	}
	if nodes, _ := db.FindByLabel("Person"); len(nodes) != 1 || nodes[0].Props["name"] != "Mixed" {
		t.Fatalf("committed nodes = %v", nodes)
	}
}
