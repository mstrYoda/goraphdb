package graphdb

import (
	"errors"
	"fmt"
	"testing"
)

func TestCreateUniqueConstraint_BatchesWrites(t *testing.T) {
	db := testDB(t)
	const n = 400
	for i := 0; i < n; i++ {
		if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{
			"email": fmt.Sprintf("p%d@example.com", i),
			"name":  fmt.Sprintf("P%d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}

	for _, s := range db.shards {
		s.writeTxnCount.Store(0)
	}
	if err := db.CreateUniqueConstraint("Person", "email"); err != nil {
		t.Fatal(err)
	}
	writes := db.shards[0].writeTxnCount.Load()
	if writes > 5 {
		t.Fatalf("CreateUniqueConstraint used %d write transactions for %d unique entries; want batched (<=5)", writes, n)
	}

	node, err := db.FindByUniqueConstraint("Person", "email", "p42@example.com")
	if err != nil {
		t.Fatal(err)
	}
	if node == nil {
		t.Fatal("unique lookup failed after batched constraint build")
	}
	if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{"email": "p42@example.com"}); !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("expected unique violation, got %v", err)
	}
}

func TestAddNodeBatchWithLabels_IndexesAndConstraints(t *testing.T) {
	db := testDB(t)
	if err := db.CreateIndex("name"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIndex("age"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateUniqueConstraint("Person", "email"); err != nil {
		t.Fatal(err)
	}

	const n = 50
	propsList := make([]Props, n)
	for i := range propsList {
		propsList[i] = Props{
			"name":  fmt.Sprintf("Batch_%d", i),
			"email": fmt.Sprintf("b%d@example.com", i),
			"age":   int64(20 + i%10),
		}
	}

	ids, err := db.AddNodeBatchWithLabels([]string{"Person"}, propsList)
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != n {
		t.Fatalf("expected %d ids, got %d", n, len(ids))
	}

	labels, err := db.GetLabels(ids[7])
	if err != nil || len(labels) != 1 || labels[0] != "Person" {
		t.Fatalf("labels = %v, %v; want [Person]", labels, err)
	}

	byLabel, err := db.FindByLabel("Person")
	if err != nil || len(byLabel) != n {
		t.Fatalf("FindByLabel = %d nodes, %v; want %d", len(byLabel), err, n)
	}

	byName, err := db.FindByProperty("name", "Batch_7")
	if err != nil || len(byName) != 1 || byName[0].ID != ids[7] {
		t.Fatalf("equality index not maintained: %+v %v", byName, err)
	}

	byRange, err := db.FindByRange("age", int64(20), int64(21), true, true)
	if err != nil || len(byRange) != 10 {
		t.Fatalf("range index not maintained: got %d nodes, err %v; want 10", len(byRange), err)
	}

	byUnique, err := db.FindByUniqueConstraint("Person", "email", "b7@example.com")
	if err != nil || byUnique == nil || byUnique.ID != ids[7] {
		t.Fatalf("unique index not maintained: %+v %v", byUnique, err)
	}

	// Duplicate against an existing node must reject and leave no partial batch.
	before := db.NodeCount()
	_, err = db.AddNodeBatchWithLabels([]string{"Person"}, []Props{
		{"name": "Dup_1", "email": "dup1@example.com"},
		{"name": "Dup_2", "email": "b7@example.com"},
	})
	if !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("expected unique violation for existing duplicate, got %v", err)
	}
	if got := db.NodeCount(); got != before {
		t.Fatalf("node count changed after failed batch: %d -> %d", before, got)
	}
	if found, _ := db.FindByProperty("name", "Dup_1"); len(found) != 0 {
		t.Fatalf("failed batch partially committed nodes: %+v", found)
	}

	// Duplicate inside the same batch must also reject atomically.
	_, err = db.AddNodeBatchWithLabels([]string{"Person"}, []Props{
		{"name": "Internal_1", "email": "same@example.com"},
		{"name": "Internal_2", "email": "same@example.com"},
	})
	if !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("expected unique violation for in-batch duplicate, got %v", err)
	}
	if got := db.NodeCount(); got != before {
		t.Fatalf("node count changed after in-batch duplicate: %d -> %d", before, got)
	}
	if found, _ := db.FindByProperty("name", "Internal_1"); len(found) != 0 {
		t.Fatalf("in-batch duplicate partially committed nodes: %+v", found)
	}
}

func TestAddNodeBatchWithLabels_NoLabelsAndEmpty(t *testing.T) {
	db := testDB(t)
	ids, err := db.AddNodeBatchWithLabels(nil, nil)
	if err != nil || len(ids) != 0 {
		t.Fatalf("empty batch = %v, %v", ids, err)
	}

	ids, err = db.AddNodeBatchWithLabels(nil, []Props{{"name": "Plain"}, {"name": "Plain2"}})
	if err != nil || len(ids) != 2 {
		t.Fatalf("unlabeled batch = %v, %v", ids, err)
	}
	n, err := db.GetNode(ids[0])
	if err != nil || n.Props["name"] != "Plain" || len(n.Labels) != 0 {
		t.Fatalf("unexpected node %+v, %v", n, err)
	}
}

func TestAddNodeBatchWithLabels_MultiShard(t *testing.T) {
	opts := DefaultOptions()
	opts.ShardCount = 2
	db := testDB(t, opts)
	if err := db.CreateIndex("name"); err != nil {
		t.Fatal(err)
	}

	const n = 100
	propsList := make([]Props, n)
	for i := range propsList {
		propsList[i] = Props{"name": fmt.Sprintf("Multi_%d", i)}
	}
	ids, err := db.AddNodeBatchWithLabels([]string{"Person"}, propsList)
	if err != nil {
		t.Fatal(err)
	}
	if got := db.NodeCount(); got != n {
		t.Fatalf("NodeCount = %d, want %d", got, n)
	}
	byLabel, err := db.FindByLabel("Person")
	if err != nil || len(byLabel) != n {
		t.Fatalf("FindByLabel = %d, %v; want %d", len(byLabel), err, n)
	}
	for i := 0; i < n; i += 17 {
		found, err := db.FindByProperty("name", fmt.Sprintf("Multi_%d", i))
		if err != nil || len(found) != 1 || found[0].ID != ids[i] {
			t.Fatalf("lookup Multi_%d = %+v, %v", i, found, err)
		}
	}
}

func TestTxAddNodeBatchWithLabels(t *testing.T) {
	db := testDB(t)
	if err := db.CreateIndex("name"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIndex("age"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateUniqueConstraint("Person", "email"); err != nil {
		t.Fatal(err)
	}

	propsList := []Props{
		{"name": "Tx_1", "email": "tx1@example.com", "age": int64(30)},
		{"name": "Tx_2", "email": "tx2@example.com", "age": int64(31)},
		{"name": "Tx_3", "email": "tx3@example.com", "age": int64(32)},
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	ids, err := tx.AddNodeBatchWithLabels([]string{"Person"}, propsList)
	if err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if len(ids) != len(propsList) {
		tx.Rollback()
		t.Fatalf("ids = %v", ids)
	}
	seenNode, err := tx.GetNode(ids[1])
	if err != nil || seenNode.Props["name"] != "Tx_2" || len(seenNode.Labels) != 1 || seenNode.Labels[0] != "Person" {
		tx.Rollback()
		t.Fatalf("read-your-writes failed: %+v %v", seenNode, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	byName, err := db.FindByProperty("name", "Tx_2")
	if err != nil || len(byName) != 1 || byName[0].ID != ids[1] {
		t.Fatalf("committed equality lookup = %+v, %v", byName, err)
	}
	byRange, err := db.FindByRange("age", int64(30), int64(32), true, true)
	if err != nil || len(byRange) != 3 {
		t.Fatalf("committed range lookup = %d, %v", len(byRange), err)
	}
	if u, err := db.FindByUniqueConstraint("Person", "email", "tx2@example.com"); err != nil || u == nil || u.ID != ids[1] {
		t.Fatalf("committed unique lookup = %+v, %v", u, err)
	}

	// Rollback discards the whole batch.
	before := db.NodeCount()
	tx2, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.AddNodeBatchWithLabels([]string{"Person"}, []Props{
		{"name": "Gone", "email": "gone@example.com", "age": int64(99)},
	}); err != nil {
		tx2.Rollback()
		t.Fatal(err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := db.NodeCount(); got != before {
		t.Fatalf("rollback changed node count: %d -> %d", before, got)
	}
	if found, _ := db.FindByProperty("name", "Gone"); len(found) != 0 {
		t.Fatalf("rolled-back node visible: %+v", found)
	}

	// Duplicate inside a Tx fails; rollback leaves nothing behind.
	tx3, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx3.AddNodeBatchWithLabels([]string{"Person"}, []Props{
		{"name": "Conflict_1", "email": "tx1@example.com", "age": int64(40)},
		{"name": "Conflict_2", "email": "tx9@example.com", "age": int64(41)},
	})
	if !errors.Is(err, ErrUniqueConstraintViolation) {
		tx3.Rollback()
		t.Fatalf("expected unique violation in tx batch, got %v", err)
	}
	tx3.Rollback()
	if got := db.NodeCount(); got != before {
		t.Fatalf("failed tx changed node count: %d -> %d", before, got)
	}
}
