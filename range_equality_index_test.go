package graphdb

import (
	"context"
	"fmt"
	"testing"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

func countBucketKeys(t *testing.T, db *DB, bucket []byte) int {
	t.Helper()
	n := 0
	if err := db.shards[0].view(func(tx *bolt.Tx) error {
		return tx.Bucket(bucket).ForEach(func(_, _ []byte) error {
			n++
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCreateIndexUsesRangeIndexOnlyAndEqualityStillWorks(t *testing.T) {
	db := testDB(t)
	for i := 0; i < 20; i++ {
		if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{
			"name": fmt.Sprintf("P_%d", i),
			"id":   int64(i),
			"age":  int64(20 + i%5),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CreateIndex("name"); err != nil {
		t.Fatal(err)
	}
	if eq := countBucketKeys(t, db, bucketIdxProp); eq != 0 {
		t.Fatalf("CreateIndex wrote %d equality entries, want 0 (range index serves equality)", eq)
	}
	if rng := countBucketKeys(t, db, bucketIdxRange); rng == 0 {
		t.Fatal("CreateIndex wrote no range entries")
	}
	got, err := db.FindByProperty("name", "P_7")
	if err != nil || len(got) != 1 || got[0].Props["name"] != "P_7" {
		t.Fatalf("FindByProperty after range-only CreateIndex = %v, err=%v", got, err)
	}
	// Updates and deletes must keep both range-backed equality and range scans correct.
	if err := db.UpdateNode(got[0].ID, Props{"name": "P_7_updated"}); err != nil {
		t.Fatal(err)
	}
	if found, _ := db.FindByProperty("name", "P_7"); len(found) != 0 {
		t.Fatalf("old name still found after update: %v", found)
	}
	if found, _ := db.FindByProperty("name", "P_7_updated"); len(found) != 1 {
		t.Fatalf("new name lookup = %v", found)
	}
	if err := db.DeleteNode(got[0].ID); err != nil {
		t.Fatal(err)
	}
	if found, _ := db.FindByProperty("name", "P_7_updated"); len(found) != 0 {
		t.Fatalf("deleted node still found: %v", found)
	}
	// Reopen must rediscover the index and find via range entries.
	dir := db.dir
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if !reopened.HasIndex("name") {
		t.Fatal("reopened DB lost name index")
	}
	got, err = reopened.FindByProperty("name", "P_3")
	if err != nil || len(got) != 1 || got[0].Props["id"] != int64(3) {
		t.Fatalf("reopened FindByProperty = %v, err=%v", got, err)
	}
}

func TestCreateIndexesBulkAPI(t *testing.T) {
	db := testDB(t)
	for i := 0; i < 30; i++ {
		if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{
			"name": fmt.Sprintf("B_%d", i),
			"age":  int64(i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CreateIndexes("name", "age", "name"); err != nil {
		t.Fatal(err)
	}
	for _, prop := range []string{"name", "age"} {
		if !db.HasIndex(prop) || !db.HasRangeIndex(prop) {
			t.Fatalf("CreateIndexes did not register %q", prop)
		}
	}
	got, err := db.FindByProperty("name", "B_9")
	if err != nil || len(got) != 1 || got[0].Props["age"] != int64(9) {
		t.Fatalf("FindByProperty name = %v, err=%v", got, err)
	}
	got, err = db.FindByProperty("age", int64(12))
	if err != nil || len(got) != 1 || got[0].Props["name"] != "B_12" {
		t.Fatalf("FindByProperty age = %v, err=%v", got, err)
	}
	rng, err := db.FindByRange("age", int64(5), int64(7), true, true)
	if err != nil || len(rng) != 3 {
		t.Fatalf("FindByRange = %v, err=%v", rng, err)
	}
	// Explicit nil properties are excluded from range equality lookups.
	if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "NilAge", "age": nil}); err != nil {
		t.Fatal(err)
	}
	got, err = db.FindByProperty("age", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range got {
		if n.Props["name"] == "B_0" {
			t.Fatalf("missing/nil property lookup semantics changed unexpectedly: %v", n)
		}
	}
	// Cypher planner still uses the index-backed equality path.
	res, err := db.Cypher(context.Background(), `MATCH (p:Person {name: "B_5"}) RETURN p.name`)
	if err != nil || len(res.Rows) != 1 || res.Rows[0]["p.name"] != "B_5" {
		t.Fatalf("Cypher point lookup = %v err=%v", res, err)
	}
}

// An index must not change which nodes match, whatever Go type a number was
// stored with.
func TestIndexedNumberLookupIgnoresGoType(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	if err := db.CreateIndex("k"); err != nil {
		t.Fatal(err)
	}
	values := []any{int(3), int8(3), int32(3), int64(3), uint16(3), uint64(3), float64(3), "3", int64(4), 3.5}
	for _, v := range values {
		if _, err := db.AddNodeWithLabels([]string{"L"}, Props{"k": v}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(when string) {
		t.Helper()
		for _, q := range []string{"MATCH (n:L {k: 3}) RETURN n.k", "MATCH (n:L) WHERE n.k = 3 RETURN n.k"} {
			res, err := db.Cypher(context.Background(), q)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Rows) != 7 {
				t.Errorf("%s: %s: %d rows, want 7: %v", when, q, len(res.Rows), res.Rows)
			}
		}
	}
	check("fresh")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(dir, DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	check("reopened")
}
