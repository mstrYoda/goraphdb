package graphdb

import (
	"context"
	"path/filepath"
	"testing"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// A database written before range indexes existed has only bucketIdxProp
// entries and no schema marker/keys. Opening it must rediscover the legacy
// equality index, return correct lookups, and allow an explicit upgrade via
// CreateIndex without losing data.
func TestLegacyEqualityIndexDatabaseCompatibility(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "legacy")
	db, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	id, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "LegacyAlice", "age": int64(30)})
	if err != nil {
		t.Fatal(err)
	}
	shardPath := db.primaryShard().path
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate an old-format database: no schema marker, only a legacy
	// equality index entry in bucketIdxProp.
	raw, err := bolt.Open(shardPath, 0600, &bolt.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Update(func(tx *bolt.Tx) error {
		if sb := tx.Bucket(bucketSchema); sb != nil {
			if err := sb.Delete(schemaMarker); err != nil {
				return err
			}
		}
		idx := tx.Bucket(bucketIdxProp)
		return idx.Put(appendIndexKeyValue(nil, "name", "LegacyAlice", id), nil)
	}); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	if !db.HasIndex("name") || db.HasRangeIndex("name") {
		t.Fatalf("legacy discovery: HasIndex=%v HasRangeIndex=%v, want true/false",
			db.HasIndex("name"), db.HasRangeIndex("name"))
	}
	got, err := db.FindByProperty("name", "LegacyAlice")
	if err != nil || len(got) != 1 || got[0].ID != id {
		t.Fatalf("legacy FindByProperty = %v, err=%v", got, err)
	}
	res, err := db.Cypher(context.Background(), `MATCH (p:Person {name: "LegacyAlice"}) RETURN p.age`)
	if err != nil || len(res.Rows) != 1 || res.Rows[0]["p.age"] != int64(30) {
		t.Fatalf("legacy Cypher lookup = %v, err=%v", res, err)
	}

	// Upgrade by rebuilding the index with the current range format.
	if err := db.CreateIndex("name"); err != nil {
		t.Fatal(err)
	}
	if !db.HasRangeIndex("name") {
		t.Fatal("upgrade did not register range index")
	}
	got, err = db.FindByProperty("name", "LegacyAlice")
	if err != nil || len(got) != 1 || got[0].ID != id {
		t.Fatalf("upgraded FindByProperty = %v, err=%v", got, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if !db.HasRangeIndex("name") {
		t.Fatal("reopened upgraded DB lost range index")
	}
	got, err = db.FindByProperty("name", "LegacyAlice")
	if err != nil || len(got) != 1 || got[0].ID != id {
		t.Fatalf("reopened upgraded lookup = %v, err=%v", got, err)
	}
}
