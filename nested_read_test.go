package graphdb

import (
	"context"
	"fmt"
	"testing"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// Reads may run inside other reads: a ForEachNode callback that queries, an
// open stream iterator, a multi-stage MATCH. Nothing that happens to the file
// meanwhile may deadlock them.
func TestNestedReadsDoNotDeadlock(t *testing.T) {
	setup := func(t *testing.T) *DB {
		db, err := Open(t.TempDir(), Options{Durability: DurabilityStrict, MmapSize: 1 << 16})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			if _, err := db.AddNodeWithLabels([]string{"L"}, Props{"i": i}); err != nil {
				t.Fatal(err)
			}
		}
		return db
	}
	ctx := context.Background()
	for name, change := range map[string]func(db *DB) error{
		"compaction": func(db *DB) error { _, err := db.Compact(); return err },
		"file growth": func(db *DB) error {
			for i := 0; i < 20; i++ {
				if _, err := db.AddNode(Props{"big": string(make([]byte, 200<<10))}); err != nil {
					return err
				}
			}
			return nil
		},
		"close": func(db *DB) error { return db.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			db := setup(t)
			finished := make(chan error, 2)
			go func() {
				first := true
				finished <- db.ForEachNode(func(n *Node) error {
					if !first {
						return nil
					}
					first = false
					go func() { finished <- change(db) }()
					time.Sleep(300 * time.Millisecond) // let it reach the point where it waits
					it, err := db.CypherStream(ctx, "MATCH (n:L) RETURN n.i")
					if err == nil {
						for it.Next() {
						}
						err = it.Err()
						it.Close()
					}
					if err != nil && name != "close" {
						return fmt.Errorf("nested read: %w", err)
					}
					return nil
				})
			}()
			for i := 0; i < 2; i++ {
				select {
				case err := <-finished:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("deadlock")
				}
			}
			if name == "close" {
				return
			}
			if _, err := db.AddNode(Props{"after": true}); err != nil {
				t.Fatal(err)
			}
			if err := db.shards[0].view(func(tx *bolt.Tx) error {
				for e := range tx.Check() {
					return e
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
