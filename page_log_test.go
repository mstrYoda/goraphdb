package graphdb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	upstream "go.etcd.io/bbolt"
)

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(src, "*"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, filepath.Base(f)), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
}

// TestPageLogFileCompatibility: files of older versions open, files closed by
// this version open in older versions (upstream bbolt), and a file that still
// needs its page log is refused by them instead of being misread.
func TestPageLogFileCompatibility(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	file := filepath.Join(dir, "shard_0000.db")
	openUpstream := func(path string) (*upstream.DB, error) {
		return upstream.Open(path, 0600, &upstream.Options{NoFreelistSync: true, Timeout: time.Second})
	}

	// Written by an older version.
	old, err := openUpstream(file)
	if err != nil {
		t.Fatal(err)
	}
	err = old.Update(func(tx *upstream.Tx) error {
		b, err := tx.CreateBucket([]byte("from_old_version"))
		if err != nil {
			return err
		}
		return b.Put([]byte("k"), []byte("v"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := Open(dir, Options{Durability: DurabilityStrict})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		if _, err := db.CypherWithParams(ctx, "CREATE (n:P {i: $i}) RETURN n", map[string]any{"i": i}); err != nil {
			t.Fatal(err)
		}
	}

	// The state a killed process leaves behind.
	crashed := t.TempDir()
	copyDir(t, dir, crashed)
	if u, err := openUpstream(filepath.Join(crashed, "shard_0000.db")); err == nil {
		u.Close()
		t.Fatal("upstream bbolt opened a file that needs its page log")
	}
	for _, readOnly := range []bool{true, false} {
		c, err := Open(crashed, Options{Durability: DurabilityStrict, ReadOnly: readOnly})
		if err != nil {
			t.Fatalf("open after crash (read only %v): %v", readOnly, err)
		}
		if n := c.NodeCount(); n != 50 {
			t.Fatalf("after crash (read only %v): %d nodes, want 50", readOnly, n)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if left, _ := filepath.Glob(file + "-log*"); len(left) != 0 {
		t.Fatalf("log files left after close: %v", left)
	}
	u, err := openUpstream(file)
	if err != nil {
		t.Fatalf("upstream bbolt cannot open a closed file: %v", err)
	}
	defer u.Close()
	err = u.View(func(tx *upstream.Tx) error {
		if n := tx.Bucket(bucketNodes).Stats().KeyN; n != 50 {
			return fmt.Errorf("%d nodes, want 50", n)
		}
		if v := tx.Bucket([]byte("from_old_version")).Get([]byte("k")); string(v) != "v" {
			return fmt.Errorf("old data is %q", v)
		}
		for e := range tx.Check() {
			return e
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestPageLogCompaction: compaction swaps the file while the log is in use.
func TestPageLogCompaction(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Open(dir, Options{Durability: DurabilityStrict})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for round := 1; round <= 3; round++ {
		for i := 0; i < 20; i++ {
			if _, err := db.Cypher(ctx, "CREATE (n:P) RETURN n"); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := db.Compact(); err != nil {
			t.Fatal(err)
		}
		crashed := t.TempDir()
		copyDir(t, dir, crashed)
		c, err := Open(crashed, Options{Durability: DurabilityStrict})
		if err != nil {
			t.Fatal(err)
		}
		if n := c.NodeCount(); n != uint64(round*20) {
			t.Fatalf("round %d: %d nodes", round, n)
		}
		c.Close()
	}
}
