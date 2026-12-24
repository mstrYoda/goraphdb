package graphdb

import (
	"fmt"
	"os"
	"path/filepath"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// ---------------------------------------------------------------------------
// Migration to Raft replication (design 0001 §10, P4)
//
// Raft mode keeps one bbolt file per node and needs every byte of data to be
// described by the Raft log or a Raft snapshot. MigrateToRaft converts an
// existing database (any shard count, WAL or standalone) into such a file:
// schema first, then every node and edge with its original ID. The result is
// marked as migrated, which lets a Raft cluster start on it; the cluster must
// take a snapshot (and drop the log before it) before other nodes join, so
// that they receive the data as a snapshot. graphdb-ui -migrate-to-raft does
// all of this.
// ---------------------------------------------------------------------------

var metaRaftMigrated = []byte("raft_migrated")

// MigrationStats describes what MigrateToRaft copied.
type MigrationStats struct {
	Shards           int    `json:"shards"`
	Nodes            uint64 `json:"nodes"`
	Edges            uint64 `json:"edges"`
	Indexes          int    `json:"indexes"`
	CompositeIndexes int    `json:"composite_indexes"`
	Constraints      int    `json:"constraints"`
}

// DetectShardCount returns how many shard files a database directory holds.
func DetectShardCount(dir string) (int, error) {
	m, err := filepath.Glob(filepath.Join(dir, "shard_*.db"))
	if err != nil {
		return 0, err
	}
	return len(m), nil
}

// RaftMigrated reports whether the database was produced by MigrateToRaft.
func (db *DB) RaftMigrated() bool {
	migrated := false
	_ = db.shards[0].view(func(tx *bolt.Tx) error {
		migrated = tx.Bucket(bucketMeta).Get(metaRaftMigrated) != nil
		return nil
	})
	return migrated
}

const migrateBatch = 5000

// MigrateToRaft copies the database in srcDir into a new database in dstDir
// (which must not exist or be empty) that a Raft cluster can start on. The
// source must not be in use. The source is opened with srcOpts; its shard
// count is detected if srcOpts.ShardCount is 0.
func MigrateToRaft(srcDir string, srcOpts Options, dstDir string) (MigrationStats, error) {
	var st MigrationStats
	if srcOpts.ShardCount == 0 {
		n, err := DetectShardCount(srcDir)
		if err != nil {
			return st, err
		}
		if n == 0 {
			return st, fmt.Errorf("graphdb: migrate: no shard files in %s", srcDir)
		}
		srcOpts.ShardCount = n
	}
	srcOpts.EnableWAL = false // read the data files only
	srcOpts.CompactionInterval = 0
	if entries, err := os.ReadDir(dstDir); err == nil && len(entries) > 0 {
		return st, fmt.Errorf("graphdb: migrate: destination %s is not empty", dstDir)
	}

	src, err := Open(srcDir, srcOpts)
	if err != nil {
		return st, fmt.Errorf("graphdb: migrate: open source: %w", err)
	}
	defer src.Close()
	dst, err := Open(dstDir, Options{ShardCount: 1, NoSync: true, Logger: srcOpts.Logger})
	if err != nil {
		return st, fmt.Errorf("graphdb: migrate: open destination: %w", err)
	}
	defer dst.Close()
	st.Shards = len(src.shards)

	// Schema first, so that copying maintains the indexes and checks the
	// unique constraints.
	for _, p := range src.ListIndexes() {
		if err := dst.importTx(func(f *fsmApply) error { return f.createIndex(p) }); err != nil {
			return st, fmt.Errorf("graphdb: migrate: index %q: %w", p, err)
		}
		st.Indexes++
	}
	for _, props := range src.ListCompositeIndexes() {
		if err := dst.importTx(func(f *fsmApply) error { return f.createCompositeIndex(props) }); err != nil {
			return st, fmt.Errorf("graphdb: migrate: composite index %v: %w", props, err)
		}
		st.CompositeIndexes++
	}
	for _, uc := range src.ListUniqueConstraints() {
		if err := dst.importTx(func(f *fsmApply) error { return f.createUniqueConstraint(uc.Label, uc.Property) }); err != nil {
			return st, fmt.Errorf("graphdb: migrate: constraint %s.%s: %w", uc.Label, uc.Property, err)
		}
		st.Constraints++
	}

	// Nodes, then edges (their endpoints must exist), in batches.
	for _, s := range src.shards {
		n, err := copyBucket(s, bucketNodes, dst, func(f *fsmApply, tx *bolt.Tx, k, v []byte) error {
			id := decodeNodeID(k)
			props, err := decodeProps(v)
			if err != nil {
				return fmt.Errorf("node %d: %w", id, err)
			}
			return f.addNode(id, loadLabels(tx, id), props)
		})
		st.Nodes += n
		if err != nil {
			return st, fmt.Errorf("graphdb: migrate: nodes: %w", err)
		}
	}
	for _, s := range src.shards {
		_, err := copyBucket(s, bucketVectors, dst, func(f *fsmApply, _ *bolt.Tx, k, v []byte) error {
			if len(k) <= 9 {
				return fmt.Errorf("damaged key %x", k)
			}
			return setVectorInTx(f.tx, decodeNodeID(k[len(k)-8:]), string(k[:len(k)-9]), v)
		})
		if err != nil {
			return st, fmt.Errorf("graphdb: migrate: vectors: %w", err)
		}
	}
	for _, s := range src.shards {
		n, err := copyBucket(s, bucketEdges, dst, func(f *fsmApply, _ *bolt.Tx, k, v []byte) error {
			e, err := decodeEdge(v)
			if err != nil {
				return fmt.Errorf("edge %d: %w", decodeUint64(k), err)
			}
			return f.addEdge(e)
		})
		st.Edges += n
		if err != nil {
			return st, fmt.Errorf("graphdb: migrate: edges: %w", err)
		}
	}

	if err := dst.importTx(func(f *fsmApply) error {
		return f.tx.Bucket(bucketMeta).Put(metaRaftMigrated, []byte{1})
	}); err != nil {
		return st, err
	}
	if got := dst.NodeCount(); got != st.Nodes {
		return st, fmt.Errorf("graphdb: migrate: copied %d nodes but destination has %d", st.Nodes, got)
	}
	if got := dst.EdgeCount(); got != st.Edges {
		return st, fmt.Errorf("graphdb: migrate: copied %d edges but destination has %d", st.Edges, got)
	}
	if err := dst.shards[0].bdb().Sync(); err != nil {
		return st, err
	}
	return st, nil
}

// copyBucket feeds every key of a source bucket to fn, committing to dst
// every migrateBatch keys.
func copyBucket(s *shard, bucket []byte, dst *DB, fn func(f *fsmApply, tx *bolt.Tx, k, v []byte) error) (uint64, error) {
	var n uint64
	var after []byte
	for {
		done := true
		err := s.view(func(stx *bolt.Tx) error {
			c := stx.Bucket(bucket).Cursor()
			k, v := c.First()
			if after != nil {
				k, v = c.Seek(after)
				if k != nil && string(k) == string(after) {
					k, v = c.Next()
				}
			}
			if k == nil {
				return nil
			}
			return dst.importTx(func(f *fsmApply) error {
				for i := 0; k != nil && i < migrateBatch; i++ {
					if err := fn(f, stx, k, v); err != nil {
						return err
					}
					n++
					after = append(after[:0], k...)
					k, v = c.Next()
				}
				done = k == nil
				return nil
			})
		})
		if err != nil || done {
			return n, err
		}
	}
}

// importTx applies fn in one write transaction of the (single) shard,
// without recording a Raft index.
func (db *DB) importTx(fn func(f *fsmApply) error) error {
	s := db.shards[0]
	tx, err := s.bdb().Begin(true)
	if err != nil {
		return err
	}
	f := &fsmApply{db: db, tx: tx}
	if err := fn(f); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	f.publish(s)
	return nil
}
