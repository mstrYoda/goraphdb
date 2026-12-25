package graphdb

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// ---------------------------------------------------------------------------
// Snapshot Reads — consistent, point-in-time read views.
//
// A Snapshot holds open bbolt read transactions across all shards, pinning
// the B+ tree pages at the moment the snapshot was created. This gives the
// caller a frozen view of the graph that is immune to later writes and schema
// changes.
//
// Usage:
//
//	snap, err := db.Snapshot()
//	defer snap.Release()
//	result, _ := snap.Cypher(ctx, "MATCH (n) RETURN n")
//
// Implementation: queries run on a private *DB (see newSnapshotView) whose
// shards read through the pinned transactions. It has its own node and lookup
// caches and its own index registries, loaded from the pinned data, so nothing
// flows between the snapshot and the live database in either direction.
//
// A bbolt read transaction may be used by several goroutines as long as it is
// not closed: it caches no buckets or pages, and its statistics are atomic.
// Release therefore only has to wait for running queries.
//
// The snapshot is cheap, but until Release it keeps old pages from being
// reused, and DB.Close, DB.Compact and writes that must grow the memory map
// (see Options.MmapSize) wait for it, as for any open read transaction.
//
// With several shards the transactions are opened one after the other: each
// shard is consistent in itself, but a concurrent write that spans shards may
// be seen in part, as in any other read.
// ---------------------------------------------------------------------------

// snapshotCacheBudget caps the node cache of one snapshot, in bytes.
const snapshotCacheBudget = 16 * 1024 * 1024

// Snapshot represents a consistent, read-only view of the database at a
// point in time. It holds open bbolt read transactions across all shards.
// Must be released with Release() when no longer needed. Safe for concurrent
// use.
type Snapshot struct {
	db       *DB          // live database: lifecycle, query cache, limits
	view     *DB          // private database reading the pinned transactions
	shardTxs []*bolt.Tx   // one read tx per shard, opened at snapshot creation
	mu       sync.RWMutex // read side: a query is using shardTxs
	released bool         // protected by mu
}

// Snapshot creates a consistent, point-in-time read view of the database.
// The snapshot holds open read transactions on all shards. The caller MUST
// call Release() when finished to free the pinned pages.
//
// Snapshots are cheap (bbolt MVCC read txs are lock-free) but pin B+ tree
// pages in memory. Don't hold snapshots open longer than necessary.
func (db *DB) Snapshot() (*Snapshot, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	snap := &Snapshot{
		db:       db,
		shardTxs: make([]*bolt.Tx, len(db.shards)),
	}

	// Open a read transaction on each shard. If any fails, roll back all.
	for i, s := range db.shards {
		tx, err := s.beginRead()
		if err != nil {
			// Roll back any already-opened transactions.
			for j := 0; j < i; j++ {
				snap.shardTxs[j].Rollback()
			}
			return nil, fmt.Errorf("graphdb: snapshot: failed to begin read tx on shard %d: %w", i, err)
		}
		snap.shardTxs[i] = tx
	}
	snap.view = db.newSnapshotView(snap.shardTxs)

	db.log.Debug("snapshot created", "shards", len(db.shards))
	return snap, nil
}

// newSnapshotView builds the database a snapshot queries. Only immutable or
// data-independent parts are shared with db; everything the read path derives
// from the data (caches, index registries, ID bounds) is private and comes
// from txs. The bloom filter is left out: HasEdge then always reads.
func (db *DB) newSnapshotView(txs []*bolt.Tx) *DB {
	v := &DB{
		// Copied one by one: opts.Role changes at runtime.
		opts: Options{
			ShardCount:    db.opts.ShardCount,
			MaxResultRows: db.opts.MaxResultRows,
		},
		dir:      db.dir,
		shards:   make([]*shard, len(txs)),
		ncache:   newNodeCache(min(db.opts.CacheBudget, snapshotCacheBudget)),
		log:      db.log,
		metrics:  db.metrics,
		governor: db.governor,
	}
	v.follower.Store(true) // reject writes should any get this far

	for i, tx := range txs {
		live := db.shards[i]
		s := &shard{path: live.path, owner: v, pinned: tx}
		s.nodeCount.Store(live.nodeCount.Load())
		s.edgeCount.Store(live.edgeCount.Load())
		// Parallel scans end at nextNodeID. The live counter may be raised
		// only after the commit, so take the highest stored ID as well.
		s.nextNodeID.Store(live.nextNodeID.Load())
		s.nextEdgeID.Store(live.nextEdgeID.Load())
		if k, _ := tx.Bucket(bucketNodes).Cursor().Last(); k != nil {
			s.observeNodeID(decodeNodeID(k))
		}
		if k, _ := tx.Bucket(bucketEdges).Cursor().Last(); k != nil {
			s.observeEdgeID(decodeEdgeID(k))
		}
		v.shards[i] = s
	}

	// The live registries may already know an index that the pinned pages do
	// not have, so read the definitions from the pinned pages.
	if txs[0].Bucket(bucketSchema).Get(schemaMarker) == nil { // see discoverSchema
		v.discoverIndexes()
		v.discoverCompositeIndexes()
	}
	v.loadSchema()
	v.discoverUniqueConstraints()
	v.forgetEmptyIndexes()
	return v
}

// forgetEmptyIndexes unregisters every index without entries on a shard that
// has nodes. Dropping an index removes its entries first and its definition
// in a later transaction; a snapshot taken in between would find nothing
// through that index. Without the index, queries scan and are always right.
func (db *DB) forgetEmptyIndexes() {
	for _, s := range db.shards {
		_ = s.view(func(tx *bolt.Tx) error {
			if k, _ := tx.Bucket(bucketNodes).Cursor().First(); k == nil {
				return nil
			}
			empty := func(bucket, prefix []byte) bool {
				k, _ := tx.Bucket(bucket).Cursor().Seek(prefix)
				return !bytes.HasPrefix(k, prefix)
			}
			db.rangeIndexedProps.Range(func(k, _ any) bool {
				if empty(bucketIdxRange, rangeKeyPrefix(k.(string))) {
					db.rangeIndexedProps.Delete(k)
					db.indexedProps.Delete(k)
				}
				return true
			})
			db.indexedProps.Range(func(k, _ any) bool {
				if !db.HasRangeIndex(k.(string)) && empty(bucketIdxProp, []byte(k.(string)+":")) {
					db.indexedProps.Delete(k)
				}
				return true
			})
			db.compositeIndexes.Range(func(k, def any) bool {
				if empty(bucketIdxComposite, compositeDefPrefix(def.(compositeIndexDef))) {
					db.compositeIndexes.Delete(k)
				}
				return true
			})
			db.uniqueConstraints.Range(func(k, uc any) bool {
				c := uc.(UniqueConstraint)
				if empty(bucketIdxUnique, encodeUniquePrefix(c.Label, c.Property)) {
					db.uniqueConstraints.Delete(k)
				}
				return true
			})
			return nil
		})
	}
}

// Release closes all held read transactions, freeing the pinned pages. It
// waits for queries still running on the snapshot, because the pages they
// read may be unmapped or reused afterwards. Safe to call multiple times
// (subsequent calls are no-ops).
func (s *Snapshot) Release() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.released {
		return
	}
	s.released = true

	for _, tx := range s.shardTxs {
		tx.Rollback() // read-only tx — Rollback is the correct close method
	}
	s.view, s.shardTxs = nil, nil // free the caches

	s.db.log.Debug("snapshot released")
}

// Cypher executes a read-only Cypher query against the snapshot's frozen view.
// Only read queries are supported (no CREATE/write operations).
func (s *Snapshot) Cypher(ctx context.Context, query string) (*CypherResult, error) {
	return s.CypherWithParams(ctx, query, nil)
}

// CypherWithParams executes a parameterized read-only Cypher query against
// the snapshot's frozen view.
func (s *Snapshot) CypherWithParams(ctx context.Context, query string, params map[string]any) (*CypherResult, error) {
	// Held until the query is done, so Release cannot close the transactions
	// under it. The executor does not leave goroutines behind.
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.released {
		return nil, fmt.Errorf("graphdb: snapshot has been released")
	}
	if s.db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	return safeExecuteResult(func() (*CypherResult, error) {
		ctx, cancel := s.db.governor.wrapContext(ctx)
		defer cancel()

		parsed, err := s.db.parseCached(query)
		if err != nil {
			return nil, err
		}
		if parsed.isWrite() {
			return nil, fmt.Errorf("graphdb: snapshot does not support write queries")
		}
		start := time.Now()
		bound, err := parsed.bind(s.view, params)
		if err != nil {
			s.db.observeQuery(ctx, query, parsed, start, 0, err)
			return nil, err
		}
		result, err := s.view.executeCypher(ctx, bound.read)
		rows := 0
		if result != nil {
			rows = len(result.Rows)
		}
		s.db.observeQuery(ctx, query, parsed, start, rows, err)
		return result, err
	})
}
