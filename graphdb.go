package graphdb

import (
	"bytes"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// DB is the main graph database instance. It manages one or more shards,
// provides concurrent query execution, and exposes all graph operations.
//
// Concurrency model:
//   - All read operations (GetNode, BFS, DFS, Query, etc.) can run fully in parallel.
//   - Write operations (AddNode, AddEdge, etc.) are serialized per-shard by bbolt.
//   - The closed flag is an atomic.Bool so reads never hold a mutex — no recursive lock issues.
type DB struct {
	raftFSM           raftFSMState     // Raft mode: state machine bookkeeping
	raftProposer      raftProposerCell // Raft mode: set by the replication package
	raftIDs           raftIDAlloc      // Raft mode: leader ID blocks
	opts              Options
	dir               string
	shards            []*shard
	pool              *workerPool
	cache             queryCache     // Cypher AST cache — avoids re-parsing identical queries
	ncache            *nodeCache     // LRU hot-node cache — avoids repeated bbolt lookups
	log               *slog.Logger   // structured logger for all operations
	mu                sync.Mutex     // only used in Close() to prevent double-close
	closed            atomic.Bool    // atomic flag — checked by every operation without locking
	follower          atomic.Bool    // cached role flag: checked by every write without locking
	indexedProps      sync.Map       // map[string]bool — tracks which property names have secondary indexes
	rangeIndexedProps sync.Map       // map[string]bool — properties whose ordered/range index entries are built
	compositeIndexes  sync.Map       // map[string]compositeIndexDef — tracks composite indexes
	uniqueConstraints sync.Map       // map[string]UniqueConstraint — tracks unique constraints
	labelScans        atomic.Uint64  // number of full label materializations (planner regression guard)
	labelNodesVisited atomic.Uint64  // nodes visited by streaming label scans
	edgeBloom         *bloomFilter   // probabilistic edge-existence filter (avoids disk I/O for HasEdge)
	metrics           *Metrics       // operational counters (Prometheus-compatible)
	slowLog           *slowQueryLog  // ring buffer of recent slow queries
	slowThreshold     atomic.Int64   // ns; see SetSlowQueryThreshold
	qstats            *queryStats    // statistics per query shape
	governor          *queryGovernor // enforces per-query resource limits (row cap, default timeout)
	compactQuit       chan struct{}  // closed in Close() to stop background compaction goroutine
	wal               *WAL           // write-ahead log for replication (nil if disabled)

	// readEpoch increments after every committed data/schema mutation. Point
	// lookup caches are keyed by epoch, so any write invalidates them lazily.
	readEpoch   atomic.Uint64
	lookupCache atomic.Pointer[lookupCache]

	noFastReads bool // tests: always use the statement compiler
	plainReads  bool // tests: no reused nodes, early groups or top-k
	mergeLocks  mergeLocks

	// writeOrder serializes "commit to bbolt + append to WAL" for every
	// replicated mutation, so WAL order == commit order. Without it two
	// concurrent writes to the same entity can commit in one order and be
	// logged in the other, and followers converge to a different state (or
	// see an update before the insert it depends on). Only used when the
	// WAL is enabled; standalone DBs keep fully concurrent writes.
	writeOrder sync.Mutex

	// shardGate is read-held by every write to a database without a WAL, from
	// before its first commit until it has updated the in-memory counters.
	// Backup takes it to begin on all shards between two writes, and Close to
	// store exact counters. Raft mode uses raftFSM.mu for that.
	shardGate sync.RWMutex

	// background tracks goroutines of Open that Close waits for.
	background sync.WaitGroup
}

// Open creates or opens a graph database at the given directory path.
// The directory will be created if it doesn't exist.
// resolveDurability applies Options.Durability (when set) to opts.NoSync and
// normalizes SyncInterval. The legacy empty profile keeps opts.NoSync intact.
func resolveDurability(opts *Options) (bool, error) {
	profile, err := ParseDurabilityProfile(string(opts.Durability))
	if err != nil {
		return false, err
	}
	noSync := opts.NoSync
	switch profile {
	case DurabilityStrict:
		noSync = false
	case DurabilityBounded:
		noSync = true
	case DurabilityLegacy:
		// legacy behavior: use opts.NoSync as-is
	}
	if opts.SyncInterval <= 0 {
		opts.SyncInterval = shardSyncInterval
	}
	opts.Durability = profile
	return noSync, nil
}

// Open opens the database in dir, or creates it.
func Open(dir string, opts Options) (*DB, error) {
	if m, _ := filepath.Glob(filepath.Join(dir, restorePrefix+"*")); len(m) > 0 {
		return nil, fmt.Errorf("graphdb: %s holds an interrupted restore; empty the directory and restore again", dir)
	}
	if opts.ShardCount <= 0 {
		opts.ShardCount = 1
	}
	if opts.WorkerPoolSize <= 0 {
		opts.WorkerPoolSize = 8
	}
	if opts.CacheBudget <= 0 {
		opts.CacheBudget = 128 * 1024 * 1024 // 128MB
	}
	noSync, err := resolveDurability(&opts)
	if err != nil {
		return nil, err
	}
	opts.NoSync = noSync

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	db := &DB{
		opts:   opts,
		dir:    dir,
		shards: make([]*shard, opts.ShardCount),
		cache:  newQueryCache(defaultQueryCacheCapacity),
		ncache: newNodeCache(opts.CacheBudget),
		log:    logger,
	}
	db.follower.Store(opts.Role == "follower")
	db.metrics = newMetrics(db)
	db.slowLog = newSlowQueryLog(100)
	db.slowThreshold.Store(int64(max(opts.SlowQueryThreshold, 0)))
	db.qstats = newQueryStats()

	// Open all shards.
	for i := 0; i < opts.ShardCount; i++ {
		path := filepath.Join(dir, fmt.Sprintf("shard_%04d.db", i))
		s, err := openShard(path, opts, db.metrics)
		if err != nil {
			// Close any already-opened shards on failure.
			for j := 0; j < i; j++ {
				db.shards[j].close(true)
			}
			return nil, err
		}
		db.shards[i] = s
		s.owner = db
	}

	// IDs are allocated from the primary shard's counters but stored in
	// whichever shard owns them. Per-shard self-healing in loadCounters only
	// sees that shard's keys, so after an unclean shutdown the primary's
	// counters may lag the true global max. Raise them across all shards.
	db.recoverIDCounters()

	// Start the worker pool for concurrent queries.
	db.pool = newWorkerPool(opts.WorkerPoolSize)

	// Discover existing property indexes and constraints from disk (survives restart).
	db.discoverSchema()
	db.discoverUniqueConstraints()
	db.loadRaftApplied()

	db.governor = &queryGovernor{
		maxRows:        opts.MaxResultRows,
		defaultTimeout: opts.DefaultQueryTimeout,
	}

	// Open WAL if replication is enabled.
	// The WAL records all committed mutations for follower replay.
	if opts.EnableWAL {
		wal, err := OpenWAL(dir, opts.WALNoSync, logger)
		if err != nil {
			for _, s := range db.shards {
				if s != nil {
					s.close(true)
				}
			}
			return nil, fmt.Errorf("graphdb: failed to open WAL: %w", err)
		}
		db.wal = wal
		// Writers are serialized by writeOrder; bbolt batching can no
		// longer group them and would only add latency.
		for _, s := range db.shards {
			s.serialWrites = true
		}
		db.log.Info("WAL enabled", "next_lsn", wal.nextLSN.Load())
	}

	// Start background compaction if configured.
	// The goroutine periodically rewrites shard files to reclaim disk space
	// from deleted B+ tree pages. Stopped when compactQuit is closed in Close().
	db.compactQuit = make(chan struct{})
	if opts.CompactionInterval > 0 {
		db.startCompactionLoop(opts.CompactionInterval, db.compactQuit)
		db.log.Info("background compaction enabled", "interval", opts.CompactionInterval)
	}

	// Initialize the filter for fast HasEdge() checks. It reads all edges, so
	// it runs in the background if there are many.
	db.initBloomFilter()

	db.log.Info("database opened",
		"dir", dir,
		"shards", opts.ShardCount,
		"workers", opts.WorkerPoolSize,
		"cache_budget_bytes", opts.CacheBudget,
	)

	return db, nil
}

// discoverIndexes scans the idx_prop bucket to learn which properties are indexed.
// Uses seek-jumping so cost is O(#unique indexed properties), not O(#index entries).
func (db *DB) discoverIndexes() {
	for _, s := range db.shards {
		_ = s.view(func(tx *bolt.Tx) error {
			b := tx.Bucket(bucketIdxProp)
			if b == nil {
				return nil
			}
			c := b.Cursor()
			k, _ := c.First()
			for k != nil {
				colonIdx := bytes.IndexByte(k, ':')
				if colonIdx > 0 {
					prop := string(k[:colonIdx])
					db.indexedProps.Store(prop, true)
					// Jump past all entries for this property.
					nextPrefix := make([]byte, colonIdx+1)
					copy(nextPrefix, k[:colonIdx])
					nextPrefix[colonIdx] = ':' + 1 // ';' > ':'
					k, _ = c.Seek(nextPrefix)
				} else {
					k, _ = c.Next()
				}
			}
			return nil
		})
	}
}

// recoverIDCounters raises the primary shard's ID allocators above the
// highest node/edge ID stored in ANY shard.
func (db *DB) recoverIDCounters() {
	primary := db.primaryShard()
	for _, s := range db.shards {
		_ = s.view(func(tx *bolt.Tx) error {
			if b := tx.Bucket(bucketNodes); b != nil {
				if k, _ := b.Cursor().Last(); k != nil {
					primary.observeNodeID(decodeNodeID(k))
				}
			}
			if b := tx.Bucket(bucketEdges); b != nil {
				if k, _ := b.Cursor().Last(); k != nil {
					primary.observeEdgeID(EdgeID(decodeUint64(k)))
				}
			}
			return nil
		})
	}
}

// HasIndex returns true if a secondary index exists for the given property name.
func (db *DB) HasIndex(propName string) bool {
	_, ok := db.indexedProps.Load(propName)
	return ok
}

// Close gracefully shuts down the database, flushing all pending writes.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed.Load() {
		return nil
	}
	db.closed.Store(true)

	// Stop background compaction goroutine (if running).
	if db.compactQuit != nil {
		close(db.compactQuit)
	}

	// Stop worker pool.
	if db.pool != nil {
		db.pool.stop()
	}

	// The edge filter stops at its next step.
	db.background.Wait()

	// Wait for running writes, including their updates of the counters. New
	// ones are refused. The applier of a WAL follower takes none of these
	// locks, so there the next open counts again.
	if db.wal != nil {
		db.writeOrder.Lock()
		defer db.writeOrder.Unlock()
	}
	db.shardGate.Lock()
	defer db.shardGate.Unlock()
	db.raftFSM.mu.Lock()
	defer db.raftFSM.mu.Unlock()
	exactCounts := db.RaftMode() || !db.follower.Load()

	// Close WAL (flush final entries).
	if db.wal != nil {
		if err := db.wal.Close(); err != nil {
			db.log.Error("WAL close error", "error", err)
		}
	}

	// Close all shards.
	var firstErr error
	for _, s := range db.shards {
		if s != nil {
			if err := s.close(exactCounts); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}

	if firstErr != nil {
		db.log.Error("database closed with error", "error", firstErr)
	} else {
		db.log.Info("database closed")
	}

	return firstErr
}

// ErrReadOnlyReplica is returned when a write operation is attempted on a
// follower node. Followers only accept writes from the internal WAL applier.
var ErrReadOnlyReplica = fmt.Errorf("graphdb: this is a read-only replica")

// isFollower returns true if this DB instance is configured as a follower.
// Lock-free: the role is mirrored into an atomic flag by Open and SetRole.
func (db *DB) isFollower() bool {
	return db.follower.Load()
}

// writeGuard returns ErrReadOnlyReplica if the DB is a follower.
// Every public write method should call this before proceeding.
func (db *DB) writeGuard() error {
	if db.isFollower() {
		return ErrReadOnlyReplica
	}
	return nil
}

// walAppend is a convenience helper that appends a WAL entry if the WAL is
// enabled. It encodes the payload and appends the entry. Called after a
// successful bbolt commit — the WAL contains only committed ops.
//
// Returns nil if the WAL is disabled or the append succeeds. On append
// failure (disk full, closed WAL, encode error) it returns the error so the
// caller can surface it to the client — a mutation that cannot be replicated
// must not be reported as a successful write. The bbolt mutation is already
// committed by the time this is called, so callers should document that an
// error here means "committed locally but NOT replicated".
func (db *DB) walAppend(op OpType, payloadStruct any) error {
	if db.wal == nil {
		return nil
	}
	if testHookBeforeWALAppend != nil {
		testHookBeforeWALAppend(op)
	}
	payload, err := encodeWALPayload(payloadStruct)
	if err != nil {
		db.log.Error("WAL: failed to encode payload", "op", op, "error", err)
		return fmt.Errorf("graphdb: WAL encode failed for op %s: %w", op, err)
	}
	if _, err := db.wal.Append(op, payload); err != nil {
		db.log.Error("WAL: append failed — mutation committed but not replicated",
			"op", op, "error", err)
		return fmt.Errorf("graphdb: WAL append failed for op %s (mutation committed locally but not replicated): %w", op, err)
	}
	return nil
}

// lockWriteOrder acquires the commit-ordering lock (see DB.writeOrder) and
// returns its release function. It must be held from before the bbolt write
// until after the WAL append. It is not reentrant: public write methods must
// not call each other while holding it. Without the WAL it only marks a write
// as running (see DB.shardGate).
//
//	defer db.lockWriteOrder()()
func (db *DB) lockWriteOrder() func() {
	if db.wal == nil {
		db.shardGate.RLock()
		return db.shardGate.RUnlock
	}
	db.writeOrder.Lock()
	return db.writeOrder.Unlock
}

// testHookBeforeWALAppend, when set (tests only), runs after a mutation has
// committed to bbolt and before it is appended to the WAL.
var testHookBeforeWALAppend func(op OpType)

// SetRole dynamically changes the node's role at runtime.
// This is called by the Raft election callback when leadership changes.
// Switching to "follower" causes all subsequent public writes to be rejected.
// Switching to "leader" re-enables writes.
func (db *DB) SetRole(role string) {
	db.mu.Lock()
	old := db.opts.Role
	db.opts.Role = role
	db.follower.Store(role == "follower")
	db.mu.Unlock()
	db.log.Info("role changed", "old", old, "new", role)
}

// Role returns the current role of this DB instance.
func (db *DB) Role() string {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.opts.Role
}

// WAL returns the write-ahead log, or nil if WAL is not enabled.
// Used by the replication package to create readers for log shipping.
func (db *DB) WAL() *WAL {
	return db.wal
}

// Metrics returns the operational metrics collector.
// Use this to read counters or write Prometheus exposition format.
func (db *DB) Metrics() *Metrics {
	return db.metrics
}

// isClosed is a cheap inline check used by every public method.
func (db *DB) isClosed() bool {
	return db.closed.Load()
}

// IsClosed returns true if the database has been closed.
// Used by the health check endpoint to determine if the node is ready.
func (db *DB) IsClosed() bool {
	return db.closed.Load()
}

// shardFor returns the shard responsible for the given node ID.
// Uses consistent hash-based partitioning.
func (db *DB) shardFor(id NodeID) *shard {
	if len(db.shards) == 1 {
		return db.shards[0]
	}
	return db.shards[uint64(id)%uint64(len(db.shards))]
}

// shardForEdge returns the shard responsible for the given edge.
// Edges are co-located with their source node for efficient outgoing traversals.
func (db *DB) shardForEdge(fromID NodeID) *shard {
	return db.shardFor(fromID)
}

// primaryShard returns the first shard (used for single-shard operations).
func (db *DB) primaryShard() *shard {
	return db.shards[0]
}

// Stats returns aggregate statistics across all shards.
func (db *DB) Stats() (*GraphStats, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	stats := &GraphStats{
		ShardCount: len(db.shards),
	}

	for _, s := range db.shards {
		stats.NodeCount += s.nodeCount.Load()
		stats.EdgeCount += s.edgeCount.Load()
		size, err := s.fileSize()
		if err != nil {
			return nil, err
		}
		stats.DiskSizeBytes += size
	}

	return stats, nil
}
