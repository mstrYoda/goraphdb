package graphdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// Group commit: concurrent durable writers share one bbolt transaction and one
// sync. Writers that arrive during a commit queue up for the next one, and
// gatherWriters may wait up to this long (and never longer than most of a
// commit) for the writers of the last commit to come back.
const groupCommitWait = 500 * time.Microsecond

// maxWriterYield limits yieldToWriters. It yields instead of sleeping because
// timers in containers can fire milliseconds late.
const maxWriterYield = 200 * time.Microsecond

// minReturnRate is the share of writers that must come back in time for
// gatherWriters to wait for them. Measured over HTTP with a 1 ms sync: 65% of
// the writers that send one write after another do (95% once commits wait for
// them), but at most 40% of those that pause 5 ms between writes.
const minReturnRate = 0.55

// ErrWriteQueueFull is returned when the write semaphore is full and the
// caller's context expires before a slot becomes available. This signals
// that the database is under heavy write pressure and the caller should
// retry or apply application-level backpressure.
var ErrWriteQueueFull = errors.New("graphdb: write queue full")

// Bucket names used in bbolt.
var (
	bucketMeta         = []byte("meta")
	bucketNodes        = []byte("nodes")
	bucketEdges        = []byte("edges")
	bucketAdjOut       = []byte("adj_out")
	bucketAdjIn        = []byte("adj_in")
	bucketIdxLabel     = []byte("idx_label")      // node property "label" index (legacy)
	bucketIdxEdgeTyp   = []byte("idx_edge_type")  // edge label/type index
	bucketIdxProp      = []byte("idx_prop")       // generic property index
	bucketIdxRange     = []byte("idx_prop_range") // ordered/range property index
	bucketNodeLabels   = []byte("node_labels")    // nodeID → msgpack []string (per-node labels)
	bucketIdxNodeLabel = []byte("idx_node_label") // "Label\x00" + nodeID → nil (label→node index)
	bucketIdxComposite = []byte("idx_composite")  // composite property index
	bucketIdxUnique    = []byte("idx_unique")     // unique constraint value index
	bucketUniqueMeta   = []byte("unique_meta")    // unique constraint metadata
	bucketVectors      = []byte("vectors")        // property + "\x00" + nodeID → vector (vector.go)

	// Meta keys
	metaNextNodeID = []byte("next_node_id")
	metaNextEdgeID = []byte("next_edge_id")
	metaNodeCount  = []byte("node_count")
	metaEdgeCount  = []byte("edge_count")
	metaCleanClose = []byte("clean_close") // see cleanCloseMark
	metaAppliedLSN = []byte("applied_lsn") // last applied WAL LSN (follower replication watermark)
)

// allBuckets is the list of all buckets to create on initialization.
var allBuckets = [][]byte{
	bucketMeta,
	bucketNodes,
	bucketEdges,
	bucketAdjOut,
	bucketAdjIn,
	bucketIdxLabel,
	bucketIdxEdgeTyp,
	bucketIdxProp,
	bucketIdxRange,
	bucketNodeLabels,
	bucketIdxNodeLabel,
	bucketIdxComposite,
	bucketIdxUnique,
	bucketSchema,
	bucketUniqueMeta,
	bucketVectors,
}

// shardSyncInterval is how often the background goroutine calls db.Sync()
// when NoSync is enabled. At most this much committed data may be lost on
// an unclean shutdown (power failure, SIGKILL). 200ms is a good balance
// between durability and throughput — comparable to MongoDB's journal interval.
const shardSyncInterval = 200 * time.Millisecond

// shard represents a single bbolt database file (a partition of the graph).
type shard struct {
	// handle is the open bbolt file. Compaction and snapshot restore
	// replace it; read through view() or beginRead(), write through writeUpdate.
	handle atomic.Pointer[bolt.DB]
	path   string
	owner  *DB // owning DB (set after Open); used to bump read caches on writes

	pageSize int

	metrics *Metrics // nil on the private shards of a Snapshot

	// pinned is set only on the private shards of a Snapshot: every read uses
	// this transaction and handle is nil. See Snapshot for its lifetime.
	pinned *bolt.Tx

	// Atomic counters cached in memory for fast ID generation.
	nextNodeID atomic.Uint64
	nextEdgeID atomic.Uint64
	nodeCount  atomic.Uint64
	edgeCount  atomic.Uint64

	// writeTxnCount counts writeUpdate calls; used by batching regression
	// tests to prove bulk operations amortize commits.
	writeTxnCount atomic.Uint64
	// commitBatchCount counts group-commit bbolt Update calls.
	commitBatchCount atomic.Uint64

	// writeSem is a bounded semaphore that limits the number of goroutines
	// waiting to acquire bbolt's single-writer lock. Without this, under
	// heavy write load, goroutines pile up unbounded on bbolt's internal
	// mutex, consuming memory and goroutine stacks. The semaphore provides
	// backpressure: callers block on the channel (respecting context) and
	// get ErrWriteQueueFull if the queue is full and their deadline expires.
	writeSem     chan struct{}
	writeTimeout time.Duration // max wait time for a write slot; 0 = block forever

	// swapMu guards the bbolt handle against compaction's close/rename/reopen.
	// Every write path holds it for reading; compaction holds it for writing
	// from snapshot to reopen, so no write can land in the old file after the
	// snapshot was taken (it would be silently discarded by the swap).
	swapMu sync.RWMutex

	// serialWrites is set when the DB orders commits with the WAL (see
	// DB.lockWriteOrder). Writers are then already serialized, so bbolt
	// Batch() cannot group anything and would only add MaxBatchDelay
	// (10ms when NoSync=false) to every write; Update() is used instead.
	serialWrites bool

	// boltOpts are the options the shard was opened with; compaction must
	// reopen with the same settings (NoSync, mmap size, batch delay).
	boltOpts *bolt.Options

	// Background sync for NoSync mode. When per-tx fdatasync is disabled,
	// a goroutine periodically calls db.Sync() to flush dirty pages to disk.
	stopSync     chan struct{} // closed to signal background sync to stop (nil if NoSync=false)
	syncDone     chan struct{} // closed when background sync goroutine exits
	syncInterval time.Duration // bounded-durability flush interval (default 200ms)

	// Group commit queue for standalone (non-serialWrites) updates. Callers
	// enqueue a callback and wait; commitLoop drains queued callbacks into one
	// bbolt Update (one commit/fsync) and notifies every waiter afterwards.
	commitMu       sync.Mutex
	commitQueue    []*commitRequest
	commitQueueLen atomic.Int32
	commitClosed   bool
	commitWant     atomic.Int32 // queue length that ends gatherWriters; 0 = not waiting
	commitWake     chan struct{}
	commitStop     chan struct{}
	commitDone     chan struct{}

	// How the writers of the last commit behave, see gatherWriters. Guarded by
	// commitMu.
	released                       int           // writers whose commit finished last
	releasedAt                     time.Time     // when it did
	returnIn                       time.Duration // a writer that queues again within this time has returned
	returned                       int           // how many of them have
	recentReleased, recentReturned float64       // sums in which older commits fade
	expect                         int           // writers to wait for
}

// commitRequest is one queued write callback awaiting a shared commit.
type commitRequest struct {
	fn   func(tx *bolt.Tx) error
	done chan error
}

// openShard opens or creates a bbolt database file at the given path.
// ErrDatabaseInUse is returned by Open if another process has the database open
// (see Options.LockTimeout).
var ErrDatabaseInUse = errors.New("graphdb: the database is open in another process")

func openShard(path string, opts Options, m *Metrics) (*shard, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("graphdb: failed to create directory %s: %w", dir, err)
	}

	// bolt.DefaultOptions is a shared package-level pointer: copy it, or
	// every DB in the process would mutate (and share) the same options.
	optsCopy := *bolt.DefaultOptions
	boltOpts := &optsCopy
	boltOpts.NoSync = opts.NoSync
	boltOpts.ReadOnly = opts.ReadOnly
	syncInterval := opts.SyncInterval
	if syncInterval <= 0 {
		syncInterval = shardSyncInterval
	}
	// Safe write-path tuning: skip persisting the freelist on every commit
	// (bbolt reconstructs it on open) and use the faster hashmap freelist.
	// Data/meta pages are still fsynced according to NoSync.
	boltOpts.NoFreelistSync = true
	boltOpts.FreelistType = bolt.FreelistMapType
	// Durable commits go through our bbolt fork's page log: one sync per
	// commit instead of two. After a clean close the file is an ordinary
	// bbolt file again.
	boltOpts.PageLog = !opts.NoSync
	if m != nil {
		boltOpts.Observe = m.observeStorage
	}
	if opts.MmapSize > 0 {
		boltOpts.InitialMmapSize = opts.MmapSize
	}

	boltOpts.Timeout = opts.LockTimeout
	db, err := bolt.Open(path, 0600, boltOpts)
	if errors.Is(err, bolt.ErrTimeout) {
		return nil, ErrDatabaseInUse
	}
	if err != nil {
		return nil, fmt.Errorf("graphdb: failed to open bolt db at %s: %w", path, err)
	}
	tuneBolt(db, opts.NoSync)

	// Default write queue: 64 slots. This allows up to 64 goroutines to
	// queue for bbolt's single-writer lock. Beyond that, callers block on
	// the channel and may time out.
	queueSize := opts.WriteQueueSize
	if queueSize <= 0 {
		queueSize = 64
	}

	s := &shard{
		path:         path,
		writeSem:     make(chan struct{}, queueSize),
		writeTimeout: opts.WriteTimeout,
		boltOpts:     boltOpts,
		syncInterval: syncInterval,
		metrics:      m,
		pageSize:     db.Info().PageSize,
	}
	s.handle.Store(db)

	// Initialize buckets and load counters. The mark of a clean close is only
	// valid until the first write, so it is read before that.
	clean := s.closedCleanly()
	if !opts.ReadOnly {
		if err := s.initBuckets(); err != nil {
			db.Close()
			return nil, err
		}
	}

	if clean {
		err = s.loadStoredCounters()
	} else {
		err = s.loadCounters()
	}
	if err != nil {
		db.Close()
		return nil, err
	}

	// Start the group-commit coordinator for writable shards.
	if !opts.ReadOnly {
		s.commitWake = make(chan struct{}, 1)
		s.commitStop = make(chan struct{})
		s.commitDone = make(chan struct{})
		go s.commitLoop()
	}

	// Start background sync goroutine for NoSync mode.
	// This is the ONLY place where fdatasync happens when NoSync=true.
	if opts.NoSync && !opts.ReadOnly {
		s.stopSync = make(chan struct{})
		s.syncDone = make(chan struct{})
		go s.backgroundSync()
	}

	return s, nil
}

// bdb returns the current bbolt handle. Writers hold swapMu (read side)
// while they use it, so it cannot be replaced under them.
func (s *shard) bdb() *bolt.DB { return s.handle.Load() }

// view runs a read transaction on the current file.
//
// Reads take no lock in the common case and may be nested. Compaction and
// snapshot restore replace the handle and then close the old one, which waits
// for its open read transactions. A read that starts on the old handle after
// that fails with ErrDatabaseNotOpen before running fn, and runs again on the
// new file. If the handle did not change, the database itself was closed and
// the error is returned.
func (s *shard) view(fn func(tx *bolt.Tx) error) error {
	if s.pinned != nil {
		return fn(s.pinned)
	}
	for {
		h := s.bdb()
		err := h.View(fn)
		if !errors.Is(err, bolt.ErrDatabaseNotOpen) || !s.waitSwap(h) {
			return err
		}
	}
}

// beginRead opens a long-lived read transaction (iterators, snapshots) with
// the same swap handling as view.
func (s *shard) beginRead() (*bolt.Tx, error) {
	if s.pinned != nil {
		// The caller would close it under the snapshot's other readers.
		return nil, errors.New("graphdb: cannot open a transaction on a snapshot")
	}
	for {
		h := s.bdb()
		tx, err := h.Begin(false)
		if !errors.Is(err, bolt.ErrDatabaseNotOpen) || !s.waitSwap(h) {
			return tx, err
		}
	}
}

// waitSwap waits for an in-progress file swap and reports whether the
// handle changed from old (true: retry on the new file).
func (s *shard) waitSwap(old *bolt.DB) bool {
	if s.bdb() != old {
		return true // no lock: the swap may be waiting for the caller
	}
	s.swapMu.RLock()
	h := s.bdb()
	s.swapMu.RUnlock()
	return h != old
}

// initBuckets creates all required buckets if they don't exist.
func (s *shard) initBuckets() error {
	return s.bdb().Update(func(tx *bolt.Tx) error {
		for _, name := range allBuckets {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return fmt.Errorf("graphdb: failed to create bucket %s: %w", name, err)
			}
		}

		// Initialize meta counters if not present.
		meta := tx.Bucket(bucketMeta)
		for _, key := range [][]byte{metaNextNodeID, metaNextEdgeID, metaNodeCount, metaEdgeCount} {
			if meta.Get(key) == nil {
				if err := meta.Put(key, encodeUint64(0)); err != nil {
					return err
				}
			}
		}
		return meta.Delete(metaCleanClose)
	})
}

// cleanCloseMark describes the contents of a closed file: its last
// transaction ID, the stored counts and the last IDs. Any later write makes it
// invalid, also one of an older version that does not know it. The other
// values cover files whose transaction IDs started again (compaction).
func cleanCloseMark(tx *bolt.Tx, txid int) []byte {
	meta := tx.Bucket(bucketMeta)
	b := encodeUint64(uint64(txid))
	for _, key := range [][]byte{metaNextNodeID, metaNextEdgeID, metaNodeCount, metaEdgeCount} {
		v := meta.Get(key)
		if len(v) != 8 {
			return nil
		}
		b = append(b, v...)
	}
	for _, name := range [][]byte{bucketNodes, bucketEdges} {
		last := make([]byte, 8)
		if k, _ := tx.Bucket(name).Cursor().Last(); k != nil {
			copy(last, k)
		}
		b = append(b, last...)
	}
	return b
}

// markCleanClose records that the stored counters are exact. The caller has
// just stored them in the same transaction, which must be the last one.
func markCleanClose(tx *bolt.Tx) error {
	return tx.Bucket(bucketMeta).Put(metaCleanClose, cleanCloseMark(tx, tx.ID()+tx.DB().PageLogTxids()))
}

// closedCleanly reports whether nothing was written since the shard was closed
// with exact counters.
func (s *shard) closedCleanly() (clean bool) {
	_ = s.view(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketMeta) == nil || tx.Bucket(bucketNodes) == nil || tx.Bucket(bucketEdges) == nil {
			return nil
		}
		mark := tx.Bucket(bucketMeta).Get(metaCleanClose)
		clean = len(mark) > 0 && bytes.Equal(mark, cleanCloseMark(tx, tx.ID()-tx.DB().PageLogTxids()))
		return nil
	})
	return clean
}

// loadStoredCounters loads the counters of a cleanly closed shard, without the
// scan of all nodes and edges that loadCounters needs.
func (s *shard) loadStoredCounters() error {
	return s.view(func(tx *bolt.Tx) error {
		meta := tx.Bucket(bucketMeta)
		s.nextNodeID.Store(decodeUint64(meta.Get(metaNextNodeID)))
		s.nextEdgeID.Store(decodeUint64(meta.Get(metaNextEdgeID)))
		s.nodeCount.Store(decodeUint64(meta.Get(metaNodeCount)))
		s.edgeCount.Store(decodeUint64(meta.Get(metaEdgeCount)))
		if k, _ := tx.Bucket(bucketNodes).Cursor().Last(); k != nil {
			s.observeNodeID(decodeNodeID(k))
		}
		if k, _ := tx.Bucket(bucketEdges).Cursor().Last(); k != nil {
			s.observeEdgeID(EdgeID(decodeUint64(k)))
		}
		return nil
	})
}

// loadCounters loads atomic counters from the meta bucket into memory.
// If the persisted counters look stale (e.g. the previous process exited
// without calling Close), we recover them from the actual data in the
// nodes/edges buckets so that IDs don't collide and counts are accurate.
func (s *shard) loadCounters() error {
	return s.view(func(tx *bolt.Tx) error {
		meta := tx.Bucket(bucketMeta)
		if meta == nil {
			return nil
		}

		// Load persisted values.
		var nextNode, nextEdge, nCount, eCount uint64
		if v := meta.Get(metaNextNodeID); v != nil {
			nextNode = decodeUint64(v)
		}
		if v := meta.Get(metaNextEdgeID); v != nil {
			nextEdge = decodeUint64(v)
		}
		if v := meta.Get(metaNodeCount); v != nil {
			nCount = decodeUint64(v)
		}
		if v := meta.Get(metaEdgeCount); v != nil {
			eCount = decodeUint64(v)
		}

		// ── Self-heal: recover from actual bucket data if meta is stale ──
		// This handles the case where a previous process exited without
		// calling db.Close() (so persistCounters was never invoked).
		if nb := tx.Bucket(bucketNodes); nb != nil {
			actualCount := uint64(nb.Stats().KeyN)
			nCount = actualCount
			// Find highest node ID (last key, since keys are big-endian uint64).
			if k, _ := nb.Cursor().Last(); k != nil {
				maxID := decodeUint64(k)
				if maxID >= nextNode {
					nextNode = maxID + 1
				}
			}
		}
		if eb := tx.Bucket(bucketEdges); eb != nil {
			actualCount := uint64(eb.Stats().KeyN)
			eCount = actualCount
			if k, _ := eb.Cursor().Last(); k != nil {
				maxID := decodeUint64(k)
				if maxID >= nextEdge {
					nextEdge = maxID + 1
				}
			}
		}

		s.nextNodeID.Store(nextNode)
		s.nextEdgeID.Store(nextEdge)
		s.nodeCount.Store(nCount)
		s.edgeCount.Store(eCount)
		return nil
	})
}

// ---------------------------------------------------------------------------
// Write backpressure — bounded semaphore protecting bbolt's single-writer lock.
// ---------------------------------------------------------------------------

// acquireWrite obtains a slot in the write semaphore, blocking until a slot
// is available, the context is cancelled, or the write timeout expires.
//
// The flow is:
//  1. Try to send on writeSem (buffered channel) — succeeds immediately if
//     the queue has capacity.
//  2. If the channel is full, block until a slot opens or the deadline fires.
//  3. On timeout/cancellation, return ErrWriteQueueFull.
//
// The caller MUST call releaseWrite() when the write operation completes.
func (s *shard) acquireWrite(ctx context.Context) error {
	// If a write timeout is configured and the caller has no deadline,
	// apply it so writes don't block indefinitely under contention.
	if s.writeTimeout > 0 {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, s.writeTimeout)
			defer cancel()
		}
	}

	select {
	case s.writeSem <- struct{}{}:
		return nil // acquired
	default:
		// Channel full — wait with context.
		select {
		case s.writeSem <- struct{}{}:
			return nil
		case <-ctx.Done():
			return fmt.Errorf("%w: %v", ErrWriteQueueFull, ctx.Err())
		}
	}
}

// releaseWrite returns a slot to the write semaphore. Must be called exactly
// once after a successful acquireWrite.
func (s *shard) releaseWrite() {
	<-s.writeSem
}

// writeUpdate acquires the write semaphore, queues the callback for group
// commit (or runs a serial Update when the WAL requires ordered commits), and
// waits for the shared transaction to commit.
//
// In durable mode (NoSync=false) all callbacks coalesced into one bbolt
// Update share a single fsync, and no caller is notified until that fsync
// completes. In NoSync mode the same batching amortizes transaction overhead
// while the background sync goroutine handles disk flushes.
//
// Caveat: if any function in a group fails, the entire group is rolled back
// and surviving functions are retried; the failing function is re-run alone.
// This means fn may be called more than once — all operations inside fn must
// be idempotent (bbolt Put/Delete are naturally idempotent). Counter
// increments (nodeCount, edgeCount) should be done AFTER writeUpdate returns
// successfully, not inside fn.
func (s *shard) writeUpdate(ctx context.Context, fn func(tx *bolt.Tx) error) error {
	s.writeTxnCount.Add(1)
	if err := s.acquireWrite(ctx); err != nil {
		return err
	}
	defer s.releaseWrite()
	var err error
	if s.serialWrites {
		s.swapMu.RLock()
		start := time.Now()
		if err = s.bdb().Update(fn); err == nil {
			s.observeCommit(start, 1)
		}
		s.swapMu.RUnlock()
	} else {
		err = s.enqueueCommit(fn)
	}
	if s.owner != nil {
		// Also after an error: a constraint may have refused this write because of
		// one whose caller has not come this far, and a retry must see it.
		s.owner.bumpReadEpoch()
	}
	return err
}

// observeCommit records a commit that carried n grouped writes.
func (s *shard) observeCommit(start time.Time, n int) {
	if s.metrics != nil {
		s.metrics.commit.observe(time.Since(start))
		s.metrics.CommittedWrites.Add(uint64(n))
	}
}

// enqueueCommit adds fn to the group-commit queue and waits for its result.
func (s *shard) enqueueCommit(fn func(tx *bolt.Tx) error) error {
	req := &commitRequest{fn: fn, done: make(chan error, 1)}
	s.commitMu.Lock()
	if s.commitClosed {
		s.commitMu.Unlock()
		return fmt.Errorf("graphdb: database is closed")
	}
	s.commitQueue = append(s.commitQueue, req)
	if s.returned < s.released && time.Since(s.releasedAt) < s.returnIn {
		s.returned++
	}
	n := s.commitQueueLen.Add(1)
	s.commitMu.Unlock()
	if n >= s.commitWant.Load() {
		select {
		case s.commitWake <- struct{}{}:
		default:
		}
	}
	return <-req.done
}

// commitLoop is the per-shard group-commit coordinator.
func (s *shard) commitLoop() {
	defer close(s.commitDone)
	for {
		select {
		case <-s.commitWake:
			s.gatherWriters()
			batch := s.takeCommitQueue()
			if len(batch) > 0 {
				s.commitBatch(batch)
			}
		case <-s.commitStop:
			s.drainCommits()
			return
		}
	}
}

// gatherWriters waits a moment for the writers of the last commit to join the
// next one. Without it the writers split into two halves: while one half waits
// for its sync the other half queues, and the first half, whose answers are
// still on their way, always comes too late for the next commit. Every write
// then waits for two syncs and every sync carries half of them.
//
// Waiting only pays off if the writers do come back at once. noteCommit counts
// that after every commit, also when nobody waits, so clients that pause
// between their writes are not held up. A single writer never waits.
func (s *shard) gatherWriters() {
	if s.boltOpts != nil && s.boltOpts.NoSync {
		return // nothing is gained by sharing a commit that does not sync
	}
	s.commitMu.Lock()
	gather, want, until := s.writersReturn(), int32(s.expect), s.releasedAt.Add(s.returnIn)
	s.commitMu.Unlock()
	wait := time.Until(until)
	if !gather || wait <= 0 {
		s.yieldToWriters()
		return
	}
	if want <= 1 || s.commitQueueLen.Load() >= want {
		return
	}
	// enqueueCommit wakes us when the queue has reached commitWant.
	s.commitWant.Store(want)
	defer s.commitWant.Store(0)
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for s.commitQueueLen.Load() < want {
		select {
		case <-s.commitWake:
			// Possibly a signal from before commitWant was set: check again.
		case <-timer.C:
			return
		case <-s.commitStop:
			return
		}
	}
}

// writersReturn reports whether most writers queue again right after their
// commit. The caller holds commitMu.
func (s *shard) writersReturn() bool {
	return s.recentReturned >= minReturnRate*s.recentReleased
}

// yieldToWriters lets writers that already hold a write slot run, so they can
// still join the commit that is about to start. It does not wait for clients.
func (s *shard) yieldToWriters() {
	deadline := time.Now().Add(maxWriterYield)
	for {
		active := len(s.writeSem)
		if active <= 1 || int(s.commitQueueLen.Load()) >= active || time.Now().After(deadline) {
			return
		}
		runtime.Gosched()
	}
}

// noteCommit is called when n writers are about to get their answer after a
// commit that took d. It decides whether the next commit waits for them.
func (s *shard) noteCommit(n int, d time.Duration) {
	s.commitMu.Lock()
	if s.recentReleased == 0 {
		s.recentReleased = 16 // do not judge by the first few writes
	}
	// One commit says little, because a writer that just happens to arrive now
	// looks like one that returns. So this is an average of about 32 commits.
	s.recentReleased += float64(s.released) - s.recentReleased/32
	s.recentReturned += float64(s.returned) - s.recentReturned/32
	s.released, s.returned = n, 0
	s.releasedAt = time.Now()
	s.returnIn = min(groupCommitWait, d*3/4)
	s.expect = n + len(s.commitQueue)
	s.commitMu.Unlock()
}

func (s *shard) takeCommitQueue() []*commitRequest {
	s.commitMu.Lock()
	q := s.commitQueue
	s.commitQueue = nil
	s.commitQueueLen.Store(0)
	s.commitMu.Unlock()
	return q
}

func (s *shard) drainCommits() {
	for {
		batch := s.takeCommitQueue()
		if len(batch) == 0 {
			return
		}
		s.commitBatch(batch)
	}
}

// commitBatch runs all callbacks in one bbolt Update (one fsync) and
// notifies waiters. A failing callback is removed and retried alone, matching
// bbolt Batch's failure isolation so other callers in the group still succeed.
func (s *shard) commitBatch(batch []*commitRequest) {
	s.swapMu.RLock()
	defer s.swapMu.RUnlock()
	s.commitBatchCount.Add(1)

	remaining := batch
	var solo []*commitRequest
	for len(remaining) > 0 {
		failIdx := -1
		start := time.Now()
		err := s.bdb().Update(func(tx *bolt.Tx) error {
			for i, req := range remaining {
				if callErr := safelyCommitCall(req.fn, tx); callErr != nil {
					failIdx = i
					return callErr
				}
			}
			return nil
		})
		if failIdx >= 0 {
			failed := remaining[failIdx]
			remaining = append(remaining[:failIdx], remaining[failIdx+1:]...)
			solo = append(solo, failed)
			continue
		}
		if err != nil {
			for _, req := range remaining {
				req.done <- err
			}
			remaining = nil
			break
		}
		s.observeCommit(start, len(remaining))
		s.noteCommit(len(remaining), time.Since(start))
		for _, req := range remaining {
			req.done <- nil
		}
		remaining = nil
	}

	// Re-run callbacks that failed inside the group on their own so a
	// constraint violation or missing node only fails that caller.
	for _, req := range solo {
		start := time.Now()
		err := s.bdb().Update(func(tx *bolt.Tx) error {
			return safelyCommitCall(req.fn, tx)
		})
		if err == nil {
			s.observeCommit(start, 1)
		}
		req.done <- err
	}
}

func safelyCommitCall(fn func(tx *bolt.Tx) error, tx *bolt.Tx) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("graphdb: write callback panicked: %v", p)
		}
	}()
	return fn(tx)
}

// writeUpdateSingle is like writeUpdate but uses a dedicated bbolt
// Update() transaction that is NOT batched. Use this for operations
// that must run in isolation (e.g. bucket creation, compaction).
func (s *shard) writeUpdateSingle(ctx context.Context, fn func(tx *bolt.Tx) error) error {
	if err := s.acquireWrite(ctx); err != nil {
		return err
	}
	defer s.releaseWrite()
	s.swapMu.RLock()
	start := time.Now()
	err := s.bdb().Update(fn)
	if err == nil {
		s.observeCommit(start, 1)
	}
	s.swapMu.RUnlock()
	if s.owner != nil {
		// Also after an error: a constraint may have refused this write because of
		// one whose caller has not come this far, and a retry must see it.
		s.owner.bumpReadEpoch()
	}
	return err
}

// raiseToAtLeast monotonically raises a to v (never lowers it).
func raiseToAtLeast(a *atomic.Uint64, v uint64) {
	for {
		cur := a.Load()
		if cur >= v {
			return
		}
		if a.CompareAndSwap(cur, v) {
			return
		}
	}
}

// observeNodeID guarantees the allocator will never hand out an ID <= id.
// Used by the WAL applier (followers write leader-assigned IDs directly) and
// by crash recovery, so a promoted follower or restarted leader cannot
// re-allocate an ID that already exists.
func (s *shard) observeNodeID(id NodeID) {
	raiseToAtLeast(&s.nextNodeID, uint64(id))
}

// observeEdgeID is the edge counterpart of observeNodeID.
func (s *shard) observeEdgeID(id EdgeID) {
	raiseToAtLeast(&s.nextEdgeID, uint64(id))
}

// tuneBolt applies per-handle settings that are not part of bolt.Options.
//
// When NoSync is enabled, per-transaction fdatasync is disabled. Set
// MaxBatchDelay=0 so Batch() fires immediately instead of waiting the
// default 10ms to collect concurrent callers. Natural batching still occurs
// for truly concurrent writers arriving in the same ~µs window. Without
// this, each write pays a 10ms artificial delay even though there's no
// fsync to amortize.
func tuneBolt(db *bolt.DB, noSync bool) {
	if noSync {
		db.MaxBatchDelay = 0
	}
}

// allocNodeID atomically allocates a new node ID.
func (s *shard) allocNodeID() NodeID {
	return NodeID(s.nextNodeID.Add(1))
}

// allocEdgeID atomically allocates a new edge ID.
func (s *shard) allocEdgeID() EdgeID {
	return EdgeID(s.nextEdgeID.Add(1))
}

// persistCounters writes the current atomic counters to the meta bucket.
// Must be called within a write transaction.
func (s *shard) persistCounters(tx *bolt.Tx) error {
	meta := tx.Bucket(bucketMeta)
	if err := meta.Put(metaNextNodeID, encodeUint64(s.nextNodeID.Load())); err != nil {
		return err
	}
	if err := meta.Put(metaNextEdgeID, encodeUint64(s.nextEdgeID.Load())); err != nil {
		return err
	}
	if err := meta.Put(metaNodeCount, encodeUint64(s.nodeCount.Load())); err != nil {
		return err
	}
	if err := meta.Put(metaEdgeCount, encodeUint64(s.edgeCount.Load())); err != nil {
		return err
	}
	return nil
}

// backgroundSync periodically calls db.Sync() to flush dirty pages to disk.
// Only runs when NoSync=true (per-tx fdatasync disabled). The goroutine exits
// when stopSync is closed, performing one final sync before returning.
func (s *shard) backgroundSync() {
	defer close(s.syncDone)
	interval := s.syncInterval
	if interval <= 0 {
		interval = shardSyncInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopSync:
			// Final sync before exit — ensures all committed data reaches disk.
			s.syncFile()
			return
		case <-ticker.C:
			s.syncFile()
		}
	}
}

// syncFile fsyncs the shard file. The swap lock keeps compaction and
// snapshot restore from replacing s.db meanwhile.
func (s *shard) syncFile() {
	s.swapMu.RLock()
	defer s.swapMu.RUnlock()
	_ = s.bdb().Sync()
}

// stopCommitLoop stops the group-commit coordinator, flushing queued writes.
func (s *shard) stopCommitLoop() {
	if s.commitStop == nil {
		return
	}
	s.commitMu.Lock()
	s.commitClosed = true
	s.commitMu.Unlock()
	close(s.commitStop)
	<-s.commitDone
}

// close closes the bbolt database. exactCounts: no write is still running that
// has to update the counters, so the next open can trust them.
func (s *shard) close(exactCounts bool) error {
	// Stop group commit first so all accepted writes finish before the file
	// is synced/closed.
	s.stopCommitLoop()

	// Stop background sync goroutine first (if running).
	// This triggers a final db.Sync() inside the goroutine.
	if s.stopSync != nil {
		close(s.stopSync)
		<-s.syncDone // wait for final sync to complete
	}

	// Persist final counter state.
	if !s.bdb().IsReadOnly() {
		_ = s.bdb().Update(func(tx *bolt.Tx) error {
			if err := s.persistCounters(tx); err != nil {
				return err
			}
			// Store the list of free pages, so that the next open does not
			// have to find them by reading the whole file.
			tx.DB().NoFreelistSync = false
			if exactCounts {
				return markCleanClose(tx)
			}
			return nil
		})
		// Sync the counter update to disk (background sync is already stopped).
		_ = s.bdb().Sync()
	}
	return s.bdb().Close()
}

// fileSize returns the size of the database file in bytes.
func (s *shard) fileSize() (int64, error) {
	info, err := os.Stat(s.path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}
