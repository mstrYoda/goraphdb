package graphdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"runtime"
	"sync"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// parallelLabelScanThreshold is the minimum node-ID space before a label scan
// is split across reader goroutines. Small scans stay single-goroutine to
// avoid scheduling overhead.
const parallelLabelScanThreshold = 4096

// parallelScanWorkers returns a bounded worker count for per-query parallel
// scans. It is capped at 4 so concurrent query load does not explode into
// excessive bbolt read transactions on the same shard.
func parallelScanWorkers() int {
	n := runtime.GOMAXPROCS(0)
	if n > 4 {
		n = 4
	}
	if n < 1 {
		n = 1
	}
	return n
}

// forEachLabelNodeRangeTx iterates label-index members whose node ID is in
// [startID, endID), reading raw node bytes from one read transaction. It does
// not decode properties; the callback can reuse its own buffers.
func forEachLabelNodeRangeTx(ctx context.Context, tx *bolt.Tx, prefix []byte, startID, endID uint64, fn func(NodeID, []byte) error) (uint64, error) {
	idxBucket := tx.Bucket(bucketIdxNodeLabel)
	nodeBucket := tx.Bucket(bucketNodes)
	if idxBucket == nil || nodeBucket == nil {
		return 0, nil
	}
	startKey := make([]byte, len(prefix)+8)
	copy(startKey, prefix)
	binary.BigEndian.PutUint64(startKey[len(prefix):], startID)
	nodeLookup := newOrderedNodeLookup(nodeBucket)
	var visited uint64
	c := idxBucket.Cursor()
	for k, _ := c.Seek(startKey); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
		if len(k) < len(prefix)+8 {
			continue
		}
		nodeID := NodeID(binary.BigEndian.Uint64(k[len(prefix) : len(prefix)+8]))
		if uint64(nodeID) >= endID {
			break
		}
		if uint64(nodeID) < startID {
			continue
		}
		if ctx != nil && visited&0x3ff == 0 {
			if err := ctx.Err(); err != nil {
				return visited, errContextDone
			}
		}
		data := nodeLookup.get(nodeID)
		if data == nil {
			continue
		}
		visited++
		if err := fn(nodeID, data); err != nil {
			return visited, err
		}
	}
	return visited, nil
}

// scanLabelParallel partitions the single shard's node-ID range across workers,
// each running a bbolt read transaction over the label index. fn is invoked
// once per worker with its node-ID range; worker-local state is the caller's
// responsibility. It returns per-worker visited counts and errors in worker
// order and updates the planner/scan counters once.
func (db *DB) scanLabelParallel(ctx context.Context, label string, workers int, fn func(worker int, tx *bolt.Tx, startID, endID uint64) (uint64, error)) ([]uint64, []error) {
	s := db.shards[0]
	lastID := s.nextNodeID.Load()
	visited := make([]uint64, workers)
	errs := make([]error, workers)
	if lastID == 0 || workers < 1 {
		db.labelScans.Add(1)
		return visited, errs
	}
	// nextNodeID stores the highest allocated ID (alloc uses Add(1)), so the
	// exclusive scan upper bound is lastID+1.
	maxExclusive := lastID + 1
	if maxExclusive < lastID {
		maxExclusive = lastID
	}
	chunk := (maxExclusive + uint64(workers) - 1) / uint64(workers)
	if chunk == 0 {
		chunk = 1
	}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		start := uint64(w) * chunk
		if start >= maxExclusive {
			continue
		}
		end := start + chunk
		if end > maxExclusive {
			end = maxExclusive
		}
		wg.Add(1)
		go func(worker int, startID, endID uint64) {
			defer wg.Done()
			errs[worker] = s.view(func(tx *bolt.Tx) error {
				v, err := fn(worker, tx, startID, endID)
				visited[worker] = v
				return err
			})
		}(w, start, end)
	}
	wg.Wait()
	db.labelScans.Add(1)
	var total uint64
	for _, v := range visited {
		total += v
	}
	if total > 0 {
		db.labelNodesVisited.Add(total)
	}
	return visited, errs
}

func firstScanError(errs []error, ctx context.Context) error {
	for _, err := range errs {
		if err == nil {
			continue
		}
		if err == errContextDone && ctx != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}
