package graphdb

import (
	"context"
	"fmt"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

// appendFill is the fill level of pages in buckets that a batch appends to.
const appendFill = 0.95

// nodeWriteScratch holds reusable buffers for one batch loader transaction.
// arena grows monotonically and each node value is a disjoint subslice (bbolt
// retains value slices until commit); keys may be reused because bbolt clones
// keys on Put.
type nodeWriteScratch struct {
	arena    []byte
	labelKey []byte
	nodeKey  [8]byte
}

func (s *nodeWriteScratch) reset() {
	s.arena = s.arena[:0]
	s.labelKey = s.labelKey[:0]
}

// writeLabeledNodeInTx inserts a node with labels and keeps every index up to
// date (secondary equality, ordered/range, composite, label and unique
// constraint indexes). Must be called within a bbolt write transaction.
func (db *DB) writeLabeledNodeInTx(tx *bolt.Tx, id NodeID, labels []string, labelData []byte, props Props) error {
	return db.writeLabeledNodeInTxScratch(tx, id, labels, labelData, props, nil, true)
}

// writeLabeledNodeInTxScratch is writeLabeledNodeInTx with reusable buffers
// and an optional fast path that skips per-node index bookkeeping when the
// database has no indexes/constraints (bulk load). It must be called within a
// bbolt write transaction; scratch may be nil.
func (db *DB) writeLabeledNodeInTxScratch(tx *bolt.Tx, id NodeID, labels []string, labelData []byte, props Props, scratch *nodeWriteScratch, maintainIndexes bool) error {
	if maintainIndexes {
		if err := db.checkUniqueConstraintsInTx(tx, labels, props, 0); err != nil {
			return err
		}
	}

	var nodeData []byte
	var err error
	if scratch != nil {
		start := len(scratch.arena)
		scratch.arena, err = appendProps(scratch.arena, props)
		if err != nil {
			return fmt.Errorf("graphdb: failed to encode node properties: %w", err)
		}
		nodeData = scratch.arena[start:len(scratch.arena)]
	} else {
		nodeData, err = encodeProps(props)
		if err != nil {
			return fmt.Errorf("graphdb: failed to encode node properties: %w", err)
		}
	}

	var keySlice []byte
	if scratch != nil {
		keySlice = putNodeID(scratch.nodeKey[:], id)
	} else {
		keySlice = encodeNodeID(id)
	}
	if err := tx.Bucket(bucketNodes).Put(keySlice, nodeData); err != nil {
		return err
	}
	if maintainIndexes {
		if err := db.indexNodeProps(tx, id, props); err != nil {
			return err
		}
	}
	if len(labels) > 0 {
		if err := tx.Bucket(bucketNodeLabels).Put(keySlice, labelData); err != nil {
			return err
		}
		idxBucket := tx.Bucket(bucketIdxNodeLabel)
		for _, label := range labels {
			var labelKey []byte
			if scratch != nil {
				labelKey = appendLabelIndexKey(scratch.labelKey[:0], label, id)
				scratch.labelKey = labelKey[:0]
			} else {
				labelKey = encodeLabelIndexKey(label, id)
			}
			if err := idxBucket.Put(labelKey, nil); err != nil {
				return err
			}
		}
	}
	if maintainIndexes {
		return db.indexUniqueConstraints(tx, id, labels, props)
	}
	return nil
}

// AddNodeBatchWithLabels creates multiple nodes sharing the same labels in
// transactional batches, maintaining all indexes and enforcing unique
// constraints. It is the canonical bulk-import API.
//
// On a single-shard database the whole batch is atomic: if any node violates
// a unique constraint the batch fails and nothing is written. On multi-shard
// databases each shard's group is committed in its own transaction (same
// model as the rest of the API).
func (db *DB) AddNodeBatchWithLabels(labels []string, propsList []Props) ([]NodeID, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	if err := db.writeGuard(); err != nil {
		return nil, err
	}
	if db.RaftMode() {
		ids := make([]NodeID, len(propsList))
		for i := range propsList {
			id, err := db.raftAddNode(context.Background(), labels, propsList[i])
			if err != nil {
				return nil, err
			}
			ids[i] = id
		}
		return ids, nil
	}
	if len(propsList) == 0 {
		return []NodeID{}, nil
	}
	defer db.lockWriteOrder()()

	s := db.primaryShard()
	ids := make([]NodeID, len(propsList))
	for i := range propsList {
		ids[i] = s.allocNodeID()
	}

	var labelData []byte
	if len(labels) > 0 {
		var err error
		labelData, err = msgpack.Marshal(labels)
		if err != nil {
			return nil, fmt.Errorf("graphdb: failed to encode labels: %w", err)
		}
	}

	maintainIndexes := db.hasAnyNodeIndexes()
	if len(db.shards) == 1 {
		target := db.shards[0]
		scratch := nodeWriteScratch{arena: make([]byte, 0, len(propsList)*96)}
		err := target.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			scratch.reset()
			tx.Bucket(bucketNodes).FillPercent = appendFill
			for i := range propsList {
				if err := db.writeLabeledNodeInTxScratch(tx, ids[i], labels, labelData, propsList[i], &scratch, maintainIndexes); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			db.log.Error("batch add with labels failed", "count", len(propsList), "error", err)
			return nil, fmt.Errorf("graphdb: batch add failed: %w", err)
		}
		target.nodeCount.Add(uint64(len(propsList)))
	} else {
		groups := make([][]int, len(db.shards))
		for i, id := range ids {
			shardIdx := int(uint64(id) % uint64(len(db.shards)))
			groups[shardIdx] = append(groups[shardIdx], i)
		}
		for shardIdx, indices := range groups {
			if len(indices) == 0 {
				continue
			}
			target := db.shards[shardIdx]
			scratch := nodeWriteScratch{arena: make([]byte, 0, len(indices)*96)}
			err := target.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
				scratch.reset()
				for _, i := range indices {
					if err := db.writeLabeledNodeInTxScratch(tx, ids[i], labels, labelData, propsList[i], &scratch, maintainIndexes); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				db.log.Error("batch add with labels failed", "shard", shardIdx, "count", len(indices), "error", err)
				return nil, fmt.Errorf("graphdb: batch add failed on shard %d: %w", shardIdx, err)
			}
			target.nodeCount.Add(uint64(len(indices)))
		}
	}

	// WAL: record one additive op per node so existing followers replay the
	// batch without a new op type.
	if db.wal != nil {
		for i := range propsList {
			if err := db.walAppend(OpAddNodeWithLabels, WALAddNodeWithLabels{
				ID:     ids[i],
				Labels: labels,
				Props:  propsList[i],
			}); err != nil {
				return nil, err
			}
		}
	}
	db.log.Debug("batch nodes added with labels", "count", len(propsList), "labels", labels)
	return ids, nil
}

// AddNodeBatchWithLabels creates multiple nodes sharing the same labels inside
// the transaction, maintaining all indexes and enforcing unique constraints.
// In Raft mode the mutations are buffered like every other Tx operation.
func (t *Tx) AddNodeBatchWithLabels(labels []string, propsList []Props) ([]NodeID, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActive(); err != nil {
		return nil, err
	}
	if len(propsList) == 0 {
		return []NodeID{}, nil
	}
	if t.rb != nil {
		ids := make([]NodeID, len(propsList))
		for i := range propsList {
			n, err := t.rb.addNode(labels, propsList[i])
			if err != nil {
				return nil, err
			}
			ids[i] = n.ID
		}
		return ids, nil
	}

	var labelData []byte
	if len(labels) > 0 {
		var err error
		labelData, err = msgpack.Marshal(labels)
		if err != nil {
			return nil, fmt.Errorf("graphdb: failed to encode labels: %w", err)
		}
	}

	primary := t.db.primaryShard()
	ids := make([]NodeID, len(propsList))
	btxByShard := make(map[int]*bolt.Tx)
	maintainIndexes := t.db.hasAnyNodeIndexes()
	scratch := nodeWriteScratch{arena: make([]byte, 0, len(propsList)*96)}
	for i, props := range propsList {
		id := primary.allocNodeID()
		ids[i] = id
		shardIdx := t.shardIdxFor(id)

		btx, ok := btxByShard[shardIdx]
		if !ok {
			var err error
			btx, err = t.shardTx(shardIdx)
			if err != nil {
				return nil, err
			}
			btxByShard[shardIdx] = btx
		}

		if err := t.db.writeLabeledNodeInTxScratch(btx, id, labels, labelData, props, &scratch, maintainIndexes); err != nil {
			return nil, err
		}
		t.count(shardIdx, 1, 0)
		t.record(OpAddNodeWithLabels, WALAddNodeWithLabels{ID: id, Labels: labels, Props: props}, id)
	}
	return ids, nil
}
