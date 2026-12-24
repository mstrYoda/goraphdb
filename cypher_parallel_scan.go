package graphdb

import (
	"context"
	"errors"
	"fmt"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// parallelStreamingLabelScan runs a full label scan for a streaming
// aggregation/DISTINCT projection across partition workers. Each worker
// reuses one Node/Props map; merge preserves deterministic first-seen ordering.
func (db *DB) parallelStreamingLabelScan(ctx context.Context, q *CypherQuery, varName, label string, workers int, projectProps map[string]bool) (*CypherResult, error) {
	results := make([]*nodeStreamProjector, workers)
	for i := range results {
		p, ok := db.newNodeStreamProjector(q, varName)
		if !ok || !p.canReuseNode() {
			return nil, fmt.Errorf("graphdb: parallel scan projector cannot reuse nodes")
		}
		results[i] = p
	}
	prefix := encodeLabelIndexPrefix(label)
	_, errs := db.scanLabelParallel(ctx, label, workers, func(w int, tx *bolt.Tx, startID, endID uint64) (uint64, error) {
		proj := results[w]
		var node Node
		var props Props
		return forEachLabelNodeRangeTx(ctx, tx, prefix, startID, endID, func(id NodeID, data []byte) error {
			p, err := decodePropsSelectiveInto(data, projectProps, props)
			if err != nil {
				return nil
			}
			props = p
			node.ID = id
			node.Props = props
			node.Labels = nil
			if err := proj.add(&node); err != nil {
				return err
			}
			if db.governor.checkRowCount(proj.count) != nil {
				return errRowLimitReached
			}
			return nil
		})
	})
	if err := firstScanError(errs, ctx); err != nil {
		if errors.Is(err, errRowLimitReached) {
			return nil, ErrResultTooLarge
		}
		return nil, err
	}
	merged := results[0]
	for w := 1; w < workers; w++ {
		if err := merged.merge(results[w]); err != nil {
			return nil, err
		}
	}
	return merged.finish()
}

// parallelScalarTopK runs a partitioned label scan for a single-property
// ORDER BY + LIMIT query, merging worker heaps into a deterministic global
// top-K set. Only the ORDER BY property is decoded during the scan; the
// selected top-K nodes are hydrated with full properties afterwards.
func (db *DB) parallelScalarTopK(ctx context.Context, label, prop string, desc bool, needed, workers int) (*scalarTopKHeap, error) {
	heaps := make([]*scalarTopKHeap, workers)
	for i := range heaps {
		heaps[i] = newScalarTopKHeap(desc, needed)
	}
	prefix := encodeLabelIndexPrefix(label)
	_, errs := db.scanLabelParallel(ctx, label, workers, func(w int, tx *bolt.Tx, startID, endID uint64) (uint64, error) {
		h := heaps[w]
		return forEachLabelNodeRangeTx(ctx, tx, prefix, startID, endID, func(id NodeID, data []byte) error {
			key, ok := decodeNodePropFast(data, prop)
			if !ok {
				return nil
			}
			h.offerID(key, id)
			return nil
		})
	})
	if err := firstScanError(errs, ctx); err != nil {
		return nil, err
	}
	global := newScalarTopKHeap(desc, needed)
	for _, h := range heaps {
		for _, item := range h.items {
			global.offerOwned(item.key, item.node)
		}
	}
	for i := range global.items {
		id := global.items[i].node.ID
		if full, err := db.getNode(id); err == nil && full != nil {
			global.items[i].node = full
		}
	}
	return global, nil
}
