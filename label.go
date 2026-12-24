package graphdb

import (
	"context"
	"errors"
	"fmt"
	"slices"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

// AddNodeWithLabels creates a new node with labels and properties.
// Labels are stored separately from properties for efficient label-based lookups.
func (db *DB) AddNodeWithLabels(labels []string, props Props) (NodeID, error) {
	if db.isClosed() {
		return 0, fmt.Errorf("graphdb: database is closed")
	}
	if err := db.writeGuard(); err != nil {
		return 0, err
	}
	if db.RaftMode() {
		return db.raftAddNode(context.Background(), labels, props)
	}
	defer db.lockWriteOrder()()

	s := db.primaryShard()
	id := s.allocNodeID()
	target := db.shardFor(id)

	data, err := encodeProps(props)
	if err != nil {
		return 0, fmt.Errorf("graphdb: failed to encode node properties: %w", err)
	}

	var labelData []byte
	if len(labels) > 0 {
		labelData, err = msgpack.Marshal(labels)
		if err != nil {
			return 0, fmt.Errorf("graphdb: failed to encode labels: %w", err)
		}
	}

	err = target.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		// Enforce unique constraints within the same transaction (serialized by bbolt).
		if err := db.checkUniqueConstraintsInTx(tx, labels, props, 0); err != nil {
			return err
		}

		if err := tx.Bucket(bucketNodes).Put(encodeNodeID(id), data); err != nil {
			return err
		}
		if err := db.indexNodeProps(tx, id, props); err != nil {
			return err
		}
		// Store labels.
		if len(labelData) > 0 {
			if err := tx.Bucket(bucketNodeLabels).Put(encodeNodeID(id), labelData); err != nil {
				return err
			}
			// Maintain label index.
			idxBucket := tx.Bucket(bucketIdxNodeLabel)
			for _, label := range labels {
				if err := idxBucket.Put(encodeLabelIndexKey(label, id), nil); err != nil {
					return err
				}
			}
		}
		// Update unique constraint index.
		if err := db.indexUniqueConstraints(tx, id, labels, props); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		db.log.Error("failed to add node with labels", "error", err)
		return 0, fmt.Errorf("graphdb: failed to add node: %w", err)
	}
	target.nodeCount.Add(1)

	if err := db.walAppend(OpAddNodeWithLabels, WALAddNodeWithLabels{ID: id, Labels: labels, Props: props}); err != nil {
		return 0, err
	}
	db.ncache.Put(&Node{ID: id, Labels: labels, Props: props})
	db.log.Debug("node added", "id", id, "labels", labels)
	return id, nil
}

// AddLabel adds one or more labels to an existing node.
func (db *DB) AddLabel(id NodeID, labels ...string) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}
	if err := db.writeGuard(); err != nil {
		return err
	}
	if db.RaftMode() {
		if len(labels) == 0 {
			return nil
		}
		return db.raftOp(context.Background(), OpAddLabel, WALAddLabel{ID: id, Labels: labels})
	}
	defer db.lockWriteOrder()()
	if len(labels) == 0 {
		return nil
	}

	s := db.shardFor(id)
	err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		// Verify node exists and load its properties.
		nodeData := tx.Bucket(bucketNodes).Get(encodeNodeID(id))
		if nodeData == nil {
			return fmt.Errorf("graphdb: node %d not found", id)
		}

		// Load existing labels.
		existing := loadLabels(tx, id)

		// Merge: add only new labels.
		labelSet := make(map[string]bool, len(existing))
		for _, l := range existing {
			labelSet[l] = true
		}
		var added []string
		for _, l := range labels {
			if !labelSet[l] {
				existing = append(existing, l)
				added = append(added, l)
			}
		}
		if len(added) == 0 {
			return nil // nothing new
		}

		// Enforce unique constraints for the newly added labels.
		if len(added) > 0 {
			props, err := decodeProps(nodeData)
			if err == nil && len(props) > 0 {
				if err := db.checkUniqueConstraintsInTx(tx, added, props, id); err != nil {
					return err
				}
			}
		}

		// Persist labels.
		data, err := msgpack.Marshal(existing)
		if err != nil {
			return err
		}
		if err := tx.Bucket(bucketNodeLabels).Put(encodeNodeID(id), data); err != nil {
			return err
		}

		// Add index entries for new labels.
		idxBucket := tx.Bucket(bucketIdxNodeLabel)
		for _, l := range added {
			if err := idxBucket.Put(encodeLabelIndexKey(l, id), nil); err != nil {
				return err
			}
		}

		// Update unique constraint index for the new labels.
		if len(added) > 0 {
			props, _ := decodeProps(nodeData)
			if len(props) > 0 {
				if err := db.indexUniqueConstraints(tx, id, added, props); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		db.log.Error("failed to add labels", "id", id, "labels", labels, "error", err)
		return err
	}
	if err := db.walAppend(OpAddLabel, WALAddLabel{ID: id, Labels: labels}); err != nil {
		return err
	}
	db.ncache.Invalidate(id)
	db.log.Debug("labels added", "id", id, "labels", labels)
	return nil
}

// RemoveLabel removes one or more labels from an existing node.
func (db *DB) RemoveLabel(id NodeID, labels ...string) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}
	if err := db.writeGuard(); err != nil {
		return err
	}
	if db.RaftMode() {
		if len(labels) == 0 {
			return nil
		}
		return db.raftOp(context.Background(), OpRemoveLabel, WALRemoveLabel{ID: id, Labels: labels})
	}
	defer db.lockWriteOrder()()
	if len(labels) == 0 {
		return nil
	}

	s := db.shardFor(id)
	err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		_, err := db.removeLabelsInTx(tx, id, labels)
		return err
	})
	if err != nil {
		db.log.Error("failed to remove labels", "id", id, "labels", labels, "error", err)
		return err
	}
	if err := db.walAppend(OpRemoveLabel, WALRemoveLabel{ID: id, Labels: labels}); err != nil {
		return err
	}
	db.ncache.Invalidate(id)
	db.log.Debug("labels removed", "id", id, "labels", labels)
	return nil
}

// removeLabelsInTx removes labels from a node together with their label-index
// and unique-constraint entries. It reports whether the node had any of them.
func (db *DB) removeLabelsInTx(tx *bolt.Tx, id NodeID, labels []string) (bool, error) {
	key := encodeNodeID(id)
	nodeData := tx.Bucket(bucketNodes).Get(key)
	if nodeData == nil {
		return false, fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	var kept, removed []string
	for _, l := range loadLabels(tx, id) {
		if slices.Contains(labels, l) {
			removed = append(removed, l)
		} else {
			kept = append(kept, l)
		}
	}
	if len(removed) == 0 {
		return false, nil
	}
	// Unique constraints are scoped to a label: the node no longer holds the
	// values for labels it lost.
	props, err := decodeProps(nodeData)
	if err != nil {
		return false, err
	}
	if err := db.unindexUniqueConstraints(tx, id, removed, props); err != nil {
		return false, err
	}
	if len(kept) == 0 {
		err = tx.Bucket(bucketNodeLabels).Delete(key)
	} else {
		var data []byte
		if data, err = marshalSorted(kept); err == nil {
			err = tx.Bucket(bucketNodeLabels).Put(key, data)
		}
	}
	if err != nil {
		return false, err
	}
	idx := tx.Bucket(bucketIdxNodeLabel)
	for _, l := range removed {
		if err := idx.Delete(encodeLabelIndexKey(l, id)); err != nil {
			return false, err
		}
	}
	return true, nil
}

// GetLabels returns the labels for a node.
func (db *DB) GetLabels(id NodeID) ([]string, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	s := db.shardFor(id)
	var labels []string
	err := s.view(func(tx *bolt.Tx) error {
		if tx.Bucket(bucketNodes).Get(encodeNodeID(id)) == nil {
			return fmt.Errorf("graphdb: node %d not found", id)
		}
		labels = loadLabels(tx, id)
		return nil
	})
	return labels, err
}

// countByLabel counts label-index entries without decoding node properties or
// labels. Used by aggregate count() fast paths (count(*) / count(var)).
func (db *DB) countByLabel(ctx context.Context, label string) (int64, error) {
	if db.isClosed() {
		return 0, fmt.Errorf("graphdb: database is closed")
	}
	prefix := encodeLabelIndexPrefix(label)
	var total int64
	for _, s := range db.shards {
		err := s.view(func(tx *bolt.Tx) error {
			b := tx.Bucket(bucketIdxNodeLabel)
			if b == nil {
				return nil
			}
			c := b.Cursor()
			for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return errContextDone
					}
				}
				if len(k) >= len(prefix)+8 {
					total++
				}
			}
			return nil
		})
		if errors.Is(err, errContextDone) && ctx != nil {
			return 0, ctx.Err()
		}
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}

// FindByLabel returns all nodes that have the given label.
// Uses the idx_node_label index for O(matches) performance.
func (db *DB) FindByLabel(label string) ([]*Node, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	db.labelScans.Add(1)

	prefix := encodeLabelIndexPrefix(label)
	var nodes []*Node

	for _, s := range db.shards {
		err := s.view(func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxNodeLabel)
			nodeBucket := tx.Bucket(bucketNodes)
			labelBucket := tx.Bucket(bucketNodeLabels)
			nodeLookup := newOrderedNodeLookup(nodeBucket)
			labelLookup := newOrderedNodeLookup(labelBucket)

			c := idxBucket.Cursor()
			for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
				nodeIDBytes := k[len(prefix):]
				if len(nodeIDBytes) < 8 {
					continue
				}
				nodeID := decodeNodeID(nodeIDBytes)

				data := nodeLookup.get(nodeID)
				if data == nil {
					continue
				}
				props, err := decodeProps(data)
				if err != nil {
					continue
				}

				var labels []string
				if ldata := labelLookup.get(nodeID); ldata != nil {
					_ = msgpack.Unmarshal(ldata, &labels)
				}

				nodes = append(nodes, &Node{ID: nodeID, Labels: labels, Props: props})
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	return nodes, nil
}

// forEachByLabel streams all nodes that have the given label through fn,
// decoding one node at a time. Unlike FindByLabel it does not materialize
// the whole label, so callers can stop early (LIMIT push-down) by returning
// a non-nil error from fn such as errLimitReached.
func (db *DB) forEachByLabel(ctx context.Context, label string, fn func(*Node) error) error {
	return db.forEachByLabelSelective(ctx, label, true, true, fn)
}

// forEachByLabelSelective streams label members and only decodes the fields
// the caller needs (e.g. aggregation/projection over scalar properties skips
// decoding the per-node label list).
func (db *DB) forEachByLabelSelective(ctx context.Context, label string, needProps, needLabels bool, fn func(*Node) error) error {
	return db.forEachByLabelProjected(ctx, label, needProps, needLabels, nil, fn)
}

// forEachByLabelProjected is forEachByLabelSelective with an optional property
// projection: when projectProps is non-nil and needProps is true, only those
// property keys are decoded. The caller must pass every property key any
// expression in the query can observe. A nil projectProps means decode all
// properties.
func (db *DB) forEachByLabelProjected(ctx context.Context, label string, needProps, needLabels bool, projectProps map[string]bool, fn func(*Node) error) error {
	return db.forEachByLabelProjectedMode(ctx, label, needProps, needLabels, projectProps, false, fn)
}

// forEachByLabelProjectedReuse streams label members through one reusable Node
// and Props map. The callback must consume n synchronously and must not retain
// the pointer. It is used by streaming aggregation/distinct/scalar-top-K scans
// that project the node to scalar values before storing anything.
func (db *DB) forEachByLabelProjectedReuse(ctx context.Context, label string, needProps, needLabels bool, projectProps map[string]bool, fn func(*Node) error) error {
	return db.forEachByLabelProjectedMode(ctx, label, needProps, needLabels, projectProps, true, fn)
}

// forEachByLabelFilteredReuse streams label members through a reusable Node
// while decoding filter and projection properties separately. A node failing
// filterFn never pays to decode properties that only matchFn can observe.
// The callback Node pointers are reused and must not be retained.
func (db *DB) forEachByLabelFilteredReuse(ctx context.Context, label string, filterProps, matchProps map[string]bool, filterFn func(*Node) (bool, error), matchFn func(*Node) error) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}
	prefix := encodeLabelIndexPrefix(label)
	db.labelScans.Add(1)
	sameProps := samePropSet(filterProps, matchProps)

	for _, s := range db.shards {
		err := s.view(func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxNodeLabel)
			nodeBucket := tx.Bucket(bucketNodes)
			if idxBucket == nil || nodeBucket == nil {
				return nil
			}
			nodeLookup := newOrderedNodeLookup(nodeBucket)
			var visited uint64
			defer func() {
				if visited > 0 {
					db.labelNodesVisited.Add(visited)
				}
			}()
			var filterReuse, matchReuse Props
			var node Node

			c := idxBucket.Cursor()
			for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
				if ctx != nil && visited&0x3ff == 0 {
					if err := ctx.Err(); err != nil {
						return errContextDone
					}
				}
				nodeIDBytes := k[len(prefix):]
				if len(nodeIDBytes) < 8 {
					continue
				}
				nodeID := decodeNodeID(nodeIDBytes)
				data := nodeLookup.get(nodeID)
				if data == nil {
					continue
				}

				if sameProps {
					node = Node{ID: nodeID}
					if len(filterProps) > 0 {
						props, err := decodePropsSelectiveInto(data, filterProps, filterReuse)
						if err != nil {
							continue
						}
						filterReuse = props
						node.Props = props
					}
					visited++
					ok, err := filterFn(&node)
					if err != nil {
						return err
					}
					if !ok {
						continue
					}
					if err := matchFn(&node); err != nil {
						return err
					}
					continue
				}

				node = Node{ID: nodeID}
				if len(filterProps) > 0 {
					props, err := decodePropsSelectiveInto(data, filterProps, filterReuse)
					if err != nil {
						continue
					}
					filterReuse = props
					node.Props = props
				}
				visited++
				ok, err := filterFn(&node)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				node = Node{ID: nodeID}
				if len(matchProps) > 0 {
					props, err := decodePropsSelectiveInto(data, matchProps, matchReuse)
					if err != nil {
						continue
					}
					matchReuse = props
					node.Props = props
				}
				if err := matchFn(&node); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, errContextDone) && ctx != nil {
				return ctx.Err()
			}
			return err
		}
	}
	return nil
}

func samePropSet(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

func (db *DB) forEachByLabelProjectedMode(ctx context.Context, label string, needProps, needLabels bool, projectProps map[string]bool, reuse bool, fn func(*Node) error) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}

	prefix := encodeLabelIndexPrefix(label)
	db.labelScans.Add(1)
	canReuse := reuse && needProps && projectProps != nil && !needLabels

	for _, s := range db.shards {
		err := s.view(func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxNodeLabel)
			nodeBucket := tx.Bucket(bucketNodes)
			nodeLookup := newOrderedNodeLookup(nodeBucket)
			var labelLookup *orderedNodeLookup
			var visited uint64
			defer func() {
				if visited > 0 {
					db.labelNodesVisited.Add(visited)
				}
			}()
			var reuseNode Node
			var reuseProps Props

			c := idxBucket.Cursor()
			for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
				if ctx != nil && visited&0x3ff == 0 {
					if err := ctx.Err(); err != nil {
						return errContextDone
					}
				}
				nodeIDBytes := k[len(prefix):]
				if len(nodeIDBytes) < 8 {
					continue
				}
				nodeID := decodeNodeID(nodeIDBytes)

				data := nodeLookup.get(nodeID)
				if data == nil {
					continue
				}
				var n *Node
				if canReuse {
					props, err := decodePropsSelectiveInto(data, projectProps, reuseProps)
					if err != nil {
						continue
					}
					reuseProps = props
					reuseNode = Node{ID: nodeID, Props: props}
					n = &reuseNode
				} else {
					n = &Node{ID: nodeID}
					if needProps {
						var props Props
						var err error
						if projectProps != nil {
							props, err = decodePropsSelective(data, projectProps)
						} else {
							props, err = decodeProps(data)
						}
						if err != nil {
							continue
						}
						n.Props = props
					}
					if needLabels {
						if labelLookup == nil {
							labelLookup = newOrderedNodeLookup(tx.Bucket(bucketNodeLabels))
						}
						if ldata := labelLookup.get(nodeID); ldata != nil {
							_ = msgpack.Unmarshal(ldata, &n.Labels)
						}
					}
				}

				visited++
				if err := fn(n); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, errContextDone) && ctx != nil {
				return ctx.Err()
			}
			return err
		}
	}
	return nil
}

// HasLabel checks if a node has a specific label.
func (db *DB) HasLabel(id NodeID, label string) (bool, error) {
	labels, err := db.GetLabels(id)
	if err != nil {
		return false, err
	}
	for _, l := range labels {
		if l == label {
			return true, nil
		}
	}
	return false, nil
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// encodeLabelIndexKey creates: "Label\x00" + nodeID(8 bytes big-endian)
func encodeLabelIndexKey(label string, id NodeID) []byte {
	b := []byte(label)
	key := make([]byte, len(b)+1+8)
	copy(key, b)
	key[len(b)] = 0x00
	encodeUint64Into(key[len(b)+1:], uint64(id))
	return key
}

func appendLabelIndexKey(dst []byte, label string, id NodeID) []byte {
	dst = dst[:0]
	dst = append(dst, label...)
	dst = append(dst, 0x00)
	var idb [8]byte
	putNodeID(idb[:], id)
	return append(dst, idb[:]...)
}

// encodeLabelIndexPrefix creates: "Label\x00"
func encodeLabelIndexPrefix(label string) []byte {
	b := []byte(label)
	prefix := make([]byte, len(b)+1)
	copy(prefix, b)
	prefix[len(b)] = 0x00
	return prefix
}

// encodeUint64Into writes a uint64 big-endian into an existing slice.
func encodeUint64Into(buf []byte, v uint64) {
	buf[0] = byte(v >> 56)
	buf[1] = byte(v >> 48)
	buf[2] = byte(v >> 40)
	buf[3] = byte(v >> 32)
	buf[4] = byte(v >> 24)
	buf[5] = byte(v >> 16)
	buf[6] = byte(v >> 8)
	buf[7] = byte(v)
}

// hasPrefix is a local helper to avoid importing bytes in this file.
func hasPrefix(s, prefix []byte) bool {
	if len(s) < len(prefix) {
		return false
	}
	for i, b := range prefix {
		if s[i] != b {
			return false
		}
	}
	return true
}

// loadLabels reads labels for a node from the node_labels bucket.
func loadLabels(tx *bolt.Tx, id NodeID) []string {
	data := tx.Bucket(bucketNodeLabels).Get(encodeNodeID(id))
	if data == nil {
		return nil
	}
	var labels []string
	if err := msgpack.Unmarshal(data, &labels); err != nil {
		return nil
	}
	return labels
}
