package graphdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

// Ordered/range property index.
//
// Keys in bucketIdxRange are laid out as:
//
//	propertyName + 0x00 + encodedValue + nodeID(8 bytes, big-endian)
//
// encodedValue is a type-tagged order-preserving encoding of the scalar
// property value: numbers use the standard sign-aware IEEE-754 bit transform,
// strings keep their raw bytes after a type tag, booleans use 0/1. Because
// nodeID is fixed-width at the end of the key, range bounds can be seeked
// with a shorter key (prefix + encoded bound) and decoded keys need no length
// prefix for the value.
const (
	rangeTypeNil    byte = 0x00
	rangeTypeNumber byte = 0x10
	rangeTypeString byte = 0x20
	rangeTypeBool   byte = 0x30
	rangeTypeOther  byte = 0x40 // lists, maps, NaN: only that there is one
)

// HasRangeIndex reports whether an ordered/range index exists for propName.
func (db *DB) HasRangeIndex(propName string) bool {
	_, ok := db.rangeIndexedProps.Load(propName)
	return ok
}

// encodeRangeValue returns an order-preserving encoding of a scalar value.
// Missing/nil properties are encoded with the lowest tag so ORDER BY index
// walks still include them (nil sorts before numbers/strings/bools). ok is
// false for non-scalar values such as nested maps/lists.
func encodeRangeValue(v any) ([]byte, bool) {
	if v == nil {
		return []byte{rangeTypeNil}, true
	}
	switch val := v.(type) {
	case string:
		out := make([]byte, 1+len(val))
		out[0] = rangeTypeString
		copy(out[1:], val)
		return out, true
	case bool:
		out := make([]byte, 2)
		out[0] = rangeTypeBool
		if val {
			out[1] = 1
		}
		return out, true
	}
	if f, ok := toFloat64(v); ok && !math.IsNaN(f) {
		bits := math.Float64bits(f)
		if bits&(1<<63) != 0 {
			bits = ^bits
		} else {
			bits |= 1 << 63
		}
		out := make([]byte, 9)
		out[0] = rangeTypeNumber
		binary.BigEndian.PutUint64(out[1:], bits)
		return out, true
	}
	return nil, false
}

func rangeKeyPrefix(propName string) []byte {
	p := make([]byte, len(propName)+1)
	copy(p, propName)
	p[len(propName)] = 0
	return p
}

// appendRangeValueBytes appends the order-preserving scalar encoding of val.
func appendRangeValueBytes(dst []byte, val any) ([]byte, bool) {
	switch v := val.(type) {
	case nil:
		return append(dst, rangeTypeNil), true
	case string:
		dst = append(dst, rangeTypeString)
		return append(dst, v...), true
	case bool:
		dst = append(dst, rangeTypeBool)
		if v {
			return append(dst, 1), true
		}
		return append(dst, 0), true
	default:
		f, ok := toFloat64(val)
		if !ok || math.IsNaN(f) {
			return dst, false
		}
		bits := math.Float64bits(f)
		if bits&(1<<63) != 0 {
			bits = ^bits
		} else {
			bits |= 1 << 63
		}
		dst = append(dst, rangeTypeNumber)
		var enc [8]byte
		binary.BigEndian.PutUint64(enc[:], bits)
		return append(dst, enc[:]...), true
	}
}

// appendRangeLookupPrefix appends propName + NUL + encoded value for an exact
// range-index lookup (without the trailing 8-byte node ID).
func appendRangeLookupPrefix(dst []byte, propName string, val any) ([]byte, bool) {
	dst = append(dst, propName...)
	dst = append(dst, 0)
	return appendRangeValueBytes(dst, val)
}

// appendRangeKeyValue appends a range-index key for val/nodeID to dst and
// reports whether the value is indexable. It is the allocation-free equivalent
// of makeRangeKey(prefix, encodeRangeValue(val), nodeID).
func appendRangeKeyValue(dst []byte, prefix []byte, val any, nodeID NodeID) ([]byte, bool) {
	dst = append(dst, prefix...)
	var ok bool
	dst, ok = appendRangeValueBytes(dst, val)
	if !ok {
		dst = append(dst, rangeTypeOther)
	}
	var idb [8]byte
	putNodeID(idb[:], nodeID)
	return append(dst, idb[:]...), true
}

func makeRangeKey(prefix, enc []byte, nodeID NodeID) []byte {
	key := make([]byte, len(prefix)+len(enc)+8)
	copy(key, prefix)
	copy(key[len(prefix):], enc)
	binary.BigEndian.PutUint64(key[len(prefix)+len(enc):], uint64(nodeID))
	return key
}

func putRangeIndexEntry(tx *bolt.Tx, propName string, nodeID NodeID, val any) error {
	enc, ok := encodeRangeValue(val)
	if !ok {
		enc = []byte{rangeTypeOther}
	}
	b := tx.Bucket(bucketIdxRange)
	if b == nil {
		return nil
	}
	return b.Put(makeRangeKey(rangeKeyPrefix(propName), enc, nodeID), nil)
}

func deleteRangeIndexEntry(tx *bolt.Tx, propName string, nodeID NodeID, val any) error {
	enc, ok := encodeRangeValue(val)
	if !ok {
		enc = []byte{rangeTypeOther}
	}
	b := tx.Bucket(bucketIdxRange)
	if b == nil {
		return nil
	}
	return b.Delete(makeRangeKey(rangeKeyPrefix(propName), enc, nodeID))
}

// indexNodeRangeProps maintains ordered/range index entries for a node inside
// a bbolt write transaction. Nodes missing a range-indexed property still get
// a nil-tagged entry so ORDER BY index walks include every node.
func (db *DB) indexNodeRangeProps(tx *bolt.Tx, nodeID NodeID, props Props) error {
	var firstErr error
	db.rangeIndexedProps.Range(func(key, _ any) bool {
		propName := key.(string)
		val := props[propName] // missing property encodes as nil
		if err := putRangeIndexEntry(tx, propName, nodeID, val); err != nil {
			firstErr = err
			return false
		}
		return true
	})
	return firstErr
}

// unindexNodeRangeProps removes ordered/range index entries for a node inside
// a bbolt write transaction.
func (db *DB) unindexNodeRangeProps(tx *bolt.Tx, nodeID NodeID, props Props) error {
	var firstErr error
	db.rangeIndexedProps.Range(func(key, _ any) bool {
		propName := key.(string)
		val := props[propName]
		if err := deleteRangeIndexEntry(tx, propName, nodeID, val); err != nil {
			firstErr = err
			return false
		}
		return true
	})
	return firstErr
}

// valueInRange reports whether val satisfies the given range bounds using the
// same comparisons as Cypher (compareValues). It re-verifies decoded nodes so
// stale or precision-collided index entries can never produce wrong rows.
func valueInRange(val, low, high any, lowInclusive, highInclusive bool) bool {
	if val == nil {
		return false
	}
	if _, ok := encodeRangeValue(val); !ok {
		return false
	}
	if low != nil {
		cmp := compareValues(val, low)
		if lowInclusive {
			if cmp < 0 {
				return false
			}
		} else if cmp <= 0 {
			return false
		}
	}
	if high != nil {
		cmp := compareValues(val, high)
		if highInclusive {
			if cmp > 0 {
				return false
			}
		} else if cmp >= 0 {
			return false
		}
	}
	return true
}

// FindByRange returns all nodes whose property propName falls inside the given
// bounds. A nil bound means unbounded in that direction. Order of the returned
// slice across shards is unspecified; within a single shard it is ascending by
// property value.
func (db *DB) FindByRange(propName string, low, high any, lowInclusive, highInclusive bool) ([]*Node, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	if !db.HasRangeIndex(propName) {
		// No ordered index: fall back to a full scan.
		var nodes []*Node
		err := db.forEachNode(func(n *Node) error {
			val, ok := n.Props[propName]
			if ok && valueInRange(val, low, high, lowInclusive, highInclusive) {
				nodes = append(nodes, n)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		return nodes, nil
	}

	var nodes []*Node
	err := db.scanRangeIndexShards(context.Background(), db.shards, propName, low, high, lowInclusive, highInclusive, true, false, func(n *Node) error {
		nodes = append(nodes, n)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return nodes, nil
}

// scanRangeIndexShards streams nodes matching the property range from the
// ordered index. With forward=true it walks ascending, otherwise descending.
// When includeMissing is true and both bounds are nil (ORDER BY scan), nodes
// missing the property are included at their nil-tagged position.
// fn may return an error (e.g. errLimitReached) to stop scanning.
func (db *DB) scanRangeIndexShards(ctx context.Context, shards []*shard, propName string, low, high any, lowInclusive, highInclusive, forward bool, includeMissing bool, fn func(*Node) error) error {
	prefix := rangeKeyPrefix(propName)

	var lowEnc, highEnc []byte
	if low != nil {
		enc, ok := encodeRangeValue(low)
		if !ok {
			return nil // impossible bound type: no indexed value can match
		}
		lowEnc = enc
	}
	if high != nil {
		enc, ok := encodeRangeValue(high)
		if !ok {
			return nil
		}
		highEnc = enc
	}

	for _, s := range shards {
		err := s.view(func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxRange)
			if idxBucket == nil {
				return nil
			}
			nodesBucket := tx.Bucket(bucketNodes)
			labelBucket := tx.Bucket(bucketNodeLabels)

			emitKey := func(k []byte) error {
				if len(k) < len(prefix)+8 {
					return nil
				}
				nodeID := decodeNodeID(k[len(k)-8:])
				data := nodesBucket.Get(encodeNodeID(nodeID))
				if data == nil {
					return nil
				}
				props, err := decodeProps(data)
				if err != nil {
					return nil
				}
				val, ok := props[propName]
				if !includeMissing || low != nil || high != nil {
					if !ok || !valueInRange(val, low, high, lowInclusive, highInclusive) {
						return nil
					}
				}
				var labels []string
				if ldata := labelBucket.Get(encodeNodeID(nodeID)); ldata != nil {
					_ = msgpack.Unmarshal(ldata, &labels)
				}
				return fn(&Node{ID: nodeID, Labels: labels, Props: props})
			}

			c := idxBucket.Cursor()
			if forward {
				startKey := prefix
				if lowEnc != nil {
					startKey = make([]byte, len(prefix)+len(lowEnc))
					copy(startKey, prefix)
					copy(startKey[len(prefix):], lowEnc)
				}
				for k, _ := c.Seek(startKey); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
					if ctx != nil && ctx.Err() != nil {
						return ctx.Err()
					}
					if len(k) < len(prefix)+8 {
						continue
					}
					enc := k[len(prefix) : len(k)-8]
					if lowEnc != nil {
						cmp := bytes.Compare(enc, lowEnc)
						if (lowInclusive && cmp < 0) || (!lowInclusive && cmp <= 0) {
							continue
						}
					}
					if highEnc != nil {
						cmp := bytes.Compare(enc, highEnc)
						if (highInclusive && cmp > 0) || (!highInclusive && cmp >= 0) {
							break
						}
					}
					if err := emitKey(k); err != nil {
						return err
					}
				}
				return nil
			}

			// Descending scan: position at the greatest key within the range.
			var k []byte
			switch {
			case highEnc != nil && highInclusive:
				seekKey := make([]byte, len(prefix)+len(highEnc)+8)
				copy(seekKey, prefix)
				copy(seekKey[len(prefix):], highEnc)
				for i := len(prefix) + len(highEnc); i < len(seekKey); i++ {
					seekKey[i] = 0xFF
				}
				k, _ = c.Seek(seekKey)
				if k == nil {
					k, _ = c.Last()
				} else if !bytes.HasPrefix(k, prefix) || len(k) < len(prefix)+8 ||
					bytes.Compare(k[len(prefix):len(k)-8], highEnc) > 0 {
					k, _ = c.Prev()
				}
			case highEnc != nil:
				seekKey := make([]byte, len(prefix)+len(highEnc))
				copy(seekKey, prefix)
				copy(seekKey[len(prefix):], highEnc)
				k, _ = c.Seek(seekKey)
				if k != nil {
					k, _ = c.Prev()
				} else {
					k, _ = c.Last()
				}
			default:
				seekKey := append(append([]byte{}, prefix...), 0xFF)
				k, _ = c.Seek(seekKey)
				if k != nil {
					k, _ = c.Prev()
				} else {
					k, _ = c.Last()
				}
			}

			for ; k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Prev() {
				if ctx != nil && ctx.Err() != nil {
					return ctx.Err()
				}
				if len(k) < len(prefix)+8 {
					continue
				}
				enc := k[len(prefix) : len(k)-8]
				if lowEnc != nil {
					cmp := bytes.Compare(enc, lowEnc)
					if (lowInclusive && cmp < 0) || (!lowInclusive && cmp <= 0) {
						break
					}
				}
				if highEnc != nil {
					cmp := bytes.Compare(enc, highEnc)
					if (highInclusive && cmp > 0) || (!highInclusive && cmp >= 0) {
						continue
					}
				}
				if err := emitKey(k); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
