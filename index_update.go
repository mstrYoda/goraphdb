package graphdb

import (
	"reflect"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

func changedProps(oldProps, newProps Props) map[string]bool {
	var changed map[string]bool
	mark := func(k string) {
		if changed == nil {
			changed = make(map[string]bool, 4)
		}
		changed[k] = true
	}
	for k, ov := range oldProps {
		nv, ok := newProps[k]
		if !ok || !reflect.DeepEqual(ov, nv) {
			mark(k)
		}
	}
	for k := range newProps {
		if _, ok := oldProps[k]; !ok {
			mark(k)
		}
	}
	return changed
}

// updateNodePropsAndIndexes incrementally updates secondary equality/range,
// composite and unique-constraint indexes for an existing node, touching only
// properties whose presence or value changed. All index writes happen in tx.
func (db *DB) updateNodePropsAndIndexes(tx *bolt.Tx, nodeID NodeID, labels []string, oldProps, newProps Props) error {
	changed := changedProps(oldProps, newProps)
	if len(changed) == 0 {
		return nil
	}
	idxBucket := tx.Bucket(bucketIdxProp)
	rangeBucket := tx.Bucket(bucketIdxRange)
	var eqKey, rangeKey []byte

	for prop := range changed {
		_, hasPropIndex := db.indexedProps.Load(prop)
		_, hasRange := db.rangeIndexedProps.Load(prop)
		if !hasPropIndex && !hasRange {
			continue
		}
		oldVal, oldPresent := oldProps[prop]
		newVal, newPresent := newProps[prop]
		if hasPropIndex && !hasRange && idxBucket != nil {
			if oldPresent {
				eqKey = appendIndexKeyValue(eqKey[:0], prop, oldVal, nodeID)
				if err := idxBucket.Delete(eqKey); err != nil {
					return err
				}
			}
			if newPresent {
				eqKey = appendIndexKeyValue(eqKey[:0], prop, newVal, nodeID)
				if err := idxBucket.Put(eqKey, nil); err != nil {
					return err
				}
			}
		}
		if hasRange && rangeBucket != nil {
			prefix := rangeKeyPrefix(prop)
			// Range index stores a nil-tagged entry even for missing props.
			if rk, ok := appendRangeKeyValue(rangeKey[:0], prefix, oldVal, nodeID); ok {
				rangeKey = rk
				if err := rangeBucket.Delete(rangeKey); err != nil {
					return err
				}
			}
			if rk, ok := appendRangeKeyValue(rangeKey[:0], prefix, newVal, nodeID); ok {
				rangeKey = rk
				if err := rangeBucket.Put(rangeKey, nil); err != nil {
					return err
				}
			}
		}
	}

	// Composite indexes: rebuild the key only when one of its properties changed.
	if idxBucket := tx.Bucket(bucketIdxComposite); idxBucket != nil {
		var firstErr error
		db.compositeIndexes.Range(func(_, value any) bool {
			def := value.(compositeIndexDef)
			touched := false
			for _, p := range def.Properties {
				if changed[p] {
					touched = true
					break
				}
			}
			if !touched {
				return true
			}
			if oldKey := buildCompositeKey(def, oldProps, nodeID); oldKey != nil {
				if err := idxBucket.Delete(oldKey); err != nil {
					firstErr = err
					return false
				}
			}
			if newKey := buildCompositeKey(def, newProps, nodeID); newKey != nil {
				if err := idxBucket.Put(newKey, nil); err != nil {
					firstErr = err
					return false
				}
			}
			return true
		})
		if firstErr != nil {
			return firstErr
		}
	}

	// Unique constraints: only touch entries for the changed constrained property.
	if uBucket := tx.Bucket(bucketIdxUnique); uBucket != nil {
		var firstErr error
		for _, label := range labels {
			db.uniqueConstraints.Range(func(_, value any) bool {
				uc := value.(UniqueConstraint)
				if uc.Label != label || !changed[uc.Property] {
					return true
				}
				if oldVal, ok := oldProps[uc.Property]; ok {
					oldKey := encodeUniqueKey(label, uc.Property, valueString(oldVal))
					if existing := uBucket.Get(oldKey); existing != nil && decodeNodeID(existing) == nodeID {
						if err := uBucket.Delete(oldKey); err != nil {
							firstErr = err
							return false
						}
					}
				}
				if newVal, ok := newProps[uc.Property]; ok {
					newKey := encodeUniqueKey(label, uc.Property, valueString(newVal))
					if err := uBucket.Put(newKey, encodeNodeID(nodeID)); err != nil {
						firstErr = err
						return false
					}
				}
				return true
			})
			if firstErr != nil {
				return firstErr
			}
		}
	}
	return nil
}
