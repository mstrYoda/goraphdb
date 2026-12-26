package graphdb

import (
	"bufio"
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"strconv"
	"sync"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

func syncMapNonEmpty(m *sync.Map) bool {
	found := false
	m.Range(func(_, _ any) bool {
		found = true
		return false
	})
	return found
}

// hasAnyNodeIndexes reports whether any property, range, composite or unique
// index requires per-node maintenance. Bulk loaders call this once per batch
// to skip per-node index bookkeeping when loading into a bare database.
func (db *DB) hasAnyNodeIndexes() bool {
	return syncMapNonEmpty(&db.indexedProps) ||
		syncMapNonEmpty(&db.rangeIndexedProps) ||
		syncMapNonEmpty(&db.compositeIndexes) ||
		syncMapNonEmpty(&db.uniqueConstraints)
}

// propValueEqual compares a stored property value with a lookup value. Values
// of the same scalar type are compared directly. Others are compared by their
// canonical valueString, like a scan without an index does: a number may have
// a different Go type than the one it is looked up with (storage returns small
// integers as int8, for example, and Cypher literals are int64).
func propValueEqual(actual, expected any) bool {
	switch e := expected.(type) {
	case string:
		a, ok := actual.(string)
		return ok && a == e
	case bool:
		a, ok := actual.(bool)
		return ok && a == e
	case int64:
		if a, ok := actual.(int64); ok {
			return a == e
		}
	case float64:
		if a, ok := actual.(float64); ok {
			return a == e
		}
	}
	if a, ok := toFloat64(actual); ok {
		e, ok := toFloat64(expected)
		return ok && a == e
	}
	switch actual.(type) {
	case string, bool:
		return false
	}
	return valueString(actual) == valueString(expected)
}

// lookupValue is the text of a value in the lookup cache: 1 and "1" differ.
func lookupValue(v any) string {
	if s, ok := v.(string); ok {
		return s // as it is: this is the common case, and allocates nothing
	}
	return "\x00" + valueString(v)
}

// uniqueTexts returns the texts under which a value equal to v can be stored in
// a unique index: a large whole number has another one as a float.
func uniqueTexts(v any) []string {
	texts := []string{valueString(v)}
	switch n := v.(type) {
	case int64:
		texts = append(texts, valueString(float64(n)))
	case int:
		texts = append(texts, valueString(float64(n)))
	case float64:
		if n == float64(int64(n)) {
			texts = append(texts, valueString(int64(n)))
		}
	}
	return slices.Compact(texts)
}

// valueString formats a property value exactly like fmt.Sprintf("%v", v) for
// common scalar types without allocating for strings.
func valueString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case int:
		return strconv.Itoa(x)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32)
	default:
		return fmt.Sprintf("%v", v)
	}
}

// appendIndexKeyValue builds the same equality-index key as
// encodeIndexKey(fmt.Sprintf("%s:%v", propName, val), uint64(nodeID)) without
// intermediate string allocations for common scalar types.
func appendIndexKeyValue(dst []byte, propName string, val any, nodeID NodeID) []byte {
	dst = append(dst, propName...)
	dst = append(dst, ':')
	switch v := val.(type) {
	case string:
		dst = append(dst, v...)
	case bool:
		dst = strconv.AppendBool(dst, v)
	case int:
		dst = strconv.AppendInt(dst, int64(v), 10)
	case int8:
		dst = strconv.AppendInt(dst, int64(v), 10)
	case int16:
		dst = strconv.AppendInt(dst, int64(v), 10)
	case int32:
		dst = strconv.AppendInt(dst, int64(v), 10)
	case int64:
		dst = strconv.AppendInt(dst, v, 10)
	case uint:
		dst = strconv.AppendUint(dst, uint64(v), 10)
	case uint8:
		dst = strconv.AppendUint(dst, uint64(v), 10)
	case uint16:
		dst = strconv.AppendUint(dst, uint64(v), 10)
	case uint32:
		dst = strconv.AppendUint(dst, uint64(v), 10)
	case uint64:
		dst = strconv.AppendUint(dst, v, 10)
	case float64:
		dst = strconv.AppendFloat(dst, v, 'g', -1, 64)
	case float32:
		dst = strconv.AppendFloat(dst, float64(v), 'g', -1, 32)
	default:
		dst = append(dst, fmt.Sprint(v)...)
	}
	dst = append(dst, 0)
	var idb [8]byte
	putNodeID(idb[:], nodeID)
	return append(dst, idb[:]...)
}

// Build-time sorted insertion dramatically reduces bbolt B-tree churn. Keys
// are accumulated in a bounded arena; once it grows past the memory budget the
// sorted run is spilled to a temporary file and runs are k-way merged at the
// end. This yields globally sorted inserts into rangeBucket (sequential right-
// edge page appends) without unbounded memory on large graphs.
var indexBuildMemoryBudget int64 = 64 << 20

type indexKeySpan struct {
	off, length int
}

// buildPropertyIndexesInTx builds ordered/range index entries for one or more
// properties in a single node-bucket pass. The range index stores type-tagged
// encoded values plus node IDs and serves both range scans and equality
// lookups, so equality entries in bucketIdxProp are not duplicated.
func buildPropertyIndexesInTx(tx *bolt.Tx, propNames []string) error {
	return buildPropertyIndexesInTxWithLimit(tx, propNames, indexBuildMemoryBudget)
}

func buildPropertyIndexesInTxWithLimit(tx *bolt.Tx, propNames []string, memoryLimit int64) error {
	nodesBucket := tx.Bucket(bucketNodes)
	rangeBucket := tx.Bucket(bucketIdxRange)
	if nodesBucket == nil || rangeBucket == nil || len(propNames) == 0 {
		return nil
	}
	if memoryLimit <= 0 {
		memoryLimit = 64 << 20
	}
	wanted := make(map[string]bool, len(propNames))
	prefixes := make([][]byte, len(propNames))
	for i, prop := range propNames {
		wanted[prop] = true
		prefixes[i] = rangeKeyPrefix(prop)
	}

	arena := make([]byte, 0, 64<<10)
	spans := make([]indexKeySpan, 0, 1024)
	var runPaths []string
	cleanupRuns := func() {
		for _, p := range runPaths {
			_ = os.Remove(p)
		}
	}
	defer cleanupRuns()

	spill := func() error {
		if len(spans) == 0 {
			return nil
		}
		path, err := writeSortedIndexRun(arena, spans)
		if err != nil {
			return err
		}
		runPaths = append(runPaths, path)
		arena = arena[:0]
		spans = spans[:0]
		return nil
	}

	c := nodesBucket.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		props, err := decodePropsSelective(v, wanted)
		if err != nil {
			continue // skip corrupted entries identically on every node
		}
		nodeID := decodeNodeID(k)
		for i := range propNames {
			start := len(arena)
			next, ok := appendRangeKeyValue(arena, prefixes[i], props[propNames[i]], nodeID)
			if !ok {
				arena = arena[:start]
				continue
			}
			arena = next
			spans = append(spans, indexKeySpan{off: start, length: len(arena) - start})
		}
		if int64(len(arena)) >= memoryLimit {
			if err := spill(); err != nil {
				return err
			}
		}
	}

	if len(runPaths) == 0 {
		// Fits in memory: sort globally and insert in ascending key order.
		sortIndexSpans(arena, spans)
		for _, sp := range spans {
			if err := rangeBucket.Put(arena[sp.off:sp.off+sp.length], nil); err != nil {
				return err
			}
		}
		return nil
	}

	if len(spans) > 0 {
		if err := spill(); err != nil {
			return err
		}
	}
	return mergeIndexRuns(runPaths, rangeBucket)
}

func sortIndexSpans(arena []byte, spans []indexKeySpan) {
	sort.Slice(spans, func(i, j int) bool {
		a := arena[spans[i].off : spans[i].off+spans[i].length]
		b := arena[spans[j].off : spans[j].off+spans[j].length]
		return bytes.Compare(a, b) < 0
	})
}

// writeSortedIndexRun sorts spans in place and writes length-prefixed keys to
// a temporary run file, returning its path.
func writeSortedIndexRun(arena []byte, spans []indexKeySpan) (string, error) {
	sortIndexSpans(arena, spans)
	f, err := os.CreateTemp("", "goraphdb-index-*.run")
	if err != nil {
		return "", fmt.Errorf("graphdb: create index sort run: %w", err)
	}
	path := f.Name()
	bw := bufio.NewWriterSize(f, 256<<10)
	var lenBuf [4]byte
	for _, sp := range spans {
		binary.BigEndian.PutUint32(lenBuf[:], uint32(sp.length))
		if _, err := bw.Write(lenBuf[:]); err != nil {
			f.Close()
			_ = os.Remove(path)
			return "", fmt.Errorf("graphdb: write index sort run: %w", err)
		}
		if _, err := bw.Write(arena[sp.off : sp.off+sp.length]); err != nil {
			f.Close()
			_ = os.Remove(path)
			return "", fmt.Errorf("graphdb: write index sort run: %w", err)
		}
	}
	if err := bw.Flush(); err != nil {
		f.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("graphdb: flush index sort run: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("graphdb: close index sort run: %w", err)
	}
	return path, nil
}

type indexRunCursor struct {
	f    *os.File
	br   *bufio.Reader
	key  []byte
	done bool
}

func (c *indexRunCursor) next() error {
	var lenBuf [4]byte
	if _, err := io.ReadFull(c.br, lenBuf[:]); err != nil {
		if err == io.EOF {
			c.done = true
			return nil
		}
		return err
	}
	n := int(binary.BigEndian.Uint32(lenBuf[:]))
	if cap(c.key) < n {
		c.key = make([]byte, n)
	} else {
		c.key = c.key[:n]
	}
	if _, err := io.ReadFull(c.br, c.key); err != nil {
		return err
	}
	return nil
}

type indexMergeHeap struct {
	cursors []*indexRunCursor
	active  []int
}

func (h *indexMergeHeap) Len() int { return len(h.active) }
func (h *indexMergeHeap) Less(i, j int) bool {
	return bytes.Compare(h.cursors[h.active[i]].key, h.cursors[h.active[j]].key) < 0
}
func (h *indexMergeHeap) Swap(i, j int) { h.active[i], h.active[j] = h.active[j], h.active[i] }
func (h *indexMergeHeap) Push(x any)    { h.active = append(h.active, x.(int)) }
func (h *indexMergeHeap) Pop() any {
	n := len(h.active)
	idx := h.active[n-1]
	h.active = h.active[:n-1]
	return idx
}

func mergeIndexRuns(paths []string, rangeBucket *bolt.Bucket) error {
	cursors := make([]*indexRunCursor, 0, len(paths))
	defer func() {
		for _, c := range cursors {
			if c != nil && c.f != nil {
				_ = c.f.Close()
			}
		}
	}()
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("graphdb: open index sort run: %w", err)
		}
		c := &indexRunCursor{f: f, br: bufio.NewReaderSize(f, 256<<10)}
		cursors = append(cursors, c)
		if err := c.next(); err != nil {
			return fmt.Errorf("graphdb: read index sort run: %w", err)
		}
		if !c.done {
			// heap initialized below
		}
	}
	h := &indexMergeHeap{cursors: cursors}
	for i, c := range cursors {
		if !c.done {
			h.active = append(h.active, i)
		}
	}
	heap.Init(h)
	for h.Len() > 0 {
		idx := heap.Pop(h).(int)
		c := cursors[idx]
		if err := rangeBucket.Put(c.key, nil); err != nil {
			return err
		}
		if err := c.next(); err != nil {
			return fmt.Errorf("graphdb: read index sort run: %w", err)
		}
		if !c.done {
			heap.Push(h, idx)
		}
	}
	return nil
}

func buildPropertyIndexInTx(tx *bolt.Tx, propName string) error {
	return buildPropertyIndexesInTx(tx, []string{propName})
}

// CreateIndex creates a secondary index on a node property.
// This allows fast lookups of nodes by property value.
// Example: CreateIndex("name") enables fast FindByProperty("name", "Alice").
// Cypher queries automatically use available indexes for inline property filters.
func (db *DB) CreateIndex(propName string) error {
	return db.CreateIndexes(propName)
}

// CreateIndexes builds secondary indexes for one or more properties in a
// single scan of the node bucket. It is equivalent to calling CreateIndex for
// each property but avoids repeated scans and decoding. Duplicate names are
// ignored and order is preserved.
func (db *DB) CreateIndexes(propNames ...string) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}
	if err := db.writeGuard(); err != nil {
		return err
	}
	seen := make(map[string]bool, len(propNames))
	names := make([]string, 0, len(propNames))
	for _, p := range propNames {
		if !seen[p] {
			seen[p] = true
			names = append(names, p)
		}
	}
	if len(names) == 0 {
		return nil
	}
	if db.RaftMode() {
		for _, p := range names {
			if err := db.raftOp(context.Background(), OpCreateIndex, WALCreateIndex{PropName: p}); err != nil {
				return err
			}
		}
		return nil
	}
	defer db.lockWriteOrder()()

	for _, s := range db.shards {
		err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			return buildPropertyIndexesInTx(tx, names)
		})
		if err != nil {
			return fmt.Errorf("graphdb: failed to create index on %v: %w", names, err)
		}
	}

	// Register the indexes in memory for the query optimizer.
	for _, propName := range names {
		if err := db.putSchema(schemaIndexPrefix+propName, true); err != nil {
			return err
		}
		if err := db.putSchema(schemaRangePrefix+propName, true); err != nil {
			return err
		}
		db.indexedProps.Store(propName, true)
		db.rangeIndexedProps.Store(propName, true)
		if err := db.walAppend(OpCreateIndex, WALCreateIndex{PropName: propName}); err != nil {
			return err
		}
	}
	return nil
}

// FindByProperty finds nodes where the given property equals the given value.
// Uses the range index when available (the canonical property index), legacy
// equality entries for older databases, or a full scan as a fallback.
func (db *DB) FindByProperty(propName string, value interface{}) ([]*Node, error) {
	return db.findByProperty(propName, value, false)
}

// findByProperty supports shared=true for internal scalar-projection query
// paths that never expose/mutate returned Nodes.
func (db *DB) findByProperty(propName string, value interface{}, shared bool) ([]*Node, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	_, hasIndex := db.indexedProps.Load(propName)
	if hasIndex && db.metrics != nil {
		db.metrics.IndexLookups.Add(1)
	}
	hasRange := db.HasRangeIndex(propName)

	var prefixBuf [96]byte
	var rangePrefix []byte
	useRange := false
	if hasRange && value != nil {
		if p, ok := appendRangeLookupPrefix(prefixBuf[:0], propName, value); ok {
			rangePrefix = p
			useRange = true
		}
	}
	useEquality := hasIndex && !hasRange
	var eqPrefix []byte
	if useEquality {
		eqPrefix = encodeIndexPrefix(fmt.Sprintf("%s:%v", propName, value))
	}

	cacheable := useRange || useEquality
	var cache *lookupCache
	var cacheKey lookupCacheKey
	if cacheable {
		cache, _ = db.lookupCacheForRead()
		cacheKey = lookupCacheKey{kind: 1, prop: propName, value: lookupValue(value)}
		if entry, ok := cache.get(cacheKey); ok {
			return db.resolveCachedNodeIDs(entry.ids, shared), nil
		}
	}

	var nodes []*Node
	var nodeIDs []NodeID
	for _, s := range db.shards {
		err := s.view(func(tx *bolt.Tx) error {
			nodesBucket := tx.Bucket(bucketNodes)
			labelBucket := tx.Bucket(bucketNodeLabels)

			loadNode := func(nodeID NodeID) *Node {
				if shared {
					if n := db.ncache.peek(nodeID); n != nil {
						return n
					}
				} else if n := db.ncache.Get(nodeID); n != nil {
					return n
				}
				var keyBuf [8]byte
				data := nodesBucket.Get(putNodeID(keyBuf[:], nodeID))
				if data == nil {
					return nil
				}
				props, err := decodeProps(data)
				if err != nil {
					return nil
				}
				var labels []string
				if ldata := labelBucket.Get(keyBuf[:]); ldata != nil {
					_ = msgpack.Unmarshal(ldata, &labels)
				}
				n := &Node{ID: nodeID, Labels: labels, Props: props}
				db.ncache.Put(n)
				return n
			}

			if useRange {
				rangeBucket := tx.Bucket(bucketIdxRange)
				if rangeBucket != nil {
					c := rangeBucket.Cursor()
					wantLen := len(rangePrefix) + 8
					for k, _ := c.Seek(rangePrefix); k != nil && bytes.HasPrefix(k, rangePrefix); k, _ = c.Next() {
						if len(k) != wantLen {
							continue
						}
						id := decodeNodeID(k[len(k)-8:])
						n := loadNode(id)
						if n == nil {
							continue
						}
						val, ok := n.Props[propName]
						if !ok || !propValueEqual(val, value) {
							continue // guards float64 range-key precision collisions
						}
						nodes = append(nodes, n)
						nodeIDs = append(nodeIDs, id)
					}
				}
				return nil
			}

			if useEquality {
				idxBucket := tx.Bucket(bucketIdxProp)
				if idxBucket != nil {
					c := idxBucket.Cursor()
					for k, _ := c.Seek(eqPrefix); k != nil && bytes.HasPrefix(k, eqPrefix); k, _ = c.Next() {
						nodeIDBytes := k[len(eqPrefix):]
						if len(nodeIDBytes) < 8 {
							continue
						}
						id := decodeNodeID(nodeIDBytes)
						if n := loadNode(id); n != nil {
							nodes = append(nodes, n)
							nodeIDs = append(nodeIDs, id)
						}
					}
				}
				return nil
			}

			// Slow path: no usable index — full scan fallback.
			return nodesBucket.ForEach(func(k, v []byte) error {
				props, err := decodeProps(v)
				if err != nil {
					return nil
				}
				if val, ok := props[propName]; ok && propValueEqual(val, value) {
					nodeID := decodeNodeID(k)
					var labels []string
					var keyBuf [8]byte
					if ldata := labelBucket.Get(putNodeID(keyBuf[:], nodeID)); ldata != nil {
						_ = msgpack.Unmarshal(ldata, &labels)
					}
					nodes = append(nodes, &Node{ID: nodeID, Labels: labels, Props: props})
				}
				return nil
			})
		})
		if err != nil {
			return nil, err
		}
	}
	if cacheable && cache.epoch == db.readEpoch.Load() {
		cache.put(cacheKey, lookupCacheEntry{ids: nodeIDs})
	}

	return nodes, nil
}

// DropIndex removes a secondary index on a property.
func (db *DB) DropIndex(propName string) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}
	if err := db.writeGuard(); err != nil {
		return err
	}
	if db.RaftMode() {
		return db.raftOp(context.Background(), OpDropIndex, WALDropIndex{PropName: propName})
	}
	defer db.lockWriteOrder()()

	prefix := []byte(propName + ":")

	for _, s := range db.shards {
		err := s.writeUpdate(context.Background(), func(tx *bolt.Tx) error {
			idxBucket := tx.Bucket(bucketIdxProp)
			c := idxBucket.Cursor()

			var toDelete [][]byte
			for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
				keyCopy := make([]byte, len(k))
				copy(keyCopy, k)
				toDelete = append(toDelete, keyCopy)
			}

			for _, k := range toDelete {
				if err := idxBucket.Delete(k); err != nil {
					return err
				}
			}

			rangeBucket := tx.Bucket(bucketIdxRange)
			if rangeBucket != nil {
				rprefix := rangeKeyPrefix(propName)
				rc := rangeBucket.Cursor()
				var rangeKeys [][]byte
				for k, _ := rc.Seek(rprefix); k != nil && bytes.HasPrefix(k, rprefix); k, _ = rc.Next() {
					keyCopy := make([]byte, len(k))
					copy(keyCopy, k)
					rangeKeys = append(rangeKeys, keyCopy)
				}
				for _, k := range rangeKeys {
					if err := rangeBucket.Delete(k); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("graphdb: failed to drop index on %s: %w", propName, err)
		}
	}

	// Remove from in-memory tracking.
	if err := db.putSchema(schemaIndexPrefix+propName, false); err != nil {
		return err
	}
	if err := db.putSchema(schemaRangePrefix+propName, false); err != nil {
		return err
	}
	db.indexedProps.Delete(propName)
	db.rangeIndexedProps.Delete(propName)
	return db.walAppend(OpDropIndex, WALDropIndex{PropName: propName})
}

// ListIndexes returns the names of all properties that currently have a secondary index.
func (db *DB) ListIndexes() []string {
	var names []string
	db.indexedProps.Range(func(key, _ any) bool {
		names = append(names, key.(string))
		return true
	})
	if names == nil {
		names = []string{} // never return nil
	}
	return names
}

// ReIndex rebuilds the property index from scratch.
// Useful after bulk inserts where index maintenance was skipped.
func (db *DB) ReIndex(propName string) error {
	if err := db.DropIndex(propName); err != nil {
		return err
	}
	return db.CreateIndex(propName)
}

// ---------------------------------------------------------------------------
// Index maintenance helpers — called inside bbolt write transactions by
// AddNode, UpdateNode, SetNodeProps, DeleteNode to keep indexes up-to-date.
// ---------------------------------------------------------------------------

// indexNodeProps adds index entries for all indexed properties of a node.
// Must be called within a bbolt Update transaction on the correct shard.
func (db *DB) indexNodeProps(tx *bolt.Tx, nodeID NodeID, props Props) error {
	idxBucket := tx.Bucket(bucketIdxProp)

	for propName, val := range props {
		if _, ok := db.indexedProps.Load(propName); !ok {
			continue
		}
		if _, hasRange := db.rangeIndexedProps.Load(propName); hasRange {
			continue // range index also serves equality lookups
		}
		idxKeyStr := fmt.Sprintf("%s:%v", propName, val)
		idxKey := encodeIndexKey(idxKeyStr, uint64(nodeID))
		if err := idxBucket.Put(idxKey, nil); err != nil {
			return err
		}
	}

	// Maintain ordered/range indexes.
	if err := db.indexNodeRangeProps(tx, nodeID, props); err != nil {
		return err
	}

	// Maintain composite indexes.
	return db.indexNodeComposite(tx, nodeID, props)
}

// unindexNodeProps removes index entries for all indexed properties of a node.
// Must be called within a bbolt Update transaction on the correct shard.
func (db *DB) unindexNodeProps(tx *bolt.Tx, nodeID NodeID, props Props) error {
	idxBucket := tx.Bucket(bucketIdxProp)

	for propName, val := range props {
		if _, ok := db.indexedProps.Load(propName); !ok {
			continue
		}
		if _, hasRange := db.rangeIndexedProps.Load(propName); hasRange {
			continue // range index also serves equality lookups
		}
		idxKeyStr := fmt.Sprintf("%s:%v", propName, val)
		idxKey := encodeIndexKey(idxKeyStr, uint64(nodeID))
		if err := idxBucket.Delete(idxKey); err != nil {
			return err
		}
	}

	// Maintain ordered/range indexes.
	if err := db.unindexNodeRangeProps(tx, nodeID, props); err != nil {
		return err
	}

	// Maintain composite indexes.
	return db.unindexNodeComposite(tx, nodeID, props)
}
