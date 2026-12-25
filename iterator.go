package graphdb

import (
	"context"
	"fmt"
	"sort"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// RowIterator is a lazy, pull-based iterator over Cypher query result rows.
// Callers must call Close() when done to release underlying resources
// (e.g., bbolt read transactions).
//
// Usage:
//
//	iter, err := db.CypherStream("MATCH (n) RETURN n.name LIMIT 10")
//	if err != nil { ... }
//	defer iter.Close()
//	for iter.Next() {
//	    row := iter.Row()
//	    fmt.Println(row)
//	}
//	if err := iter.Err(); err != nil { ... }
type RowIterator interface {
	// Next advances the iterator to the next row. Returns false when
	// there are no more rows or an error occurred.
	Next() bool
	// Row returns the current row. Only valid after Next() returns true.
	Row() map[string]any
	// Columns returns the column names in RETURN order.
	Columns() []string
	// Err returns the first error encountered during iteration.
	Err() error
	// Close releases all resources held by the iterator.
	Close()
}

// ---------------------------------------------------------------------------
// CypherStream — public API returning a lazy RowIterator.
// ---------------------------------------------------------------------------

// CypherStream parses and executes a Cypher query, returning a lazy iterator
// over result rows. For queries without ORDER BY, rows are produced one at a
// time without full materialization, giving O(1) memory and fast time-to-first-row.
//
// The caller MUST call Close() on the returned iterator.
//
// Only read queries can be streamed; writes are rejected.
func (db *DB) CypherStream(ctx context.Context, query string) (RowIterator, error) {
	return db.CypherStreamWithParams(ctx, query, nil)
}

// CypherStreamWithParams is the parameterized version of CypherStream.
func (db *DB) CypherStreamWithParams(ctx context.Context, query string, params map[string]any) (RowIterator, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	return safeExecuteResult(func() (RowIterator, error) {
		parsed, err := db.parseCached(query)
		if err != nil {
			return nil, err
		}
		if parsed.isWrite() {
			return nil, fmt.Errorf("graphdb: CypherStream does not support write queries")
		}
		start := time.Now()
		bound, err := parsed.bind(db, params)
		if err != nil {
			db.observeQuery(ctx, query, parsed, start, 0, err)
			return nil, err
		}

		// The iterator outlives this function; closing it cancels ctx.
		ctx, cancel := db.governor.wrapContext(ctx)
		it, err := db.buildIterator(ctx, bound.read)
		if err != nil {
			cancel()
			db.observeQuery(ctx, query, parsed, start, 0, err)
			return nil, err
		}
		return &observedIterator{RowIterator: it, done: func(rows int, err error) {
			cancel()
			db.observeQuery(ctx, query, parsed, start, rows, err)
		}}, nil
	})
}

// buildIterator constructs a RowIterator for the given parsed query.
// For EXPLAIN-only queries, returns nil (caller should use Cypher() instead).
func (db *DB) buildIterator(ctx context.Context, q *CypherQuery) (RowIterator, error) {
	// EXPLAIN/PROFILE queries don't stream — fall back to materialized.
	if q.Explain != ExplainNone {
		result, err := db.executeCypher(ctx, q)
		if err != nil {
			return nil, err
		}
		return newSliceIterator(result.Columns, result.Rows), nil
	}

	// OPTIONAL MATCH, row pipelines, multi-part/multi-stage MATCH, SKIP and
	// LIMIT 0 fall back to materialized execution so they share full engine semantics.
	if q.OptionalMatch != nil || q.hasRowPipeline() || q.Skip > 0 || q.ZeroLimit ||
		len(q.Match.Parts) > 0 || len(q.ExtraMatches) > 0 || q.With != nil || q.Unwind != nil {
		result, err := db.executeCypherNormal(ctx, q)
		if err != nil {
			return nil, err
		}
		return newSliceIterator(result.Columns, result.Rows), nil
	}

	pat := q.Match.Pattern

	switch {
	case len(pat.Nodes) == 1 && len(pat.Rels) == 0:
		return db.buildNodeMatchIterator(ctx, q)

	case len(pat.Nodes) == 2 && len(pat.Rels) == 1:
		// For pattern matches, fall back to materialized for now.
		// The scan-level streaming is already the biggest win (node match).
		result, err := db.executeCypherNormal(ctx, q)
		if err != nil {
			return nil, err
		}
		return newSliceIterator(result.Columns, result.Rows), nil

	default:
		// Fixed chains and other executor-supported shapes materialize.
		result, err := db.executeCypherNormal(ctx, q)
		if err != nil {
			return nil, err
		}
		return newSliceIterator(result.Columns, result.Rows), nil
	}
}

// observedIterator records a streamed query when it is closed. The duration
// includes the time the caller took to read the rows.
type observedIterator struct {
	RowIterator
	rows   int
	closed bool
	done   func(rows int, err error)
}

func (it *observedIterator) Next() bool {
	ok := it.RowIterator.Next()
	if ok {
		it.rows++
	}
	return ok
}

func (it *observedIterator) Close() {
	if it.closed {
		return
	}
	it.closed = true
	err := it.RowIterator.Err()
	it.RowIterator.Close()
	it.done(it.rows, err)
}

// ---------------------------------------------------------------------------
// Node-match streaming iterator
// ---------------------------------------------------------------------------

// buildNodeMatchIterator creates a lazy iterator for MATCH (n) patterns.
// If ORDER BY or a row pipeline is present, it must materialize first.
func (db *DB) buildNodeMatchIterator(ctx context.Context, q *CypherQuery) (RowIterator, error) {
	nodePat := q.Match.Pattern.Nodes[0]
	varName := nodePat.Variable
	if varName == "" {
		varName = "_n"
	}

	columns := make([]string, len(q.Return.Items))
	for i, item := range q.Return.Items {
		columns[i] = returnItemName(item)
	}

	// If ORDER BY or row pipeline is present, materialize through the full engine.
	if len(q.OrderBy) > 0 || q.hasRowPipeline() || q.Skip > 0 {
		result, err := db.executeCypherNormal(ctx, q)
		if err != nil {
			return nil, err
		}
		return newSliceIterator(result.Columns, result.Rows), nil
	}

	// Streaming path: build a scanIterator that lazily reads nodes.
	return db.newNodeScanIterator(ctx, q, nodePat, varName, columns)
}

// nodeScanIterator lazily scans nodes from bbolt, applying filters and
// projecting RETURN expressions one row at a time.
type nodeScanIterator struct {
	ctx     context.Context
	scanned int
	fresh   bool // the cursor is not positioned yet
	db      *DB
	q       *CypherQuery
	nodePat NodePattern
	varName string
	columns []string
	limit   int
	emitted int
	row     map[string]any
	err     error
	closed  bool

	// bbolt transaction management — we hold a read tx per shard.
	shardIdx int
	txs      []*bolt.Tx
	cursor   *bolt.Cursor
	curTx    *bolt.Tx
}

func (db *DB) newNodeScanIterator(ctx context.Context, q *CypherQuery, nodePat NodePattern, varName string, columns []string) (RowIterator, error) {
	// Use index-first candidates when an index handles the pattern; otherwise
	// stream bbolt node buckets lazily.
	candidates, err := db.resolveNodeCandidates(q, nodePat, varName)
	if err != nil {
		return nil, err
	}
	if candidates != nil {
		var rows []map[string]any
		for _, n := range candidates {
			if q.Where != nil {
				bindings := map[string]any{varName: n}
				ok, evalErr := evalBool(q.Where, bindings)
				if evalErr != nil {
					return nil, evalErr
				}
				if !ok {
					continue
				}
			}
			row := make(map[string]any, len(q.Return.Items))
			bindings := map[string]any{varName: n}
			for _, item := range q.Return.Items {
				colName := returnItemName(item)
				val, evalErr := evalExpr(&item.Expr, bindings)
				if evalErr != nil {
					return nil, evalErr
				}
				row[colName] = val
			}
			rows = append(rows, row)
			if q.Limit > 0 && len(rows) >= q.Limit {
				break
			}
		}
		return newSliceIterator(columns, rows), nil
	}

	it := &nodeScanIterator{
		ctx:     ctx,
		db:      db,
		q:       q,
		nodePat: nodePat,
		varName: varName,
		columns: columns,
		limit:   q.Limit,
		txs:     make([]*bolt.Tx, len(db.shards)),
	}

	// Open read transactions for scanning.
	for i, s := range db.shards {
		tx, txErr := s.beginRead()
		if txErr != nil {
			// Clean up already-opened txs.
			for j := 0; j < i; j++ {
				it.txs[j].Rollback()
			}
			return nil, fmt.Errorf("graphdb: failed to begin read tx on shard %d: %w", i, txErr)
		}
		it.txs[i] = tx
	}

	// Position cursor on first shard.
	it.shardIdx = 0
	it.advanceShard()

	return it, nil
}

// errUseFallback is a sentinel to signal that the scan iterator should not
// be used; the caller should use a pre-built slice iterator instead.
var errUseFallback = fmt.Errorf("use fallback")

func (it *nodeScanIterator) advanceShard() {
	if it.shardIdx >= len(it.txs) {
		it.cursor = nil
		return
	}
	tx := it.txs[it.shardIdx]
	b := tx.Bucket(bucketNodes)
	c := b.Cursor()
	it.cursor = c
	it.curTx = tx
	it.fresh = true
}

// step returns the next entry of the current shard.
func (it *nodeScanIterator) step() (k, v []byte) {
	if it.fresh {
		it.fresh = false
		return it.cursor.First()
	}
	return it.cursor.Next()
}

func (it *nodeScanIterator) Next() bool {
	if it.closed || it.err != nil {
		return false
	}
	if it.limit > 0 && it.emitted >= it.limit {
		return false
	}

	for it.cursor != nil {
		if it.scanned++; it.scanned%256 == 0 {
			if it.err = it.ctx.Err(); it.err != nil {
				return false
			}
		}
		k, v := it.step()

		for k == nil {
			// Move to next shard.
			it.shardIdx++
			if it.shardIdx >= len(it.txs) {
				it.cursor = nil
				return false
			}
			it.advanceShard()
			if it.cursor == nil {
				return false
			}
			k, v = it.step()
		}

		// Decode and filter.
		nodeID := decodeNodeID(k)
		props, decErr := decodeProps(v)
		if decErr != nil {
			continue // skip corrupted
		}

		labels := loadLabels(it.curTx, nodeID)
		n := &Node{ID: nodeID, Labels: labels, Props: props}

		// Label filter.
		if len(it.nodePat.Labels) > 0 && !matchLabels(n.Labels, it.nodePat.Labels) {
			continue
		}

		// Inline property filter.
		if !matchProps(n.Props, it.nodePat.Props) {
			continue
		}

		// WHERE clause filter.
		if it.q.Where != nil {
			bindings := map[string]any{it.varName: n}
			ok, evalErr := evalBool(it.q.Where, bindings)
			if evalErr != nil {
				it.err = evalErr
				return false
			}
			if !ok {
				continue
			}
		}

		// Project RETURN.
		row := make(map[string]any, len(it.q.Return.Items))
		bindings := map[string]any{it.varName: n}
		for _, item := range it.q.Return.Items {
			colName := returnItemName(item)
			val, evalErr := evalExpr(&item.Expr, bindings)
			if evalErr != nil {
				it.err = evalErr
				return false
			}
			row[colName] = val
		}

		it.row = row
		it.emitted++
		return true
	}

	return false
}

func (it *nodeScanIterator) Row() map[string]any { return it.row }
func (it *nodeScanIterator) Columns() []string   { return it.columns }
func (it *nodeScanIterator) Err() error          { return it.err }

func (it *nodeScanIterator) Close() {
	if it.closed {
		return
	}
	it.closed = true
	for _, tx := range it.txs {
		if tx != nil {
			tx.Rollback()
		}
	}
}

// ---------------------------------------------------------------------------
// resolveNodeCandidates tries to use an index to pre-resolve candidates.
// Returns (nil, nil) if no index is available (caller should full-scan).
// ---------------------------------------------------------------------------

func (db *DB) resolveNodeCandidates(q *CypherQuery, nodePat NodePattern, varName string) ([]*Node, error) {
	if nodes, handled, err := db.indexedNodeCandidates(nodePat, q.Where, varName); handled {
		return nodes, err
	}
	// No index applies: return nil so the iterator streams nodes lazily and
	// evaluates labels/properties/WHERE per node.
	return nil, nil
}

// ---------------------------------------------------------------------------
// sliceIterator — wraps a materialized []map[string]any as a RowIterator.
// Used as fallback for sorted results, OPTIONAL MATCH, EXPLAIN, etc.
// ---------------------------------------------------------------------------

type sliceIterator struct {
	columns []string
	rows    []map[string]any
	idx     int
}

func newSliceIterator(columns []string, rows []map[string]any) *sliceIterator {
	return &sliceIterator{columns: columns, rows: rows, idx: -1}
}

func (it *sliceIterator) Next() bool {
	it.idx++
	return it.idx < len(it.rows)
}

func (it *sliceIterator) Row() map[string]any {
	if it.idx < 0 || it.idx >= len(it.rows) {
		return nil
	}
	return it.rows[it.idx]
}

func (it *sliceIterator) Columns() []string { return it.columns }
func (it *sliceIterator) Err() error        { return nil }
func (it *sliceIterator) Close()            {} // no-op for materialized data

// ---------------------------------------------------------------------------
// sortedIterator — wraps an iterator that needs sorting.
// Must materialize all rows, sort, then iterate.
// ---------------------------------------------------------------------------

type sortedIterator struct {
	inner *sliceIterator
}

func newSortedIterator(columns []string, rows []map[string]any, orderBy []OrderItem, limit int) *sortedIterator {
	sort.SliceStable(rows, func(i, j int) bool {
		for _, oi := range orderBy {
			vi := evalRowExpr(&oi.Expr, rows[i])
			vj := evalRowExpr(&oi.Expr, rows[j])
			cmp := compareValues(vi, vj)
			if oi.Desc {
				cmp = -cmp
			}
			if cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	return &sortedIterator{inner: newSliceIterator(columns, rows)}
}

func (it *sortedIterator) Next() bool          { return it.inner.Next() }
func (it *sortedIterator) Row() map[string]any { return it.inner.Row() }
func (it *sortedIterator) Columns() []string   { return it.inner.Columns() }
func (it *sortedIterator) Err() error          { return it.inner.Err() }
func (it *sortedIterator) Close()              { it.inner.Close() }

// ---------------------------------------------------------------------------
// collectIterator — materializes a RowIterator into a CypherResult.
// Used internally by Cypher() to maintain backward compatibility.
// ---------------------------------------------------------------------------

func collectIterator(iter RowIterator) (*CypherResult, error) {
	defer iter.Close()

	result := &CypherResult{
		Columns: iter.Columns(),
	}

	for iter.Next() {
		result.Rows = append(result.Rows, iter.Row())
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}

	if result.Rows == nil {
		result.Rows = []map[string]any{}
	}

	return result, nil
}
