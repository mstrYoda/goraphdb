package graphdb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// VectorMetric selects how similarity is computed. Scores are between 0 and 1
// and higher is more similar, as in Neo4j.
type VectorMetric int

const (
	// CosineSimilarity compares directions: (1 + cos) / 2.
	CosineSimilarity VectorMetric = iota
	// EuclideanSimilarity compares positions: 1 / (1 + distance²).
	EuclideanSimilarity
)

func (m VectorMetric) score(a, b []float32, normA, normB float32) float64 {
	if m == EuclideanSimilarity {
		return 1 / (1 + float64(squaredDistance(a, b)))
	}
	cos := float64(dotProduct(a, b)) / (float64(normA) * float64(normB))
	return min(max((1+cos)/2, 0), 1) // rounding can exceed the range
}

func dotProduct(a, b []float32) float32 {
	b = b[:len(a)]
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= len(a); i += 4 {
		x, y := a[i:i+4:i+4], b[i:i+4:i+4]
		s0 += x[0] * y[0]
		s1 += x[1] * y[1]
		s2 += x[2] * y[2]
		s3 += x[3] * y[3]
	}
	for ; i < len(a); i++ {
		s0 += a[i] * b[i]
	}
	return s0 + s1 + s2 + s3
}

func squaredDistance(a, b []float32) float32 {
	b = b[:len(a)]
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= len(a); i += 4 {
		x, y := a[i:i+4:i+4], b[i:i+4:i+4]
		d0, d1, d2, d3 := x[0]-y[0], x[1]-y[1], x[2]-y[2], x[3]-y[3]
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	for ; i < len(a); i++ {
		d := a[i] - b[i]
		s0 += d * d
	}
	return s0 + s1 + s2 + s3
}

// VectorSearchOptions describes a VectorSearch.
type VectorSearchOptions struct {
	Property string    // property name the vectors are stored under
	Vector   []float32 // query
	K        int       // number of results
	Metric   VectorMetric

	// Label limits the search to nodes with this label.
	Label string
	// Candidates, if not nil, limits the search to these nodes, for example
	// those found by a traversal.
	Candidates []NodeID
	// Filter, if set, drops the nodes it returns false for. It is only called
	// for nodes that score high enough, possibly from several goroutines at the
	// same time, and must not modify the node.
	Filter func(*Node) bool
	// MinScore drops results with a lower score.
	MinScore float64

	// filterProps, if not nil, names the only properties the filter looks at.
	// The filter then gets a node that is only valid during the call.
	filterProps map[string]bool
}

// VectorMatch is one result of a VectorSearch.
type VectorMatch struct {
	Node  *Node
	Score float64
}

// VectorSearch returns the K nodes whose vectors are most similar to the query,
// best first; equal scores are ordered by node ID. It is exact: every candidate
// is compared. Scans over many vectors use several cores.
func (db *DB) VectorSearch(ctx context.Context, opts VectorSearchOptions) ([]VectorMatch, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	var keep func(*Node) (bool, error)
	if opts.Filter != nil {
		keep = func(n *Node) (bool, error) { return opts.Filter(n), nil }
	}
	return db.vectorSearch(ctx, opts, keep)
}

// vectorSearch is VectorSearch with a filter that can fail, in place of
// opts.Filter.
func (db *DB) vectorSearch(ctx context.Context, opts VectorSearchOptions, keep func(*Node) (bool, error)) ([]VectorMatch, error) {
	if err := checkVectorProperty(opts.Property); err != nil {
		return nil, err
	}
	if opts.Metric != CosineSimilarity && opts.Metric != EuclideanSimilarity {
		return nil, fmt.Errorf("graphdb: unknown vector metric %d", opts.Metric)
	}
	norm, err := checkVector(opts.Vector)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	q := vectorQuery{VectorSearchOptions: opts, norm: norm, keep: keep}
	if opts.K <= 0 {
		return nil, nil
	}
	ids := slices.Clone(opts.Candidates)
	slices.Sort(ids)
	ids = slices.Compact(ids)

	best := vectorTop{k: opts.K}
	for _, s := range db.shards {
		var part []NodeID
		if opts.Candidates != nil {
			for _, id := range ids {
				if db.shardFor(id) == s {
					part = append(part, id)
				}
			}
			if len(part) == 0 {
				continue
			}
		}
		// Nodes are loaded in the transaction that scored them, so a result
		// never mixes two states of a node.
		err := s.view(func(tx *bolt.Tx) error {
			top := vectorTop{k: opts.K}
			var err error
			if part != nil {
				err = q.scanCandidates(ctx, tx, part, &top)
			} else {
				err = q.scan(ctx, tx, &top)
			}
			if err != nil {
				return err
			}
			for _, hit := range top.hits {
				if !best.accepts(hit) {
					continue
				}
				if hit.node == nil {
					if hit.node, err = getNodeInTx(tx, hit.id); err != nil {
						return err
					}
				}
				best.add(hit)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	slices.SortFunc(best.hits, compareHits)
	out := make([]VectorMatch, len(best.hits))
	for i, hit := range best.hits {
		out[i] = VectorMatch{Node: hit.node, Score: hit.score}
	}
	return out, nil
}

type vectorQuery struct {
	VectorSearchOptions
	norm float32
	keep func(*Node) (bool, error) // nil: every node
}

type vectorHit struct {
	score float64
	id    NodeID
	node  *Node
}

// compareHits orders the better hit first.
func compareHits(a, b vectorHit) int {
	if c := cmp.Compare(b.score, a.score); c != 0 {
		return c
	}
	return cmp.Compare(a.id, b.id)
}

// vectorTop keeps the k best hits as a heap with the worst one at the root.
type vectorTop struct {
	k    int
	hits []vectorHit
}

func (t *vectorTop) accepts(h vectorHit) bool {
	return len(t.hits) < t.k || compareHits(h, t.hits[0]) < 0
}

func (t *vectorTop) add(h vectorHit) {
	if !t.accepts(h) {
		return
	}
	worse := func(i, j int) bool { return compareHits(t.hits[i], t.hits[j]) > 0 }
	if len(t.hits) < t.k {
		t.hits = append(t.hits, h)
		for i := len(t.hits) - 1; i > 0; {
			parent := (i - 1) / 2
			if !worse(i, parent) {
				break
			}
			t.hits[i], t.hits[parent] = t.hits[parent], t.hits[i]
			i = parent
		}
		return
	}
	t.hits[0] = h
	for i := 0; ; {
		child := 2*i + 1
		if child >= len(t.hits) {
			break
		}
		if child+1 < len(t.hits) && worse(child+1, child) {
			child++
		}
		if !worse(child, i) {
			break
		}
		t.hits[i], t.hits[child] = t.hits[child], t.hits[i]
		i = child
	}
}

// vectorScratch is memory that one goroutine reuses for all candidates.
type vectorScratch struct {
	values []float32
	reader *txReader
	node   Node
	props  Props
}

func (q *vectorQuery) offer(tx *bolt.Tx, id NodeID, data []byte, s *vectorScratch, top *vectorTop) error {
	v, norm, err := vectorValues(data, &s.values)
	if err != nil {
		return fmt.Errorf("node %d, vector %q: %w", id, q.Property, err)
	}
	if len(v) != len(q.Vector) {
		return fmt.Errorf("%w: query has %d, property %q has %d", ErrVectorDimensions, len(q.Vector), q.Property, len(v))
	}
	hit := vectorHit{score: q.Metric.score(q.Vector, v, q.norm, norm), id: id}
	if hit.score < q.MinScore || !top.accepts(hit) {
		return nil
	}
	if q.keep != nil && q.filterProps != nil {
		var n *Node
		if n, s.props, err = s.reader.nodeInto(id, true, false, q.filterProps, &s.node, s.props); err != nil {
			return err
		}
		if ok, err := q.keep(n); err != nil || !ok {
			return err
		}
	} else if q.keep != nil {
		if hit.node, err = getNodeInTx(tx, id); err != nil {
			return err
		}
		if ok, err := q.keep(hit.node); err != nil || !ok {
			return err
		}
	}
	top.add(hit)
	return nil
}

func (q *vectorQuery) scanCandidates(ctx context.Context, tx *bolt.Tx, ids []NodeID, top *vectorTop) error {
	vectors, labels := tx.Bucket(bucketVectors), tx.Bucket(bucketIdxNodeLabel)
	key := vectorKey(q.Property, 0)
	scratch := vectorScratch{reader: newTxReader(tx)}
	for i, id := range ids {
		if i%1024 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		binary.BigEndian.PutUint64(key[len(key)-8:], uint64(id))
		data := vectors.Get(key)
		if data == nil {
			continue
		}
		if q.Label != "" {
			lk := encodeLabelIndexKey(q.Label, id)
			if k, _ := labels.Cursor().Seek(lk); !bytes.Equal(k, lk) {
				continue
			}
		}
		if err := q.offer(tx, id, data, &scratch, top); err != nil {
			return err
		}
	}
	return nil
}

const (
	vectorScanWorkers = 8    // at most, per search
	vectorScanChunk   = 2048 // smallest ID range worth handing to a worker
)

// scan compares every vector of the property, splitting the ID range across
// workers. A read transaction may be used by several goroutines (see Snapshot).
func (q *vectorQuery) scan(ctx context.Context, tx *bolt.Tx, top *vectorTop) error {
	prefix := vectorPrefix(q.Property)
	c := tx.Bucket(bucketVectors).Cursor()
	k, _ := c.Seek(prefix)
	if !bytes.HasPrefix(k, prefix) {
		return nil
	}
	first := binary.BigEndian.Uint64(k[len(prefix):])
	if k, _ = c.Seek(append(vectorKey(q.Property, math.MaxUint64), 0)); k == nil {
		k, _ = c.Last()
	} else {
		k, _ = c.Prev()
	}
	last := binary.BigEndian.Uint64(k[len(prefix):])

	span := last - first
	workers := min(vectorScanWorkers, runtime.GOMAXPROCS(0))
	// More chunks than workers: IDs may be unevenly spread.
	step := max(span/uint64(8*workers)+1, vectorScanChunk)
	if chunks := span/step + 1; chunks < uint64(workers) {
		workers = int(chunks)
	}
	var next atomic.Uint64
	var failed atomic.Bool
	work := func(top *vectorTop) error {
		for !failed.Load() {
			if err := ctx.Err(); err != nil {
				return err
			}
			i := next.Add(1) - 1
			if i > span/step {
				return nil
			}
			from := first + i*step
			to := from + min(step-1, last-from)
			if err := q.scanRange(tx, NodeID(from), NodeID(to), top); err != nil {
				return err
			}
		}
		return nil
	}
	if workers == 1 {
		return work(top)
	}
	tops, errs := make([]vectorTop, workers), make([]error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		tops[w].k = top.k
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if p := recover(); p != nil {
					errs[w] = fmt.Errorf("graphdb: vector search: %v", p)
				}
				if errs[w] != nil {
					failed.Store(true)
				}
			}()
			errs[w] = work(&tops[w])
		}()
	}
	wg.Wait()
	for w := range tops {
		if errs[w] != nil {
			return errs[w]
		}
		for _, h := range tops[w].hits {
			top.add(h)
		}
	}
	return nil
}

// scanRange compares the vectors of nodes from..to. With a label it walks the
// vectors and the label index side by side; both are ordered by node ID.
func (q *vectorQuery) scanRange(tx *bolt.Tx, from, to NodeID, top *vectorTop) error {
	vec := newIDCursor(tx.Bucket(bucketVectors), vectorPrefix(q.Property), to)
	var lab *idCursor
	if q.Label != "" {
		lab = newIDCursor(tx.Bucket(bucketIdxNodeLabel), encodeLabelIndexPrefix(q.Label), to)
	}
	scratch := vectorScratch{reader: newTxReader(tx)}
	for id, data, ok := vec.seek(from); ok; {
		if lab != nil {
			labelled, _, ok := lab.advance(id)
			if !ok {
				return nil
			}
			if labelled != id {
				if id, data, ok = vec.advance(labelled); !ok {
					return nil
				}
				continue
			}
		}
		if err := q.offer(tx, id, data, &scratch, top); err != nil {
			return err
		}
		id, data, ok = vec.next()
	}
	return nil
}

// idCursor walks keys of the form prefix + nodeID up to a last ID.
type idCursor struct {
	c      *bolt.Cursor
	prefix []byte
	key    []byte
	last   NodeID
	id     NodeID
	val    []byte
	ok     bool
	seeked bool
}

func newIDCursor(b *bolt.Bucket, prefix []byte, last NodeID) *idCursor {
	return &idCursor{c: b.Cursor(), prefix: prefix, key: append(slices.Clone(prefix), make([]byte, 8)...), last: last}
}

func (c *idCursor) set(k, v []byte) (NodeID, []byte, bool) {
	c.seeked = true
	c.ok = len(k) == len(c.prefix)+8 && bytes.HasPrefix(k, c.prefix)
	if c.ok {
		c.id, c.val = decodeNodeID(k[len(c.prefix):]), v
		c.ok = c.id <= c.last
	}
	return c.id, c.val, c.ok
}

func (c *idCursor) next() (NodeID, []byte, bool) { return c.set(c.c.Next()) }

func (c *idCursor) seek(id NodeID) (NodeID, []byte, bool) {
	binary.BigEndian.PutUint64(c.key[len(c.prefix):], uint64(id))
	return c.set(c.c.Seek(c.key))
}

// advance moves to the first entry with an ID >= id. It never moves back.
func (c *idCursor) advance(id NodeID) (NodeID, []byte, bool) {
	if !c.seeked {
		return c.seek(id)
	}
	for range 8 { // usually close by
		if !c.ok || c.id >= id {
			return c.id, c.val, c.ok
		}
		c.next()
	}
	if !c.ok || c.id >= id {
		return c.id, c.val, c.ok
	}
	return c.seek(id)
}
