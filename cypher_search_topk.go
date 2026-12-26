package graphdb

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// labelSearch ranks the nodes of a label, all nodes or given ones by words and
// by meaning. It backs DB.HybridSearch and queries of the form
//
//	MATCH (n[:Label] [{...}]) [WHERE ...]
//	RETURN ..., search.text(...) or search.hybrid(...) AS s
//	ORDER BY s DESC [SKIP x] LIMIT y
//
// or MATCH (:Scope {name: $scope})-[:HAS]->(n[:Label] [{...}]), if the rest of
// the query uses only n. In the second form, s can also be a vector similarity;
// for the first, tryVectorTopK is faster.
//
// A text is dropped as soon as its words are counted, so a search over many
// nodes needs a few bytes for each instead of the node.
type labelSearch struct {
	label      string
	candidates []NodeID // if not nil, only these; no duplicates
	hybrid     bool

	// keep drops nodes. They are only valid during the call, unless fresh is set.
	keep func(*Node) (bool, error)
	// fresh is for a keep function of the user: it gets whole nodes of its own,
	// from one goroutine.
	fresh bool

	textProps []string // read in this order, like the list they come from
	terms     map[string]int32

	vectorProp string
	vector     *boundVector // nil: only words
	metric     VectorMetric
	onlyVector bool // the score is the similarity

	wanted     map[string]bool // properties to read; nil: all
	needLabels bool
}

// searchDoc is what is kept of a candidate.
type searchDoc struct {
	id         NodeID
	similarity float64 // 0: no vector
	text       textCounts
}

// newLabelSearch returns nil if q has another form.
func (db *DB) newLabelSearch(q *CypherQuery) (ls *labelSearch, call *Expression, err error) {
	pat := q.Match.Pattern
	if len(q.OrderBy) != 1 || !q.OrderBy[0].Desc || q.Limit <= 0 ||
		len(pat.Nodes) == 0 || len(pat.Nodes) > 2 || len(pat.Rels) != len(pat.Nodes)-1 ||
		q.Return.Distinct ||
		itemsHaveAggregate(q.Return.Items) || orderItemsHaveAggregate(q.OrderBy) {
		return nil, nil, nil
	}
	np := pat.Nodes[len(pat.Nodes)-1] // the nodes to rank
	if len(np.Labels) > 1 || np.Variable == "" {
		return nil, nil, nil
	}
	if len(pat.Rels) == 1 && !searchableHop(q) {
		return nil, nil, nil
	}
	calls := 0
	count := func(*Expression) { calls++ }
	for i := range q.Return.Items {
		forEachSearchCall(&q.Return.Items[i].Expr, count)
	}
	forEachSearchCall(&q.OrderBy[0].Expr, count)
	call = &q.OrderBy[0].Expr
	if call.Kind == ExprVarRef {
		name := call.Variable
		for i := range q.Return.Items { // the last item of a name wins
			if q.Return.Items[i].Alias == name {
				call = &q.Return.Items[i].Expr
			}
		}
	}
	if call.Kind != ExprFuncCall {
		return nil, nil, nil
	}
	ls = &labelSearch{hybrid: call.FuncName == searchFuncHybrid}
	switch call.FuncName {
	case vectorFuncCosine, vectorFuncEuclidean:
		if calls != 0 || len(pat.Rels) == 0 {
			return nil, nil, nil
		}
		ls.onlyVector = true
		if call.FuncName == vectorFuncEuclidean {
			ls.metric = EuclideanSimilarity
		}
	default:
		if calls != 1 || !isSearchFunc(call.FuncName) {
			return nil, nil, nil
		}
	}
	if len(np.Labels) == 1 {
		ls.label = np.Labels[0]
	}
	if q.Where != nil || len(np.Props) > 0 {
		ls.keep = func(n *Node) (bool, error) {
			if !matchProps(n.Props, np.Props) {
				return false, nil
			}
			return evalBoolNode(q.Where, np.Variable, n)
		}
	}
	texts, vector := []Expression{call.Args[0]}, []Expression(nil)
	switch {
	case ls.onlyVector:
		texts, vector = nil, call.Args
	case ls.hybrid:
		vector = call.Args[2:]
	}
	if len(texts) > 0 && texts[0].Kind == ExprList {
		texts = texts[0].Operands
	}
	for i := range texts {
		if texts[i].Kind != ExprPropAccess || texts[i].Object != np.Variable {
			return nil, nil, nil
		}
		ls.textProps = append(ls.textProps, texts[i].Property)
	}
	if !ls.onlyVector {
		words, err := evalExpr(&call.Args[1], nil)
		if err != nil {
			return nil, nil, err
		}
		query, ok := words.(string)
		if !ok && words != nil {
			return nil, nil, nil // the general way reports it
		}
		ls.terms = queryTerms(query)
	}
	if vector != nil {
		if vector[0].Kind != ExprPropAccess || vector[0].Object != np.Variable {
			return nil, nil, nil
		}
		ls.vectorProp = vector[0].Property
		val, err := evalExpr(&vector[1], nil)
		if err != nil {
			return nil, nil, err
		}
		if val != nil {
			if ls.vector, err = toBoundVector(val); err != nil {
				return nil, nil, err
			}
		}
	}

	usage := analyzeVarUsage(&CypherQuery{Where: q.Where}, np.Variable)
	ls.needLabels = usage.needsLabels
	if !usage.allProps {
		ls.wanted = map[string]bool{}
		for name := range usage.props {
			ls.wanted[name] = true
		}
		for name := range np.Props {
			ls.wanted[name] = true
		}
		for _, name := range ls.textProps {
			ls.wanted[name] = true
		}
	}
	return ls, call, nil
}

// searchableHop reports whether the pattern (a)-[r]->(n) of q only selects
// nodes n: a is found by its properties, and nothing else refers to a or r.
func searchableHop(q *CypherQuery) bool {
	a, rel, n := q.Match.Pattern.Nodes[0], q.Match.Pattern.Rels[0], q.Match.Pattern.Nodes[1]
	// ORDER BY is a search function of n or an alias, which may have the name of a
	// variable.
	rest := *q
	rest.OrderBy = nil
	return len(a.Props) > 0 && a.Variable != n.Variable && !analyzeVarUsage(&rest, a.Variable).referenced &&
		!rel.VarLength && rel.Dir != Both && len(rel.Props) == 0 &&
		rel.Variable != n.Variable && !analyzeVarUsage(&rest, rel.Variable).referenced
}

// hopCandidates returns the nodes at the other end of the relationships of a
// searchableHop, in the order a traversal finds them. ok is false if one is found
// twice: it then has several rows.
func (db *DB) hopCandidates(ctx context.Context, q *CypherQuery) (ids []NodeID, ok bool, err error) {
	rel := q.Match.Pattern.Rels[0]
	starts, err := db.findCandidatesMode(q.Match.Pattern.Nodes[0], true)
	if err != nil {
		return nil, false, err
	}
	ids = []NodeID{}
	sorted := true
	for _, a := range starts {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		err := db.shardFor(a.ID).view(func(tx *bolt.Tx) error {
			newTxReader(tx).forEachAdj(a.ID, rel.Dir, func(_ EdgeID, from, to NodeID, label []byte) bool {
				if rel.Label != "" && string(label) != rel.Label {
					return true
				}
				id := to
				if rel.Dir == Incoming {
					id = from
				}
				sorted = sorted && (len(ids) == 0 || ids[len(ids)-1] < id)
				ids = append(ids, id)
				return true
			})
			return nil
		})
		if err != nil {
			return nil, false, err
		}
	}
	if !sorted {
		byID := slices.Clone(ids)
		slices.Sort(byID)
		if len(slices.Compact(byID)) < len(ids) {
			return nil, false, nil
		}
	}
	return ids, true, nil
}

// trySearchTopK answers a labelSearch. handled is false if q is not one, or if
// an index finds the candidates faster than a scan.
func (db *DB) trySearchTopK(ctx context.Context, q *CypherQuery) (res *CypherResult, handled bool, err error) {
	ls, call, err := db.newLabelSearch(q)
	if ls == nil || err != nil {
		return nil, false, err
	}
	pat := q.Match.Pattern
	np := pat.Nodes[len(pat.Nodes)-1]
	if len(pat.Rels) == 1 {
		ids, ok, err := db.hopCandidates(ctx, q)
		if !ok || err != nil {
			return nil, false, err
		}
		ls.candidates = ids
	} else if db.filterHasIndex(q, np) {
		return nil, false, nil
	}

	const name = "\x00search" // no variable of a query can have this name
	var rows []map[string]any
	err = db.searchNodes(ctx, ls, q.Skip+q.Limit, func(n *Node, score float64) {
		row := map[string]any{np.Variable: n, name: nil}
		if score == math.SmallestNonzeroFloat64 { // exactly opposite vectors
			row[name] = 0.0
		} else if score > 0 {
			row[name] = score
		}
		rows = append(rows, row)
	})
	if err != nil {
		return nil, true, err
	}

	// The rest of the query reads the score from the row.
	out := *q
	out.ranked = false
	out.Return = cloneReturnClause(q.Return)
	for i := range out.Return.Items {
		item := &out.Return.Items[i]
		item.columnName = returnItemName(*item)
		if call == &q.Return.Items[i].Expr {
			item.Expr = varRefExpr(name)
		}
	}
	out.OrderBy = nil // they are in order
	res, err = db.projectQueryRows(&out, rows)
	return res, true, err
}

// searchNodes calls fn with the k best nodes, best first; a score of 0 stands for
// no match. Everything happens in one transaction for each shard, so the results
// are the nodes that were scored.
func (db *DB) searchNodes(ctx context.Context, ls *labelSearch, k int, fn func(n *Node, score float64)) error {
	return db.viewShards(func(txs []*bolt.Tx) error {
		var docs []searchDoc
		for i, tx := range txs {
			found, err := ls.scan(ctx, db, db.shards[i], tx)
			if err != nil {
				return err
			}
			if docs == nil {
				docs = found
			} else {
				docs = append(docs, found...)
			}
		}
		if len(txs) > 1 { // equal scores are ordered by ID
			slices.SortFunc(docs, func(a, b searchDoc) int { return cmp.Compare(a.id, b.id) })
		}
		scores := ls.scores(docs)
		for _, i := range bestDocs(scores, k) {
			tx := txs[slices.Index(db.shards, db.shardFor(docs[i].id))]
			n, err := getNodeInTx(tx, docs[i].id)
			if err != nil {
				return err
			}
			fn(n, scores[i])
		}
		return nil
	})
}

// ids returns the nodes of a shard to look at. The label of candidates is not
// checked yet.
func (ls *labelSearch) ids(ctx context.Context, db *DB, s *shard, tx *bolt.Tx) ([]NodeID, error) {
	var ids []NodeID
	if ls.candidates != nil {
		if len(db.shards) == 1 {
			return ls.candidates, nil
		}
		for _, id := range ls.candidates {
			if db.shardFor(id) == s {
				ids = append(ids, id)
			}
		}
		return ids, nil
	}
	bucket, prefix := tx.Bucket(bucketNodes), []byte(nil)
	if ls.label != "" {
		bucket, prefix = tx.Bucket(bucketIdxNodeLabel), encodeLabelIndexPrefix(ls.label)
	}
	db.labelScans.Add(1)
	c := bucket.Cursor()
	for k, _ := c.Seek(prefix); k != nil && hasPrefix(k, prefix); k, _ = c.Next() {
		if len(ids)&0xffff == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if len(k) == len(prefix)+8 {
			ids = append(ids, decodeNodeID(k[len(prefix):]))
		}
	}
	db.labelNodesVisited.Add(uint64(len(ids)))
	return ids, nil
}

// scan reads the candidates of one shard, in the order of ids.
func (ls *labelSearch) scan(ctx context.Context, db *DB, s *shard, tx *bolt.Tx) ([]searchDoc, error) {
	ids, err := ls.ids(ctx, db, s, tx)
	if err != nil {
		return nil, err
	}
	docs := make([]searchDoc, len(ids)) // id 0: filtered out
	read := func(from, to int) error {
		reader := newTxReader(tx)
		vectors := tx.Bucket(bucketVectors).Cursor()
		labels := tx.Bucket(bucketIdxNodeLabel).Cursor()
		var (
			node    Node
			props   Props
			buf     []byte
			scratch []float32
		)
		for i := from; i < to; i++ {
			if i&0x3ff == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			if ls.candidates != nil && ls.label != "" {
				key := encodeLabelIndexKey(ls.label, ids[i])
				if k, _ := labels.Seek(key); !slices.Equal(k, key) {
					continue
				}
			}
			var n *Node
			var err error
			if ls.fresh {
				n, err = reader.node(ids[i], true, true, nil)
			} else if ls.keep != nil || !ls.onlyVector {
				n, props, err = reader.nodeInto(ids[i], true, ls.needLabels, ls.wanted, &node, props)
			}
			if err != nil {
				continue // like every label scan
			}
			if ls.keep != nil {
				if ok, err := ls.keep(n); err != nil {
					return err
				} else if !ok {
					continue
				}
			}
			doc := &docs[i]
			doc.id = ids[i]
			for _, name := range ls.textProps {
				buf = doc.text.add(textOf(n.Props[name]), ls.terms, buf)
			}
			doc.text.finish()
			if ls.vector == nil {
				continue
			}
			key := vectorKey(ls.vectorProp, ids[i])
			if k, data := vectors.Seek(key); slices.Equal(k, key) {
				v, norm, err := vectorValues(data, &scratch)
				if err != nil {
					return fmt.Errorf("node %d, vector %q: %w", ids[i], ls.vectorProp, err)
				}
				if doc.similarity, err = ls.vector.similarity(ls.metric, v, norm); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if ls.fresh {
		err = read(0, len(ids))
	} else {
		err = inParallel(len(ids), read)
	}
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(docs, func(d searchDoc) bool { return d.id == 0 }), nil
}

func (ls *labelSearch) scores(docs []searchDoc) []float64 {
	if ls.onlyVector {
		similarity := make([]float64, len(docs))
		for i := range docs {
			similarity[i] = docs[i].similarity
		}
		return similarity
	}
	texts := make([]textCounts, len(docs))
	for i := range docs {
		texts[i] = docs[i].text
	}
	scores := bm25(texts, len(ls.terms))
	if !ls.hybrid {
		return scores
	}
	sum := make([]float64, len(docs))
	addRanks(sum, scores)
	for i := range docs {
		scores[i] = docs[i].similarity
	}
	addRanks(sum, scores)
	return sum
}

// bestDocs returns the indexes of the k highest scores, best first; of equal
// scores the first ones.
func bestDocs(scores []float64, k int) []int {
	order := func(a, b int) int {
		if c := cmp.Compare(scores[b], scores[a]); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	}
	// Collect up to 2k, then keep the better half.
	if k < 0 || k > len(scores) { // SKIP + LIMIT may overflow
		k = len(scores)
	}
	best := make([]int, 0, 2*k)
	worst := -1 // of the last cut
	for i := range scores {
		if worst >= 0 && order(i, worst) > 0 {
			continue
		}
		if best = append(best, i); len(best) == 2*k {
			slices.SortFunc(best, order)
			best = best[:k]
			worst = best[k-1]
		}
	}
	slices.SortFunc(best, order)
	return best[:min(k, len(best))]
}

// viewShards runs fn with one read transaction for each shard.
func (db *DB) viewShards(fn func(txs []*bolt.Tx) error) error {
	txs := make([]*bolt.Tx, 0, len(db.shards))
	var open func() error
	open = func() error {
		if len(txs) == len(db.shards) {
			return fn(txs)
		}
		return db.shards[len(txs)].view(func(tx *bolt.Tx) error {
			txs = append(txs, tx)
			return open()
		})
	}
	return open()
}
