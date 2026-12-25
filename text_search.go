package graphdb

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"unicode"
	"unicode/utf8"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// ---------------------------------------------------------------------------
// Text and hybrid ranking (docs/design/0005-text-and-hybrid-search.md)
//
// Texts are ranked with BM25 and without an index: the candidates of a search
// are read and split into words when it runs. How rare a word is, is counted
// among these candidates only.
// ---------------------------------------------------------------------------

const (
	bm25K1 = 1.2  // how fast repeated words stop adding to the score
	bm25B  = 0.75 // how much long texts are held back
	rrfK   = 60   // reciprocal rank fusion: 1/(rrfK+rank)
)

// foldGroups lists the lower-case letters that count as another one: letters
// with accents, and the Turkish dotless i.
var foldGroups = map[rune]string{
	'a': "àáâãäåāăąǎǟǡǻȁȃȧḁạảấầẩẫậắằẳẵặ",
	'b': "ḃḅḇ",
	'c': "çćĉċčḉ",
	'd': "ďḋḍḏḑḓđ",
	'e': "èéêëēĕėęěȅȇȩḕḗḙḛḝẹẻẽếềểễệ",
	'f': "ḟ",
	'g': "ĝğġģǧǵḡ",
	'h': "ĥȟḣḥḧḩḫẖħ",
	'i': "ìíîïĩīĭįǐȉȋḭḯỉịı",
	'j': "ĵǰ",
	'k': "ķǩḱḳḵ",
	'l': "ĺļľḷḹḻḽł",
	'm': "ḿṁṃ",
	'n': "ñńņňǹṅṇṉṋ",
	'o': "òóôõöōŏőơǒǫǭȍȏȫȭȯȱṍṏṑṓọỏốồổỗộớờởỡợøǿ",
	'p': "ṕṗ",
	'r': "ŕŗřȑȓṙṛṝṟ",
	's': "śŝşšșṡṣṥṧṩ",
	't': "ţťțṫṭṯṱẗ",
	'u': "ùúûüũūŭůűųưǔǖǘǚǜȕȗṳṵṷṹṻụủứừửữự",
	'v': "ṽṿ",
	'w': "ŵẁẃẅẇẉẘ",
	'x': "ẋẍ",
	'y': "ýÿŷȳẏẙỳỵỷỹ",
	'z': "źżžẑẓẕ",
	'α': "ά", 'ε': "έ", 'η': "ή", 'ι': "ΐίϊ", 'ο': "ό", 'υ': "ΰϋύ", 'ω': "ώ", 'σ': "ς",
}

var folds = func() map[rune]rune {
	m := make(map[rune]rune)
	for to, group := range foldGroups {
		for _, from := range group {
			m[from] = to
		}
	}
	return m
}()

// forEachWord calls fn with every word of s: runs of letters and digits, in
// lower case and without accents. word is only valid during the call; buf is
// reused between calls.
func forEachWord(s string, buf []byte, fn func(word []byte)) []byte {
	buf = buf[:0]
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case 'a' <= c && c <= 'z' || '0' <= c && c <= '9':
			buf = append(buf, c)
			i++
			continue
		case 'A' <= c && c <= 'Z':
			buf = append(buf, c+'a'-'A')
			i++
			continue
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRuneInString(s[i:])
			i += size
			if r >= 0x300 && r <= 0x36F {
				continue // an accent stored apart from its letter
			}
			if unicode.IsLetter(r) || unicode.IsDigit(r) || (len(buf) > 0 && unicode.IsMark(r)) {
				r = unicode.ToLower(r)
				if to, ok := folds[r]; ok {
					r = to
				}
				buf = utf8.AppendRune(buf, r)
				continue
			}
		default:
			i++
		}
		if len(buf) > 0 {
			fn(buf)
			buf = buf[:0]
		}
	}
	if len(buf) > 0 {
		fn(buf)
		buf = buf[:0]
	}
	return buf
}

// inParallel splits 0..n into ranges and runs fn on them, on several cores if
// there is enough to do. It returns the error of the first range that failed.
func inParallel(n int, fn func(from, to int) error) error {
	const minPerWorker = 500
	workers := min(runtime.GOMAXPROCS(0), 8, n/minPerWorker)
	if workers <= 1 {
		return fn(0, n)
	}
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					errs[w] = fmt.Errorf("graphdb: search panicked: %v", r)
				}
			}()
			errs[w] = fn(w*n/workers, (w+1)*n/workers)
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// textScores returns the BM25 score of every text for the words of query; 0
// means that no word matches. Empty texts do not count as texts.
func textScores(texts []string, query string) ([]float64, error) {
	scores := make([]float64, len(texts))
	terms := map[string]int{}
	forEachWord(query, nil, func(w []byte) {
		if _, ok := terms[string(w)]; !ok {
			terms[string(w)] = len(terms)
		}
	})
	if len(terms) == 0 || len(texts) == 0 {
		return scores, nil
	}

	type hit struct{ term, count int32 }
	hits := make([][]hit, len(texts))
	lengths := make([]int, len(texts))
	err := inParallel(len(texts), func(from, to int) error {
		var buf []byte
		for i := from; i < to; i++ {
			buf = forEachWord(texts[i], buf, func(w []byte) {
				lengths[i]++
				t, ok := terms[string(w)]
				if !ok {
					return
				}
				for j := range hits[i] {
					if hits[i][j].term == int32(t) {
						hits[i][j].count++
						return
					}
				}
				hits[i] = append(hits[i], hit{int32(t), 1})
			})
			// Fixed order, so that equal texts get exactly equal scores.
			slices.SortFunc(hits[i], func(a, b hit) int { return cmp.Compare(a.term, b.term) })
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	docs, words := 0, 0
	found := make([]int, len(terms)) // texts that contain the word
	for i := range texts {
		if lengths[i] == 0 {
			continue
		}
		docs++
		words += lengths[i]
		for _, h := range hits[i] {
			found[h.term]++
		}
	}
	for i := range texts {
		for _, h := range hits[i] {
			n, tf := float64(found[h.term]), float64(h.count)
			rarity := math.Log(1 + (float64(docs)-n+0.5)/(n+0.5))
			length := float64(lengths[i]) * float64(docs) / float64(words)
			scores[i] += rarity * tf * (bm25K1 + 1) / (tf + bm25K1*(1-bm25B+bm25B*length))
		}
	}
	return scores, nil
}

// addRanks adds 1/(rrfK+rank) for every item with a positive score. Equal
// scores share a rank, so the result does not depend on the order of the items.
func addRanks(sum, scores []float64) {
	order := make([]int, 0, len(scores))
	for i, s := range scores {
		if s > 0 {
			order = append(order, i)
		}
	}
	slices.SortFunc(order, func(a, b int) int { return cmp.Compare(scores[b], scores[a]) })
	rank := 0
	for i, item := range order {
		if i == 0 || scores[item] != scores[order[i-1]] {
			rank = i + 1
		}
		sum[item] += 1 / float64(rrfK+rank)
	}
}

// textOf returns the text of a property value: a string or a list of strings.
func textOf(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case []string:
		var out []byte
		for _, s := range v {
			out = append(append(out, s...), '\n')
		}
		return string(out)
	case []any:
		var out []byte
		for _, x := range v {
			if s, ok := x.(string); ok {
				out = append(append(out, s...), '\n')
			}
		}
		return string(out)
	}
	return ""
}

// ---------------------------------------------------------------------------
// Go API
// ---------------------------------------------------------------------------

// HybridSearchOptions describes a HybridSearch. At least one of Text and Vector
// must be set; without the other, the search uses only words or only vectors.
type HybridSearchOptions struct {
	TextProperty string // property with the text
	Text         string // words to look for

	VectorProperty string    // property name the vectors are stored under
	Vector         []float32 // query, compared by cosine similarity

	K int // number of results

	// Label limits the search to nodes with this label.
	Label string
	// Candidates, if not nil, limits the search to these nodes, for example
	// those found by a traversal. IDs that do not exist are ignored.
	Candidates []NodeID
	// Filter, if set, drops the nodes it returns false for before anything is
	// ranked. It must not modify the node.
	Filter func(*Node) bool
}

// HybridMatch is one result of a HybridSearch.
type HybridMatch struct {
	Node *Node
	// Score orders the results of one search. It depends on the other
	// candidates, so scores of different searches cannot be compared.
	Score float64
}

// HybridSearch returns the K nodes that match best by words and by meaning,
// best first; equal scores are ordered by node ID. Words are ranked with BM25,
// vectors by cosine similarity, and the two rankings are combined with
// reciprocal rank fusion. Nodes with neither a matching word nor a vector are
// left out.
//
// Every candidate is read: limit large graphs with Label or Candidates.
func (db *DB) HybridSearch(ctx context.Context, opts HybridSearchOptions) ([]HybridMatch, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	if opts.Text == "" && opts.Vector == nil {
		return nil, fmt.Errorf("graphdb: HybridSearch needs a text or a vector")
	}
	if opts.Text != "" && opts.TextProperty == "" {
		return nil, fmt.Errorf("graphdb: HybridSearch needs the property of the text")
	}
	var query *boundVector
	if opts.Vector != nil {
		if err := checkVectorProperty(opts.VectorProperty); err != nil {
			return nil, err
		}
		var err error
		if query, err = toBoundVector(opts.Vector); err != nil {
			return nil, err
		}
	}
	if opts.K <= 0 {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	nodes, err := db.searchCandidates(ctx, opts)
	if err != nil {
		return nil, err
	}
	sum := make([]float64, len(nodes))
	if opts.Text != "" {
		texts := make([]string, len(nodes))
		for i, n := range nodes {
			texts[i] = textOf(n.Props[opts.TextProperty])
		}
		scores, err := textScores(texts, opts.Text)
		if err != nil {
			return nil, err
		}
		addRanks(sum, scores)
	}
	if query != nil {
		scores, err := db.vectorScores(ctx, len(nodes), query, func(i int) (vectorRef, bool) {
			return vectorRef{nodes[i].ID, opts.VectorProperty}, true
		}, nil)
		if err != nil {
			return nil, err
		}
		addRanks(sum, scores)
	}
	var out []HybridMatch
	for i, n := range nodes {
		if sum[i] > 0 {
			out = append(out, HybridMatch{Node: n, Score: sum[i]})
		}
	}
	slices.SortFunc(out, func(a, b HybridMatch) int {
		if c := cmp.Compare(b.Score, a.Score); c != 0 {
			return c
		}
		return cmp.Compare(a.Node.ID, b.Node.ID)
	})
	return out[:min(opts.K, len(out))], nil
}

// searchCandidates loads the nodes a HybridSearch ranks.
func (db *DB) searchCandidates(ctx context.Context, opts HybridSearchOptions) ([]*Node, error) {
	var nodes []*Node
	add := func(n *Node) error {
		if len(nodes)%1024 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if opts.Filter == nil || opts.Filter(n) {
			nodes = append(nodes, n)
		}
		return nil
	}
	if opts.Candidates != nil {
		ids := slices.Clone(opts.Candidates)
		slices.Sort(ids)
		for i, id := range slices.Compact(ids) {
			if i%1024 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			n, err := db.findNode(id)
			if err != nil {
				return nil, err
			}
			if n == nil || (opts.Label != "" && !slices.Contains(n.Labels, opts.Label)) {
				continue
			}
			if err := add(n); err != nil {
				return nil, err
			}
		}
		return nodes, nil
	}
	if opts.Label != "" {
		all, err := db.FindByLabel(opts.Label)
		if err != nil {
			return nil, err
		}
		for _, n := range all {
			if err := add(n); err != nil {
				return nil, err
			}
		}
		return nodes, nil
	}
	return nodes, db.ForEachNode(add)
}

// findNode returns a node, or nil if there is none with this ID.
func (db *DB) findNode(id NodeID) (*Node, error) {
	exists := false
	err := db.shardFor(id).view(func(tx *bolt.Tx) error {
		exists = tx.Bucket(bucketNodes).Get(encodeNodeID(id)) != nil
		return nil
	})
	if err != nil || !exists {
		return nil, err
	}
	return db.getNode(id)
}

// vectorRef names a stored vector.
type vectorRef struct {
	node NodeID
	name string
}

// vectorScores returns the cosine similarity between query and n vectors. A
// missing one scores 0, any other more: the similarity of an exactly opposite
// vector is replaced by the smallest positive number. ref names the i-th vector;
// if it is not a stored one (ok is false), it is read with other.
func (db *DB) vectorScores(ctx context.Context, n int, query *boundVector,
	ref func(i int) (r vectorRef, ok bool), other func(i int, fn func(v []float32, norm float32) error) error) ([]float64, error) {
	scores := make([]float64, n)
	score := func(i int, v []float32, norm float32) error {
		if len(v) != len(query.v) {
			return fmt.Errorf("%w: query has %d, stored vector has %d", ErrVectorDimensions, len(query.v), len(v))
		}
		scores[i] = max(CosineSimilarity.score(query.v, v, query.norm, norm), math.SmallestNonzeroFloat64)
		return nil
	}
	err := inParallel(n, func(from, to int) error {
		stored := make([][]int, len(db.shards)) // items by shard: one transaction each
		for i := from; i < to; i++ {
			if r, ok := ref(i); ok {
				s := slices.Index(db.shards, db.shardFor(r.node))
				stored[s] = append(stored[s], i)
			} else if err := other(i, func(v []float32, norm float32) error { return score(i, v, norm) }); err != nil {
				return err
			}
		}
		var scratch []float32
		for s, items := range stored {
			if len(items) == 0 {
				continue
			}
			err := db.shards[s].view(func(tx *bolt.Tx) error {
				vectors := tx.Bucket(bucketVectors)
				for j, i := range items {
					if j%1024 == 0 && ctx.Err() != nil {
						return ctx.Err()
					}
					r, _ := ref(i)
					data := vectors.Get(vectorKey(r.name, r.node))
					if data == nil {
						continue
					}
					v, norm, err := vectorValues(data, &scratch)
					if err != nil {
						return fmt.Errorf("node %d, vector %q: %w", r.node, r.name, err)
					}
					if err := score(i, v, norm); err != nil {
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
	})
	return scores, err
}
