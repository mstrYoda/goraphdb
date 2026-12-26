package graphdb

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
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

// textCounts is what BM25 needs to know about one text. The text itself is not
// needed after counting.
type textCounts struct {
	words int       // length of the text
	hits  []wordHit // query words in it, by term
}

type wordHit struct{ term, count int32 }

// queryTerms numbers the distinct words of a query.
func queryTerms(query string) map[string]int32 {
	terms := map[string]int32{}
	forEachWord(query, nil, func(w []byte) {
		if _, ok := terms[string(w)]; !ok {
			terms[string(w)] = int32(len(terms))
		}
	})
	return terms
}

// add counts the words of text. buf is reused between calls.
func (c *textCounts) add(text string, terms map[string]int32, buf []byte) []byte {
	return forEachWord(text, buf, func(w []byte) {
		c.words++
		t, ok := terms[string(w)]
		if !ok {
			return
		}
		for j := range c.hits {
			if c.hits[j].term == t {
				c.hits[j].count++
				return
			}
		}
		c.hits = append(c.hits, wordHit{t, 1})
	})
}

// finish puts the hits in a fixed order, so that equal texts get exactly equal
// scores.
func (c *textCounts) finish() {
	slices.SortFunc(c.hits, func(a, b wordHit) int { return cmp.Compare(a.term, b.term) })
}

// textScores returns the BM25 score of every text for the words of query; 0
// means that no word matches. Empty texts do not count as texts.
func textScores(texts []string, query string) ([]float64, error) {
	terms := queryTerms(query)
	if len(terms) == 0 || len(texts) == 0 {
		return make([]float64, len(texts)), nil
	}
	counts := make([]textCounts, len(texts))
	err := inParallel(len(texts), func(from, to int) error {
		var buf []byte
		for i := from; i < to; i++ {
			buf = counts[i].add(texts[i], terms, buf)
			counts[i].finish()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return bm25(counts, len(terms)), nil
}

// bm25 scores texts by their counts.
func bm25(texts []textCounts, terms int) []float64 {
	scores := make([]float64, len(texts))
	docs, words := 0, 0
	found := make([]int, terms) // texts that contain the word
	for i := range texts {
		if texts[i].words == 0 {
			continue
		}
		docs++
		words += texts[i].words
		for _, h := range texts[i].hits {
			found[h.term]++
		}
	}
	for i := range texts {
		for _, h := range texts[i].hits {
			n, tf := float64(found[h.term]), float64(h.count)
			rarity := math.Log(1 + (float64(docs)-n+0.5)/(n+0.5))
			length := float64(texts[i].words) * float64(docs) / float64(words)
			scores[i] += rarity * tf * (bm25K1 + 1) / (tf + bm25K1*(1-bm25B+bm25B*length))
		}
	}
	return scores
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

// textOf returns the text of a value: a string or a list of texts.
func textOf(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case []string:
		return strings.Join(v, "\n")
	case []any:
		texts := make([]string, len(v))
		for i, x := range v {
			texts[i] = textOf(x)
		}
		return strings.Join(texts, "\n")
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
	// ranked. It must not modify the node or write to the database.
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

	ls := &labelSearch{label: opts.Label, hybrid: true, vector: query, vectorProp: opts.VectorProperty}
	if opts.Text != "" {
		ls.terms = queryTerms(opts.Text)
		ls.textProps = []string{opts.TextProperty}
		ls.wanted = map[string]bool{opts.TextProperty: true}
	} else {
		ls.wanted = map[string]bool{}
	}
	if opts.Candidates != nil {
		ls.candidates = append([]NodeID{}, opts.Candidates...)
		slices.Sort(ls.candidates)
		ls.candidates = slices.Compact(ls.candidates)
	}
	if opts.Filter != nil {
		ls.fresh = true
		ls.keep = func(n *Node) (bool, error) { return opts.Filter(n), nil }
	}
	var out []HybridMatch
	err := db.searchNodes(ctx, ls, opts.K, func(n *Node, score float64) {
		if score > 0 {
			out = append(out, HybridMatch{Node: n, Score: score})
		}
	})
	return out, err
}

// vectorRef names a stored vector.
type vectorRef struct {
	node NodeID
	name string
}

// vectorScores returns the similarity between query and n vectors. A
// missing one scores 0, any other more: a similarity of 0 (an exactly opposite
// vector) is replaced by the smallest positive number. ref names the i-th vector;
// if it is not a stored one (ok is false), it is read with other.
func (db *DB) vectorScores(ctx context.Context, metric VectorMetric, n int, query *boundVector,
	ref func(i int) (r vectorRef, ok bool), other func(i int, fn func(v []float32, norm float32) error) error) ([]float64, error) {
	scores := make([]float64, n)
	score := func(i int, v []float32, norm float32) error {
		var err error
		scores[i], err = query.similarity(metric, v, norm)
		return err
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
