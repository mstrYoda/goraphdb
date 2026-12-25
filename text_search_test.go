package graphdb

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"unicode"
)

func wordsOf(s string) []string {
	var out []string
	forEachWord(s, nil, func(w []byte) { out = append(out, string(w)) })
	return out
}

func TestWords(t *testing.T) {
	for in, want := range map[string][]string{
		"":                           nil,
		" ,.!":                       nil,
		"Hello, World":               {"hello", "world"},
		"ERR-4012: disk_full":        {"err", "4012", "disk", "full"},
		"Café CAFÉ cafe\u0301":       {"cafe", "cafe", "cafe"},
		"İstanbul ISTANBUL ıstanbul": {"istanbul", "istanbul", "istanbul"},
		"Şişli ĞÜÖÇ":                 {"sisli", "guoc"},
		"Łódź Đà Nẵng":               {"lodz", "da", "nang"},
		"ΑΘΉΝΑ Αθήνα οδός ΟΔΟΣ":    {"αθηνα", "αθηνα", "οδοσ", "οδοσ"},
		"Йод Ёлка":                 {"йод", "ёлка"},
		"हिन्दी":                   {"हिन्दी"},
		"a\xffb \xf0\x9f\x98\x80c": {"a", "b", "c"},
		"x2 v1.2":                  {"x2", "v1", "2"},
		"don't":                    {"don", "t"},
	} {
		if got := wordsOf(in); !reflect.DeepEqual(got, want) {
			t.Errorf("words of %q: got %q, want %q", in, got, want)
		}
	}
}

// naiveBM25 is written from the formula, without sharing code with the search.
func naiveBM25(texts map[NodeID]string, query string) map[NodeID]float64 {
	split := func(s string) []string {
		return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	}
	docs := map[NodeID][]string{}
	total := 0.0
	for id, s := range texts {
		if w := split(s); len(w) > 0 {
			docs[id] = w
			total += float64(len(w))
		}
	}
	avg := total / float64(len(docs))
	out := map[NodeID]float64{}
	terms := split(query)
	slices.Sort(terms)
	for _, term := range slices.Compact(terms) {
		n := 0.0
		for _, w := range docs {
			if slices.Contains(w, term) {
				n++
			}
		}
		idf := math.Log(1 + (float64(len(docs))-n+0.5)/(n+0.5))
		for id, w := range docs {
			tf := 0.0
			for _, x := range w {
				if x == term {
					tf++
				}
			}
			if tf > 0 {
				out[id] += idf * tf * 2.2 / (tf + 1.2*(0.25+0.75*float64(len(w))/avg))
			}
		}
	}
	return out
}

func addNaiveRanks(sum, scores map[NodeID]float64) {
	for id, s := range scores {
		rank := 1
		for _, other := range scores {
			if other > s+1e-9 {
				rank++
			}
		}
		sum[id] += 1 / float64(60+rank)
	}
}

type searchData struct {
	ids     []NodeID
	doc     map[NodeID]bool
	texts   map[NodeID]string
	vectors map[NodeID][]float32
}

// fillSearchData stores nodes with random texts and vectors, some missing.
func fillSearchData(t *testing.T, db *DB, r *rand.Rand, nodes int) searchData {
	t.Helper()
	d := searchData{doc: map[NodeID]bool{}, texts: map[NodeID]string{}, vectors: map[NodeID][]float32{}}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	user, err := tx.AddNodeWithLabels([]string{"User"}, Props{"id": 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range nodes {
		props := Props{"i": i}
		var words []string
		for range 1 + r.Intn(12) {
			words = append(words, fmt.Sprintf("W%d", int(math.Pow(r.Float64(), 3)*60)))
		}
		text := strings.Join(words, ", ")
		if i%7 != 3 {
			props["text"] = text
		}
		label := "Doc"
		if i%5 == 0 {
			label = "Other"
		}
		id, err := tx.AddNodeWithLabels([]string{label}, props)
		if err != nil {
			t.Fatal(err)
		}
		if i%7 != 3 {
			d.texts[id] = text
		}
		if i%4 == 1 {
			// Two edges, so a traversal finds the node twice.
			for range 1 + i%2*(i%3) {
				if _, err := tx.AddEdge(user, id, "HAS", nil); err != nil {
					t.Fatal(err)
				}
			}
		}
		d.ids = append(d.ids, id)
		d.doc[id] = label == "Doc"
		if i%6 != 2 {
			d.vectors[id] = randVector(r, 5)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.SetVectors(context.Background(), "e", d.vectors); err != nil {
		t.Fatal(err)
	}
	return d
}

// want ranks the kept nodes naively; words only if vector is nil.
func (d searchData) want(query string, vector []float32, keep func(i int, id NodeID) bool) map[NodeID]float64 {
	texts, sims := map[NodeID]string{}, map[NodeID]float64{}
	for i, id := range d.ids {
		if !keep(i, id) {
			continue
		}
		if s, ok := d.texts[id]; ok {
			texts[id] = s
		}
		if v, ok := d.vectors[id]; ok && vector != nil {
			sims[id] = naiveScore(CosineSimilarity, vector, v)
		}
	}
	scores := naiveBM25(texts, query)
	if vector == nil {
		return scores
	}
	sum := map[NodeID]float64{}
	addNaiveRanks(sum, scores)
	addNaiveRanks(sum, sims)
	return sum
}

func anyList(v []float32) []any {
	out := make([]any, len(v))
	for i, x := range v {
		out[i] = float64(x)
	}
	return out
}

func TestSearchMatchesNaive(t *testing.T) {
	ctx := context.Background()
	for mode, open := range cypherModes {
		t.Run(mode, func(t *testing.T) {
			db, replica := open(t)
			r := rand.New(rand.NewSource(3))
			d := fillSearchData(t, db, r, 2600)
			all := func(int, NodeID) bool { return true }
			doc := func(_ int, id NodeID) bool { return d.doc[id] }
			cases := []struct {
				match string
				keep  func(int, NodeID) bool
			}{
				{`MATCH (m:Doc)`, doc},
				{`MATCH (m) WHERE m.i >= 0`, all},
				{`MATCH (m:Doc) WHERE m.i < 300`, func(i int, id NodeID) bool { return i < 300 && doc(i, id) }},
				{`MATCH (u:User {id: 1})-[:HAS]->(m)`, func(i int, _ NodeID) bool { return i%4 == 1 }},
				{`MATCH (u:User)-[:HAS]->(m:Doc) WHERE m.i > 900`, func(i int, id NodeID) bool { return i%4 == 1 && i > 900 && doc(i, id) }},
				{`MATCH (u:User) MATCH (u)-[:HAS]->(m:Doc)`, func(i int, id NodeID) bool { return i%4 == 1 && doc(i, id) }},
				{`MATCH (u:User)-[:HAS]->(m) WITH m`, func(i int, _ NodeID) bool { return i%4 == 1 }},
				{`MATCH (u:User) OPTIONAL MATCH (u)-[:HAS]->(m)`, func(i int, _ NodeID) bool { return i%4 == 1 }},
			}
			for _, d2 := range []*DB{db, replica} {
				if d2 == nil {
					continue
				}
				for ci, c := range cases {
					words := []string{"w1 w40", "W55 w3, w3 nothing", "w0"}[ci%3]
					vector := randVector(r, 5)
					params := map[string]any{"q": words, "v": anyList(vector)}
					for _, fn := range []string{`search.text(m.text, $q)`, `search.hybrid(m.text, $q, m.e, $v)`} {
						v := vector
						if strings.HasPrefix(fn, "search.text") {
							v = nil
						}
						want := d.want(words, v, c.keep)
						res, err := d2.CypherWithParams(ctx, c.match+` RETURN DISTINCT id(m) AS id, `+fn+` AS score ORDER BY score DESC`, params)
						if err != nil {
							t.Fatalf("%s %s: %v", c.match, fn, err)
						}
						got := map[NodeID]float64{}
						last := math.Inf(1)
						for _, row := range res.Rows {
							if row["score"] == nil {
								last = -1
								continue
							}
							s := row["score"].(float64)
							if s > last {
								t.Fatalf("%s %s: not sorted, or a score after null", c.match, fn)
							}
							last = s
							id, _ := toFloat64(row["id"])
							got[NodeID(id)] = s
						}
						compareScores(t, c.match+" "+fn, got, want)
					}
				}

				// Go API
				vector := randVector(r, 5)
				check := func(name string, o HybridSearchOptions, v []float32, keep func(int, NodeID) bool) {
					t.Helper()
					want := d.want(o.Text, vector, keep)
					switch {
					case v == nil:
						want = map[NodeID]float64{}
						addNaiveRanks(want, d.want(o.Text, nil, keep))
					case o.Text == "":
						want = d.want("", vector, keep)
					}
					o.TextProperty, o.VectorProperty, o.Vector, o.K = "text", "e", v, 1<<30
					hits, err := d2.HybridSearch(ctx, o)
					if err != nil {
						t.Fatalf("%s: %v", name, err)
					}
					got := map[NodeID]float64{}
					for i, h := range hits {
						got[h.Node.ID] = h.Score
						if i > 0 && (h.Score > hits[i-1].Score || h.Score == hits[i-1].Score && h.Node.ID < hits[i-1].Node.ID) {
							t.Fatalf("%s: wrong order at %d", name, i)
						}
					}
					compareScores(t, name, got, want)
					o.K = 7
					top, err := d2.HybridSearch(ctx, o)
					if err != nil || !reflect.DeepEqual(top, hits[:min(7, len(hits))]) {
						t.Fatalf("%s: K=7 differs from the first 7: %v", name, err)
					}
				}
				check("all", HybridSearchOptions{Text: "w3 w9"}, vector, all)
				check("label", HybridSearchOptions{Text: "w3 w9", Label: "Doc"}, vector, doc)
				check("words only", HybridSearchOptions{Text: "w3 w9", Label: "Doc"}, nil, doc)
				check("vector only", HybridSearchOptions{Label: "Doc"}, vector, doc)
				check("filter", HybridSearchOptions{Text: "w3", Label: "Doc", Filter: func(n *Node) bool {
					i, _ := toFloat64(n.Props["i"])
					return i < 100
				}}, vector, func(i int, id NodeID) bool { return i < 100 && doc(i, id) })
				check("candidates", HybridSearchOptions{Text: "w3", Label: "Doc",
					Candidates: append(append([]NodeID{99999999}, d.ids[10:60]...), d.ids[10:20]...)}, vector,
					func(i int, id NodeID) bool { return i >= 10 && i < 60 && doc(i, id) })
				check("no candidates", HybridSearchOptions{Text: "w3", Candidates: []NodeID{}}, vector,
					func(int, NodeID) bool { return false })
			}
		})
	}
}

func compareScores(t *testing.T, name string, got, want map[NodeID]float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d scores, want %d", name, len(got), len(want))
	}
	for id, w := range want {
		if g, ok := got[id]; !ok || math.Abs(g-w) > 1e-6 {
			t.Fatalf("%s: node %d scores %v, want %v", name, id, g, w)
		}
	}
}

// TestHybridFindsWhatOneSideMisses has memories where the words alone and the
// vectors alone each put a wrong one first. The vectors are made by hand:
// drinks, places, errors.
func TestHybridFindsWhatOneSideMisses(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	if _, err := db.Cypher(ctx, `CREATE (u:User {id: 1}),
		(u)-[:HAS]->(:M {text: "Deploy of the billing service failed with ERR-4012", e: vector([0.1, 0.1, 0.9])}),
		(u)-[:HAS]->(:M {text: "Deploy of the search service failed with ERR-7731", e: vector([0.1, 0.05, 0.95])}),
		(u)-[:HAS]->(:M {text: "The service at the cafe in ERR-4012 street, the one with the garden, was slow", e: vector([0.6, 0.8, 0.05])}),
		(u)-[:HAS]->(:M {text: "Prefers green tea", e: vector([0.95, 0.1, 0.0])}),
		(:User {id: 2})-[:HAS]->(:M {text: "billing ERR-4012", e: vector([0.1, 0.1, 0.9])})`); err != nil {
		t.Fatal(err)
	}
	params := map[string]any{"q": "ERR-4012", "v": []float64{0.1, 0.05, 0.95}}
	first := func(score string) string {
		t.Helper()
		res, err := db.CypherWithParams(ctx, `MATCH (u:User {id: 1})-[:HAS]->(m:M) RETURN m.text AS text, `+score+` AS s ORDER BY s DESC LIMIT 1`, params)
		if err != nil || len(res.Rows) != 1 {
			t.Fatal(res, err)
		}
		return res.Rows[0]["text"].(string)
	}
	if got := first(`vector.similarity.cosine(m.e, $v)`); !strings.Contains(got, "7731") {
		t.Errorf("vectors alone find %q; the test needs them to miss", got)
	}
	if got := first(`search.hybrid(m.text, $q, m.e, $v)`); !strings.Contains(got, "billing") {
		t.Errorf("hybrid finds %q", got)
	}
}

func TestSearchCypher(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	run := func(q string, params map[string]any) *CypherResult {
		t.Helper()
		res, err := db.CypherWithParams(ctx, q, params)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return res
	}
	run(`CREATE (:M {k: 1, text: "red apple", e: vector([1, 0])}), (:M {k: 2, text: "green apple"}),
		(:M {k: 3, e: vector([0, 1])}), (:M {k: 4, text: 17}), (:M {k: 5})`, nil)
	if _, err := db.AddNodeWithLabels([]string{"M"}, Props{"k": 6, "text": []string{"blue", "Äpple"}}); err != nil {
		t.Fatal(err)
	}
	keys := func(res *CypherResult) string {
		var out []string
		for _, row := range res.Rows {
			out = append(out, fmt.Sprint(row["k"]))
		}
		return strings.Join(out, " ")
	}
	sorted := func(s string) string { f := strings.Fields(s); sort.Strings(f); return strings.Join(f, " ") }

	for _, c := range []struct {
		q, want string
		params  map[string]any
	}{
		{`MATCH (m:M) RETURN m.k AS k ORDER BY search.text(m.text, "red") DESC LIMIT 1`, "1", nil},
		{`MATCH (m:M) RETURN m.k AS k, SEARCH.Text(m.text, $q) AS s ORDER BY s DESC LIMIT 1`, "6", map[string]any{"q": "BLUE"}},
		{`MATCH (m:M) RETURN m.k AS k ORDER BY search.hybrid(m.text, "green", m.e, [0, 1]) DESC, k LIMIT 3`, "2 3 1", nil},
		{`MATCH (m:M) WITH m.text AS t, m.k AS k RETURN k, search.text(t, "green") AS s ORDER BY s DESC LIMIT 1`, "2", nil},
		{`MATCH (m:M) RETURN m.k AS k, search.text(m.text, "red") AS s ORDER BY s DESC SKIP 1 LIMIT 1`, "2", nil},
		{`MATCH (m:M) WHERE m.k > 1 RETURN m.k AS k, search.text(["note", m.none, m.text], "blue") AS s ORDER BY s DESC LIMIT 1`, "6", nil},
		{`MATCH (m:M {k: 1}) RETURN m.k AS k, search.text(m.text, "red") AS s UNION ALL MATCH (m:M {k: 2}) RETURN m.k AS k, search.text(m.text, "green") AS s ORDER BY k`, "1 2", nil},
		{`MATCH (m:M) WHERE m.k = 99 RETURN m.k AS k, search.text(m.text, "red") AS s`, "", nil},
		{`MATCH (m:M) RETURN m.k AS k, search.text(m.text, "red") AS s LIMIT 0`, "", nil},
	} {
		if got := keys(run(c.q, c.params)); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
	// Null: no matching word and no vector, and also for a null query.
	for q, want := range map[string]string{
		`search.text(m.text, "apple")`:                  "1 2 6",
		`search.text(m.text, "")`:                       "",
		`search.text(m.text, null)`:                     "",
		`search.hybrid(m.text, "red", m.e, [1, 1])`:     "1 3",
		`search.hybrid(m.text, null, m.e, [1, 1])`:      "1 3",
		`search.hybrid(m.text, "green", m.e, null)`:     "2",
		`search.hybrid(m.missing, "green", m.none, $v)`: "",
	} {
		res := run(`MATCH (m:M) RETURN m.k AS k, `+q+` AS s`, map[string]any{"v": []any{1, 1, 1}})
		var got []string
		for _, row := range res.Rows {
			if row["s"] != nil {
				got = append(got, fmt.Sprint(row["k"]))
			}
		}
		if len(res.Rows) != 6 || sorted(strings.Join(got, " ")) != want {
			t.Errorf("%s: scores for %v of %d rows, want %q", q, got, len(res.Rows), want)
		}
	}
	// The score is counted before LIMIT, also without ORDER BY and as a stream.
	full := run(`MATCH (m:M {k: 1}) MATCH (x:M) RETURN x.k AS k, search.text(x.text, "red") AS s`, nil)
	part := run(`MATCH (x:M) RETURN x.k AS k, search.text(x.text, "red") AS s LIMIT 1`, nil)
	if part.Rows[0]["s"] == nil || part.Rows[0]["s"] != full.Rows[0]["s"] {
		t.Errorf("LIMIT changes the score: %v, %v", part.Rows, full.Rows)
	}
	it, err := db.CypherStream(ctx, `MATCH (x:M) RETURN x.k AS k, search.text(x.text, "red") AS s LIMIT 1`)
	if err != nil || !it.Next() || it.Row()["s"] != full.Rows[0]["s"] {
		t.Errorf("stream: %v", err)
	}
	if err == nil {
		it.Close()
	}
	// Column names, expressions, aggregates, a write, a variable called search.
	if res := run(`MATCH (m:M) RETURN search.text(m.text, "red")`, nil); len(res.Columns) != 1 || strings.Contains(res.Columns[0], "\x00") {
		t.Errorf("columns: %q", res.Columns)
	}
	if res := run(`MATCH (m:M) RETURN count(search.text(m.text, "apple")) AS n`, nil); fmt.Sprint(res.Rows[0]["n"]) != "3" {
		t.Errorf("count: %v", res.Rows)
	}
	if res := run(`MATCH (m:M {k: 5}) SET m.text = "yellow pear" RETURN m.k AS k, search.text(m.text, "pear") AS s`, nil); len(res.Rows) != 1 || res.Rows[0]["s"] == nil {
		t.Errorf("after SET: %v", res.Rows)
	}
	if res := run(`MATCH (search:M {k: 1}) RETURN search.text AS k`, nil); keys(res) != "red apple" {
		t.Errorf("variable called search: %v", res.Rows)
	}
	if res := run(`PROFILE MATCH (m:M) RETURN m.k AS k, search.text(m.text, "red") AS s`, nil); res.Plan == nil || len(res.Rows) != 6 {
		t.Errorf("PROFILE: %v", res)
	}
	if res := run(`EXPLAIN MATCH (m:M) RETURN search.text(m.text, $q) AS s`, nil); res.Plan == nil {
		t.Error("EXPLAIN has no plan")
	}
	// The same statement again with other values: the cached plan is unchanged.
	for _, q := range []string{"red", "green", "red"} {
		res := run(`MATCH (m:M) RETURN m.text AS k, search.text(m.text, $q) AS s ORDER BY s DESC LIMIT 1`, map[string]any{"q": q})
		if keys(res) != q+" apple" {
			t.Errorf("%s: %v", q, res.Rows)
		}
	}

	for q, want := range map[string]string{
		`MATCH (m:M) WHERE search.text(m.text, "a") > 0 RETURN m`:                                         "RETURN and ORDER BY",
		`MATCH (m:M) WITH m, search.text(m.text, "a") AS s RETURN s`:                                      "RETURN and ORDER BY",
		`MATCH (m:M) SET m.s = search.text(m.text, "a")`:                                                  "RETURN and ORDER BY",
		`MATCH (m:M) RETURN search.text(m.text, search.text(m.text, "a"))`:                                "must be a parameter",
		`MATCH (m:M) RETURN search.text(search.text(m.text, "a"), "a")`:                                   "RETURN and ORDER BY",
		`MATCH (m:M) RETURN search.text(m.text, m.text)`:                                                  "must be a parameter",
		`MATCH (m:M) RETURN search.text(m.text)`:                                                          "takes 2 arguments",
		`MATCH (m:M) RETURN search.hybrid(m.text, "a")`:                                                   "takes 4 arguments",
		`MATCH (m:M) RETURN search.nothing(m.text, "a")`:                                                  "unknown function",
		`MATCH (m:M) RETURN search.text(m.text, 5)`:                                                       "must be a string",
		`MATCH (m:M) RETURN search.text(m.text, $missing)`:                                                "missing",
		`MATCH (m:M) RETURN search.text(x.text, "a")`:                                                     "unbound variable",
		`MATCH (m:M) RETURN search.hybrid(m.text, "a", m.e, [1, 2, 3])`:                                   "dimensions",
		`MATCH (m:M) RETURN search.hybrid(m.text, "a", m.e, "x")`:                                         "list of numbers",
		`MATCH (m:M) RETURN m.k AS k UNION MATCH (m:M) RETURN m.k AS k ORDER BY search.text(m.text, "a")`: "RETURN and ORDER BY",
	} {
		if _, err := db.Cypher(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: error %v, want %q", q, err, want)
		}
	}
	for name, o := range map[string]HybridSearchOptions{
		"nothing":     {K: 1},
		"no property": {K: 1, Text: "a"},
		"bad vector":  {K: 1, VectorProperty: "e", Vector: []float32{0, 0}},
		"dimensions":  {K: 1, VectorProperty: "e", Vector: []float32{1, 2, 3}},
	} {
		if _, err := db.HybridSearch(ctx, o); err == nil {
			t.Errorf("HybridSearch with %s: no error", name)
		}
	}
}

func TestSearchInSnapshot(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	if _, err := db.Cypher(ctx, `CREATE (:M {text: "red apple", e: vector([1, 0])})`); err != nil {
		t.Fatal(err)
	}
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	if _, err := db.Cypher(ctx, `MATCH (m:M) SET m.text = "green pear" REMOVE m.e`); err != nil {
		t.Fatal(err)
	}
	q := `MATCH (m:M) RETURN search.text(m.text, "red") AS t, search.hybrid(m.text, "x", m.e, [1, 0]) AS h`
	res, err := snap.Cypher(ctx, q)
	if err != nil || res.Rows[0]["t"] == nil || res.Rows[0]["h"] == nil {
		t.Errorf("snapshot: %v %v", res, err)
	}
	res, err = db.Cypher(ctx, q)
	if err != nil || res.Rows[0]["t"] != nil || res.Rows[0]["h"] != nil {
		t.Errorf("live: %v %v", res, err)
	}
}

func BenchmarkHybridSearch(b *testing.B) {
	ctx := context.Background()
	const n, dims = 100_000, 384
	db, err := Open(b.TempDir(), Options{ShardCount: 1, NoSync: true})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	r := rand.New(rand.NewSource(1))
	z := rand.NewZipf(r, 1.07, 4, 29_999)
	user, _ := db.AddNodeWithLabels([]string{"U"}, Props{"n": "u"})
	for left := n; left > 0; left -= 10_000 {
		tx, _ := db.Begin()
		vectors := map[NodeID][]float32{}
		for i := range 10_000 {
			words := make([]string, 30)
			for j := range words {
				words[j] = fmt.Sprintf("word%d", z.Uint64())
			}
			id, err := tx.AddNodeWithLabels([]string{"D"}, Props{"text": strings.Join(words, " ")})
			if err != nil {
				b.Fatal(err)
			}
			if left == n && i < 1000 {
				if _, err := tx.AddEdge(user, id, "HAS", nil); err != nil {
					b.Fatal(err)
				}
			}
			vectors[id] = randVector(r, dims)
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
		if err := db.SetVectors(ctx, "e", vectors); err != nil {
			b.Fatal(err)
		}
	}
	params := map[string]any{"q": "word20 word500 word2000", "v": anyList(randVector(r, dims))}
	for _, m := range [][2]string{{"user1000", `MATCH (u:U {n: "u"})-[:HAS]->(m:D)`}, {"label100k", `MATCH (m:D)`}} {
		for _, f := range [][2]string{{"text", `search.text(m.text, $q)`}, {"hybrid", `search.hybrid(m.text, $q, m.e, $v)`}} {
			b.Run(m[0]+"/"+f[0], func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					res, err := db.CypherWithParams(ctx, m[1]+` RETURN m.text, `+f[1]+` AS s ORDER BY s DESC LIMIT 10`, params)
					if err != nil || len(res.Rows) != 10 {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
