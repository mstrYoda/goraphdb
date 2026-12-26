package graphdb

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

// searchFixture fills db with scopes, memories with random texts, and vectors.
// Texts and vectors repeat, so that many scores are equal.
func searchFixture(t testing.TB, db *DB, n int) {
	t.Helper()
	r := rand.New(rand.NewPCG(1, 2))
	words := strings.Fields("red green blue black white cat dog bird fish house tree river")
	text := func() string {
		out := make([]string, r.IntN(6))
		for i := range out {
			out[i] = words[r.IntN(len(words))]
		}
		return strings.Join(out, " ")
	}
	scope, err := db.AddNodeWithLabels([]string{"Scope"}, Props{"name": "s"})
	if err != nil {
		t.Fatal(err)
	}
	props := make([]Props, n)
	for i := range props {
		props[i] = Props{"n": i, "text": text(), "about": []any{text(), text()}, "kind": i % 3}
		if i%11 == 0 {
			delete(props[i], "text")
		}
	}
	ids, err := db.AddNodeBatchWithLabels([]string{"M"}, props)
	if err != nil {
		t.Fatal(err)
	}
	vectors, edges := map[NodeID][]float32{}, []Edge{}
	for i, id := range ids {
		if i%7 != 0 {
			vectors[id] = []float32{float32(r.IntN(5) - 2), float32(r.IntN(5) - 2), 0.5}
		}
		edges = append(edges, Edge{From: scope, To: id, Label: "HAS"})
	}
	vectors[ids[1]] = []float32{-1, 0, 0} // exactly opposite to the query
	if err := db.SetVectors(context.Background(), "e", vectors); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdgeBatch(edges); err != nil {
		t.Fatal(err)
	}
}

// Without LIMIT every row is built and sorted; with LIMIT the shortcuts apply.
// Both must give the same rows in the same order.
func TestLimitedSearchEqualsFullSort(t *testing.T) {
	for name, shards := range map[string]int{"standalone": 1, "sharded": 3} {
		t.Run(name, func(t *testing.T) {
			opts := DefaultOptions()
			opts.ShardCount = shards
			db, err := Open(t.TempDir(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			searchFixture(t, db, 1500)
			params := map[string]any{"w": "red cat", "q": []any{1.0, 0.0, 0.0}, "none": nil}

			for _, match := range []string{
				`MATCH (m:M)`,
				`MATCH (m:M {kind: 1})`,
				`MATCH (m:M) WHERE m.n >= 700 AND m.kind <> 0`,
				`MATCH (m) WHERE m.n < 900`,
				`MATCH (s:Scope {name: "s"})-[:HAS]->(m:M)`,
				`MATCH (s:Scope {name: "s"})-[:HAS]->(m) WHERE m.kind = 2`,
			} {
				for _, rest := range []string{
					`RETURN m.n AS n, search.text(m.text, $w) AS s ORDER BY s DESC`,
					`RETURN m.n AS n, m.text, search.text([m.text, m.about], $w) AS s ORDER BY s DESC`,
					`RETURN m.n AS n, search.hybrid(m.text, $w, m.e, $q) AS s ORDER BY s DESC`,
					`RETURN m.n AS n, search.hybrid(m.text, $w, m.e, $none) AS s ORDER BY s DESC`,
					`RETURN m.n AS n, search.hybrid(m.text, "", m.e, $q) AS s ORDER BY s DESC`,
					`RETURN m.n AS n ORDER BY search.text(m.text, $w) DESC`,
					`RETURN m.n AS n, m, search.text(m.text, $w) AS s ORDER BY s DESC`,
					`RETURN m.n AS n, search.text(m.text, $w) AS s ORDER BY s DESC, m.kind, n DESC`,
					`RETURN m.n AS n, vector.similarity.cosine(m.e, $q) AS s ORDER BY s DESC`,
					`RETURN m.n AS n, vector.similarity.euclidean($q, m.e) AS s, m.kind AS k ORDER BY k, s`,
					`RETURN m.n AS n, vector.similarity.cosine(m.e, $q) ORDER BY vector.similarity.cosine(m.e, $q) DESC`,
					`RETURN m.kind AS k, m.n AS n ORDER BY k DESC`,
					`RETURN m.text AS n, m.n AS m2 ORDER BY n, m.kind DESC`,
				} {
					q := match + " " + rest
					full, err := db.CypherWithParams(context.Background(), q, params)
					if err != nil {
						t.Fatalf("%s: %v", q, err)
					}
					byN := map[any]map[string]any{}
					for _, row := range full.Rows {
						byN[row["n"]] = row
					}
					for _, page := range [][2]int{{0, 1}, {0, 10}, {7, 40}, {0, 1000000}, {100000, 5}} {
						limited := fmt.Sprintf("%s SKIP %d LIMIT %d", q, page[0], page[1])
						got, err := db.CypherWithParams(context.Background(), limited, params)
						if err != nil {
							t.Fatalf("%s: %v", limited, err)
						}
						from := min(page[0], len(full.Rows))
						want := full.Rows[from:min(from+page[1], len(full.Rows))]
						if !reflect.DeepEqual(got.Columns, full.Columns) {
							t.Fatalf("%s: columns %v, want %v", limited, got.Columns, full.Columns)
						}
						if len(got.Rows) != len(want) {
							t.Fatalf("%s: %d rows, want %d", limited, len(got.Rows), len(want))
						}
						// Rows with equal vector scores have no fixed order, and with
						// several shards no rows have: compare
						// the scores, and that every row is one of the full result.
						ties := strings.Contains(rest, "vector.") || shards > 1 && strings.Contains(rest, "search.")
						score := full.Columns[len(full.Columns)-1]
						if strings.Contains(rest, " AS s") {
							score = "s"
						} else if strings.Contains(rest, "search.") {
							score = "" // not returned
						}
						for i := range want {
							if ties {
								if got.Rows[i][score] != want[i][score] || !reflect.DeepEqual(got.Rows[i], byN[got.Rows[i]["n"]]) {
									t.Fatalf("%s: row %d is %v, want score %v", limited, i, got.Rows[i], want[i][score])
								}
							} else if !reflect.DeepEqual(got.Rows[i], want[i]) {
								t.Fatalf("%s: row %d is %v, want %v", limited, i, got.Rows[i], want[i])
							}
						}
					}
				}
			}
		})
	}
}

// Many rows are scored together, one row alone: the scores must be the same.
func TestVectorRowsEqualSingleRow(t *testing.T) {
	db := testDB(t)
	searchFixture(t, db, 700)
	params := map[string]any{"q": []any{1.0, 0.0, 0.0}}
	all, err := db.CypherWithParams(context.Background(), `MATCH (m:M) WITH m.n AS n, vector.similarity.cosine(m.e, $q) AS s RETURN n, s`, params)
	if err != nil || len(all.Rows) != 700 {
		t.Fatal(len(all.Rows), err)
	}
	zero, missing := 0, 0
	for i, row := range all.Rows {
		if i%5 != 1 && i%7 != 0 {
			continue
		}
		params["n"] = row["n"]
		one, err := db.CypherWithParams(context.Background(), `MATCH (m:M {n: $n}) RETURN vector.similarity.cosine(m.e, $q) AS s`, params)
		if err != nil || len(one.Rows) != 1 || !reflect.DeepEqual(one.Rows[0]["s"], row["s"]) {
			t.Fatalf("node %v: together %v, alone %v, %v", row["n"], row["s"], one.Rows, err)
		}
		switch row["s"] {
		case 0.0:
			zero++
		case nil:
			missing++
		}
	}
	if zero == 0 || missing == 0 {
		t.Fatalf("%d opposite and %d missing vectors: the test covers too little", zero, missing)
	}
}

// A search must not build every node it looks at.
func TestLabelSearchMemory(t *testing.T) {
	db := testDB(t)
	const nodes = 5000
	searchFixture(t, db, nodes)
	params := map[string]any{"w": "red cat", "q": []any{1.0, 0.0, 0.0}}
	for q, limit := range map[string]uint64{
		`MATCH (m:M) RETURN m.n, search.text(m.text, $w) AS s ORDER BY s DESC LIMIT 10`:                          400,
		`MATCH (m:M) WHERE m.n < 20 RETURN m.n, vector.similarity.cosine(m.e, $q) AS s ORDER BY s DESC LIMIT 10`: 100,
	} {
		run := func() {
			if _, err := db.CypherWithParams(context.Background(), q, params); err != nil {
				t.Fatal(err)
			}
		}
		run()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range 5 {
			run()
		}
		runtime.ReadMemStats(&after)
		if perNode := (after.TotalAlloc - before.TotalAlloc) / 5 / nodes; perNode > limit {
			t.Errorf("%s: %d bytes per node, want at most %d", q, perNode, limit)
		} else {
			t.Logf("%d bytes per node", perNode)
		}
	}
}

// HybridSearch filters nodes with a function that need not be safe for
// concurrent use, and reads as little as a Cypher search does without one.
func TestHybridSearchLabelAndCandidates(t *testing.T) {
	for name, shards := range map[string]int{"standalone": 1, "sharded": 3} {
		t.Run(name, func(t *testing.T) {
			opts := DefaultOptions()
			opts.ShardCount = shards
			db, err := Open(t.TempDir(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			searchFixture(t, db, 3000)
			ids, err := db.FindByLabel("M")
			if err != nil {
				t.Fatal(err)
			}
			search := HybridSearchOptions{TextProperty: "text", Text: "red cat", VectorProperty: "e", Vector: []float32{1, 0, 0}, K: 25}

			calls := 0 // not synchronized on purpose
			search.Label = "M"
			search.Filter = func(n *Node) bool {
				calls++
				return len(n.Labels) == 1 && fmt.Sprint(n.Props["kind"]) == "1"
			}
			byLabel, err := db.HybridSearch(context.Background(), search)
			if err != nil || len(byLabel) != 25 || calls != 3000 {
				t.Fatal(len(byLabel), calls, err)
			}

			search.Filter, search.Label = nil, ""
			for _, n := range ids {
				if fmt.Sprint(n.Props["kind"]) == "1" {
					search.Candidates = append(search.Candidates, n.ID, n.ID)
				}
			}
			search.Candidates = append(search.Candidates, 1<<40) // does not exist
			byID, err := db.HybridSearch(context.Background(), search)
			if err != nil || !reflect.DeepEqual(byLabel, byID) {
				t.Fatalf("%v\nlabel and filter: %v\ncandidates: %v", err, byLabel, byID)
			}
			for i := 1; i < len(byID); i++ {
				a, b := byID[i-1], byID[i]
				if a.Score < b.Score || a.Score == b.Score && a.Node.ID >= b.Node.ID {
					t.Fatalf("order of %v and %v", a, b)
				}
			}
			search.Label = "Scope"
			if none, err := db.HybridSearch(context.Background(), search); err != nil || len(none) != 0 {
				t.Fatal(none, err)
			}
			search.Candidates = []NodeID{}
			if none, err := db.HybridSearch(context.Background(), search); err != nil || len(none) != 0 {
				t.Fatal(none, err)
			}
		})
	}
}
