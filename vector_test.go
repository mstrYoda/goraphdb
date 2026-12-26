package graphdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

func randVector(r *rand.Rand, dims int) []float32 {
	v := make([]float32, dims)
	for i := range v {
		v[i] = r.Float32()*2 - 1
	}
	return v
}

func naiveScore(m VectorMetric, a, b []float32) float64 {
	var dot, na, nb, dist float64
	for i := range a {
		x, y := float64(a[i]), float64(b[i])
		dot += x * y
		na += x * x
		nb += y * y
		dist += (x - y) * (x - y)
	}
	if m == EuclideanSimilarity {
		return 1 / (1 + dist)
	}
	return (1 + dot/math.Sqrt(na*nb)) / 2
}

type naiveHit struct {
	id    NodeID
	score float64
}

func naiveSearch(m VectorMetric, vectors map[NodeID][]float32, q []float32, k int, keep func(NodeID) bool) []naiveHit {
	var out []naiveHit
	for id, v := range vectors {
		if keep(id) {
			out = append(out, naiveHit{id, naiveScore(m, q, v)})
		}
	}
	slices.SortFunc(out, func(a, b naiveHit) int {
		if a.score > b.score {
			return -1
		}
		return 1
	})
	return out[:min(k, len(out))]
}

// vectorCount returns the number of stored vectors, whoever they belong to.
func vectorCount(t *testing.T, db *DB) int {
	t.Helper()
	n := 0
	for _, s := range db.shards {
		if err := s.view(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketVectors).ForEach(func(_, _ []byte) error { n++; return nil })
		}); err != nil {
			t.Fatal(err)
		}
	}
	return n
}

// Every search path returns what comparing everything by hand returns.
func TestVectorSearchMatchesNaive(t *testing.T) {
	ctx := context.Background()
	for mode, open := range cypherModes {
		t.Run(mode, func(t *testing.T) {
			db, replica := open(t)
			r := rand.New(rand.NewSource(1))
			const nodes, dims = 9000, 13
			var ids []NodeID
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			docs := map[NodeID]bool{}
			for i := range nodes {
				label := "Other"
				if i%3 == 0 || (i > 4000 && i < 4500) {
					label = "Doc"
				}
				id, err := tx.AddNodeWithLabels([]string{label}, Props{"i": i})
				if err != nil {
					t.Fatal(err)
				}
				docs[id] = label == "Doc"
				ids = append(ids, id)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			vectors := map[NodeID][]float32{}
			for i, id := range ids {
				if i%10 != 7 && (i < 2000 || i > 2600) { // gaps
					vectors[id] = randVector(r, dims)
				}
			}
			if err := db.SetVectors(ctx, "e", vectors); err != nil {
				t.Fatal(err)
			}
			// Neighbours in key order that must not leak in.
			for _, p := range []string{"d", "e2", "f"} {
				if err := db.SetVector(ctx, ids[0], p, []float32{1}); err != nil {
					t.Fatal(err)
				}
			}
			candidates := []NodeID{ids[5], ids[5], ids[17], ids[8999], ids[7], 99999999, ids[300]}

			for _, d := range []*DB{db, replica} {
				if d == nil {
					continue
				}
				for i := range 24 {
					m := VectorMetric(i % 2)
					k := []int{1, 10, 500, 20000}[i%4]
					q := randVector(r, dims)
					opts := VectorSearchOptions{Property: "e", Vector: q, K: k, Metric: m}
					keep := func(NodeID) bool { return true }
					switch i % 3 {
					case 1:
						opts.Label = "Doc"
						keep = func(id NodeID) bool { return docs[id] }
					case 2:
						opts.Candidates = candidates
						keep = func(id NodeID) bool { return slices.Contains(candidates, id) }
						if i%6 == 5 {
							opts.Label = "Doc"
							keep = func(id NodeID) bool { return docs[id] && slices.Contains(candidates, id) }
						}
					}
					got, err := d.VectorSearch(ctx, opts)
					if err != nil {
						t.Fatal(err)
					}
					want := naiveSearch(m, vectors, q, k, keep)
					if len(got) != len(want) {
						t.Fatalf("search %d: %d results, want %d", i, len(got), len(want))
					}
					for j := range want {
						if math.Abs(got[j].Score-want[j].score) > 1e-5 {
							t.Fatalf("search %d, result %d: node %d score %v, want node %d score %v",
								i, j, got[j].Node.ID, got[j].Score, want[j].id, want[j].score)
						}
						if s := naiveScore(m, q, vectors[got[j].Node.ID]); math.Abs(s-got[j].Score) > 1e-5 {
							t.Fatalf("search %d: node %d has score %v, reported %v", i, got[j].Node.ID, s, got[j].Score)
						}
						if got[j].Node.Props["i"] == nil {
							t.Fatalf("search %d: node without properties", i)
						}
					}
				}

				// The Cypher shortcut and the general path agree with it.
				q := randVector(r, dims)
				for _, c := range []struct {
					pattern string
					keep    func(i int) bool
				}{
					{`(n:Doc)`, func(int) bool { return true }},
					{`(n:Doc) WHERE n.i >= 0`, func(int) bool { return true }},
					{`(n:Doc) WHERE n.i < 6000 AND NOT n.i < 1000`, func(i int) bool { return i >= 1000 && i < 6000 }},
					{`(n:Doc {i: 3000})`, func(i int) bool { return i == 3000 }},
					{`(n:Doc) WHERE n.i < 60`, func(i int) bool { return i < 60 }}, // fewer vectors than LIMIT
				} {
					var want []VectorMatch
					all, err := d.VectorSearch(ctx, VectorSearchOptions{Property: "e", Vector: q, K: nodes, Label: "Doc"})
					if err != nil {
						t.Fatal(err)
					}
					for _, m := range all {
						if i, _ := toFloat64(m.Node.Props["i"]); c.keep(int(i)) {
							want = append(want, m)
						}
					}
					filtered, err := d.VectorSearch(ctx, VectorSearchOptions{Property: "e", Vector: q, K: 25, Label: "Doc",
						Filter: func(n *Node) bool { i, _ := toFloat64(n.Props["i"]); return c.keep(int(i)) }})
					if err != nil || len(filtered) != min(25, len(want)) {
						t.Fatalf("%s: Filter: %d results, %v", c.pattern, len(filtered), err)
					}
					for i, m := range filtered {
						if m.Node.ID != want[i].Node.ID || m.Score != want[i].Score {
							t.Fatalf("%s: Filter: result %d differs", c.pattern, i)
						}
					}
					res, err := d.CypherWithParams(ctx, `MATCH `+c.pattern+` RETURN id(n) AS id, vector.similarity.cosine(n.e, $q) AS s ORDER BY s DESC SKIP 5 LIMIT 20`,
						map[string]any{"q": q})
					if err != nil {
						t.Fatal(err)
					}
					if len(want) >= 25 && len(res.Rows) != 20 {
						t.Fatalf("%s: %d rows", c.pattern, len(res.Rows))
					}
					for i, row := range res.Rows {
						if i+5 >= len(want) {
							if row["s"] != nil {
								t.Fatalf("%s row %d: %v, want no score", c.pattern, i, row)
							}
						} else if w := want[i+5]; row["id"] != int64(w.Node.ID) || row["s"] != w.Score {
							t.Fatalf("%s row %d: %v, want %d %v", c.pattern, i, row, w.Node.ID, w.Score)
						}
					}
				}
			}
			got, err := db.VectorSearch(ctx, VectorSearchOptions{Property: "e", Vector: randVector(r, dims), K: 9000, MinScore: 0.6})
			if err != nil || len(got) == 0 || got[len(got)-1].Score < 0.6 {
				t.Errorf("MinScore: %d results, %v", len(got), err)
			}
		})
	}
}

func TestVectorCypher(t *testing.T) {
	ctx := context.Background()
	list := func(xs ...any) []any { return xs }
	for mode, open := range cypherModes {
		t.Run(mode, func(t *testing.T) {
			db, replica := open(t)
			run := func(q string, params map[string]any) []map[string]any {
				t.Helper()
				res, err := db.CypherWithParams(ctx, q, params)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				return res.Rows
			}
			stored := func(name string, want Vector) {
				t.Helper()
				for _, d := range []*DB{db, replica} {
					if d == nil {
						continue
					}
					res, err := d.CypherWithParams(ctx, `MATCH (m:M {n: $n}) RETURN vector(m.e) AS v`, map[string]any{"n": name})
					if err != nil || len(res.Rows) != 1 {
						t.Fatalf("%s: %v %v", name, res, err)
					}
					if got, _ := res.Rows[0]["v"].(Vector); !slices.Equal(got, want) {
						t.Errorf("%s = %v, want %v", name, got, want)
					}
				}
			}

			run(`CREATE (u:U {n: "u"})-[:HAS]->(m:M {n: "a", e: vector($v)})`, map[string]any{"v": list(1.0, 0.5)})
			run(`CREATE (m:M {n: "b", e: vector([0, 1])})`, nil)
			run(`MERGE (m:M {n: "c"}) ON CREATE SET m.e = vector($v), m.x = 1`, map[string]any{"v": []float64{1, 1}})
			run(`MERGE (m:M {n: "c"}) ON MATCH SET m.e = vector($v)`, map[string]any{"v": []float32{2, 1}})
			run(`CREATE (m:M {n: "none", e: vector($v)})`, map[string]any{"v": nil})
			run(`MATCH (u:U), (m:M {n: "b"}) CREATE (u)-[:HAS]->(m)`, nil)
			stored("a", Vector{1, 0.5})
			stored("b", Vector{0, 1})
			stored("c", Vector{2, 1})
			stored("none", nil)

			// The vector is not a property.
			if n := run(`MATCH (m:M {n: "c"}) RETURN m`, nil)[0]["m"].(*Node); !reflect.DeepEqual(n.Props, Props{"n": "c", "x": int64(1)}) {
				t.Errorf("props = %v", n.Props)
			}

			// Rank what a traversal found; "c" is not connected.
			rows := run(`MATCH (u:U {n: "u"})-[:HAS]->(m:M) RETURN m.n AS n, vector.similarity.cosine(m.e, $q) AS s ORDER BY s DESC LIMIT 5`,
				map[string]any{"q": list(0, 2)})
			if len(rows) != 2 || rows[0]["n"] != "b" || rows[0]["s"] != 1.0 || rows[1]["n"] != "a" {
				t.Errorf("ranking: %v", rows)
			}
			// Whole label: the node without a vector comes last, with null.
			rows = run(`MATCH (m:M) RETURN m.n AS n, vector.similarity.euclidean(m.e, $q) AS s ORDER BY s DESC LIMIT 10`, map[string]any{"q": list(0, 1)})
			if len(rows) != 4 || rows[0]["n"] != "b" || rows[0]["s"] != 1.0 || rows[3]["n"] != "none" || rows[3]["s"] != nil {
				t.Errorf("whole label: %v", rows)
			}
			rows = run(`MATCH (m:M) WHERE vector.similarity.cosine(m.e, [0, 1]) > 0.9 RETURN m.n`, nil)
			if len(rows) != 1 || rows[0]["m.n"] != "b" {
				t.Errorf("filter: %v", rows)
			}
			rows = run(`MATCH (a:M {n: "a"}), (b:M {n: "b"}) RETURN vector.similarity.cosine(a.e, b.e) AS s`, nil)
			if s := rows[0]["s"].(float64); math.Abs(s-naiveScore(CosineSimilarity, []float32{1, 0.5}, []float32{0, 1})) > 1e-6 {
				t.Errorf("stored vs stored: %v", s)
			}
			// A cached statement must not keep the vector of its first execution.
			// "a" and "c" point the same way; the lower ID wins.
			for _, q := range [][]any{list(0, 1), list(1, 0)} {
				rows := run(`MATCH (m:M) RETURN m.n AS n ORDER BY vector.similarity.cosine(m.e, $q) DESC LIMIT 1`, map[string]any{"q": q})
				if want := map[any]string{0: "b", 1: "a"}[q[0]]; rows[0]["n"] != want {
					t.Errorf("query %v: %v, want %s", q, rows, want)
				}
			}

			// Copy, replace a list property, remove in every way.
			run(`MATCH (a:M {n: "a"}), (x:M {n: "none"}) SET x.e = vector(a.e)`, nil)
			stored("none", Vector{1, 0.5})
			run(`MATCH (m:M {n: "none"}) REMOVE m.e`, nil)
			stored("none", nil)
			run(`MATCH (m:M {n: "none"}) SET m.e = $v`, map[string]any{"v": list(3, 4)})
			run(`MATCH (m:M {n: "none"}) SET m.e = vector(m.missing)`, nil)
			stored("none", nil)
			run(`MATCH (m:M {n: "none"}) SET m.e = $v`, map[string]any{"v": list(3, 4)})
			run(`MATCH (m:M {n: "none"}) SET m.e = vector([3, 4])`, nil)
			stored("none", Vector{3, 4})
			if n := run(`MATCH (m:M {n: "none"}) RETURN m`, nil)[0]["m"].(*Node); n.Props["e"] != nil {
				t.Errorf("list property left behind: %v", n.Props)
			}
			run(`MATCH (m:M {n: "none"}) SET m.e = null`, nil)
			stored("none", nil)

			before := vectorCount(t, db)
			run(`MATCH (m:M {n: "a"}) DETACH DELETE m`, nil)
			if n := vectorCount(t, db); n != before-1 {
				t.Errorf("%d vectors after DELETE, want %d", n, before-1)
			}

			for _, q := range []string{
				`MATCH (m:M {n: "b"}) SET m.e = vector([1, 2, 3])`,          // other dimensions
				`CREATE (m:M {e: vector([1, 2, 3])})`,                       //
				`MATCH (m:M {n: "b"}) SET m.e = vector([0, 0])`,             // no direction
				`MATCH (m:M {n: "b"}) SET m.e = vector([])`,                 //
				`MATCH (m:M {n: "b"}) SET m.e = vector(["x"])`,              //
				`MATCH (m:M {n: "b"}) SET m.e = vector("x")`,                //
				`MATCH (u)-[r:HAS]->(m) SET r.e = vector([1, 2])`,           // relationship
				`CREATE (a:X)-[r:R {e: vector([1, 2])}]->(b:X)`,             //
				`MATCH (m:M {e: vector([1, 2])}) RETURN m`,                  // not in patterns
				`MERGE (m:M {e: vector([1, 2])})`,                           //
				`MATCH (m:M) RETURN vector.similarity.cosine(m.e)`,          // arguments
				`MATCH (m:M) RETURN vector.similarity.dot(m.e, m.e)`,        // unknown
				`MATCH (m:M) RETURN vector.similarity.cosine(m.e, [1])`,     // dimensions
				`MATCH (m:M) RETURN vector.similarity.cosine(m.e, [1, $x])`, // parameter
			} {
				nodes := db.NodeCount()
				if _, err := db.Cypher(ctx, q); err == nil {
					t.Errorf("%s: no error", q)
				}
				if db.NodeCount() != nodes && mode != "sharded" { // sharded writes are not atomic
					t.Errorf("%s: failed but created a node", q)
				}
			}
			stored("b", Vector{0, 1})

			// "vector" stays usable as a name.
			run(`MATCH (vector:M {n: "b"}) SET vector.vector = 1 RETURN vector.vector, vector`, nil)
		})
	}
}

func TestVectorAPI(t *testing.T) {
	ctx := context.Background()
	for mode, open := range cypherModes {
		t.Run(mode, func(t *testing.T) {
			db, _ := open(t)
			var ids []NodeID
			for range 4 {
				id, err := db.AddNode(Props{"x": 1})
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, id)
			}
			get := func(id NodeID, want Vector) {
				t.Helper()
				if v, err := db.GetVector(id, "e"); err != nil || !slices.Equal(v, want) {
					t.Errorf("node %d: %v %v, want %v", id, v, err, want)
				}
			}
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(db.SetVector(ctx, ids[0], "e", []float32{1, 2}))
			must(db.SetVector(ctx, ids[0], "e", []float32{1, 2, 3})) // the only one: may change size
			for _, id := range ids[1:] {
				if err := db.SetVector(ctx, id, "e", []float32{1, 2}); !errors.Is(err, ErrVectorDimensions) {
					t.Errorf("other dimensions: %v", err)
				}
			}
			must(db.SetVector(ctx, ids[1], "e", []float32{4, 5, 6}))
			get(ids[0], Vector{1, 2, 3})
			must(db.DeleteVector(ctx, ids[0], "e"))
			must(db.DeleteVector(ctx, ids[0], "e"))
			get(ids[0], nil)
			must(db.UpdateNode(ids[1], Props{"x": 2}))
			must(db.SetNodeProps(ids[1], Props{"y": 2}))
			get(ids[1], Vector{4, 5, 6})
			must(db.UpdateNode(ids[1], Props{"e": nil}))
			get(ids[1], nil)

			inf := float32(math.Inf(1))
			for _, v := range [][]float32{nil, {0, 0}, {inf, 1}, {float32(math.NaN())}, {3e38, 3e38}, make([]float32, MaxVectorDimensions+1)} {
				if err := db.SetVector(ctx, ids[0], "e", v); !errors.Is(err, ErrInvalidVector) {
					t.Errorf("stored %d dimensions: %v", len(v), err)
				}
				if _, err := db.VectorSearch(ctx, VectorSearchOptions{Property: "e", Vector: v, K: 1}); !errors.Is(err, ErrInvalidVector) {
					t.Errorf("searched %d dimensions: %v", len(v), err)
				}
			}
			for _, name := range []string{"", "a\x00b"} {
				if db.SetVector(ctx, ids[0], name, []float32{1}) == nil {
					t.Errorf("accepted name %q", name)
				}
			}
			if err := db.SetVector(ctx, 424242, "e", []float32{1}); !errors.Is(err, ErrNotFound) {
				t.Errorf("missing node: %v", err)
			}

			// Transactions.
			tx, err := db.Begin()
			must(err)
			must(tx.SetVector(ids[2], "e", []float32{7}))
			must(tx.Rollback())
			get(ids[2], nil)
			tx, err = db.Begin()
			must(err)
			must(tx.SetVector(ids[2], "e", []float32{7}))
			must(tx.SetVector(ids[3], "e", []float32{8}))
			must(tx.SetVector(ids[3], "e", nil))
			must(tx.Commit())
			get(ids[2], Vector{7})
			get(ids[3], nil)

			for _, p := range []string{"a", "e", "z"} {
				must(db.SetVector(ctx, ids[3], p, []float32{9}))
			}
			before := vectorCount(t, db)
			must(db.DeleteNode(ids[3]))
			if n := vectorCount(t, db); n != before-3 {
				t.Errorf("%d vectors left, want %d", n, before-3)
			}
			tx, err = db.Begin()
			must(err)
			must(tx.DeleteNode(ids[2]))
			must(tx.Commit())
			if n := vectorCount(t, db); n != 0 {
				t.Errorf("%d vectors left, want 0", n)
			}
		})
	}
}

// Vectors survive a restart, compaction and the move to Raft storage, and a
// snapshot keeps showing the old ones.
func TestVectorStorageLifecycle(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Open(dir, Options{ShardCount: 2, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	want := map[NodeID][]float32{}
	r := rand.New(rand.NewSource(2))
	for range 50 {
		id, err := db.AddNodeWithLabels([]string{"D"}, Props{})
		if err != nil {
			t.Fatal(err)
		}
		want[id] = randVector(r, 1536)
	}
	if err := db.SetVectors(ctx, "e", want); err != nil {
		t.Fatal(err)
	}
	check := func(what string, db *DB) {
		t.Helper()
		for id, w := range want {
			if v, err := db.GetVector(id, "e"); err != nil || !slices.Equal(v, w) {
				t.Fatalf("%s: node %d: %d dimensions, %v", what, id, len(v), err)
			}
		}
	}
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	const q = `MATCH (n:D) RETURN count(vector(n.e)) AS c`
	for id := range want {
		if err := db.DeleteVector(ctx, id, "e"); err != nil {
			t.Fatal(err)
		}
	}
	res, err := snap.Cypher(ctx, q)
	if err != nil || res.Rows[0]["c"] != int64(50) {
		t.Errorf("snapshot: %v %v", res, err)
	}
	res, err = snap.CypherWithParams(ctx, `MATCH (n:D) RETURN id(n) AS id, vector.similarity.cosine(n.e, $q) AS s ORDER BY s DESC LIMIT 3`, map[string]any{"q": randVector(r, 1536)})
	if err != nil || len(res.Rows) != 3 || res.Rows[2]["s"] == nil {
		t.Errorf("snapshot search: %v %v", res, err)
	}
	snap.Release()
	if n := countOf(t, db, q); n != 0 {
		t.Errorf("%d vectors after deleting all", n)
	}

	if err := db.SetVectors(ctx, "e", want); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	check("compacted", db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(dir, Options{ShardCount: 2, NoSync: true}); err != nil {
		t.Fatal(err)
	}
	check("reopened", db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "raft")
	if _, err := MigrateToRaft(dir, Options{}, dst); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(dst, Options{ShardCount: 1, NoSync: true}); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	check("migrated", db)
}

func TestVectorApplier(t *testing.T) {
	leader, err := Open(t.TempDir(), Options{ShardCount: 1, NoSync: true, EnableWAL: true})
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	follower, err := Open(t.TempDir(), Options{ShardCount: 1, NoSync: true, Role: "follower"})
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	ctx := context.Background()
	mustCypher(t, leader, `CREATE (a:D {n: 1, e: vector([1, 2])}), (b:D {n: 2, e: vector([3, 4])}), (c:D {n: 3, e: vector([5, 6])})`)
	mustCypher(t, leader, `MATCH (a:D {n: 1}) REMOVE a.e`)
	mustCypher(t, leader, `MATCH (a:D {n: 2}) DETACH DELETE a`)
	reader, err := leader.wal.NewReader(1)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	applier := NewApplier(follower)
	for {
		entry, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err == nil {
			err = applier.Apply(entry)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, db := range []*DB{leader, follower} {
		if n := vectorCount(t, db); n != 1 {
			t.Errorf("%d vectors, want 1", n)
		}
		got, err := db.VectorSearch(ctx, VectorSearchOptions{Property: "e", Vector: []float32{5, 6}, K: 5})
		if err != nil || len(got) != 1 || math.Abs(got[0].Score-1) > 1e-6 {
			t.Errorf("search: %v %v", got, err)
		}
	}
}

// Searches run while vectors are written, for the race detector.
func TestVectorConcurrent(t *testing.T) {
	ctx := context.Background()
	db, _ := cypherModes["standalone"](t)
	vectors := map[NodeID][]float32{}
	r := rand.New(rand.NewSource(3))
	for range 6000 {
		vectors[NodeID(len(vectors)+1)] = randVector(r, 8)
	}
	tx, _ := db.Begin()
	for range vectors {
		if _, err := tx.AddNodeWithLabels([]string{"D"}, Props{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.SetVectors(ctx, "e", vectors); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w)))
			for range 40 {
				if w == 0 {
					if err := db.SetVector(ctx, NodeID(1+r.Intn(6000)), "e", randVector(r, 8)); err != nil {
						t.Error(err)
					}
					continue
				}
				got, err := db.VectorSearch(ctx, VectorSearchOptions{Property: "e", Vector: randVector(r, 8), K: 10, Label: "D"})
				if err != nil || len(got) != 10 {
					t.Errorf("%d results, %v", len(got), err)
				}
			}
		}()
	}
	wg.Wait()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := db.VectorSearch(cancelled, VectorSearchOptions{Property: "e", Vector: randVector(r, 8), K: 1}); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled search: %v", err)
	}
}

func BenchmarkVectorSearch(b *testing.B) {
	ctx := context.Background()
	for _, c := range [][2]int{{10_000, 384}, {100_000, 384}, {100_000, 1536}} {
		n, dims := c[0], c[1]
		db, err := Open(b.TempDir(), Options{ShardCount: 1, NoSync: true})
		if err != nil {
			b.Fatal(err)
		}
		r := rand.New(rand.NewSource(1))
		user, _ := db.AddNodeWithLabels([]string{"U"}, Props{"n": "u"})
		for left := n; left > 0; left -= 10_000 {
			tx, _ := db.Begin()
			vectors := map[NodeID][]float32{}
			for i := range 10_000 {
				id, err := tx.AddNodeWithLabels([]string{"D"}, Props{"text": "some text", "i": i})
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
		q := make([]any, dims)
		for i, x := range randVector(r, dims) {
			q[i] = float64(x)
		}
		const rank = ` RETURN m.text, vector.similarity.cosine(m.e, $q) AS s ORDER BY s DESC LIMIT 10`
		for name, query := range map[string]string{
			"label":    `MATCH (m:D)` + rank,
			"filtered": `MATCH (m:D) WHERE m.text <> "x"` + rank,
			"select1%": `MATCH (m:D) WHERE m.i < 100` + rank,
			"user1000": `MATCH (u:U {n: "u"})-[:HAS]->(m:D)` + rank,
		} {
			b.Run(fmt.Sprintf("n=%d/d=%d/%s", n, dims, name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					res, err := db.CypherWithParams(ctx, query, map[string]any{"q": q})
					if err != nil || len(res.Rows) != 10 {
						b.Fatal(err)
					}
				}
			})
		}
		db.Close()
	}
}

// With ORDER BY, the vectors of all rows are compared together, in parallel.
// The scores and the order must be those of comparing them one by one.
func TestVectorOrderEqualsRows(t *testing.T) {
	db := testDB(t)
	searchFixture(t, db, 700)
	ctx := context.Background()
	mustCypher(t, db, `CREATE (:M {n: 9001, e: vector([-1, 0, 0])})`) // exactly opposite: 0, not missing
	for _, f := range []string{"cosine", "euclidean"} {
		params := map[string]any{"q": []any{1.0, 0.0, 0.0}}
		call := "vector.similarity." + f + "(m.e, $q)"
		one, err := db.CypherWithParams(ctx, `MATCH (m:M) WHERE m.n >= 0 WITH m.n AS n, `+call+` AS s RETURN n, s`, params)
		if err != nil {
			t.Fatal(err)
		}
		want := map[any]any{}
		for _, r := range one.Rows {
			want[r["n"]] = r["s"]
		}
		for _, q := range []string{
			`MATCH (m:M) WHERE m.n >= 0 RETURN m.n AS n, ` + call + ` AS s ORDER BY s DESC`,
			`MATCH (m:M) WHERE m.n >= 0 RETURN m.n AS n, ` + call + ` AS s ORDER BY ` + call + ` DESC, n`,
		} {
			all, err := db.CypherWithParams(ctx, q, params)
			if err != nil || len(all.Rows) != len(want) {
				t.Fatal(q, len(all.Rows), len(want), err)
			}
			for i, r := range all.Rows {
				if r["s"] != want[r["n"]] {
					t.Fatalf("%s: node %v: %v, alone %v", q, r["n"], r["s"], want[r["n"]])
				}
				if i > 0 && orderScores(all.Rows[i-1]["s"], r["s"]) < 0 {
					t.Fatalf("%s: row %d is %v after %v", q, i, r["s"], all.Rows[i-1]["s"])
				}
			}
		}
		if want[int64(9001)] != 0.0 && f == "cosine" {
			t.Errorf("opposite vector: %v, want 0", want[int64(9001)])
		}
	}
}
