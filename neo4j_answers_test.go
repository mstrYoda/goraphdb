package graphdb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

type neo4jQuery struct {
	Q      string
	Params map[string]any
}

type neo4jAnswer struct {
	Error   string
	Columns []string
	Rows    []string
	Wrote   bool
	Graph   []string
}

func loadNeo4jAnswers(t *testing.T) (graph []string, queries []neo4jQuery, answers []neo4jAnswer) {
	t.Helper()
	read := func(name string, into any) {
		data, err := os.ReadFile("testdata/neo4j/" + name)
		if err != nil {
			t.Fatal(err)
		}
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(into); err != nil {
			t.Fatal(err)
		}
	}
	var in struct {
		Graph   []string
		Queries []neo4jQuery
	}
	read("queries.json", &in)
	read("answers.json", &answers)
	if len(in.Queries) != len(answers) {
		t.Fatalf("%d queries, %d answers: record them again", len(in.Queries), len(answers))
	}
	return in.Graph, in.Queries, answers
}

// valueText writes a value like text in bench/cmd/neo4j-answers.
func valueText(v any) string {
	if isNull(v) {
		return "null"
	}
	if f, ok := toFloat64(v); ok {
		if f == 0 {
			f = 0 // not -0
		}
		return strconv.FormatFloat(f, 'g', 12, 64)
	}
	switch x := v.(type) {
	case bool:
		return strconv.FormatBool(x)
	case string:
		return strconv.Quote(x)
	case []any:
		parts := make([]string, len(x))
		for i := range x {
			parts[i] = valueText(x[i])
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case Props:
		return valueText(map[string]any(x))
	case map[string]any:
		parts := make([]string, 0, len(x))
		for k := range x {
			parts = append(parts, k)
		}
		slices.Sort(parts)
		for i, k := range parts {
			parts[i] = k + ": " + valueText(x[k])
		}
		return "{" + strings.Join(parts, ", ") + "}"
	case *Node:
		labels := slices.Sorted(slices.Values(x.Labels))
		return "(:" + strings.Join(labels, ":") + " " + valueText(x.Props) + ")"
	case *Edge:
		return "[:" + x.Label + " " + valueText(x.Props) + "]"
	case *PathValue:
		parts := []string{}
		for i, n := range x.Nodes {
			if i > 0 {
				parts = append(parts, valueText(x.Edges[i-1]))
			}
			parts = append(parts, valueText(n))
		}
		return "path " + strings.Join(parts, " ")
	}
	return fmt.Sprintf("%T %v", v, v)
}

func resultText(res *CypherResult) []string {
	rows := make([]string, len(res.Rows))
	for i, row := range res.Rows {
		parts := make([]string, len(res.Columns))
		for j, c := range res.Columns {
			parts[j] = valueText(row[c])
		}
		rows[i] = strings.Join(parts, " | ")
	}
	return rows
}

func graphText(t *testing.T, db *DB) []string {
	t.Helper()
	var out []string
	name := map[NodeID]string{}
	err := db.ForEachNode(func(n *Node) error {
		out = append(out, valueText(n))
		name[n.ID] = valueText(n.Props["k"]) + " | " + valueText(n.Props["name"])
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for id := range name {
		edges, err := db.OutEdges(id)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range edges {
			out = append(out, name[e.From]+" | "+valueText(e)+" | "+name[e.To])
		}
	}
	slices.Sort(out)
	return out
}

// TestNeo4jAnswers runs hundreds of queries and compares the results with those
// Neo4j gave, recorded with bench/cmd/neo4j-answers. Nothing here needs Neo4j.
func TestNeo4jAnswers(t *testing.T) {
	graph, queries, answers := loadNeo4jAnswers(t)
	ctx := context.Background()
	for _, mode := range []struct {
		name     string
		shards   int
		index    bool
		stream   bool
		compiled bool // without the specialised implementations
	}{{"plain", 1, false, false, false}, {"indexed", 1, true, false, false}, {"sharded", 3, false, false, false},
		{"stream", 1, false, true, false}, {"compiled", 1, true, false, true}} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			open := func() *DB {
				opts := DefaultOptions()
				opts.ShardCount = mode.shards
				opts.NoSync = true
				db, err := Open(t.TempDir(), opts)
				if err != nil {
					t.Fatal(err)
				}
				db.noFastReads = mode.compiled
				for _, q := range graph {
					if _, err := db.Cypher(ctx, q); err != nil {
						t.Fatalf("%s: %v", q, err)
					}
				}
				if mode.index {
					if err := db.CreateIndexes("age", "city", "name", "score", "mix", "k"); err != nil {
						t.Fatal(err)
					}
				}
				return db
			}
			db := open()
			defer func() { db.Close() }()
			for i, q := range queries {
				want := answers[i]
				if _, ok := neo4jDifferences[q.Q]; ok {
					continue
				}
				params, _ := normalizeParam(q.Params).(map[string]any)
				var got *CypherResult
				var err error
				if mode.stream {
					if want.Wrote {
						continue
					}
					got, err = streamAll(ctx, db, q.Q, params)
				} else {
					got, err = db.CypherWithParams(ctx, q.Q, params)
				}
				if want.Error != "" {
					if err == nil {
						t.Errorf("accepted | %s\n   ours: %v", q.Q, resultText(got))
					}
					continue
				}
				if err != nil {
					t.Errorf("error | %s\n   %v", q.Q, err)
					continue
				}
				rows := resultText(got)
				wantRows := slices.Clone(want.Rows)
				if !strings.Contains(q.Q, "ORDER BY") && !strings.HasPrefix(q.Q, "UNWIND") {
					slices.Sort(rows)
					slices.Sort(wantRows)
				}
				if !slices.Equal(rows, wantRows) {
					t.Errorf("rows | %s\n   ours:  %.600q\n   neo4j: %.600q", q.Q, rows, wantRows)
				} else if !slices.Equal(got.Columns, want.Columns) {
					t.Errorf("columns | %s\n   ours:  %q\n   neo4j: %q", q.Q, got.Columns, want.Columns)
				}
				if want.Wrote {
					wantGraph := slices.Clone(want.Graph)
					slices.Sort(wantGraph)
					if g := graphText(t, db); !slices.Equal(g, wantGraph) {
						t.Errorf("graph | %s\n   only ours:  %.500q\n   only neo4j: %.500q", q.Q, onlyIn(g, wantGraph), onlyIn(wantGraph, g))
					}
					db.Close()
					db = open()
				}
			}
		})
	}
}

func onlyIn(a, b []string) []string {
	left := map[string]int{}
	for _, x := range b {
		left[x]++
	}
	out := []string{}
	for _, x := range a {
		if left[x]--; left[x] < 0 {
			out = append(out, x)
		}
	}
	return out
}

func streamAll(ctx context.Context, db *DB, q string, params map[string]any) (*CypherResult, error) {
	it, err := db.CypherStreamWithParams(ctx, q, params)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	res := &CypherResult{Columns: it.Columns()}
	for it.Next() {
		res.Rows = append(res.Rows, it.Row())
	}
	return res, it.Err()
}

// neo4jDifferences are intended, with the reason.
var neo4jDifferences = map[string]string{
	`MATCH (n:Person) RETURN n.k AS k, labels(n) AS l ORDER BY k`: "labels have no order",
	`MATCH (n:Person {k: 1}) SET n:Boss RETURN labels(n) AS l`:    "labels have no order",
	`MATCH (n:Person {k: 1}) RETURN keys(n) AS l`:                 "keys have no order",
	`MATCH (n:Person {k: 1}) SET n.a = 1, n.b = n.a RETURN n.b`:   "SET works from left to right here; Neo4j gives null",

	`MATCH (n:Person) RETURN n.city AS c, count(*) AS x ORDER BY max(n.age), c`: "Neo4j refuses an aggregate that is only in ORDER BY",
	"MATCH (n:`Person`) RETURN n.`name` LIMIT 0":                                "column names have no backticks here",

	`CREATE (n:New {k: 90, l: {a: 1}})`:        "a property can be a map here",
	`MATCH (n:Person {k: 1}) SET n.a = {x: 1}`: "a property can be a map here",

	`MATCH (a)-[r:FOLLOWS]->(b) DETACH DELETE b WITH DISTINCT 1 AS one MATCH (x) RETURN count(x) AS c, count(x.age) AS d`: "Neo4j deletes while it still matches and misses some nodes",
}
