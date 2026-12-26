// Command neo4j-answers runs the queries of testdata/neo4j/queries.json on a
// Neo4j server and records its answers, which the test TestNeo4jAnswers compares
// with ours. It deletes everything in that server's database.
//
//	docker run --rm -p 127.0.0.1:17687:7687 -e NEO4J_AUTH=none neo4j:5.26-community
//	go run ./cmd/neo4j-answers -uri bolt://127.0.0.1:17687 -dir ../testdata/neo4j -wipe
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
)

type answer struct {
	Error   string   `json:"error,omitempty"`
	Columns []string `json:"columns,omitempty"`
	Rows    []string `json:"rows,omitempty"`
	Wrote   bool     `json:"wrote,omitempty"`
	Graph   []string `json:"graph,omitempty"` // after a write
}

func main() {
	uri := flag.String("uri", "bolt://127.0.0.1:17687", "address of a Neo4j server without authentication")
	dir := flag.String("dir", "../testdata/neo4j", "directory of queries.json and answers.json")
	wipe := flag.Bool("wipe", false, "confirm that everything in the server's database may be deleted")
	flag.Parse()
	if !*wipe {
		log.Fatal("this deletes everything in the database; confirm with -wipe")
	}
	data, err := os.ReadFile(filepath.Join(*dir, "queries.json"))
	check(err)
	var in struct {
		Graph   []string
		Queries []struct {
			Q      string
			Params map[string]any
		}
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	check(dec.Decode(&in))

	ctx := context.Background()
	driver, err := neo4j.NewDriverWithContext(*uri, neo4j.NoAuth())
	check(err)
	defer driver.Close(ctx)
	s := driver.NewSession(ctx, neo4j.SessionConfig{})
	defer s.Close(ctx)
	load := func() {
		for _, q := range append([]string{"MATCH (n) DETACH DELETE n"}, in.Graph...) {
			res, err := s.Run(ctx, q, nil)
			check(err)
			_, err = res.Consume(ctx)
			check(err)
		}
	}
	load()

	out := make([]answer, len(in.Queries))
	for i, q := range in.Queries {
		// Some rules are only checked at the commit, so nothing is rolled back.
		if out[i] = run(ctx, s, q.Q, params(q.Params).(map[string]any)); out[i].Wrote {
			load()
		}
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", " ")
	check(enc.Encode(out))
	check(os.WriteFile(filepath.Join(*dir, "answers.json"), buf.Bytes(), 0o644))
	fmt.Println(len(out), "answers")
}

func run(ctx context.Context, s neo4j.SessionWithContext, q string, p map[string]any) (a answer) {
	fail := func(err error) answer {
		var ne *neo4j.Neo4jError
		if !errors.As(err, &ne) {
			log.Fatalf("%s: %v", q, err)
		}
		return answer{Error: ne.Code}
	}
	res, err := s.Run(ctx, q, p)
	if err != nil {
		return fail(err)
	}
	a.Columns, _ = res.Keys()
	for res.Next(ctx) {
		a.Rows = append(a.Rows, row(res.Record().Values))
	}
	sum, err := res.Consume(ctx)
	if err != nil {
		return fail(err)
	}
	if a.Wrote = sum.StatementType() != neo4j.StatementTypeReadOnly; !a.Wrote {
		return a
	}
	for _, dump := range []string{"MATCH (n) RETURN n", "MATCH (a)-[r]->(b) RETURN a.k, a.name, r, b.k, b.name"} {
		res, err := s.Run(ctx, dump, nil)
		check(err)
		for res.Next(ctx) {
			a.Graph = append(a.Graph, row(res.Record().Values))
		}
		check(res.Err())
	}
	sort.Strings(a.Graph)
	return a
}

func row(values []any) string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = text(v)
	}
	return strings.Join(parts, " | ")
}

// text must write a value like valueText in the test.
func text(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case string:
		return strconv.Quote(x)
	case int64:
		return number(float64(x))
	case float64:
		return number(x)
	case []any:
		parts := make([]string, len(x))
		for i := range x {
			parts[i] = text(x[i])
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for i, k := range keys {
			keys[i] = k + ": " + text(x[k])
		}
		return "{" + strings.Join(keys, ", ") + "}"
	case neo4j.Node:
		labels := append([]string{}, x.Labels...)
		sort.Strings(labels)
		return "(:" + strings.Join(labels, ":") + " " + text(x.Props) + ")"
	case neo4j.Relationship:
		return "[:" + x.Type + " " + text(x.Props) + "]"
	case neo4j.Path:
		parts := []string{}
		for i, n := range x.Nodes {
			if i > 0 {
				parts = append(parts, text(x.Relationships[i-1]))
			}
			parts = append(parts, text(n))
		}
		return "path " + strings.Join(parts, " ")
	}
	return fmt.Sprint(v)
}

func number(f float64) string {
	if f == 0 {
		f = 0 // not -0
	}
	return strconv.FormatFloat(f, 'g', 12, 64)
}

func params(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k := range x {
			out[k] = params(x[k])
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = params(x[i])
		}
		return out
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n
		}
		f, _ := x.Float64()
		return f
	}
	return v
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
