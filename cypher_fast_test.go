package graphdb

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// The specialised reads give the same rows as the compiled ones, for random
// statements over values of every type, with and without indexes.
func TestFastReadsAgree(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []struct {
		name        string
		shards      int
		index, late bool
	}{{"plain", 1, false, false}, {"index", 1, true, false}, {"late index", 1, false, true}, {"indexed sharded", 3, true, false}, {"sharded", 3, false, false}} {
		t.Run(mode.name, func(t *testing.T) {
			opts := DefaultOptions()
			opts.ShardCount, opts.NoSync = mode.shards, true
			db, err := Open(t.TempDir(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			r := rand.New(rand.NewSource(7))
			props := []string{"a", "b", "c"}
			values := map[string][]any{
				"a": {int64(1), int64(2), int64(3), 2.0, 2.5, nil},
				"b": {"x", "xy", "y", "", nil},
				"c": {int64(1), "1", true, false, 0.0, -3.5, "x", nil, []any{int64(1)}, math.Inf(1)},
			}
			if mode.index {
				if err := db.CreateIndexes(props...); err != nil {
					t.Fatal(err)
				}
			}
			lateIndex := func() {
				if !mode.late {
					return
				}
				if err := db.CreateIndexes(props...); err != nil {
					t.Fatal(err)
				}
			}
			for i := range 300 {
				if i == 100 {
					lateIndex() // some nodes are there already, others come later
				}
				n := Props{"k": int64(i)}
				for _, p := range props {
					if p == "c" && i%2 == 0 {
						continue
					}
					if v := values[p][r.Intn(len(values[p]))]; v != nil {
						n[p] = v
					}
				}
				if _, err := db.AddNodeWithLabels([][]string{{"L"}, {"M"}, {"L", "M"}}[i%3], n); err != nil {
					t.Fatal(err)
				}
			}

			lit := func(p string) string {
				switch v := values[p][r.Intn(5)].(type) {
				case string:
					return fmt.Sprintf("%q", v)
				case nil:
					return "2"
				default:
					return fmt.Sprint(v)
				}
			}
			var cond func(depth int) string
			cond = func(depth int) string {
				p := props[r.Intn(3)]
				switch k := r.Intn(10); {
				case depth > 0 && k < 2:
					return "(" + cond(depth-1) + " AND " + cond(depth-1) + ")"
				case depth > 0 && k < 4:
					return "(" + cond(depth-1) + " OR " + cond(depth-1) + ")"
				case depth > 0 && k == 4:
					return "NOT " + cond(depth-1)
				case k == 5:
					return "n." + p + " IS NULL"
				case k == 6:
					return "n." + p + " IS NOT NULL"
				case k == 7:
					return "n." + p + " " + []string{"CONTAINS", "STARTS WITH", "ENDS WITH"}[r.Intn(3)] + ` "x"`
				}
				op := []string{"=", "<>", "<", "<=", ">", ">="}[r.Intn(6)]
				if r.Intn(5) == 0 {
					return lit(p) + " " + op + " n." + p
				}
				return "n." + p + " " + op + " " + lit(p)
			}
			fast := 0
			for range 1500 {
				q := "MATCH (n:" + []string{"L", "M", "None"}[min(r.Intn(9)/4, 2)]
				if r.Intn(5) == 0 {
					p := props[r.Intn(3)]
					q += " {" + p + ": " + lit(p) + "}"
				}
				q += ")"
				if r.Intn(3) > 0 {
					q += " WHERE " + cond(2)
				}
				by, order := props[r.Intn(3)], ""
				ret := " RETURN n." + by + " AS o, n.k AS k"
				switch r.Intn(6) {
				case 0:
					ret = " RETURN n." + by + " AS o, count(*) AS c, count(n.a) AS d"
				case 1:
					ret = " RETURN count(n) AS o"
					by = ""
				case 2:
					ret = " RETURN n." + by + " AS o, n"
				case 3:
					ret = " RETURN DISTINCT n." + by + " AS o"
				}
				if by != "" && r.Intn(3) > 0 {
					order = " ORDER BY n." + by + []string{"", " DESC"}[r.Intn(2)]
				}
				limit := ""
				if r.Intn(2) == 0 {
					limit = fmt.Sprintf(" SKIP %d LIMIT %d", r.Intn(4), r.Intn(12))
				}
				q += ret + order + limit
				parsed, err := db.parseCached(q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				if parsed.read != nil {
					fast++
				}
				run := func(slow bool) ([]string, []string) {
					db.noFastReads = slow
					defer func() { db.noFastReads = false }()
					res, err := db.Cypher(ctx, q)
					if err != nil {
						t.Fatalf("%s: %v", q, err)
					}
					rows, keys := resultText(res), make([]string, len(res.Rows))
					for i, row := range res.Rows {
						keys[i] = valueText(row["o"])
					}
					return rows, keys
				}
				check := func(rows, keys []string, how string) {
					wantRows, wantKeys := run(true)
					switch {
					case limit != "" && order != "": // which of several equal ones is open
						rows, wantRows = keys, wantKeys
					case limit != "":
						if len(rows) != len(wantRows) {
							t.Errorf("%s %s: %d rows, want %d", how, q, len(rows), len(wantRows))
						}
						return
					case order != "" && !slices.Equal(keys, wantKeys):
						t.Errorf("%s %s:\n got %v\nwant %v", how, q, keys, wantKeys)
						return
					case true:
						slices.Sort(rows)
						slices.Sort(wantRows)
					}
					if !slices.Equal(rows, wantRows) {
						t.Errorf("%s %s:\n got %v\nwant %v", how, q, rows, wantRows)
					}
				}
				rows, keys := run(false)
				check(rows, keys, "cypher")
				it, err := db.CypherStream(ctx, q)
				if err != nil {
					t.Fatal(err)
				}
				res, err := collectIterator(it)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				rows, keys = resultText(res), keys[:0]
				for _, row := range res.Rows {
					keys = append(keys, valueText(row["o"]))
				}
				check(rows, keys, "stream")
				if t.Failed() {
					break
				}
			}
			if fast < 900 {
				t.Errorf("only %d statements took the fast way", fast)
			}
		})
	}
}

// parseRead parses with the parser of the specialised reads.
func parseRead(q string) (*parsedCypher, error) {
	tokens, err := tokenize(q)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens}
	read, err := p.parseQuery()
	if err == nil {
		err = markSearchCalls(read, p.searchCalls)
	}
	return &parsedCypher{read: read}, err
}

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

// A read of many nodes loads them in blocks on several cores. The rows and their
// order must be those of a small database, computed here by hand.
func TestScanAheadKeepsRowsAndOrder(t *testing.T) {
	for _, shards := range []int{1, 3} {
		opts := DefaultOptions()
		opts.ShardCount = shards
		db, err := Open(t.TempDir(), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		db.noFastReads = true
		const count = 5000
		for from := 0; from < count; from += 1000 {
			mustCypher(t, db, fmt.Sprintf(`UNWIND range(%d, %d) AS i CREATE (n:A {i: i, g: i %% 7}) FOREACH (x IN CASE WHEN i %% 3 = 0 THEN [1] ELSE [] END | SET n:B)`, from, from+999))
		}
		mustCypher(t, db, `MATCH (a:A {i: 10}), (b:A {i: 4000}) CREATE (a)-[:R]->(b), (:C {i: -1})`)
		for q, want := range map[string]func(i int) bool{
			`MATCH (n:A) RETURN n.i AS i`:                            func(int) bool { return true },
			`MATCH (n) WHERE n.i >= 0 RETURN n.i AS i`:               func(int) bool { return true },
			`MATCH (n:A&!B) RETURN n.i AS i`:                         func(i int) bool { return i%3 != 0 },
			`MATCH (n:A:B) WHERE n.g = 2 RETURN n.i AS i`:            func(i int) bool { return i%3 == 0 && i%7 == 2 },
			`MATCH (n:A) WITH n WHERE n:B RETURN n.i AS i`:           func(i int) bool { return i%3 == 0 },
			`MATCH (n:A)-[:R]->(m) WHERE m.i = 4000 RETURN n.i AS i`: func(i int) bool { return i == 10 },
			`MATCH (n:A) RETURN n.i AS i ORDER BY n.g * 0, i`:        func(int) bool { return true },
		} {
			for _, limit := range []int{0, 1, 300, 2000} {
				var ids []int64
				for i := range count {
					if want(i) {
						ids = append(ids, int64(i))
					}
				}
				text := q
				if limit > 0 {
					text += fmt.Sprintf(" LIMIT %d", limit)
				}
				res, err := db.Cypher(context.Background(), text)
				if err != nil {
					t.Fatal(text, err)
				}
				got := make([]int64, len(res.Rows))
				for r := range res.Rows {
					got[r] = res.Rows[r]["i"].(int64)
				}
				if limit > 0 {
					if len(got) != min(limit, len(ids)) {
						t.Fatalf("%d shards, %s: %d rows, want %d", shards, text, len(got), min(limit, len(ids)))
					}
					if shards == 1 || strings.Contains(q, "ORDER BY") {
						ids = ids[:len(got)]
					}
				}
				if shards > 1 && !strings.Contains(q, "ORDER BY") {
					slices.Sort(got)
					if limit > 0 { // any rows, but no row twice
						for i := range got {
							if !want(int(got[i])) || i > 0 && got[i] == got[i-1] {
								t.Fatalf("%d shards, %s: unexpected row %d", shards, text, got[i])
							}
						}
						continue
					}
				}
				if !slices.Equal(got, ids) {
					t.Fatalf("%d shards, %s: wrong rows or order", shards, text)
				}
			}
		}
	}
}
