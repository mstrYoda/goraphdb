package graphdb

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
)

func TestMatchLabelsZeroAlloc(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	nl := []string{"Person"}
	req := []string{"Person", "Actor"}
	if matchLabels(nl, req) {
		t.Fatal("matchLabels matched a missing label")
	}
	if !matchLabels(nl, []string{"Person"}) {
		t.Fatal("matchLabels did not match present label")
	}
	allocs := testing.AllocsPerRun(1000, func() {
		if !matchLabels(nl, []string{"Person"}) {
			panic("no match")
		}
	})
	if allocs != 0 {
		t.Fatalf("matchLabels allocates %v per call, want 0", allocs)
	}
}

func TestStreamingAggBuilderFastGroupKeyNoAlloc(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	parsed, err := parseCypher(`MATCH (p:Person) RETURN p, count(*) AS deg`)
	if err != nil {
		t.Fatal(err)
	}
	b := newStreamingAggBuilder(parsed.read.Return.Items, []string{"p", "deg"}, nil)
	row := map[string]any{"p": &Node{ID: NodeID(42)}}
	if err := b.addRow(row); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		if err := b.addRow(row); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("repeated group row allocates %v per row, want 0", allocs)
	}
	proj, err := b.finish()
	if err != nil {
		t.Fatal(err)
	}
	if len(proj) != 1 || proj[0].row["deg"].(int64) < 1000 {
		t.Fatalf("finish = %+v, want one group with deg>=1000", proj)
	}
}

func TestStreamingAggBuilderFastStringKeyNoAlloc(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	parsed, err := parseCypher(`MATCH (p:Person) RETURN p.city, count(*)`)
	if err != nil {
		t.Fatal(err)
	}
	b := newStreamingAggBuilder(parsed.read.Return.Items, []string{"p.city", "count(*)"}, nil)
	row := map[string]any{"p": &Node{ID: 1, Props: Props{"city": "Istanbul"}}}
	if err := b.addRow(row); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		if err := b.addRow(row); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("repeated string-group row allocates %v per row, want 0", allocs)
	}
}

func TestLabelScanProjectionSkipsUnusedProperties(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := testDB(t)
	blob := strings.Repeat("x", 4<<20) // 4 MiB property not referenced by the query
	if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "Alice", "blob": blob}); err != nil {
		t.Fatal(err)
	}
	// Warm cache/code paths first.
	if _, err := db.Cypher(context.Background(), `MATCH (p:Person) RETURN p.name LIMIT 1`); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	res, err := db.Cypher(context.Background(), `MATCH (p:Person) RETURN p.name LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if len(res.Rows) != 1 || res.Rows[0]["p.name"] != "Alice" {
		t.Fatalf("unexpected result: %+v", res.Rows)
	}
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 1<<20 {
		t.Fatalf("label scan allocated %d bytes; unused 4 MiB property was decoded", alloc)
	}
}

func mustCypherAllocBytes(t *testing.T, db *DB, query string, check func(*CypherResult)) uint64 {
	t.Helper()
	if _, err := db.Cypher(context.Background(), query); err != nil {
		t.Fatalf("warm query %q: %v", query, err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	res, err := db.Cypher(context.Background(), query)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	runtime.ReadMemStats(&after)
	if check != nil {
		check(res)
	}
	return after.TotalAlloc - before.TotalAlloc
}

func TestTraversalsSkipUnusedNodeAndEdgeProperties(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := testDB(t)
	big := strings.Repeat("z", 4<<20)
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
	alice, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "Alice", "blob": big})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "Bob", "blob": big})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(alice, bob, "FOLLOWS", Props{"blob": big}); err != nil {
		t.Fatal(err)
	}

	// Single-hop: edge props and the target's unused props must not be decoded.
	alloc := mustCypherAllocBytes(t, db, `MATCH (a:Person {name: "Alice"})-[:FOLLOWS]->(x) RETURN x.name`, func(res *CypherResult) {
		if len(res.Rows) != 1 || res.Rows[0]["x.name"] != "Bob" {
			t.Fatalf("one-hop result = %+v", res.Rows)
		}
	})
	if alloc > 1<<20 {
		t.Fatalf("one-hop traversal allocated %d bytes; unused 4 MiB props were decoded", alloc)
	}

	// Variable-length BFS: same requirement.
	alloc = mustCypherAllocBytes(t, db, `MATCH (a:Person {name: "Alice"})-[:FOLLOWS*1..1]->(x) RETURN x.name`, func(res *CypherResult) {
		if len(res.Rows) != 1 || res.Rows[0]["x.name"] != "Bob" {
			t.Fatalf("var-length result = %+v", res.Rows)
		}
	})
	if alloc > 1<<20 {
		t.Fatalf("var-length traversal allocated %d bytes; unused 4 MiB props were decoded", alloc)
	}

	// shortestPath: distance-only projection should not need full node/edge props.
	alloc = mustCypherAllocBytes(t, db,
		`MATCH (a:Person {name: "Alice"}), (b:Person {name: "Bob"}), p = shortestPath((a)-[:FOLLOWS*..2]->(b)) RETURN length(p)`,
		func(res *CypherResult) {
			if len(res.Rows) != 1 || res.Rows[0]["length(p)"] != int64(1) {
				t.Fatalf("shortestPath result = %+v", res.Rows)
			}
		})
	if alloc > 1<<20 {
		t.Fatalf("shortestPath allocated %d bytes; unused 4 MiB props were decoded", alloc)
	}
}

func TestGroupedSingleHopWithAggregateEarlyLimit(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := testDB(t)
	const n = 400
	ids := make([]NodeID, n)
	pad := strings.Repeat("p", 2048)
	for i := 0; i < n; i++ {
		id, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": fmt.Sprintf("P_%d", i), "pad": pad})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	for i := 0; i < n; i++ {
		for j := 1; j <= 5; j++ {
			if _, err := db.AddEdge(ids[i], ids[(i+j)%n], "FOLLOWS", nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	query := `MATCH (p:Person)-[:FOLLOWS]->(f) WITH p, count(f) AS deg WHERE deg >= 5 RETURN p.name LIMIT 10`
	if _, err := db.Cypher(context.Background(), query); err != nil {
		t.Fatalf("warm query: %v", err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	res, err := db.Cypher(context.Background(), query)
	if err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if len(res.Rows) != 10 {
		t.Fatalf("rows=%d, want 10", len(res.Rows))
	}
	for _, row := range res.Rows {
		name, _ := row["p.name"].(string)
		if !strings.HasPrefix(name, "P_") {
			t.Fatalf("unexpected row %v", row)
		}
	}
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 1<<20 {
		t.Fatalf("grouped WITH query allocated %d bytes for LIMIT 10 over %d groups; expected early exit", alloc, n)
	}
}

func TestEncodePropsEmptyNoAlloc(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	allocs := testing.AllocsPerRun(1000, func() {
		b, err := encodeProps(nil)
		if err != nil || len(b) == 0 {
			panic("encodeProps failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("encodeProps(nil) allocates %v per call, want 0", allocs)
	}
	got, err := decodeProps(encodedEmptyProps)
	if err != nil || len(got) != 0 {
		t.Fatalf("empty encoded props decode = %v, err=%v", got, err)
	}
}

func TestEncodeEdgeIntoMatchesEncodeEdge(t *testing.T) {
	e1 := &Edge{ID: 1, From: 2, To: 3, Label: "FOLLOWS", Props: Props{"since": int64(2020), "w": 2.5}}
	want1, err := encodeEdge(e1)
	if err != nil {
		t.Fatal(err)
	}
	scratch := make([]byte, 0, 128)
	got1, err := encodeEdgeInto(scratch, e1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got1, want1) {
		t.Fatalf("encodeEdgeInto bytes differ from encodeEdge")
	}
	e2 := &Edge{ID: 4, From: 5, To: 6, Label: "ACTED_IN"}
	want2, err := encodeEdge(e2)
	if err != nil {
		t.Fatal(err)
	}
	got2, err := encodeEdgeInto(got1[:0], e2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got2, want2) {
		t.Fatalf("encodeEdgeInto reused buffer bytes differ from encodeEdge")
	}
}

func TestCreateIndexSkipsUnusedProperties(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := testDB(t)
	blob := strings.Repeat("b", 8<<10)
	const n = 300
	for i := 0; i < n; i++ {
		if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{
			"id":   int64(i),
			"name": fmt.Sprintf("Person_%d", i),
			"blob": blob,
		}); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := db.CreateIndex("id"); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 1<<20 {
		t.Fatalf("CreateIndex allocated %d bytes; unused 8 KiB properties were decoded", alloc)
	}
	nodes, err := db.FindByProperty("id", int64(7))
	if err != nil || len(nodes) != 1 || nodes[0].Props["id"] != int64(7) {
		t.Fatalf("FindByProperty = %v, err=%v", nodes, err)
	}
	rng, err := db.FindByRange("id", int64(5), int64(7), true, true)
	if err != nil || len(rng) != 3 {
		t.Fatalf("FindByRange len=%d err=%v, want 3", len(rng), err)
	}
}

func TestBulkLoadBatchAllocationBounds(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	db := testDB(t)
	const nodesN = 500
	nodeProps := make([]Props, nodesN)
	for i := range nodeProps {
		nodeProps[i] = Props{"id": int64(i), "name": fmt.Sprintf("P_%d", i), "age": int64(20 + i%40), "city": "City"}
	}
	nodeAllocs := testing.AllocsPerRun(2, func() {
		if _, err := db.AddNodeBatchWithLabels([]string{"Person"}, nodeProps); err != nil {
			panic(err)
		}
	})
	if nodeAllocs > float64(nodesN)*10 {
		t.Fatalf("AddNodeBatchWithLabels allocated %v for %d nodes (%.2f/node), want <= 10/node", nodeAllocs, nodesN, nodeAllocs/float64(nodesN))
	}

	ids, err := db.AddNodeBatchWithLabels([]string{"Tmp"}, []Props{{"k": int64(1)}, {"k": int64(2)}})
	if err != nil {
		t.Fatal(err)
	}
	const edgesN = 500
	batch := make([]Edge, edgesN)
	for i := range batch {
		batch[i] = Edge{From: ids[0], To: ids[1], Label: "FOLLOWS", Props: Props{"since": int64(2026)}}
	}
	edgeAllocs := testing.AllocsPerRun(2, func() {
		if _, err := db.AddEdgeBatch(batch); err != nil {
			panic(err)
		}
	})
	if edgeAllocs > float64(edgesN)*14 {
		t.Fatalf("AddEdgeBatch allocated %v for %d edges (%.2f/edge), want <= 14/edge", edgeAllocs, edgesN, edgeAllocs/float64(edgesN))
	}
}

func TestBulkBatchValuesRemainDistinct(t *testing.T) {
	db := testDB(t)
	const n = 64
	props := make([]Props, n)
	for i := range props {
		props[i] = Props{"id": int64(i), "name": fmt.Sprintf("N_%d", i)}
	}
	ids, err := db.AddNodeBatchWithLabels([]string{"Bulk"}, props)
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := db.FindByLabel("Bulk")
	if err != nil || len(nodes) != n {
		t.Fatalf("FindByLabel len=%d err=%v", len(nodes), err)
	}
	for _, node := range nodes {
		wantID := int64(node.ID - ids[0])
		if node.Props["id"] != wantID || node.Props["name"] != fmt.Sprintf("N_%d", wantID) {
			t.Fatalf("node %d has props %v (batch values aliased)", node.ID, node.Props)
		}
	}
	edges := make([]Edge, 32)
	for i := range edges {
		edges[i] = Edge{From: ids[i], To: ids[(i+1)%n], Label: "STEP", Props: Props{"seq": int64(i)}}
	}
	if _, err := db.AddEdgeBatch(edges); err != nil {
		t.Fatal(err)
	}
	got, err := db.OutEdges(ids[0])
	if err != nil || len(got) != 1 || got[0].Props["seq"] != int64(0) {
		t.Fatalf("OutEdges(0) = %+v, err=%v", got, err)
	}
	got, err = db.OutEdges(ids[7])
	if err != nil || len(got) != 1 || got[0].Props["seq"] != int64(7) {
		t.Fatalf("OutEdges(7) = %+v, err=%v", got, err)
	}
}

func TestAppendIndexKeyValueMatchesFormat(t *testing.T) {
	vals := []any{"Person_7", int64(42), int(9), float64(3.5), true, nil, uint64(12)}
	for _, v := range vals {
		want := encodeIndexKey(fmt.Sprintf("name:%v", v), 99)
		got := appendIndexKeyValue(nil, "name", v, 99)
		if !bytes.Equal(got, want) {
			t.Fatalf("appendIndexKeyValue(%#v) = %q, want %q", v, got, want)
		}
		if valueString(v) != fmt.Sprintf("%v", v) {
			t.Fatalf("valueString(%#v) = %q, want %q", v, valueString(v), fmt.Sprintf("%v", v))
		}
	}
}

func TestNodeStreamDistinctFastKeyNoAlloc(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation threshold not meaningful under -race")
	}
	parsed, err := parseCypher(`MATCH (p:Person) RETURN DISTINCT p.city`)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{}
	proj, ok := db.newNodeStreamProjector(parsed.read, "p")
	if !ok {
		t.Fatal("expected streaming distinct projector")
	}
	n := &Node{ID: 1, Props: Props{"city": "Istanbul"}}
	if err := proj.add(n); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		if err := proj.add(n); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("repeated distinct row allocates %v per row, want 0", allocs)
	}
}

func TestProjectRowsLimitSkipsUnusedInput(t *testing.T) {
	parsed, err := parseCypher(`MATCH (p:Person) RETURN p.name`)
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]map[string]any, 0, 12)
	for i := 0; i < 12; i++ {
		if i == 11 {
			// The 12th row would error if evaluated (missing binding).
			rows = append(rows, map[string]any{})
			continue
		}
		rows = append(rows, map[string]any{"p": &Node{ID: NodeID(i + 1), Props: Props{"name": "Person"}}})
	}
	_, out, err := projectRows(rows, parsed.read.Return.Items, false, nil, nil, 0, 10)
	if err != nil {
		t.Fatalf("projectRows with LIMIT evaluated rows beyond the limit: %v", err)
	}
	if len(out) != 10 {
		t.Fatalf("got %d rows, want 10", len(out))
	}
}
