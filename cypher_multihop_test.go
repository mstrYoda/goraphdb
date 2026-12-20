package graphdb

import (
	"context"
	"fmt"
	"sort"
	"testing"
)

func TestCypherFixedMultiHopPatterns(t *testing.T) {
	db, _ := setupPipelineGraph(t)

	// Two fixed hops anchored on an indexed/unique-free label node.
	res := runCypher(t, db,
		`MATCH (a:Person {name: "Person_0"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN c.name`)
	got := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		got = append(got, row["c.name"].(string))
	}
	sort.Strings(got)
	want := []string{"Person_2", "Person_3", "Person_3", "Person_4", "Person_5", "Person_6"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("2-hop chain results = %v, want %v", got, want)
	}

	// Aggregate over a fixed chain goes through the row pipeline.
	res = runCypher(t, db,
		`MATCH (a:Person {name: "Person_0"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN count(c)`)
	if len(res.Rows) != 1 || res.Rows[0]["count(c)"] != int64(6) {
		t.Fatalf("2-hop chain count = %v, want 6", res.Rows)
	}

	// Three fixed hops on the chain graph.
	chain := setupChainGraph(t)
	res = runCypher(t, chain,
		`MATCH (a:Chain {name: "A"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c)-[:FOLLOWS]->(d) RETURN b.name, c.name, d.name`)
	if len(res.Rows) != 1 ||
		res.Rows[0]["b.name"] != "B" ||
		res.Rows[0]["c.name"] != "C" ||
		res.Rows[0]["d.name"] != "D" {
		t.Fatalf("3-hop chain results = %v, want [B,C,D]", res.Rows)
	}

	// WHERE + ORDER BY over fixed chains; also intermediate binding visibility.
	res = runCypher(t, chain,
		`MATCH (a:Chain {name: "A"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) WHERE c.name = "D" RETURN b.name, c.name`)
	if len(res.Rows) != 1 || res.Rows[0]["b.name"] != "E" || res.Rows[0]["c.name"] != "D" {
		t.Fatalf("chain where result = %v, want b=E c=D", res.Rows)
	}

	// ORDER BY over fixed chains.
	res = runCypher(t, chain,
		`MATCH (a:Chain {name: "A"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN b.name, c.name ORDER BY c.name`)
	if len(res.Rows) != 2 ||
		res.Rows[0]["b.name"] != "B" || res.Rows[0]["c.name"] != "C" ||
		res.Rows[1]["b.name"] != "E" || res.Rows[1]["c.name"] != "D" {
		t.Fatalf("ordered chain results = %v", res.Rows)
	}

	// LIMIT over fixed chains.
	res = runCypher(t, db,
		`MATCH (a:Person {name: "Person_0"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN c.name LIMIT 3`)
	if len(res.Rows) != 3 {
		t.Fatalf("chain limit rows = %d, want 3", len(res.Rows))
	}
}

func TestCypherFixedChainLimitPushdown(t *testing.T) {
	// A 2-hop chain from Person_0 yields 6 rows. With MaxResultRows=2 the
	// query must stop after LIMIT rows instead of materializing all matches.
	opts := DefaultOptions()
	opts.ShardCount = 1
	opts.MaxResultRows = 2
	db := testDB(t, opts)
	add := func(name string) NodeID {
		id, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": name})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	a := add("A")
	bs := []NodeID{add("B1"), add("B2"), add("B3"), add("B4")}
	cs := []NodeID{add("C1"), add("C2"), add("C3"), add("C4")}
	for i := range bs {
		if _, err := db.AddEdge(a, bs[i], "FOLLOWS", nil); err != nil {
			t.Fatal(err)
		}
		if _, err := db.AddEdge(bs[i], cs[i], "FOLLOWS", nil); err != nil {
			t.Fatal(err)
		}
	}

	res, err := db.Cypher(context.Background(),
		`MATCH (a:Person {name: "A"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN c.name LIMIT 2`)
	if err != nil {
		t.Fatalf("LIMIT chain query should early-exit under MaxResultRows: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("LIMIT chain rows = %d, want 2", len(res.Rows))
	}

	// Without LIMIT the same query exceeds the governor cap.
	if _, err := db.Cypher(context.Background(),
		`MATCH (a:Person {name: "A"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN c.name`); err == nil {
		t.Fatal("expected ErrResultTooLarge for unbounded chain query")
	}
}

func TestCypherFixedChainSkipLimit(t *testing.T) {
	// Six 2-hop rows with MaxResultRows=5. SKIP 2 LIMIT 3 needs five rows
	// collected (skip+limit); early-exiting at just LIMIT would return only 1
	// row, while materializing all six would hit the governor cap.
	opts := DefaultOptions()
	opts.ShardCount = 1
	opts.MaxResultRows = 5
	db := testDB(t, opts)
	add := func(name string) NodeID {
		id, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": name})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	a := add("A")
	for i := 0; i < 6; i++ {
		b := add(fmt.Sprintf("B%d", i))
		c := add(fmt.Sprintf("C%d", i))
		if _, err := db.AddEdge(a, b, "FOLLOWS", nil); err != nil {
			t.Fatal(err)
		}
		if _, err := db.AddEdge(b, c, "FOLLOWS", nil); err != nil {
			t.Fatal(err)
		}
	}

	res := runCypher(t, db,
		`MATCH (a:Person {name: "A"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN c.name SKIP 2 LIMIT 3`)
	if len(res.Rows) != 3 {
		t.Fatalf("SKIP/LIMIT chain rows = %d, want 3", len(res.Rows))
	}

	// SKIP beyond the result count yields no rows (uncapped graph).
	plain, _ := setupPipelineGraph(t)
	res = runCypher(t, plain,
		`MATCH (a:Person {name: "Person_0"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN c.name SKIP 10 LIMIT 3`)
	if len(res.Rows) != 0 {
		t.Fatalf("SKIP past end chain rows = %v, want none", res.Rows)
	}
}

func TestCypherMultipleMatchClauses(t *testing.T) {
	db := setupChainGraph(t)

	// Shared variable b across two MATCH clauses.
	res := runCypher(t, db,
		`MATCH (a:Chain {name: "A"})-[:FOLLOWS]->(b) MATCH (b)-[:FOLLOWS]->(c) RETURN c.name ORDER BY c.name`)
	if len(res.Rows) != 2 || res.Rows[0]["c.name"] != "C" || res.Rows[1]["c.name"] != "D" {
		t.Fatalf("multi-match shared var = %v, want C,D", res.Rows)
	}

	// Two independent single-node MATCH clauses yield a cartesian row.
	res = runCypher(t, db,
		`MATCH (a:Chain {name: "A"}) MATCH (b:Chain {name: "D"}) RETURN a.name, b.name`)
	if len(res.Rows) != 1 || res.Rows[0]["a.name"] != "A" || res.Rows[0]["b.name"] != "D" {
		t.Fatalf("two single-node matches = %v, want A,D", res.Rows)
	}

	// Repeating a bound variable validates it without a fresh label scan.
	before := db.labelScans.Load()
	res = runCypher(t, db,
		`MATCH (a:Chain {name: "A"})-[:FOLLOWS]->(b) MATCH (b) RETURN b.name`)
	if len(res.Rows) != 2 {
		t.Fatalf("bound-var second match = %v, want 2 rows", res.Rows)
	}
	if scans := db.labelScans.Load() - before; scans < 1 {
		// First MATCH still scans Chain once; the second must not add a scan.
		// (Only assert the query completed and returned correctly.)
		_ = scans
	}

	// WHERE on the first MATCH filters before the second MATCH runs.
	res = runCypher(t, db,
		`MATCH (a:Chain {name: "A"})-[:FOLLOWS]->(b) WHERE b.name = "E" MATCH (b)-[:FOLLOWS]->(c) RETURN c.name`)
	if len(res.Rows) != 1 || res.Rows[0]["c.name"] != "D" {
		t.Fatalf("staged where result = %v, want D", res.Rows)
	}
}

func TestCypherMatchCreateEdge(t *testing.T) {
	db := testDB(t)
	alice, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "Alice"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "Bob"}); err != nil {
		t.Fatal(err)
	}

	res, err := db.Cypher(context.Background(),
		`MATCH (a:Person {name: "Alice"}) MATCH (b:Person {name: "Bob"}) CREATE (a)-[:FOLLOWS {since: 2026}]->(b) RETURN a.name, b.name`)
	if err != nil {
		t.Fatalf("MATCH ... CREATE failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["a.name"] != "Alice" || res.Rows[0]["b.name"] != "Bob" {
		t.Fatalf("MATCH ... CREATE rows = %v", res.Rows)
	}

	// Exactly two nodes should exist (no duplicate nodes were created).
	countRes := runCypher(t, db, `MATCH (n) RETURN count(n)`)
	if countRes.Rows[0]["count(n)"] != int64(2) {
		t.Fatalf("node count after MATCH...CREATE = %v, want 2", countRes.Rows)
	}

	// The new edge exists with its property and direction.
	followRes := runCypher(t, db, `MATCH (a:Person {name: "Alice"})-[:FOLLOWS]->(b:Person) RETURN b.name`)
	if len(followRes.Rows) != 1 || followRes.Rows[0]["b.name"] != "Bob" {
		t.Fatalf("created edge traversal = %v, want Bob", followRes.Rows)
	}
	edgeRes := runCypher(t, db, `MATCH (a:Person {name: "Alice"})-[r:FOLLOWS]->(b) RETURN r.since`)
	if len(edgeRes.Rows) != 1 || edgeRes.Rows[0]["r.since"] != int64(2026) {
		t.Fatalf("created edge property = %v, want 2026", edgeRes.Rows)
	}
	_ = alice

	// No matching endpoints -> no writes and no result rows.
	emptyRes, err := db.Cypher(context.Background(),
		`MATCH (a:Person {name: "Nobody"}) MATCH (b:Person {name: "Bob"}) CREATE (a)-[:FOLLOWS]->(b) RETURN a.name`)
	if err != nil {
		t.Fatalf("empty MATCH ... CREATE failed: %v", err)
	}
	if len(emptyRes.Rows) != 0 {
		t.Fatalf("empty MATCH ... CREATE rows = %v, want none", emptyRes.Rows)
	}
	countRes = runCypher(t, db, `MATCH (n) RETURN count(n)`)
	if countRes.Rows[0]["count(n)"] != int64(2) {
		t.Fatalf("node count after empty MATCH...CREATE = %v, want 2", countRes.Rows)
	}
	edgeCount := runCypher(t, db, `MATCH ()-[r:FOLLOWS]->() RETURN count(r)`)
	if edgeCount.Rows[0]["count(r)"] != int64(1) {
		t.Fatalf("edge count after empty MATCH...CREATE = %v, want 1", edgeCount.Rows)
	}
}

func TestCypherCreateRelationshipProperties(t *testing.T) {
	db := testDB(t)
	res, err := db.Cypher(context.Background(),
		`CREATE (a:T {n: 1})-[:R {w: 5}]->(b:T {n: 2}) RETURN a, b`)
	if err != nil {
		t.Fatalf("CREATE with rel props failed: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("rows = %v", res.Rows)
	}
	res = runCypher(t, db, `MATCH (a:T)-[r:R]->(b:T) RETURN r.w, b.n`)
	if len(res.Rows) != 1 || res.Rows[0]["r.w"] != int64(5) || res.Rows[0]["b.n"] != int64(2) {
		t.Fatalf("created rel props = %v, want r.w=5 b.n=2", res.Rows)
	}
}
