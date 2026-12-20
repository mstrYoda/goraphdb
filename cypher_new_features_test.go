package graphdb

import (
	"context"
	"fmt"
	"testing"
)

func setupNewFeatureGraph(t *testing.T) *DB {
	t.Helper()
	db := testDB(t)
	ids := map[string]NodeID{}
	for i, name := range []string{"A", "B", "C", "D"} {
		id, err := db.AddNodeWithLabels([]string{"Person"}, Props{
			"name": name,
			"city": []string{"Istanbul", "Ankara", "Istanbul", "Izmir"}[i],
			"age":  int64(20 + i*10), // 20,30,40,50
		})
		if err != nil {
			t.Fatal(err)
		}
		ids[name] = id
	}
	// A->B, B->C, A->D
	for _, e := range [][2]string{{"A", "B"}, {"B", "C"}, {"A", "D"}} {
		if _, err := db.AddEdge(ids[e[0]], ids[e[1]], "KNOWS", Props{"since": int64(2020)}); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func TestCypherUnionAndUnionAll(t *testing.T) {
	db := setupNewFeatureGraph(t)
	q := `MATCH (p:Person {name: "A"}) RETURN p.name AS name
	      UNION
	      MATCH (p:Person {name: "B"}) RETURN p.name AS name`
	res, err := db.Cypher(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 2 || len(res.Columns) != 1 {
		t.Fatalf("union rows=%v cols=%v", res.Rows, res.Columns)
	}
	seen := map[string]bool{}
	for _, row := range res.Rows {
		seen[row["name"].(string)] = true
	}
	if !seen["A"] || !seen["B"] {
		t.Fatalf("union rows=%v", res.Rows)
	}

	dup := `MATCH (p:Person {name: "A"}) RETURN p.name AS name
	        UNION ALL
	        MATCH (p:Person {name: "A"}) RETURN p.name AS name`
	res, err = db.Cypher(context.Background(), dup)
	if err != nil || len(res.Rows) != 2 {
		t.Fatalf("union all rows=%v err=%v", res.Rows, err)
	}
	res, err = db.Cypher(context.Background(), `MATCH (p:Person {name: "A"}) RETURN p.name AS name UNION MATCH (p:Person {name: "A"}) RETURN p.name AS name`)
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("union dedup rows=%v err=%v", res.Rows, err)
	}
}

func TestCypherCaseWhen(t *testing.T) {
	db := setupNewFeatureGraph(t)
	q := `MATCH (p:Person)
	      RETURN p.name AS name,
	             CASE WHEN p.age >= 40 THEN "senior" WHEN p.age >= 30 THEN "mid" ELSE "junior" END AS bucket
	      ORDER BY name`
	res, err := db.Cypher(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"A": "junior", "B": "mid", "C": "senior", "D": "senior"}
	if len(res.Rows) != 4 {
		t.Fatalf("rows=%v", res.Rows)
	}
	for _, row := range res.Rows {
		if want[row["name"].(string)] != row["bucket"] {
			t.Fatalf("case row=%v want %v", row, want[row["name"].(string)])
		}
	}
	res, err = db.Cypher(context.Background(),
		`MATCH (p:Person) RETURN CASE p.age WHEN 30 THEN "thirty" ELSE "other" END AS label ORDER BY p.name`)
	if err != nil || len(res.Rows) != 4 {
		t.Fatalf("simple case rows=%v err=%v", res.Rows, err)
	}
	countThirty := 0
	for _, row := range res.Rows {
		if row["label"] == "thirty" {
			countThirty++
		}
	}
	if countThirty != 1 {
		t.Fatalf("simple case labels=%v", res.Rows)
	}
}

func TestCypherCountDistinct(t *testing.T) {
	db := setupNewFeatureGraph(t)
	res, err := db.Cypher(context.Background(), `MATCH (p:Person) RETURN count(DISTINCT p.city) AS cities`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["cities"] != int64(3) {
		t.Fatalf("count distinct = %v, want 3", res.Rows)
	}
	res, err = db.Cypher(context.Background(),
		`MATCH (p:Person) RETURN p.city, count(DISTINCT p.age) AS ages ORDER BY p.city`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 3 {
		t.Fatalf("grouped distinct rows=%v", res.Rows)
	}
	for _, row := range res.Rows {
		if row["city"] == "Istanbul" && row["ages"] != int64(2) {
			t.Fatalf("Istanbul ages=%v, want 2", row["ages"])
		}
	}
}

func TestCypherMultipleWithStages(t *testing.T) {
	db := setupNewFeatureGraph(t)
	q := `MATCH (p:Person)
	      WITH p.city AS city
	      WITH city, count(*) AS n WHERE n >= 2
	      RETURN city, n ORDER BY city`
	res, err := db.Cypher(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["city"] != "Istanbul" || res.Rows[0]["n"] != int64(2) {
		t.Fatalf("multiple WITH rows=%v", res.Rows)
	}
}

func TestCypherMergeRelationship(t *testing.T) {
	db := setupNewFeatureGraph(t)
	q := `MATCH (a:Person {name: "C"}), (b:Person {name: "D"})
	      MERGE (a)-[r:KNOWS {since: 2026}]->(b)
	      RETURN type(r) AS rel`
	res, err := db.Cypher(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["rel"] != "KNOWS" {
		t.Fatalf("merge result=%v", res.Rows)
	}
	// Second execution finds the existing relationship and does not duplicate it.
	if _, err := db.Cypher(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	out, err := db.OutEdgesLabeled(1, "KNOWS")
	if err != nil {
		// IDs: A=1, B=2, C=3, D=4; use node lookup via query instead.
		t.Fatal(err)
	}
	_ = out
	// Verify exactly one C -> D edge by another match query.
	res, err = db.Cypher(context.Background(),
		`MATCH (a:Person {name: "C"})-[:KNOWS]->(b:Person {name: "D"}) RETURN count(*) AS c`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["c"] != int64(1) {
		t.Fatalf("merge edge count rows=%v, want 1", res.Rows)
	}
}

func TestCypherUnionOrderLimitAndAliases(t *testing.T) {
	db := setupNewFeatureGraph(t)
	res, err := db.Cypher(context.Background(), `
		MATCH (p:Person {city: "Istanbul"}) RETURN p.name AS person
		UNION ALL
		MATCH (p:Person {city: "Ankara"}) RETURN p.name AS other
		ORDER BY person LIMIT 2`)
	if err != nil {
		t.Fatal(err)
	}
	// Combined rows: A (Istanbul), C (Istanbul), B (Ankara) -> ordered A,B (limit 2).
	if len(res.Columns) != 1 || res.Columns[0] != "person" {
		t.Fatalf("columns=%v", res.Columns)
	}
	if len(res.Rows) != 2 || res.Rows[0]["person"] != "A" || res.Rows[1]["person"] != "B" {
		t.Fatalf("union order/limit rows=%v", res.Rows)
	}
	// Malformed/mismatched column counts are rejected.
	if _, err := db.Cypher(context.Background(),
		`MATCH (p:Person {name: "A"}) RETURN p.name UNION MATCH (p:Person {name: "B"}) RETURN p.name, p.age`); err == nil {
		t.Fatal("expected union column-count mismatch error")
	}
}

func TestCypherCaseInWhereAndParams(t *testing.T) {
	db := setupNewFeatureGraph(t)
	res, err := db.CypherWithParams(context.Background(),
		`MATCH (p:Person) WHERE CASE WHEN p.age >= $min THEN 1 ELSE 0 END = 1 RETURN count(DISTINCT p.city) AS cities`,
		map[string]any{"min": int64(40)})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["cities"] != int64(2) {
		t.Fatalf("case where params rows=%v, want 2 cities", res.Rows)
	}
	// CASE evaluation is lazy: the untaken branch is not evaluated.
	res, err = db.CypherWithParams(context.Background(),
		`MATCH (p:Person {name: "A"}) RETURN CASE WHEN $flag THEN "yes" ELSE missingVar END AS answer`,
		map[string]any{"flag": true})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["answer"] != "yes" {
		t.Fatalf("lazy case rows=%v", res.Rows)
	}
}

func TestCypherOptionalMatchChain(t *testing.T) {
	db := setupNewFeatureGraph(t)
	q := `MATCH (a:Person {name: "A"})
	      OPTIONAL MATCH (a)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)
	      RETURN b.name AS b, c.name AS c ORDER BY b`
	res, err := db.Cypher(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	// A->B->C is the only full-path match for A; the partial A->D path does
	// not match the optional pattern and does not emit a partial row.
	if len(res.Rows) != 1 || res.Rows[0]["b"] != "B" || res.Rows[0]["c"] != "C" {
		t.Fatalf("optional chain rows=%v, want [[B C]]", res.Rows)
	}
	_ = fmt.Sprint

	// No optional match at all emits one row of nils.
	res, err = db.Cypher(context.Background(),
		`MATCH (a:Person {name: "D"}) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) RETURN b.name AS b, c.name AS c`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["b"] != nil || res.Rows[0]["c"] != nil {
		t.Fatalf("no-match optional rows=%v", res.Rows)
	}
	_ = fmt.Sprint
}
