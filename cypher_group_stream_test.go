package graphdb

import (
	"context"
	"testing"
)

func TestGroupedSingleHopWithAggregateSemantics(t *testing.T) {
	db := testDB(t)
	a, _ := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "A"})
	b, _ := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "B"})
	c, _ := db.AddNodeWithLabels([]string{"Person"}, Props{"name": "C"})
	// A has 3 outgoing edges (including a duplicate), B has 1, C has 0.
	for _, to := range []NodeID{b, c, b} {
		if _, err := db.AddEdge(a, to, "FOLLOWS", nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.AddEdge(b, c, "FOLLOWS", nil); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		query string
		rows  int
		names map[string]bool
	}{
		{
			query: `MATCH (p:Person)-[:FOLLOWS]->(f) WITH p, count(f) AS deg WHERE deg >= 3 RETURN p.name LIMIT 10`,
			rows:  1,
			names: map[string]bool{"A": true},
		},
		{
			query: `MATCH (p:Person)-[:FOLLOWS]->(f) WITH p, count(*) AS deg WHERE deg >= 1 RETURN p.name`,
			rows:  2,
			names: map[string]bool{"A": true, "B": true},
		},
		{
			query: `MATCH (p:Person)-[:FOLLOWS]->(f) WITH p AS person, count(f) AS deg WHERE deg >= 1 RETURN person.name AS name LIMIT 10`,
			rows:  2,
			names: map[string]bool{"A": true, "B": true},
		},
		{
			query: `MATCH (p:Person)-[:FOLLOWS]->(f) WITH p, count(f) AS deg WHERE p.name = "A" RETURN p.name LIMIT 10`,
			rows:  1,
			names: map[string]bool{"A": true},
		},
		{
			query: `MATCH (p:Person)-[:FOLLOWS]->(f) WITH p, count(f) AS deg WHERE deg >= 1 RETURN p.name SKIP 1 LIMIT 1`,
			rows:  1,
		},
	}
	for _, tc := range cases {
		res, err := db.Cypher(context.Background(), tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		if len(res.Rows) != tc.rows {
			t.Fatalf("%s: got %d rows (%v), want %d", tc.query, len(res.Rows), res.Rows, tc.rows)
		}
		if tc.names != nil {
			seen := map[string]bool{}
			for _, row := range res.Rows {
				var name string
				for _, v := range row {
					name, _ = v.(string)
				}
				seen[name] = true
			}
			for name := range tc.names {
				if !seen[name] {
					t.Fatalf("%s: missing %q in %v", tc.query, name, seen)
				}
			}
		}
	}
}
