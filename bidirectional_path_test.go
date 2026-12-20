package graphdb

import (
	"context"
	"fmt"
	"testing"
)

func TestShortestPathBidirectionalDirections(t *testing.T) {
	db := testDB(t)
	ids := make([]NodeID, 6)
	for i := range ids {
		id, err := db.AddNodeWithLabels([]string{"N"}, Props{"name": fmt.Sprintf("N%d", i)})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	// Chain 0->1->2->3, plus an alternative branch 0->4->3.
	for _, pair := range [][2]int{{0, 1}, {1, 2}, {2, 3}, {0, 4}, {4, 3}} {
		if _, err := db.AddEdge(ids[pair[0]], ids[pair[1]], "R", nil); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		query string
		want  int64
	}{
		{`MATCH (a:N {name: "N0"}), (b:N {name: "N3"}), p = shortestPath((a)-[:R*..5]->(b)) RETURN length(p)`, 2},
		{`MATCH (a:N {name: "N3"}), (b:N {name: "N0"}), p = shortestPath((a)<-[:R*..5]-(b)) RETURN length(p)`, 2},
		{`MATCH (a:N {name: "N0"}), (b:N {name: "N3"}), p = shortestPath((a)-[:R*..5]-(b)) RETURN length(p)`, 2},
		{`MATCH (a:N {name: "N1"}), (b:N {name: "N3"}), p = shortestPath((a)-[:R*..5]->(b)) RETURN length(p)`, 2},
		{`MATCH (a:N {name: "N0"}), (b:N {name: "N3"}), p = shortestPath((a)-[:R*..1]->(b)) RETURN length(p)`, 0},
	}
	for _, tc := range cases {
		res, err := db.Cypher(context.Background(), tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		if tc.want == 0 {
			if len(res.Rows) != 0 {
				t.Fatalf("%s: got %v, want no path", tc.query, res.Rows)
			}
			continue
		}
		if len(res.Rows) != 1 || res.Rows[0]["length(p)"] != tc.want {
			t.Fatalf("%s: got %v, want length %d", tc.query, res.Rows, tc.want)
		}
	}
	// Full path materialization must still include decoded nodes/edges.
	res, err := db.Cypher(context.Background(),
		`MATCH (a:N {name: "N0"}), (b:N {name: "N3"}), p = shortestPath((a)-[:R*..5]->(b)) RETURN p`)
	if err != nil {
		t.Fatal(err)
	}
	path, ok := res.Rows[0]["p"].(*PathValue)
	if !ok || len(path.Nodes) != 3 || len(path.Edges) != 2 || path.Nodes[0].Props["name"] != "N0" {
		t.Fatalf("full path = %#v", res.Rows[0]["p"])
	}
}
