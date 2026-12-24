package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	graphdb "github.com/mstrYoda/goraphdb"
)

// Writes without RETURN and queries with LIMIT 0 answer with empty arrays,
// never null, on every Cypher endpoint.
func TestHTTPEmptyResults(t *testing.T) {
	db, err := graphdb.Open(t.TempDir(), graphdb.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := New(db, "")
	post := func(path, body string) string {
		t.Helper()
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		if rec.Code != 200 {
			t.Fatalf("%s %s: %d %s", path, body, rec.Code, rec.Body)
		}
		return rec.Body.String()
	}
	const none = `"columns":[],"rows":[],"rowCount":0`
	for _, q := range []string{
		`CREATE (n:Person {name: 'A', age: 1})`,
		`MATCH (n:Person {name: 'A'}) SET n.age = 3`,
		`MERGE (n:Person {name: 'A'}) ON MATCH SET n.seen = true`,
	} {
		if out := post("/api/cypher", `{"query":"`+q+`"}`); !strings.Contains(out, none) {
			t.Errorf("%s: %s", q, out)
		}
	}
	res, err := db.Cypher(context.Background(), `MATCH (n:Person) WHERE n.age = 3 AND n.seen = true RETURN n.name`)
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("writes not stored: %v %v", res, err)
	}

	limit := post("/api/cypher", `{"query":"MATCH (n:Person) RETURN n.name LIMIT $l","params":{"l":0}}`)
	if !strings.Contains(limit, `"columns":["n.name"],"rows":[],"rowCount":0`) {
		t.Errorf("LIMIT 0: %s", limit)
	}

	batch := post("/api/cypher/batch", `{"queries":["MATCH (n:Person) SET n.age = 4","MATCH (n:Person) DELETE n"]}`)
	if strings.Count(batch, none) != 2 {
		t.Errorf("batch: %s", batch)
	}
	if n := db.NodeCount(); n != 0 {
		t.Errorf("%d nodes left after DELETE", n)
	}
}
