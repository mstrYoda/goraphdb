package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	graphdb "github.com/mstrYoda/goraphdb"
)

type cypherReply struct {
	Rows    []map[string]any `json:"rows"`
	Results []struct {
		Rows []map[string]any `json:"rows"`
	} `json:"results"`
	StmtID string `json:"stmt_id"`
	Error  string `json:"error"`
}

func paramServer(t *testing.T) (*graphdb.DB, func(path, body string) (int, cypherReply)) {
	t.Helper()
	db, err := graphdb.Open(t.TempDir(), graphdb.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s := New(db, "")
	return db, func(path, body string) (int, cypherReply) {
		t.Helper()
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		var out cypherReply
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s: %v: %s", path, err, rec.Body)
		}
		return rec.Code, out
	}
}

func TestHTTPParams(t *testing.T) {
	db, post := paramServer(t)
	ok := func(path, body string) cypherReply {
		t.Helper()
		code, out := post(path, body)
		if code != 200 {
			t.Fatalf("%s %s: %d %s", path, body, code, out.Error)
		}
		return out
	}

	out := ok("/api/cypher", `{"query":"CREATE (p:Person {name: $n, id: $id, score: $s}) RETURN p.name","params":{"n":"Ann","id":9007199254740993,"s":1.5}}`)
	if len(out.Rows) != 1 || out.Rows[0]["p.name"] != "Ann" {
		t.Fatalf("CREATE rows = %v", out.Rows)
	}
	// Integers stay integers, including those a float64 cannot represent.
	res, err := db.Cypher(t.Context(), `MATCH (p:Person {name: "Ann"}) RETURN p.id, p.score`)
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("stored: %v %v", res, err)
	}
	if res.Rows[0]["p.id"] != int64(9007199254740993) || res.Rows[0]["p.score"] != 1.5 {
		t.Fatalf("stored = %#v", res.Rows[0])
	}
	if out := ok("/api/cypher", `{"params":{"id":9007199254740993},"query":"MATCH (p:Person {id: $id}) RETURN p.name"}`); len(out.Rows) != 1 {
		t.Fatalf("lookup by integer id = %v", out.Rows)
	}

	stmt := ok("/api/cypher/prepare", `{"query":"MATCH (p:Person {name: $n}) SET p.age = $v RETURN p.age"}`)
	ok("/api/cypher/execute", `{"stmt_id":"`+stmt.StmtID+`","params":{"n":"Ann","v":33}}`)
	if out := ok("/api/cypher", `{"query":"MATCH (p:Person {name: \"Ann\"}) RETURN p.age"}`); out.Rows[0]["p.age"] != 33.0 {
		t.Fatalf("prepared SET not stored: %v", out.Rows)
	}
	stmt = ok("/api/cypher/prepare", `{"query":"MERGE (p:Person {name: $n}) ON MATCH SET p.age = $v RETURN p.age"}`)
	if out := ok("/api/cypher/execute", `{"stmt_id":"`+stmt.StmtID+`","params":{"n":"Ann","v":34}}`); out.Rows[0]["p.age"] != 34.0 {
		t.Fatalf("prepared MERGE = %v", out.Rows)
	}

	out = ok("/api/cypher/batch", `{"queries":["CREATE (p:Person {name: $n})","MATCH (p:Person) RETURN count(p)"],"params":[{"n":"Bea"},null]}`)
	if len(out.Results) != 2 {
		t.Fatalf("batch = %v", out)
	}
	if out := ok("/api/cypher", `{"query":"MATCH (p:Person {name: $n}) RETURN p.name","params":{"n":"Bea"}}`); len(out.Rows) != 1 {
		t.Fatalf("batch CREATE not stored")
	}
}

func TestHTTPParams_Errors(t *testing.T) {
	db, post := paramServer(t)
	for _, c := range [][2]string{
		{"/api/cypher", `{"query":"CREATE (p:Person {name: $n})"}`},
		{"/api/cypher", `{"query":"CREATE (p:Person {name: $n})","params":{}}`},
		{"/api/cypher", `{"query":"CREATE (p:Person {name: $n})","params":null}`},
		{"/api/cypher", `{"query":"CREATE (p:Person {name: $n})","params":{"m":1}}`},
		{"/api/cypher", `{"query":"CREATE (p:Person {name: $n})","params":[1]}`},
		{"/api/cypher/batch", `{"queries":["CREATE (p:Person {name: $n})"]}`},
		{"/api/cypher/batch", `{"queries":["CREATE (p:Person {name: $n})"],"params":[{"n":"a"},{"n":"b"}]}`},
		{"/api/cypher/stream", `{"query":"MATCH (p:Person) SET p.x = 1 RETURN p.x"}`},
	} {
		code, out := post(c[0], c[1])
		if code != 400 || out.Error == "" {
			t.Errorf("%s %s: %d %q, want 400 with an error", c[0], c[1], code, out.Error)
		}
		if strings.Contains(out.Error, "goroutine") {
			t.Errorf("%s leaks a stack trace", c[1])
		}
	}
	if n := db.NodeCount(); n != 0 {
		t.Errorf("rejected requests created %d nodes", n)
	}
}

func TestPanicErrorHidesStackTrace(t *testing.T) {
	rec := httptest.NewRecorder()
	writeQueryError(rec, fmt.Errorf("%w: boom\n\ngoroutine 1 [running]", graphdb.ErrQueryPanic))
	if rec.Code != 500 || strings.Contains(rec.Body.String(), "goroutine") {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}
