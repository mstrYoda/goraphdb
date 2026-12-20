package goraphdb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

func TestQueryBatch(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[{"columns":["a.name"],"rows":[{"a.name":"A"}],"rowCount":1,"execTimeMs":0.1},{"columns":["b.name"],"rows":[{"b.name":"B"}],"rowCount":1,"execTimeMs":0.1}],"rowCount":2,"execTimeMs":0.2}`))
	}))
	defer srv.Close()
	c := New(srv.URL)
	res, err := c.QueryBatch(context.Background(), []string{`CREATE (a:A {name:"A"}) RETURN a.name`, `CREATE (b:B {name:"B"}) RETURN b.name`})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 2 || res[0].Rows[0]["a.name"] != "A" || res[1].Rows[0]["b.name"] != "B" || res[0].RowCount != 1 {
		t.Fatalf("batch result = %+v", res)
	}
	if len(paths) != 1 || paths[0] != "/api/cypher/batch" {
		t.Fatalf("paths = %v", paths)
	}
}

func TestQueryBinaryAndOption(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if r.Header.Get("Accept") != "application/x-msgpack" {
			t.Errorf("Accept = %q, want application/x-msgpack", r.Header.Get("Accept"))
		}
		w.Header().Set("Content-Type", "application/x-msgpack")
		_ = msgpack.NewEncoder(w).Encode(map[string]any{
			"columns":    []string{"p.name"},
			"rows":       []map[string]any{{"p.name": "Alice"}},
			"rowCount":   1,
			"execTimeMs": 0.5,
		})
	}))
	defer srv.Close()

	c := New(srv.URL)
	res, err := c.QueryBinary(context.Background(), `MATCH (p:Person) RETURN p.name`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["p.name"] != "Alice" || res.RowCount != 1 {
		t.Fatalf("QueryBinary result = %+v", res)
	}

	c2 := New(srv.URL, WithBinaryQueries())
	if _, err := c2.Query(context.Background(), `MATCH (p:Person) RETURN p.name`); err != nil {
		t.Fatal(err)
	}
	if len(paths) != 2 || paths[0] != "/api/cypher/binary" || paths[1] != "/api/cypher/binary" {
		t.Fatalf("paths = %v", paths)
	}
}
