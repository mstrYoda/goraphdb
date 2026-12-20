package server

import (
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

func TestAppendJSONCompatibility(t *testing.T) {
	cases := []any{
		nil, true, false,
		"plain", "quote\"slash\\line\n\t<>&", "unicode ☃", int(-7), int64(42), uint64(99),
		3.5, map[string]any{"b": 2, "a": "x"}, []any{1, "two", nil},
	}
	for _, v := range cases {
		got, err := appendJSONValue(nil, v)
		if err != nil {
			t.Fatalf("appendJSONValue(%#v): %v", v, err)
		}
		var a, b any
		if err := json.Unmarshal(got, &a); err != nil {
			t.Fatalf("invalid JSON %q for %#v: %v", got, v, err)
		}
		want, _ := json.Marshal(v)
		_ = json.Unmarshal(want, &b)
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("appendJSONValue(%#v) = %s, want %s", v, got, want)
		}
	}
}

func TestWriteCypherResultFastJSON(t *testing.T) {
	s := &Server{}
	res := &graphdb.CypherResult{
		Columns: []string{"p.name"},
		Rows:    []map[string]any{{"p.name": "Alice"}, {"p.name": "Bob"}},
	}
	req := httptest.NewRequest("POST", "/api/cypher", strings.NewReader(`{"query":"x"}`))
	w := httptest.NewRecorder()
	s.writeCypherResult(w, req, res, 1500*time.Microsecond)
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content type = %q", ct)
	}
	var decoded map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode response: %v (%s)", err, w.Body.String())
	}
	if decoded["rowCount"].(float64) != 2 {
		t.Fatalf("rowCount = %v", decoded["rowCount"])
	}
	if _, ok := decoded["graph"]; ok {
		t.Fatalf("graph unexpectedly present: %v", decoded["graph"])
	}
	rows := decoded["rows"].([]any)
	if rows[0].(map[string]any)["p.name"] != "Alice" {
		t.Fatalf("rows = %v", rows)
	}
}
