package goraphdb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAuthErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer weak" {
			w.WriteHeader(403)
		} else {
			w.WriteHeader(401)
		}
	}))
	defer srv.Close()
	if _, err := New(srv.URL).Query(context.Background(), "RETURN 1"); !IsUnauthorized(err) || IsForbidden(err) {
		t.Fatal(err)
	}
	if _, err := New(srv.URL, WithBearerToken("weak")).Query(context.Background(), "RETURN 1"); !IsForbidden(err) {
		t.Fatal(err)
	}
}
