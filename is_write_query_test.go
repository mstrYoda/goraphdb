package graphdb

import "testing"

func TestIsWriteQuery(t *testing.T) {
	db := testDB(t)
	for q, want := range map[string]bool{
		"MATCH (n) RETURN n":                     false,
		"MATCH (n {name: 'CREATE'}) RETURN n":    false,
		"EXPLAIN CREATE (n:X) RETURN n":          false,
		"EXPLAIN MATCH (n) SET n.a = 1 RETURN n": false,
		"MATCH (":                                false,
		"":                                       false,
		"CREATE (n:X {a: $a})":                   true,
		"MERGE (n:X {a: 1}) RETURN n":            true,
		"MATCH (n) SET n.a = 1":                  true,
		"MATCH (n:X) REMOVE n.a":                 true,
		"MATCH (n:X) DETACH DELETE n":            true,
	} {
		before := db.QueryCacheStats()
		if got := db.IsWriteQuery(q); got != want {
			t.Errorf("%q: %v", q, got)
		}
		if db.QueryCacheStats() != before {
			t.Errorf("%q changed the cache statistics", q)
		}
		if _, err := db.PrepareCypher(q); err == nil && db.IsWriteQuery(q) != want {
			t.Errorf("%q: another answer once it is cached", q)
		}
	}
}
