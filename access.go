package graphdb

import (
	"context"
	"errors"
	"time"
)

// ErrWriteNotAllowed is returned for a write query whose context was marked
// with WithReadOnly.
var ErrWriteNotAllowed = errors.New("graphdb: this caller may only read")

type readOnlyKey struct{}

// WithReadOnly returns a context whose Cypher queries may only read. A query
// that writes fails with ErrWriteNotAllowed before it changes anything.
func WithReadOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, readOnlyKey{}, true)
}

// IsReadOnly reports whether ctx was marked with WithReadOnly.
func IsReadOnly(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	ro, _ := ctx.Value(readOnlyKey{}).(bool)
	return ro
}

// IsWriteQuery reports whether executing the Cypher query would change data.
// It is false for EXPLAIN and for a query that cannot be parsed.
func (db *DB) IsWriteQuery(query string) bool {
	p := db.peekParsed(query)
	return p != nil && p.isWrite() && !p.explainOnly()
}

// TypicalQueryTime returns the median duration of earlier executions of the
// query, with any literals. ok is false if there were too few to tell.
func (db *DB) TypicalQueryTime(query string) (d time.Duration, ok bool) {
	p := db.peekParsed(query)
	if p == nil {
		return 0, false
	}
	db.qstats.mu.RLock()
	st := db.qstats.m[p.shape]
	db.qstats.mu.RUnlock()
	if st == nil {
		return 0, false
	}
	e := st.export()
	return time.Duration(e.P50Ms * float64(time.Millisecond)), e.Calls >= 20
}

// peekParsed returns the parsed query, or nil if it is invalid. Unlike
// parseCached it is not part of an execution, and does not count as one in the
// statistics of the plan cache.
func (db *DB) peekParsed(query string) *parsedCypher {
	if v, ok := db.cache.fast.Load(query); ok {
		return v.(*parsedCypher)
	}
	p, err := safeExecuteResult(func() (*parsedCypher, error) { return parseCypher(query) })
	if err != nil {
		return nil
	}
	return p
}
