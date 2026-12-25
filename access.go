package graphdb

import (
	"context"
	"errors"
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
