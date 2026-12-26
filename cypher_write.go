package graphdb

import (
	"context"
	"fmt"
	"time"
)

// CypherCreateResult holds the result of a CREATE query execution.
type CypherCreateResult struct {
	Columns []string         // column names if RETURN was specified
	Rows    []map[string]any // projected rows if RETURN was specified
	Stats   CreateStats      // mutation statistics
}

// CreateStats tracks what was created by a CREATE statement.
type CreateStats struct {
	NodesCreated int `json:"nodes_created"`
	EdgesCreated int `json:"edges_created"`
	LabelsSet    int `json:"labels_set"`
	PropsSet     int `json:"props_set"`
}

// CypherCreate executes a CREATE Cypher query string.
// Accepts a context.Context for timeout/cancellation.
// Returns the result with creation statistics and optional RETURN data.
func (db *DB) CypherCreate(ctx context.Context, query string) (*CypherCreateResult, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}

	return safeExecuteResult(func() (*CypherCreateResult, error) {
		parsed, err := db.parseCached(query)
		if err != nil {
			return nil, err
		}
		if parsed.full == nil || !parsed.full.creates {
			return nil, fmt.Errorf("cypher exec: expected a CREATE query")
		}
		if parsed.explainOnly() {
			return &CypherCreateResult{}, nil
		}
		start := time.Now()
		result := &CypherCreateResult{}
		res, err := db.runStatementStats(ctx, parsed.full, nil, &result.Stats)
		if err == nil {
			result.Columns, result.Rows = res.Columns, res.Rows
		}
		db.observeQuery(ctx, query, parsed, start, len(result.Rows), err)
		if err != nil {
			return nil, err
		}
		return result, err
	})
}
