package graphdb

import (
	"context"
	"errors"
	"fmt"
)

type sharedCypherBatchKey struct{}

type sharedBatchCypherWriter struct {
	b *batchCypherWriter
}

func (w sharedBatchCypherWriter) addNode(labels []string, props Props) (*Node, error) {
	return w.b.addNode(labels, props)
}
func (w sharedBatchCypherWriter) addEdge(from, to NodeID, label string, props Props) (*Edge, error) {
	return w.b.addEdge(from, to, label, props)
}
func (w sharedBatchCypherWriter) updateNode(id NodeID, props Props) error {
	return w.b.updateNode(id, props)
}
func (w sharedBatchCypherWriter) updateEdge(id EdgeID, props Props) error {
	return w.b.updateEdge(id, props)
}
func (w sharedBatchCypherWriter) addLabels(id NodeID, labels []string) error {
	return w.b.addLabels(id, labels)
}
func (w sharedBatchCypherWriter) removeLabels(id NodeID, labels []string) error {
	return w.b.removeLabels(id, labels)
}
func (w sharedBatchCypherWriter) setVector(id NodeID, property string, v Vector) error {
	return w.b.setVector(id, property, v)
}
func (w sharedBatchCypherWriter) deleteNode(id NodeID) error { return w.b.deleteNode(id) }
func (w sharedBatchCypherWriter) deleteEdge(id EdgeID) error { return w.b.deleteEdge(id) }
func (w sharedBatchCypherWriter) commit() error              { return nil }

// CypherBatch executes multiple Cypher statements in one logical batch.
//
// On a standalone single-shard database all mutations from all statements are
// buffered and committed atomically in ONE bbolt transaction (one fsync for
// create-node tests / batched workloads). If any statement fails, nothing is
// committed. Statements execute against the state at the start of the batch
// (later statements do not see earlier buffered writes); writes are published
// and visible only after the batch commits.
//
// In Raft and multi-shard/WAL modes, statements execute sequentially through
// Cypher as a backward-compatible fallback.
func (db *DB) CypherBatch(ctx context.Context, queries []string) ([]*CypherResult, error) {
	return db.CypherBatchWithParams(ctx, queries, nil)
}

// CypherBatchWithParams is CypherBatch with parameters: params[i] belongs to
// queries[i]. params may be nil if no statement uses parameters.
func (db *DB) CypherBatchWithParams(ctx context.Context, queries []string, params []map[string]any) ([]*CypherResult, error) {
	if params == nil {
		params = make([]map[string]any, len(queries))
	}
	if len(params) != len(queries) {
		return nil, fmt.Errorf("graphdb: batch has %d queries but %d parameter sets", len(queries), len(params))
	}
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	if len(queries) == 0 {
		return []*CypherResult{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if db.RaftMode() || len(db.shards) != 1 || db.wal != nil {
		results := make([]*CypherResult, 0, len(queries))
		for i, query := range queries {
			res, err := db.CypherWithParams(ctx, query, params[i])
			if err != nil {
				return nil, err
			}
			results = append(results, res)
		}
		return results, nil
	}

	merges := false
	for _, query := range queries {
		parsed, err := db.parseCached(query)
		if err != nil {
			return nil, err
		}
		merges = merges || parsed.full != nil && parsed.full.merges
	}
	if !merges {
		return db.cypherBatchOnce(ctx, queries, params)
	}
	db.mergeLocks.batch.Lock()
	defer db.mergeLocks.batch.Unlock()
	for attempt := 1; ; attempt++ {
		results, err := db.cypherBatchOnce(ctx, queries, params)
		// Nothing was written. A node that a MERGE did not find may exist now.
		if errors.Is(err, ErrUniqueConstraintViolation) && attempt < mergeAttempts && ctx.Err() == nil {
			continue
		}
		return results, err
	}
}

func (db *DB) cypherBatchOnce(ctx context.Context, queries []string, params []map[string]any) ([]*CypherResult, error) {
	batch := db.newBatchCypherWriter(ctx)
	batchCtx := context.WithValue(ctx, sharedCypherBatchKey{}, batch)
	results := make([]*CypherResult, 0, len(queries))
	for i, query := range queries {
		res, err := db.CypherWithParams(batchCtx, query, params[i])
		if err != nil {
			return nil, err
		}
		results = append(results, res)
	}
	if err := batch.commit(); err != nil {
		return nil, err
	}
	return results, nil
}
