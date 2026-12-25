package graphdb

import (
	"context"
	"fmt"
)

// DefaultBatchSize is used by streaming import helpers when batchSize <= 0.
const DefaultBatchSize = 5000

// DefaultEdgeBatchSize is used by StreamEdges when batchSize <= 0 and the
// database is not replicated. Edges point to nodes all over the graph, so each
// batch rewrites many of the pages with incoming edges, whatever its size: 5M
// edges take 90 s in batches of 5,000 and 16 s in batches of 100,000. A
// replicated batch is one message to the other nodes and stays small.
const DefaultEdgeBatchSize = 100_000

// StreamNodes imports nodes sharing the same labels from a streaming source.
// next is called repeatedly until it returns ok=false; returning an error
// aborts the import. Nodes are committed in batches of batchSize (default
// DefaultBatchSize) via AddNodeBatchWithLabels, so each batch is atomic and
// maintains all indexes/unique constraints. onBatch, when non-nil, receives
// the committed node IDs of every batch (for example to wire edges later)
// without retaining all properties in memory.
//
// It returns the total number of imported nodes.
func (db *DB) StreamNodes(
	ctx context.Context,
	labels []string,
	batchSize int,
	next func() (Props, bool, error),
	onBatch func([]NodeID) error,
) (int, error) {
	if db.isClosed() {
		return 0, fmt.Errorf("graphdb: database is closed")
	}
	if next == nil {
		return 0, fmt.Errorf("graphdb: StreamNodes requires a next callback")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}

	pending := make([]Props, 0, batchSize)
	total := 0
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		ids, err := db.AddNodeBatchWithLabels(labels, pending)
		if err != nil {
			return err
		}
		total += len(ids)
		if onBatch != nil {
			if err := onBatch(ids); err != nil {
				return err
			}
		}
		pending = pending[:0]
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		props, ok, err := next()
		if err != nil {
			return total, err
		}
		if !ok {
			break
		}
		pending = append(pending, props)
		if len(pending) >= batchSize {
			if err := flush(); err != nil {
				return total, err
			}
		}
	}
	if err := flush(); err != nil {
		return total, err
	}
	return total, nil
}

// StreamEdges imports edges from a streaming source in atomic batches of
// batchSize (0 = DefaultEdgeBatchSize, or DefaultBatchSize if the database is
// replicated) via AddEdgeBatch. onBatch receives the
// committed edge IDs for each batch when non-nil. It returns the total number
// of imported edges.
func (db *DB) StreamEdges(
	ctx context.Context,
	batchSize int,
	next func() (Edge, bool, error),
	onBatch func([]EdgeID) error,
) (int, error) {
	if db.isClosed() {
		return 0, fmt.Errorf("graphdb: database is closed")
	}
	if next == nil {
		return 0, fmt.Errorf("graphdb: StreamEdges requires a next callback")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if batchSize <= 0 {
		batchSize = DefaultEdgeBatchSize
		if db.wal != nil || db.RaftMode() {
			batchSize = DefaultBatchSize
		}
	}

	pending := make([]Edge, 0, batchSize)
	total := 0
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		ids, err := db.AddEdgeBatch(pending)
		if err != nil {
			return err
		}
		total += len(ids)
		if onBatch != nil {
			if err := onBatch(ids); err != nil {
				return err
			}
		}
		pending = pending[:0]
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		edge, ok, err := next()
		if err != nil {
			return total, err
		}
		if !ok {
			break
		}
		pending = append(pending, edge)
		if len(pending) >= batchSize {
			if err := flush(); err != nil {
				return total, err
			}
		}
	}
	if err := flush(); err != nil {
		return total, err
	}
	return total, nil
}
