package graphdb

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
)

func benchBatchDB(b *testing.B) *DB {
	b.Helper()
	db, err := Open(filepath.Join(b.TempDir(), "bench"), Options{
		ShardCount: 1,
		NoSync:     true,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	return db
}

// BenchmarkCypherBatchWrites measures multi-statement Cypher batches versus
// executing the same statements one at a time. Both use the offline NoSync
// profile so the measurement isolates batching/transaction coordination cost.
func BenchmarkCypherBatchWrites(b *testing.B) {
	const batchSize = 16
	queries := make([]string, batchSize)
	for i := range queries {
		queries[i] = fmt.Sprintf(`CREATE (n:BatchBench {i: %d}) RETURN n.i`, i)
	}

	b.Run("single", func(b *testing.B) {
		db := benchBatchDB(b)
		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, q := range queries {
				if _, err := db.Cypher(ctx, q); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("batch", func(b *testing.B) {
		db := benchBatchDB(b)
		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := db.CypherBatch(ctx, queries); err != nil {
				b.Fatal(err)
			}
		}
	})
}
