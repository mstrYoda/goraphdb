package graphdb

import (
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// Metrics holds operational counters for the database.
// All fields are atomic — safe for concurrent reads/writes with zero contention.
// The struct is intentionally dependency-free; Prometheus exposition format is
// generated manually so the core library doesn't pull in prometheus/client_golang.
type Metrics struct {
	// Query counters
	QueriesTotal    Counter       // all Cypher executions (Cypher + CypherStream + prepared)
	SlowQueries     atomic.Uint64 // queries exceeding SlowQueryThreshold
	QueryErrorTotal atomic.Uint64 // queries that returned an error

	QueryDurationMax atomic.Int64 // slowest query so far, in microseconds

	// Node/Edge write counters
	NodesCreated atomic.Uint64
	NodesDeleted atomic.Uint64
	EdgesCreated atomic.Uint64
	EdgesDeleted atomic.Uint64

	// Index counters
	IndexLookups atomic.Uint64

	// Bloom filter counters
	BloomNegatives atomic.Uint64 // HasEdge() calls avoided by bloom filter (true negatives)

	ParseErrors     atomic.Uint64 // statements that did not parse
	CommittedWrites atomic.Uint64 // write operations made durable; several share a commit

	reads, writes  histogram // finished Cypher statements
	commit         histogram // bbolt transactions, including the sync
	logSync        histogram // the sync inside a durable commit
	checkpoint     histogram // background syncs of the database file
	checkpointWait histogram // commits that had to wait for one
	raftApply      histogram // batches applied by the Raft state machine

	// Internal reference to DB for pulling live gauges
	db *DB
}

// recordQuery counts one finished statement.
func (m *Metrics) recordQuery(kind QueryKind, d time.Duration, failed bool) {
	m.QueriesTotal.Add(1)
	if kind == QueryWrite {
		m.writes.observe(d)
	} else {
		m.reads.observe(d)
	}
	raiseMax(&m.QueryDurationMax, d.Microseconds())
	if failed {
		m.QueryErrorTotal.Add(1)
	}
}

func (m *Metrics) observeStorage(op bolt.ObserveOp, d time.Duration) {
	switch op {
	case bolt.ObserveSync:
		m.logSync.observe(d)
	case bolt.ObserveCheckpoint:
		m.checkpoint.observe(d)
	case bolt.ObserveCheckpointWait:
		m.checkpointWait.observe(d)
	}
}

// Histograms is a copy of all latency histograms.
type Histograms struct {
	Reads, Writes, Commit, LogSync, Checkpoint, CheckpointWait, RaftApply HistogramSnapshot
}

// Histograms returns a copy of all latency histograms.
func (m *Metrics) Histograms() Histograms {
	return Histograms{
		Reads: m.reads.snapshot(), Writes: m.writes.snapshot(), Commit: m.commit.snapshot(), LogSync: m.logSync.snapshot(),
		Checkpoint: m.checkpoint.snapshot(), CheckpointWait: m.checkpointWait.snapshot(), RaftApply: m.raftApply.snapshot(),
	}
}

// NodeCache returns how many node cache lookups hit and missed.
func (m *Metrics) NodeCache() (hits, misses uint64) { return m.db.ncache.HitsMisses() }

// StorageStats describes the database files.
type StorageStats struct {
	FileBytes int64 `json:"file_bytes"`
	LogBytes  int64 `json:"log_bytes"`  // page logs of durable commits
	FreeBytes int64 `json:"free_bytes"` // inside the file, reused by new data; Compact returns them to the system
	OpenReads int   `json:"open_reads"` // read transactions; an old one keeps space from being reused
}

// StorageStats returns the state of the database files.
func (db *DB) StorageStats() StorageStats {
	var out StorageStats
	for _, s := range db.shards {
		if n, err := s.fileSize(); err == nil {
			out.FileBytes += n
		}
		for _, l := range []string{"-log0", "-log1"} {
			if fi, err := os.Stat(s.path + l); err == nil {
				out.LogBytes += fi.Size()
			}
		}
		if b := s.bdb(); b != nil {
			st := b.Stats()
			out.FreeBytes += int64(st.FreePageN+st.PendingPageN) * int64(s.pageSize)
			out.OpenReads += st.OpenTxN
		}
	}
	return out
}

// newMetrics creates a Metrics instance bound to the given DB.
func newMetrics(db *DB) *Metrics {
	return &Metrics{db: db}
}

// LatencySummary condenses a histogram, in milliseconds.
type LatencySummary struct {
	Count uint64  `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
}

// Summary returns count, mean and the usual quantiles.
func (s HistogramSnapshot) Summary() LatencySummary {
	return LatencySummary{Count: s.Count, Mean: s.MeanMs(), P50: s.Quantile(.5), P95: s.Quantile(.95), P99: s.Quantile(.99)}
}

func (h Histograms) summary() map[string]LatencySummary {
	return map[string]LatencySummary{
		"read": h.Reads.Summary(), "write": h.Writes.Summary(), "commit": h.Commit.Summary(), "log_sync": h.LogSync.Summary(),
		"checkpoint": h.Checkpoint.Summary(), "checkpoint_wait": h.CheckpointWait.Summary(), "raft_apply": h.RaftApply.Summary(),
	}
}

// Snapshot returns a point-in-time copy of all metrics as a map.
func (m *Metrics) Snapshot() map[string]any {
	h := m.Histograms()
	cs := m.db.cache.stats()
	nodeHits, nodeMisses := m.db.ncache.HitsMisses()
	snap := map[string]any{
		"parse_errors_total":      m.ParseErrors.Load(),
		"reads_total":             h.Reads.Count,
		"writes_total":            h.Writes.Count,
		"latency":                 h.summary(),
		"commits_total":           h.Commit.Count,
		"committed_writes_total":  m.CommittedWrites.Load(),
		"node_cache_hits_total":   nodeHits,
		"node_cache_misses_total": nodeMisses,
		"storage":                 m.db.StorageStats(),

		"queries_total":         m.QueriesTotal.Load(),
		"slow_queries_total":    m.SlowQueries.Load(),
		"query_errors_total":    m.QueryErrorTotal.Load(),
		"query_duration_sum_us": h.Reads.SumUs + h.Writes.SumUs,
		"query_duration_max_us": m.QueryDurationMax.Load(),
		"cache_hits_total":      cs.Hits,
		"cache_misses_total":    cs.Misses,
		"nodes_created_total":   m.NodesCreated.Load(),
		"nodes_deleted_total":   m.NodesDeleted.Load(),
		"edges_created_total":   m.EdgesCreated.Load(),
		"edges_deleted_total":   m.EdgesDeleted.Load(),
		"index_lookups_total":   m.IndexLookups.Load(),
		"bloom_negatives_total": m.BloomNegatives.Load(),
	}

	// Pull live gauges from DB.
	if m.db != nil {
		snap["node_cache_bytes_used"] = m.db.ncache.TotalBytes()
		snap["node_cache_budget_bytes"] = m.db.ncache.BudgetBytes()
		snap["node_count"] = m.db.NodeCount()
		snap["edge_count"] = m.db.EdgeCount()
		snap["query_cache_entries"] = cs.Entries
		snap["query_cache_capacity"] = cs.Capacity

		if m.db.edgeBloom != nil {
			snap["bloom_filter_bits"] = m.db.edgeBloom.size
			snap["bloom_filter_memory_bytes"] = uint64(len(m.db.edgeBloom.bits)) * 8
		}
	}

	return snap
}

// WritePrometheus writes all metrics in Prometheus text exposition format.
func (m *Metrics) WritePrometheus(w io.Writer) {
	h := m.Histograms()
	cs := m.db.cache.stats()
	// Counters
	pCounter(w, "graphdb_queries_total", "Total number of Cypher query executions", m.QueriesTotal.Load())
	pCounter(w, "graphdb_slow_queries_total", "Total number of slow queries", m.SlowQueries.Load())
	pCounter(w, "graphdb_query_errors_total", "Total number of query errors", m.QueryErrorTotal.Load())
	pCounter(w, "graphdb_query_duration_microseconds_sum", "Cumulative query duration in microseconds", uint64(h.Reads.SumUs+h.Writes.SumUs))
	pCounter(w, "graphdb_cache_hits_total", "Total query cache hits", cs.Hits)
	pCounter(w, "graphdb_cache_misses_total", "Total query cache misses", cs.Misses)
	pCounter(w, "graphdb_nodes_created_total", "Total nodes created", m.NodesCreated.Load())
	pCounter(w, "graphdb_nodes_deleted_total", "Total nodes deleted", m.NodesDeleted.Load())
	pCounter(w, "graphdb_edges_created_total", "Total edges created", m.EdgesCreated.Load())
	pCounter(w, "graphdb_edges_deleted_total", "Total edges deleted", m.EdgesDeleted.Load())
	pCounter(w, "graphdb_index_lookups_total", "Total index lookups", m.IndexLookups.Load())
	pCounter(w, "graphdb_bloom_negatives_total", "HasEdge calls avoided by bloom filter", m.BloomNegatives.Load())

	// Gauges (live values from DB)
	if m.db != nil {
		pGauge(w, "graphdb_node_cache_bytes_used", "Current bytes used by node cache", float64(m.db.ncache.TotalBytes()))
		pGauge(w, "graphdb_node_cache_budget_bytes", "Node cache budget in bytes", float64(m.db.ncache.BudgetBytes()))
		pGauge(w, "graphdb_nodes_current", "Current number of nodes", float64(m.db.NodeCount()))
		pGauge(w, "graphdb_edges_current", "Current number of edges", float64(m.db.EdgeCount()))

		pGauge(w, "graphdb_query_cache_entries", "Current query cache entries", float64(cs.Entries))
		pGauge(w, "graphdb_query_cache_capacity", "Query cache max capacity", float64(cs.Capacity))
	}

	pGauge(w, "graphdb_query_duration_microseconds_max", "Maximum observed query duration in microseconds", float64(m.QueryDurationMax.Load()))

	pHead(w, "graphdb_query_duration_seconds", "Duration of Cypher statements", "histogram")
	h.Reads.WritePrometheus(w, "graphdb_query_duration_seconds", `kind="read"`)
	h.Writes.WritePrometheus(w, "graphdb_query_duration_seconds", `kind="write"`)
	for _, x := range []struct {
		name, help string
		h          HistogramSnapshot
	}{
		{"graphdb_commit_duration_seconds", "Duration of storage commits, including the sync", h.Commit},
		{"graphdb_log_sync_duration_seconds", "Duration of the sync that makes a commit durable", h.LogSync},
		{"graphdb_checkpoint_duration_seconds", "Duration of background syncs of the database file", h.Checkpoint},
		{"graphdb_checkpoint_wait_seconds", "Time commits waited for a checkpoint", h.CheckpointWait},
		{"graphdb_raft_apply_duration_seconds", "Duration of applying a batch of Raft log entries", h.RaftApply},
	} {
		pHead(w, x.name, x.help, "histogram")
		x.h.WritePrometheus(w, x.name, "")
	}
	pCounter(w, "graphdb_parse_errors_total", "Statements that did not parse", m.ParseErrors.Load())
	pCounter(w, "graphdb_committed_writes_total", "Write operations committed; several can share a commit", m.CommittedWrites.Load())
	hits, misses := m.db.ncache.HitsMisses()
	pCounter(w, "graphdb_node_cache_hits_total", "Node cache hits", hits)
	pCounter(w, "graphdb_node_cache_misses_total", "Node cache misses", misses)
	st := m.db.StorageStats()
	pGauge(w, "graphdb_storage_file_bytes", "Size of the database files", float64(st.FileBytes))
	pGauge(w, "graphdb_storage_log_bytes", "Size of the page logs", float64(st.LogBytes))
	pGauge(w, "graphdb_storage_free_bytes", "Unused space inside the database files", float64(st.FreeBytes))
	pGauge(w, "graphdb_storage_open_reads", "Open read transactions", float64(st.OpenReads))
}

// ---------------------------------------------------------------------------
// Prometheus text format helpers
// ---------------------------------------------------------------------------

func pHead(w io.Writer, name, help, typ string) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

func pCounter(w io.Writer, name, help string, val uint64) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, val)
}

func pGauge(w io.Writer, name, help string, val float64) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", name, help, name, name, val)
}
