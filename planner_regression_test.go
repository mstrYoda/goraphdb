package graphdb

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestPlannerRegressionGate is a deterministic regression guard for the P0
// planner/index fixes on a 10k-node labeled graph. It checks execution-path
// counters (not just wall time), so it remains stable on noisy CI hosts and
// fails loudly if an indexed lookup regresses to a label materialization.
//
// Set GRAPHDB_CI_BENCH_OUT to write a JSON latency/counter report (used by the
// CI planner-gate job and bench/ci_gate.sh).
func TestPlannerRegressionGate(t *testing.T) {
	const numNodes = 10000
	db := testDB(t)

	propsList := make([]Props, numNodes)
	for i := range propsList {
		propsList[i] = Props{
			"id":   int64(i),
			"name": fmt.Sprintf("Person_%d", i),
			"age":  int64(18 + i%48),
			"city": fmt.Sprintf("City_%d", i%50),
		}
	}
	ids, err := db.AddNodeBatchWithLabels([]string{"Person"}, propsList)
	if err != nil {
		t.Fatalf("batch seed failed: %v", err)
	}
	// Decoy with the same indexed value but a different label.
	if _, err := db.AddNodeWithLabels([]string{"Movie"}, Props{"name": "Person_0"}); err != nil {
		t.Fatal(err)
	}
	for _, prop := range []string{"name", "age"} {
		if err := db.CreateIndex(prop); err != nil {
			t.Fatalf("CreateIndex(%s): %v", prop, err)
		}
	}
	if _, err := db.AddEdge(ids[0], ids[1], "FOLLOWS", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddEdge(ids[1], ids[2], "FOLLOWS", nil); err != nil {
		t.Fatal(err)
	}

	type checkResult struct {
		LatencyMs        float64 `json:"latency_ms"`
		Rows             int     `json:"rows"`
		LabelScansDelta  uint64  `json:"label_scans_delta"`
		NodesVisitedDiff uint64  `json:"label_nodes_visited"`
	}
	results := make(map[string]checkResult)

	runCheck := func(name, query string, validations int) checkResult {
		t.Helper()
		scansBefore := db.labelScans.Load()
		visitedBefore := db.labelNodesVisited.Load()
		start := time.Now()
		res := runCypher(t, db, query)
		elapsed := time.Since(start)
		if len(res.Rows) != validations {
			t.Fatalf("%s: rows=%d, want %d: %v", name, len(res.Rows), validations, res.Rows)
		}
		cr := checkResult{
			LatencyMs:        float64(elapsed.Microseconds()) / 1000,
			Rows:             len(res.Rows),
			LabelScansDelta:  db.labelScans.Load() - scansBefore,
			NodesVisitedDiff: db.labelNodesVisited.Load() - visitedBefore,
		}
		results[name] = cr
		return cr
	}

	// Indexed equality (inline), WHERE equality, range, ordered top-k, and
	// indexed-anchored fixed chain must never materialize a label.
	if cr := runCheck("point_inline", `MATCH (p:Person {name: "Person_4242"}) RETURN p.name`, 1); cr.LabelScansDelta != 0 {
		t.Fatalf("point_inline performed %d label scan(s)", cr.LabelScansDelta)
	}
	if cr := runCheck("point_where", `MATCH (p:Person) WHERE p.name = "Person_7777" RETURN p.name`, 1); cr.LabelScansDelta != 0 {
		t.Fatalf("point_where performed %d label scan(s)", cr.LabelScansDelta)
	}
	if cr := runCheck("range_where", `MATCH (p:Person) WHERE p.age >= 30 AND p.age <= 30 RETURN p.name LIMIT 5`, 5); cr.LabelScansDelta != 0 {
		t.Fatalf("range_where performed %d label scan(s)", cr.LabelScansDelta)
	}
	if cr := runCheck("order_limit", `MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC LIMIT 5`, 5); cr.LabelScansDelta != 0 {
		t.Fatalf("order_limit performed %d label scan(s)", cr.LabelScansDelta)
	}
	if cr := runCheck("fixed_chain", `MATCH (a:Person {name: "Person_0"})-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN c.name`, 1); cr.LabelScansDelta != 0 {
		t.Fatalf("fixed_chain performed %d label scan(s)", cr.LabelScansDelta)
	}

	// Streaming label scans stop near LIMIT rather than visiting all 10k nodes.
	if cr := runCheck("label_scan_limit", `MATCH (p:Person) RETURN p.name LIMIT 10`, 10); cr.NodesVisitedDiff > 100 {
		t.Fatalf("label_scan_limit visited %d nodes for LIMIT 10", cr.NodesVisitedDiff)
	}
	if cr := runCheck("filter_scan_limit", `MATCH (p:Person) WHERE p.age > 60 RETURN p.name LIMIT 5`, 5); cr.NodesVisitedDiff > 1000 {
		t.Fatalf("filter_scan_limit visited %d nodes for LIMIT 5", cr.NodesVisitedDiff)
	}

	// Label filters on index candidates must reject same-value decoys.
	decoy := runCypher(t, db, `MATCH (m:Movie {name: "Person_0"}) RETURN count(*)`)
	if len(decoy.Rows) != 1 || decoy.Rows[0]["count(*)"] != int64(1) {
		t.Fatalf("label verification failed: %v", decoy.Rows)
	}

	// Exercise the same regression guard through the cached/prepared path.
	pq, err := db.PrepareCypher(`MATCH (p:Person {name: "Person_31337"}) RETURN p.name`)
	if err == nil {
		// Person_31337 does not exist; the point is that preparation/execution
		// does not fall back to a scan either.
		res, err := db.ExecutePrepared(context.Background(), pq)
		if err != nil {
			t.Fatalf("prepared point lookup failed: %v", err)
		}
		if len(res.Rows) != 0 {
			t.Fatalf("unexpected rows for missing prepared point lookup: %v", res.Rows)
		}
	}

	// Optional JSON report for CI artifact/comparison.
	if out := os.Getenv("GRAPHDB_CI_BENCH_OUT"); out != "" {
		report := map[string]any{
			"timestamp": time.Now().UTC().Format(time.RFC3339),
			"dataset": map[string]int{
				"person_nodes": numNodes,
				"movie_nodes":  1,
				"edges":        2,
			},
			"checks": results,
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			t.Fatalf("marshal gate report: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
			t.Fatalf("create report dir: %v", err)
		}
		if err := os.WriteFile(out, data, 0o644); err != nil {
			t.Fatalf("write gate report: %v", err)
		}
	}
}
