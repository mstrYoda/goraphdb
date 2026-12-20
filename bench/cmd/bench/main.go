// Command bench runs the goraphdb-vs-neo4j-vs-age benchmark suite against one
// backend and writes a JSON report.
//
// Supported backends:
//   - goraphdb: HTTP POST /api/cypher
//   - neo4j:    Bolt protocol via the official neo4j-go-driver
//   - age:      PostgreSQL protocol, ag_catalog.cypher(...)
//
// The same logical Cypher query is run against every backend (literal variants
// from a fixed pool so query-plan caches can warm up, exactly as with
// parameterized queries). Latency is measured sequentially; throughput with
// N concurrent workers. Feature-gap queries are run once each.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
)

const graphName = "social"

// ---------------------------------------------------------------------------
// Backends
// ---------------------------------------------------------------------------

type Backend interface {
	Name() string
	Exec(ctx context.Context, cypher string, cols int) (int, error)
	Close()
	Setup(ctx context.Context) error
}

// ---------- goraphdb ----------

type goraphdbBackend struct {
	url    string
	client *http.Client
}

func newGoraphdbBackend(url string) *goraphdbBackend {
	return &goraphdbBackend{url: strings.TrimRight(url, "/"), client: newHTTPClient()}
}

func (b *goraphdbBackend) Name() string { return "goraphdb" }
func (b *goraphdbBackend) Close()       {}
func (b *goraphdbBackend) Setup(context.Context) error {
	return nil // indexes are created by the loader
}

func (b *goraphdbBackend) Exec(ctx context.Context, cypher string, _ int) (int, error) {
	payload, _ := json.Marshal(map[string]string{"query": cypher})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.url+"/api/cypher", bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("http %d: %s", resp.StatusCode, truncate(string(body), 300))
	}
	var out struct {
		Rows     []json.RawMessage `json:"rows"`
		RowCount int               `json:"row_count"`
		Error    string            `json:"error"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, fmt.Errorf("decode: %w (body: %s)", err, truncate(string(body), 200))
	}
	if out.Error != "" {
		return 0, errors.New(out.Error)
	}
	if out.RowCount == 0 && len(out.Rows) > 0 {
		return len(out.Rows), nil
	}
	return out.RowCount, nil
}

// ---------- neo4j ----------

type neo4jBackend struct {
	driver neo4j.DriverWithContext
}

func newNeo4jBackend(ctx context.Context, uri, user, password string, maxConns int) (*neo4jBackend, error) {
	driver, err := neo4j.NewDriverWithContext(uri, neo4j.BasicAuth(user, password, ""), func(c *neo4j.Config) {
		c.MaxConnectionPoolSize = maxConns
	})
	if err != nil {
		return nil, err
	}
	if err := driver.VerifyConnectivity(ctx); err != nil {
		driver.Close(ctx)
		return nil, err
	}
	return &neo4jBackend{driver: driver}, nil
}

func (b *neo4jBackend) Name() string { return "neo4j" }
func (b *neo4jBackend) Close()       { _ = b.driver.Close(context.Background()) }

func (b *neo4jBackend) Setup(ctx context.Context) error {
	stmts := []string{
		`CREATE CONSTRAINT person_name IF NOT EXISTS FOR (p:Person) REQUIRE p.name IS UNIQUE`,
		`CREATE INDEX person_id IF NOT EXISTS FOR (p:Person) ON (p.id)`,
		`CALL db.awaitIndexes(300)`,
	}
	for _, s := range stmts {
		if _, err := b.Exec(ctx, s, 0); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

func (b *neo4jBackend) Exec(ctx context.Context, cypher string, _ int) (int, error) {
	session := b.driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: "neo4j",
		AccessMode:   neo4j.AccessModeWrite,
	})
	defer session.Close(ctx)

	result, err := session.Run(ctx, cypher, nil)
	if err != nil {
		return 0, err
	}
	n := 0
	for result.Next(ctx) {
		n++
	}
	if _, err := result.Consume(ctx); err != nil {
		return n, err
	}
	return n, nil
}

// ---------- age ----------

type ageBackend struct {
	pool *pgxpool.Pool
}

func newAgeBackend(ctx context.Context, dsn string, maxConns int) (*ageBackend, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = int32(maxConns)
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		if _, err := c.Exec(ctx, `SET search_path = ag_catalog, "$user", public`); err != nil {
			return err
		}
		_, err := c.Exec(ctx, `LOAD 'age'`)
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &ageBackend{pool: pool}, nil
}

func (b *ageBackend) Name() string                { return "age" }
func (b *ageBackend) Close()                      { b.pool.Close() }
func (b *ageBackend) Setup(context.Context) error { return nil }

func (b *ageBackend) Exec(ctx context.Context, cypher string, cols int) (int, error) {
	if cols < 1 {
		cols = 1
	}
	colDefs := make([]string, cols)
	for i := range colDefs {
		colDefs[i] = fmt.Sprintf("c%d agtype", i)
	}
	sql := fmt.Sprintf("SELECT * FROM ag_catalog.cypher('%s', $age$ %s $age$) AS (%s)",
		graphName, cypher, strings.Join(colDefs, ", "))
	rows, err := b.pool.Query(ctx, sql)
	if err != nil {
		return 0, stripPGError(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		_ = rows.RawValues()
		n++
	}
	if err := rows.Err(); err != nil {
		return n, stripPGError(err)
	}
	return n, nil
}

// ---------------------------------------------------------------------------
// Query suite
// ---------------------------------------------------------------------------

type QueryCase struct {
	ID       string
	Cols     int
	MinRows  int
	MaxRows  int // -1 = unlimited
	Variants int
	Render   func(v int) string
}

func person(i int) string { return fmt.Sprintf("Person_%d", i) }

var readQueries = []QueryCase{
	{"point_name", 1, 1, 1, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person {name: "Person_%d"}) RETURN p.name`, v)
	}},
	{"point_id", 1, 1, 1, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person {id: %d}) RETURN p.name`, v)
	}},
	{"where_name", 1, 1, 1, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person) WHERE p.name = "Person_%d" RETURN p.name`, v)
	}},
	{"one_hop", 1, 5, 5, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person {name: "Person_%d"})-[:FOLLOWS]->(f) RETURN f.name LIMIT 20`, v)
	}},
	{"two_hop", 1, 1, -1, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person {name: "Person_%d"})-[:FOLLOWS*2..2]->(x) RETURN x.name LIMIT 50`, v)
	}},
	{"three_hop", 1, 1, -1, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (a:Person {name: "Person_%d"})-[:FOLLOWS*3..3]->(x) RETURN x.name LIMIT 50`, v)
	}},
	{"var_len_1_2", 1, 1, -1, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person {name: "Person_%d"})-[:FOLLOWS*1..2]->(x) RETURN x.name LIMIT 50`, v)
	}},
	{"neighborhood", 2, 1, -1, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person {name: "Person_%d"})-[r]->(n) RETURN type(r), n.name LIMIT 50`, v)
	}},
	{"acted_in", 1, 1, 1, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person {name: "Person_%d"})-[:ACTED_IN]->(m:Movie) RETURN m.title LIMIT 20`, v)
	}},
	{"optional_match", 1, 1, 1, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person {name: "Person_%d"}) OPTIONAL MATCH (p)-[:ACTED_IN]->(m:Movie) RETURN m.title`, v)
	}},
	{"label_scan", 1, 20, 20, 1, func(int) string {
		return `MATCH (p:Person) RETURN p.name LIMIT 20`
	}},
	{"filter_scan", 1, 20, 20, 1, func(int) string {
		return `MATCH (p:Person) WHERE p.age > 50 RETURN p.name LIMIT 20`
	}},
	{"order_limit", 2, 10, 10, 1, func(int) string {
		return `MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC LIMIT 10`
	}},
}

var writeQueries = []QueryCase{
	{"create_node", 1, 0, 0, 16, func(v int) string {
		return fmt.Sprintf(`CREATE (e:Event {k: "k_%d", v: %d}) RETURN e.k`, v, v)
	}},
	{"set_prop", 1, 0, 0, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (p:Person {name: "Person_%d"}) SET p.age = %d RETURN p.name`, v, 20+v)
	}},
	{"merge_upsert", 1, 0, 0, 16, func(v int) string {
		return fmt.Sprintf(`MERGE (p:Person {name: "Person_%d"}) ON MATCH SET p.age = %d RETURN p.name`, v, 20+v)
	}},
	{"create_edge", 1, 0, 0, 16, func(v int) string {
		return fmt.Sprintf(`MATCH (a:Person {name: "Person_%d"}) MATCH (b:Person {name: "Person_%d"}) CREATE (a)-[:FOLLOWS {since: 2026}]->(b) RETURN 1`, v, (v+1)%16)
	}},
}

type FeatureCase struct {
	ID      string
	Cols    int
	MinRows int // -1 = no check
	Query   string
}

var featureQueries = []FeatureCase{
	{"count_nodes", 1, 1, `MATCH (p:Person) RETURN count(p)`},
	{"group_by", 2, 1, `MATCH (p:Person) RETURN p.city, count(*) ORDER BY count(*) DESC LIMIT 10`},
	{"distinct", 1, 1, `MATCH (p:Person) RETURN DISTINCT p.city`},
	{"with_agg", 1, 0, `MATCH (p:Person)-[:FOLLOWS]->(f) WITH p, count(f) AS deg WHERE deg >= 5 RETURN p.name LIMIT 10`},
	{"unwind", 1, 3, `UNWIND [1,2,3] AS x RETURN x`},
	{"collect", 1, 1, `MATCH (p:Person {name: "Person_0"})-[:FOLLOWS]->(f) RETURN collect(f.name)`},
	{"shortest_path", 1, 1, `MATCH (a:Person {name: "Person_0"}), (b:Person {name: "Person_5"}), p = shortestPath((a)-[:FOLLOWS*..5]->(b)) RETURN length(p)`},
	{"contains", 1, 1, `MATCH (p:Person) WHERE p.name CONTAINS "Person_1" RETURN p.name LIMIT 5`},
	{"range_where", 1, 1, `MATCH (p:Person) WHERE p.age >= 30 AND p.age <= 35 RETURN p.name LIMIT 20`},
	{"create_path", 1, 1, `CREATE (a:Person {name: "PathA"})-[:FOLLOWS]->(b:Person {name: "PathB"}) RETURN a.name`},
	{"merge_create", 1, 1, `MERGE (p:Person {name: "NewMergePerson"}) ON CREATE SET p.age = 42 RETURN p.name`},
	{"update_prop", 1, 1, `MATCH (p:Person {name: "Person_1"}) SET p.note = "updated" RETURN p.note`},
	{"delete_node", 1, 0, `MATCH (e:Event {k: "k_0"}) DELETE e RETURN 1`},
}

// ---------------------------------------------------------------------------
// Stats
// ---------------------------------------------------------------------------

type Stats struct {
	Ops       int     `json:"ops"`
	OpsPerSec float64 `json:"ops_per_sec"`
	MeanMs    float64 `json:"mean_ms"`
	MinMs     float64 `json:"min_ms"`
	P50Ms     float64 `json:"p50_ms"`
	P90Ms     float64 `json:"p90_ms"`
	P95Ms     float64 `json:"p95_ms"`
	P99Ms     float64 `json:"p99_ms"`
	MaxMs     float64 `json:"max_ms"`
}

func computeStats(samples []time.Duration, wall time.Duration) Stats {
	if len(samples) == 0 {
		return Stats{}
	}
	ms := make([]float64, len(samples))
	var sum float64
	for i, d := range samples {
		v := float64(d.Microseconds()) / 1000
		ms[i] = v
		sum += v
	}
	sort.Float64s(ms)
	pct := func(p float64) float64 {
		idx := int(math.Ceil(p/100*float64(len(ms)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(ms) {
			idx = len(ms) - 1
		}
		return ms[idx]
	}
	secs := wall.Seconds()
	opsPerSec := 0.0
	if secs > 0 {
		opsPerSec = float64(len(ms)) / secs
	}
	return Stats{
		Ops:       len(ms),
		OpsPerSec: round(opsPerSec),
		MeanMs:    round(sum / float64(len(ms))),
		MinMs:     round(ms[0]),
		P50Ms:     round(pct(50)),
		P90Ms:     round(pct(90)),
		P95Ms:     round(pct(95)),
		P99Ms:     round(pct(99)),
		MaxMs:     round(ms[len(ms)-1]),
	}
}

func round(v float64) float64 {
	return math.Round(v*10000) / 10000
}

// ---------------------------------------------------------------------------
// Runner
// ---------------------------------------------------------------------------

type QueryResult struct {
	ID             string `json:"id"`
	Status         string `json:"status"`
	Error          string `json:"error,omitempty"`
	ValidationRows int    `json:"validation_rows"`
	Latency        *Stats `json:"latency,omitempty"`
	Throughput     *Stats `json:"throughput,omitempty"`
}

type FeatureResult struct {
	ID     string  `json:"id"`
	Status string  `json:"status"`
	Rows   int     `json:"rows"`
	Ms     float64 `json:"ms"`
	Error  string  `json:"error,omitempty"`
}

type StressResult struct {
	ID          string  `json:"id"`
	Workers     int     `json:"workers"`
	DurationSec float64 `json:"duration_sec"`
	Ops         int64   `json:"ops"`
	Errors      int64   `json:"errors"`
	OpsPerSec   float64 `json:"ops_per_sec"`
	FirstError  string  `json:"first_error,omitempty"`
}

type Report struct {
	Backend     string          `json:"backend"`
	Timestamp   string          `json:"timestamp"`
	WarmupSec   float64         `json:"warmup_sec"`
	DurationSec float64         `json:"duration_sec"`
	Concurrency int             `json:"concurrency"`
	Reads       []QueryResult   `json:"reads"`
	Writes      []QueryResult   `json:"writes"`
	Features    []FeatureResult `json:"features"`
	Stress      *StressResult   `json:"stress,omitempty"`
}

type execFunc func(ctx context.Context, variant int) (int, error)

func main() {
	backendName := flag.String("backend", "goraphdb", "goraphdb | neo4j | age")
	url := flag.String("url", "", "HTTP endpoint (goraphdb/neo4j)")
	dsn := flag.String("dsn", "", "PostgreSQL DSN (age)")
	user := flag.String("user", "neo4j", "Neo4j user")
	password := flag.String("password", "benchpass", "Neo4j password")
	out := flag.String("out", "", "output JSON report path")
	warmup := flag.Duration("warmup", time.Second, "warmup per query")
	prewarm := flag.Duration("prewarm", time.Second, "global warmup before reads and before writes")
	duration := flag.Duration("duration", 3*time.Second, "measurement window per query")
	conc := flag.Int("concurrency", 16, "concurrent workers for throughput phase")
	only := flag.String("only", "reads,writes,features,stress", "comma-separated phases to run")
	setupOnly := flag.Bool("setup", false, "only create indexes/constraints (neo4j) and exit")
	flag.Parse()

	ctx := context.Background()
	var backend Backend
	switch *backendName {
	case "goraphdb":
		u := *url
		if u == "" {
			u = "http://127.0.0.1:7474"
		}
		backend = newGoraphdbBackend(u)
	case "neo4j":
		u := *url
		if u == "" {
			u = "bolt://127.0.0.1:7476"
		}
		nb, err := newNeo4jBackend(ctx, u, *user, *password, *conc+32)
		if err != nil {
			fatal(err)
		}
		backend = nb
	case "age":
		d := *dsn
		if d == "" {
			d = "postgres://bench:bench@localhost:5455/bench?sslmode=disable"
		}
		ab, err := newAgeBackend(ctx, d, *conc+32)
		if err != nil {
			fatal(err)
		}
		backend = ab
	default:
		fatal(fmt.Errorf("unknown backend %q", *backendName))
	}
	defer backend.Close()

	if *setupOnly {
		if err := backend.Setup(ctx); err != nil {
			fatal(err)
		}
		fmt.Println("setup complete")
		return
	}

	report := Report{
		Backend:     backend.Name(),
		Timestamp:   time.Now().UTC().Format(time.RFC3339),
		WarmupSec:   warmup.Seconds(),
		DurationSec: duration.Seconds(),
		Concurrency: *conc,
		Reads:       []QueryResult{},
		Writes:      []QueryResult{},
		Features:    []FeatureResult{},
	}
	phases := map[string]bool{}
	for _, p := range strings.Split(*only, ",") {
		phases[strings.TrimSpace(p)] = true
	}

	if phases["reads"] {
		fmt.Printf("[%s] reads\n", backend.Name())
		prewarmAll(ctx, backend, readQueries, *prewarm)
		for _, q := range readQueries {
			res := runQuery(ctx, backend, q, *warmup, *duration, *conc, false)
			report.Reads = append(report.Reads, res)
			printResult(q.ID, res)
		}
	}

	if phases["writes"] {
		fmt.Printf("[%s] writes\n", backend.Name())
		prewarmAll(ctx, backend, writeQueries, *prewarm)
		for _, q := range writeQueries {
			res := runQuery(ctx, backend, q, *warmup, *duration, *conc, true)
			report.Writes = append(report.Writes, res)
			printResult(q.ID, res)
		}
	}

	if phases["features"] {
		fmt.Printf("[%s] features\n", backend.Name())
		for _, f := range featureQueries {
			t0 := time.Now()
			rows, err := backend.Exec(ctx, f.Query, f.Cols)
			ms := float64(time.Since(t0).Microseconds()) / 1000
			fr := FeatureResult{ID: f.ID, Rows: rows, Ms: round(ms)}
			if err != nil {
				fr.Status = "error"
				fr.Error = truncate(err.Error(), 300)
			} else if f.MinRows >= 0 && rows < f.MinRows {
				fr.Status = "unexpected"
				fr.Error = fmt.Sprintf("expected >= %d rows, got %d", f.MinRows, rows)
			} else {
				fr.Status = "ok"
			}
			report.Features = append(report.Features, fr)
			fmt.Printf("  %-16s %-10s rows=%-4d %7.2fms %s\n", f.ID, fr.Status, fr.Rows, fr.Ms, fr.Error)
		}
	}

	if phases["stress"] {
		sr := runStress(ctx, backend)
		report.Stress = &sr
		fmt.Printf("[%s] stress %s: ops=%d errors=%d (%.0f/s) %s\n",
			backend.Name(), sr.ID, sr.Ops, sr.Errors, sr.OpsPerSec, sr.FirstError)
	}

	data, _ := json.MarshalIndent(report, "", "  ")
	if *out != "" {
		if err := os.WriteFile(*out, data, 0o644); err != nil {
			fatal(err)
		}
		fmt.Printf("wrote %s\n", *out)
	} else {
		fmt.Println(string(data))
	}
}

// runStress probes concurrent updates of the same vertex. On AGE, overlapping
// SETs on one vertex have been observed to fail with
// "Entity failed to be updated"; this time-boxed probe quantifies that.
func runStress(ctx context.Context, backend Backend) StressResult {
	const workers = 4
	const window = time.Second
	res := StressResult{ID: "overlapping_set", Workers: workers, DurationSec: window.Seconds()}
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var okCount, errCount atomic.Int64
	var firstErr atomic.Value

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-startCh
			deadline := time.Now().Add(window)
			for {
				if time.Now().After(deadline) {
					return
				}
				q := fmt.Sprintf(`MATCH (p:Person {name: "Person_0"}) SET p.age = %d RETURN p.name`, 20+w)
				if _, err := backend.Exec(ctx, q, 1); err != nil {
					errCount.Add(1)
					if firstErr.CompareAndSwap(nil, err.Error()) {
						// keep counting errors for throughput context
					}
					continue
				}
				okCount.Add(1)
			}
		}(w)
	}
	start := time.Now()
	close(startCh)
	wg.Wait()
	wall := time.Since(start)
	res.Ops = okCount.Load() + errCount.Load()
	res.Errors = errCount.Load()
	if wall > 0 {
		res.OpsPerSec = round(float64(res.Ops) / wall.Seconds())
	}
	if v := firstErr.Load(); v != nil {
		res.FirstError = truncate(v.(string), 300)
	}
	return res
}

// makeExec returns the execution closure for one query case.
func makeExec(backend Backend, q QueryCase) (execFunc, error) {
	return func(ctx context.Context, v int) (int, error) {
		return backend.Exec(ctx, q.Render(v%q.Variants), q.Cols)
	}, nil
}

// prewarmAll runs each query once (variant 0) in a loop for the given window,
// warming driver/JIT/plan caches so the first measured query does not absorb
// cold-start cost. Errors are ignored (feature gaps are reported later).
func prewarmAll(ctx context.Context, backend Backend, queries []QueryCase, dur time.Duration) {
	if dur <= 0 {
		return
	}
	execs := make([]execFunc, 0, len(queries))
	for _, q := range queries {
		if e, err := makeExec(backend, q); err == nil {
			execs = append(execs, e)
		}
	}
	deadline := time.Now().Add(dur)
	for time.Now().Before(deadline) {
		for _, e := range execs {
			if time.Now().After(deadline) {
				return
			}
			_, _ = e(ctx, 0)
		}
	}
}

func runQuery(ctx context.Context, backend Backend, q QueryCase, warmup, duration time.Duration, conc int, isWrite bool) QueryResult {
	exec, err := makeExec(backend, q)
	if err != nil {
		return QueryResult{ID: q.ID, Status: "error", Error: err.Error()}
	}

	// Validation run.
	rows, err := exec(ctx, 0)
	if err != nil {
		return QueryResult{ID: q.ID, Status: "error", Error: "validation: " + truncate(err.Error(), 500)}
	}
	if !isWrite && (rows < q.MinRows || (q.MaxRows >= 0 && rows > q.MaxRows)) {
		return QueryResult{ID: q.ID, Status: "unexpected", ValidationRows: rows,
			Error: fmt.Sprintf("expected rows in [%d,%d], got %d", q.MinRows, q.MaxRows, rows)}
	}

	// Sequential latency phase.
	latSamples, latWall, err := runClosedLoop(ctx, exec, 1, q.Variants, warmup, duration)
	if err != nil {
		return QueryResult{ID: q.ID, Status: "error", ValidationRows: rows, Error: "latency: " + truncate(err.Error(), 500)}
	}
	latStats := computeStats(latSamples, latWall)

	// Concurrent throughput phase.
	thrSamples, thrWall, err := runClosedLoop(ctx, exec, conc, q.Variants, warmup, duration)
	if err != nil {
		res := QueryResult{ID: q.ID, Status: "partial", ValidationRows: rows, Latency: &latStats,
			Error: "throughput: " + truncate(err.Error(), 500)}
		return res
	}
	thrStats := computeStats(thrSamples, thrWall)

	return QueryResult{
		ID:             q.ID,
		Status:         "ok",
		ValidationRows: rows,
		Latency:        &latStats,
		Throughput:     &thrStats,
	}
}

func runClosedLoop(ctx context.Context, exec execFunc, workers, variants int, warmup, duration time.Duration) ([]time.Duration, time.Duration, error) {
	// Sequential warmup (also warms the server-side plan/query caches).
	{
		deadline := time.Now().Add(warmup)
		for i := 0; ; i++ {
			if time.Now().After(deadline) {
				break
			}
			if _, err := exec(ctx, i%variants); err != nil {
				return nil, 0, err
			}
		}
	}

	perWorker := make([][]time.Duration, workers)
	startCh := make(chan struct{})
	var wg, warmReady sync.WaitGroup
	var firstErr error
	var errOnce sync.Once
	workerWarmup := warmup
	if workerWarmup > 200*time.Millisecond {
		workerWarmup = 200 * time.Millisecond
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		warmReady.Add(1)
		go func(w int) {
			defer wg.Done()
			// Short warmup for each worker so its pooled connection is hot.
			// Each worker walks a disjoint slice of the variant pool:
			// v = w + workers*k (mod variants), so workers do not artificially
			// contend on the same rows while all variants stay hot.
			warmEnd := time.Now().Add(workerWarmup)
			for k := 0; time.Now().Before(warmEnd); k++ {
				if _, err := exec(ctx, (w+workers*k)%variants); err != nil {
					errOnce.Do(func() { firstErr = err })
					warmReady.Done()
					return
				}
			}
			warmReady.Done()
			<-startCh

			local := make([]time.Duration, 0, 1024)
			deadline := time.Now().Add(duration)
			for k := 0; ; k++ {
				if time.Now().After(deadline) {
					break
				}
				v := (w + workers*k) % variants
				t0 := time.Now()
				if _, err := exec(ctx, v); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
				local = append(local, time.Since(t0))
			}
			perWorker[w] = local
		}(w)
	}

	warmReady.Wait()
	start := time.Now()
	close(startCh)
	wg.Wait()
	wall := time.Since(start)
	if firstErr != nil {
		return nil, 0, firstErr
	}

	total := 0
	for _, s := range perWorker {
		total += len(s)
	}
	all := make([]time.Duration, 0, total)
	for _, s := range perWorker {
		all = append(all, s...)
	}
	return all, wall, nil
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 120 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 256,
			DisableCompression:  true,
		},
	}
}

func stripPGError(err error) error {
	s := err.Error()
	if idx := strings.Index(s, "(SQLSTATE"); idx > 0 {
		s = strings.TrimSpace(s[:idx])
	}
	return errors.New(s)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func printResult(id string, r QueryResult) {
	if r.Status != "ok" {
		if r.Latency != nil {
			fmt.Printf("  %-16s %-10s lat p50=%-8.3fms p99=%-8.3fms  %s\n",
				id, r.Status, r.Latency.P50Ms, r.Latency.P99Ms, r.Error)
		} else {
			fmt.Printf("  %-16s %-10s %s\n", id, r.Status, r.Error)
		}
		return
	}
	fmt.Printf("  %-16s rows=%-3d lat p50=%-8.3fms p99=%-8.3fms  thr %9.1f/s p99=%-8.3fms\n",
		id, r.ValidationRows, r.Latency.P50Ms, r.Latency.P99Ms, r.Throughput.OpsPerSec, r.Throughput.P99Ms)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "bench:", err)
	os.Exit(1)
}
