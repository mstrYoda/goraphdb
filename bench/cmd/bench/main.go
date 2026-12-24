// Command bench runs the goraphdb-vs-neo4j-vs-age benchmark suite against one
// backend and writes a JSON report.
//
// Supported backends:
//   - goraphdb: HTTP POST /api/cypher
//   - neo4j:    Bolt protocol via the official neo4j-go-driver
//   - age:      PostgreSQL protocol, ag_catalog.cypher(...)
//
// Every backend runs the same Cypher text with bound parameters. Keys are drawn
// at random from -keys persons, and every write stores a value that was not
// there before: engines may skip a SET that changes nothing, so rewriting the
// same value does not measure a write. Latency is measured sequentially;
// throughput with N concurrent workers. Feature-gap queries are run once each.
//
// With -aggregate, it instead merges reports of repeated runs into medians.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"math/rand/v2"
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
	Exec(ctx context.Context, cypher string, params map[string]any, cols int) (int, error)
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

func (b *goraphdbBackend) Exec(ctx context.Context, cypher string, params map[string]any, _ int) (int, error) {
	payload, _ := json.Marshal(map[string]any{"query": cypher, "params": params})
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
		if _, err := b.Exec(ctx, s, nil, 0); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

func (b *neo4jBackend) Exec(ctx context.Context, cypher string, params map[string]any, _ int) (int, error) {
	session := b.driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: "neo4j",
		AccessMode:   neo4j.AccessModeWrite,
	})
	defer session.Close(ctx)

	result, err := session.Run(ctx, cypher, params)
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
	pool     *pgxpool.Pool
	prepared sync.Map // preparedKey -> true
	planMode sync.Map // *pgx.Conn -> plan_cache_mode

	customPlans bool // plan every call (-age-custom-plans)
}

type preparedKey struct {
	conn *pgx.Conn
	name string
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

// Exec runs a statement without parameters as is, and one with parameters as a
// server-side prepared statement, which is how AGE accepts them.
func (b *ageBackend) Exec(ctx context.Context, cypher string, params map[string]any, cols int) (int, error) {
	conn, err := b.pool.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()
	if cols < 1 {
		cols = 1
	}
	colDefs := make([]string, cols)
	for i := range colDefs {
		colDefs[i] = fmt.Sprintf("c%d agtype", i)
	}
	call := func(arg string) string {
		return fmt.Sprintf("SELECT * FROM ag_catalog.cypher('%s', $age$ %s $age$%s) AS (%s)",
			graphName, cypher, arg, strings.Join(colDefs, ", "))
	}
	sql := call("")
	if len(params) > 0 {
		h := fnv.New64a()
		h.Write([]byte(cypher))
		name := fmt.Sprintf("q%x", h.Sum64())
		key := preparedKey{conn.Conn(), name}
		if _, ok := b.prepared.Load(key); !ok {
			if _, err := conn.Exec(ctx, "PREPARE "+name+"(agtype) AS "+call(", $1"), pgx.QueryExecModeSimpleProtocol); err != nil {
				return 0, stripPGError(err)
			}
			b.prepared.Store(key, true)
		}
		arg, _ := json.Marshal(params)
		sql = fmt.Sprintf("EXECUTE %s('%s')", name, arg)
		// PostgreSQL may switch a prepared statement to a cached generic plan.
		// That is cheaper for single-node lookups, but for relationship
		// patterns it scans instead of using the index (~40 ms instead of
		// ~0.2 ms), so those are planned for each call.
		mode := "auto"
		if b.customPlans || strings.Contains(cypher, "]->") {
			mode = "force_custom_plan"
		}
		if last, _ := b.planMode.Load(conn.Conn()); last != mode {
			if _, err := conn.Exec(ctx, "SET plan_cache_mode = "+mode, pgx.QueryExecModeSimpleProtocol); err != nil {
				return 0, stripPGError(err)
			}
			b.planMode.Store(conn.Conn(), mode)
		}
	}
	rows, err := conn.Query(ctx, sql, pgx.QueryExecModeSimpleProtocol)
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
	ID      string
	Cols    int
	MinRows int
	MaxRows int // -1 = unlimited
	Text    string
	Params  func(r *rand.Rand) map[string]any // nil = no parameters
}

func (q QueryCase) params(r *rand.Rand) map[string]any {
	if q.Params == nil {
		return nil
	}
	return q.Params(r)
}

var (
	keys = 100_000    // persons that queries choose from (-keys)
	seq  atomic.Int64 // source of values never written before
)

func person(i int) string { return fmt.Sprintf("Person_%d", i) }

func byName(r *rand.Rand) map[string]any { return map[string]any{"name": person(r.IntN(keys))} }
func byID(r *rand.Rand) map[string]any   { return map[string]any{"id": r.IntN(keys)} }

// Only the first half of the persons acted in a movie.
func actorName(r *rand.Rand) map[string]any {
	return map[string]any{"name": person(r.IntN((keys + 1) / 2))}
}

func nameAndNewAge(r *rand.Rand) map[string]any {
	return map[string]any{"name": person(r.IntN(keys)), "age": 1000 + seq.Add(1)}
}

var readQueries = []QueryCase{
	{"point_name", 1, 1, 1, `MATCH (p:Person {name: $name}) RETURN p.name`, byName},
	{"point_id", 1, 1, 1, `MATCH (p:Person {id: $id}) RETURN p.name`, byID},
	{"where_name", 1, 1, 1, `MATCH (p:Person) WHERE p.name = $name RETURN p.name`, byName},
	{"one_hop", 1, 5, 5, `MATCH (p:Person {name: $name})-[:FOLLOWS]->(f) RETURN f.name LIMIT 20`, byName},
	{"two_hop", 1, 1, -1, `MATCH (p:Person {name: $name})-[:FOLLOWS*2..2]->(x) RETURN x.name LIMIT 50`, byName},
	{"three_hop", 1, 1, -1, `MATCH (a:Person {name: $name})-[:FOLLOWS*3..3]->(x) RETURN x.name LIMIT 50`, byName},
	{"var_len_1_2", 1, 1, -1, `MATCH (p:Person {name: $name})-[:FOLLOWS*1..2]->(x) RETURN x.name LIMIT 50`, byName},
	{"neighborhood", 2, 1, -1, `MATCH (p:Person {name: $name})-[r]->(n) RETURN type(r), n.name LIMIT 50`, byName},
	{"acted_in", 1, 1, 1, `MATCH (p:Person {name: $name})-[:ACTED_IN]->(m:Movie) RETURN m.title LIMIT 20`, actorName},
	{"optional_match", 1, 1, 1, `MATCH (p:Person {name: $name}) OPTIONAL MATCH (p)-[:ACTED_IN]->(m:Movie) RETURN m.title`, byName},
	{"label_scan", 1, 20, 20, `MATCH (p:Person) RETURN p.name LIMIT 20`, nil},
	{"filter_scan", 1, 20, 20, `MATCH (p:Person) WHERE p.age > 50 RETURN p.name LIMIT 20`, nil},
	{"order_limit", 2, 10, 10, `MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC LIMIT 10`, nil},
}

// Every write must report exactly one row, so an engine that silently does
// nothing fails validation instead of looking fast.
var writeQueries = []QueryCase{
	{"create_node", 1, 1, 1, `CREATE (e:Event {k: $k, v: $v}) RETURN e.k`, func(*rand.Rand) map[string]any {
		n := seq.Add(1)
		return map[string]any{"k": fmt.Sprintf("k_%d", n), "v": n}
	}},
	{"set_prop", 1, 1, 1, `MATCH (p:Person {name: $name}) SET p.age = $age RETURN p.name`, nameAndNewAge},
	{"merge_upsert", 1, 1, 1, `MERGE (p:Person {name: $name}) ON MATCH SET p.age = $age RETURN p.name`, nameAndNewAge},
	{"create_edge", 1, 1, 1, `MATCH (a:Person {name: $a}) MATCH (b:Person {name: $b}) CREATE (a)-[:FOLLOWS {since: 2026}]->(b) RETURN 1`, func(r *rand.Rand) map[string]any {
		a := r.IntN(keys)
		return map[string]any{"a": person(a), "b": person((a + 1 + r.IntN(keys-1)) % keys)}
	}},
}

// Mixed traffic: 80% reads (point and one-hop, half each), 20% SET.
var mixedReads = []string{"point_name", "one_hop"}

const mixedWrite, mixedWritePct = "set_prop", 20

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
	// Person_2739 is three hops away in the generated dataset.
	{"shortest_path", 1, 1, `MATCH (a:Person {name: "Person_0"}), (b:Person {name: "Person_2739"}), p = shortestPath((a)-[:FOLLOWS*..5]->(b)) RETURN length(p)`},
	{"contains", 1, 1, `MATCH (p:Person) WHERE p.name CONTAINS "Person_1" RETURN p.name LIMIT 5`},
	{"range_where", 1, 1, `MATCH (p:Person) WHERE p.age >= 30 AND p.age <= 35 RETURN p.name LIMIT 20`},
	{"create_path", 1, 1, `CREATE (a:Person {name: "PathA"})-[:FOLLOWS]->(b:Person {name: "PathB"}) RETURN a.name`},
	{"merge_create", 1, 1, `MERGE (p:Person {name: "NewMergePerson"}) ON CREATE SET p.age = 42 RETURN p.name`},
	{"update_prop", 1, 1, `MATCH (p:Person {name: "Person_1"}) SET p.note = "updated" RETURN p.note`},
	{"delete_node", 1, 0, `MATCH (e:Event {k: "k_1"}) DELETE e RETURN 1`},
}

// ---------------------------------------------------------------------------
// Stats
// ---------------------------------------------------------------------------

type Stats struct {
	Ops       int     `json:"ops"`
	Errors    int     `json:"errors,omitempty"`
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

// MixedResult reports reads and writes that ran at the same time.
type MixedResult struct {
	Reads  Stats  `json:"reads"`
	Writes Stats  `json:"writes"`
	Error  string `json:"error,omitempty"`
}

type Report struct {
	Backend     string          `json:"backend"`
	Timestamp   string          `json:"timestamp"`
	WarmupSec   float64         `json:"warmup_sec"`
	DurationSec float64         `json:"duration_sec"`
	Concurrency int             `json:"concurrency"`
	Keys        int             `json:"keys"`
	Rounds      int             `json:"rounds,omitempty"` // > 1: medians of this many runs
	Reads       []QueryResult   `json:"reads"`
	Writes      []QueryResult   `json:"writes"`
	Mixed       *MixedResult    `json:"mixed,omitempty"`
	Features    []FeatureResult `json:"features"`
	Stress      *StressResult   `json:"stress,omitempty"`
}

func main() {
	backendName := flag.String("backend", "goraphdb", "goraphdb | neo4j | age")
	url := flag.String("url", "", "HTTP endpoint (goraphdb/neo4j)")
	dsn := flag.String("dsn", "", "PostgreSQL DSN (age)")
	user := flag.String("user", "neo4j", "Neo4j user")
	password := flag.String("password", "benchpass", "Neo4j password")
	out := flag.String("out", "", "output JSON report path")
	warmup := flag.Duration("warmup", time.Second, "warmup per query")
	prewarm := flag.Duration("prewarm", 10*time.Second, "warmup with all queries before reads and before writes (a JVM needs seconds to compile its hot paths)")
	duration := flag.Duration("duration", 3*time.Second, "measurement window per query")
	conc := flag.Int("concurrency", 16, "concurrent workers for throughput phase")
	only := flag.String("only", "reads,writes,mixed,features,stress", "comma-separated phases to run")
	setupOnly := flag.Bool("setup", false, "only create indexes/constraints (neo4j) and exit")
	ageCustom := flag.Bool("age-custom-plans", false, "age: plan every call instead of only relationship patterns")
	flag.IntVar(&keys, "keys", keys, "number of persons to query (min 2); small values keep all data hot")
	aggregate := flag.Bool("aggregate", false, "write the medians of the report files given as arguments to -out and exit")
	flag.Parse()
	if *aggregate {
		if err := aggregateReports(*out, flag.Args()); err != nil {
			fatal(err)
		}
		return
	}
	if keys < 2 {
		fatal(errors.New("-keys must be at least 2"))
	}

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
		ab.customPlans = *ageCustom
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
		Keys:        keys,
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
		prewarmAll(ctx, backend, readQueries, *prewarm, *conc)
		for _, q := range readQueries {
			res := runQuery(ctx, backend, q, *warmup, *duration, *conc)
			report.Reads = append(report.Reads, res)
			printResult(q.ID, res)
		}
	}

	if phases["writes"] {
		fmt.Printf("[%s] writes\n", backend.Name())
		prewarmAll(ctx, backend, writeQueries, *prewarm, *conc)
		for _, q := range writeQueries {
			res := runQuery(ctx, backend, q, *warmup, *duration, *conc)
			report.Writes = append(report.Writes, res)
			printResult(q.ID, res)
		}
	}

	if phases["mixed"] {
		report.Mixed = runMixed(ctx, backend, *warmup, *duration, *conc)
		m := report.Mixed
		fmt.Printf("[%s] mixed 80/20: reads %.0f/s p99=%.3fms  writes %.0f/s p99=%.3fms  errors=%d %s\n", backend.Name(),
			m.Reads.OpsPerSec, m.Reads.P99Ms, m.Writes.OpsPerSec, m.Writes.P99Ms, m.Reads.Errors+m.Writes.Errors, m.Error)
	}

	if phases["features"] {
		fmt.Printf("[%s] features\n", backend.Name())
		for _, f := range featureQueries {
			t0 := time.Now()
			rows, err := backend.Exec(ctx, f.Query, nil, f.Cols)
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
		go func() {
			defer wg.Done()
			<-startCh
			deadline := time.Now().Add(window)
			for {
				if time.Now().After(deadline) {
					return
				}
				params := map[string]any{"name": person(0), "age": 1000 + seq.Add(1)}
				if _, err := backend.Exec(ctx, `MATCH (p:Person {name: $name}) SET p.age = $age RETURN p.name`, params, 1); err != nil {
					errCount.Add(1)
					if firstErr.CompareAndSwap(nil, err.Error()) {
						// keep counting errors for throughput context
					}
					continue
				}
				okCount.Add(1)
			}
		}()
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

// prewarmAll cycles through the queries with conc workers for the given time,
// so the first measured query does not absorb cold driver, JIT and plan
// caches. Errors are ignored (feature gaps are reported later).
func prewarmAll(ctx context.Context, backend Backend, queries []QueryCase, dur time.Duration, conc int) {
	deadline := time.Now().Add(dur)
	var wg sync.WaitGroup
	for w := 0; w < conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(1, uint64(w)))
			for i := w; time.Now().Before(deadline); i++ {
				q := queries[i%len(queries)]
				_, _ = backend.Exec(ctx, q.Text, q.params(r), q.Cols)
			}
		}()
	}
	wg.Wait()
}

func runQuery(ctx context.Context, backend Backend, q QueryCase, warmup, duration time.Duration, conc int) QueryResult {
	// Validation run.
	rows, err := backend.Exec(ctx, q.Text, q.params(rand.New(rand.NewPCG(2, 2))), q.Cols)
	if err != nil {
		return QueryResult{ID: q.ID, Status: "error", Error: "validation: " + truncate(err.Error(), 500)}
	}
	if rows < q.MinRows || (q.MaxRows >= 0 && rows > q.MaxRows) {
		return QueryResult{ID: q.ID, Status: "unexpected", ValidationRows: rows,
			Error: fmt.Sprintf("expected rows in [%d,%d], got %d", q.MinRows, q.MaxRows, rows)}
	}

	pick := func(*rand.Rand) (QueryCase, int) { return q, 0 }
	res := QueryResult{ID: q.ID, Status: "ok", ValidationRows: rows}
	lat, latErr := runClosedLoop(ctx, backend, pick, 1, warmup, duration)
	thr, thrErr := runClosedLoop(ctx, backend, pick, conc, warmup, duration)
	res.Latency, res.Throughput = &lat[0], &thr[0]
	if err := errors.Join(latErr, thrErr); err != nil {
		res.Status = "partial"
		res.Error = truncate(err.Error(), 500)
	}
	return res
}

func runMixed(ctx context.Context, backend Backend, warmup, duration time.Duration, conc int) *MixedResult {
	byID := map[string]QueryCase{}
	for _, q := range append(append([]QueryCase{}, readQueries...), writeQueries...) {
		byID[q.ID] = q
	}
	stats, err := runClosedLoop(ctx, backend, func(r *rand.Rand) (QueryCase, int) {
		if r.IntN(100) < mixedWritePct {
			return byID[mixedWrite], 1
		}
		return byID[mixedReads[r.IntN(len(mixedReads))]], 0
	}, conc, warmup, duration)
	res := &MixedResult{Reads: stats[0], Writes: stats[1]}
	if err != nil {
		res.Error = truncate(err.Error(), 500)
	}
	return res
}

// runClosedLoop keeps workers busy with queries chosen by pick, which also
// assigns each query to one of two result groups. Operations that start
// during warmup are not counted. Failed operations are counted as errors and
// excluded from the timings; the first error is returned.
func runClosedLoop(ctx context.Context, backend Backend, pick func(*rand.Rand) (QueryCase, int), workers int, warmup, duration time.Duration) ([2]Stats, error) {
	var (
		mu       sync.Mutex
		samples  [2][]time.Duration
		errCount [2]int
		firstErr error
		wg       sync.WaitGroup
	)
	start := time.Now().Add(warmup)
	end := start.Add(duration)
	seed := uint64(seq.Add(1)) // different keys in every phase
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(w)))
			var local [2][]time.Duration
			var errs [2]int
			var first error
			for time.Now().Before(end) {
				q, group := pick(r)
				params := q.params(r)
				t0 := time.Now()
				rows, err := backend.Exec(ctx, q.Text, params, q.Cols)
				d := time.Since(t0)
				if t0.Before(start) {
					continue
				}
				if err == nil && rows < q.MinRows {
					err = fmt.Errorf("%s returned %d rows, want at least %d", q.ID, rows, q.MinRows)
				}
				if err != nil {
					errs[group]++
					if first == nil {
						first = err
					}
					continue
				}
				local[group] = append(local[group], d)
			}
			mu.Lock()
			defer mu.Unlock()
			for g := range local {
				samples[g] = append(samples[g], local[g]...)
				errCount[g] += errs[g]
			}
			if firstErr == nil {
				firstErr = first
			}
		}()
	}
	wg.Wait()
	wall := time.Since(start)
	var out [2]Stats
	for g := range out {
		out[g] = computeStats(samples[g], wall)
		out[g].Errors = errCount[g]
	}
	return out, firstErr
}

// ---------------------------------------------------------------------------
// Aggregation of repeated runs
// ---------------------------------------------------------------------------

// aggregateReports writes a report whose numbers are the medians, field by
// field, of the same numbers in the given reports. Error counts are summed,
// and a query keeps the worst status it had in any run.
func aggregateReports(out string, paths []string) error {
	if len(paths) == 0 || out == "" {
		return errors.New("-aggregate needs -out and at least one report file")
	}
	reports := make([]Report, len(paths))
	for i, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &reports[i]); err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		a, b := reports[0], reports[i]
		if a.Backend != b.Backend || a.Keys != b.Keys || a.Concurrency != b.Concurrency || a.DurationSec != b.DurationSec ||
			len(a.Reads) != len(b.Reads) || len(a.Writes) != len(b.Writes) || len(a.Features) != len(b.Features) ||
			(a.Mixed == nil) != (b.Mixed == nil) || (a.Stress == nil) != (b.Stress == nil) {
			return fmt.Errorf("%s was not run with the same settings as %s", p, paths[0])
		}
	}
	res := reports[0]
	res.Rounds = len(reports)
	pick := func(get func(*Report) *Stats) *Stats {
		var all []Stats
		for i := range reports {
			if s := get(&reports[i]); s != nil {
				all = append(all, *s)
			}
		}
		return medianStats(all)
	}
	merge := func(list func(*Report) []QueryResult) []QueryResult {
		merged := make([]QueryResult, len(list(&reports[0])))
		for q := range merged {
			merged[q] = list(&reports[0])[q]
			for i := range reports {
				if r := list(&reports[i])[q]; merged[q].Status == "ok" && r.Status != "ok" {
					merged[q].Status, merged[q].Error = r.Status, r.Error
				}
			}
			merged[q].Latency = pick(func(r *Report) *Stats { return list(r)[q].Latency })
			merged[q].Throughput = pick(func(r *Report) *Stats { return list(r)[q].Throughput })
		}
		return merged
	}
	res.Reads = merge(func(r *Report) []QueryResult { return r.Reads })
	res.Writes = merge(func(r *Report) []QueryResult { return r.Writes })
	if res.Mixed != nil {
		res.Mixed = &MixedResult{
			Reads:  *pick(func(r *Report) *Stats { return &r.Mixed.Reads }),
			Writes: *pick(func(r *Report) *Stats { return &r.Mixed.Writes }),
			Error:  res.Mixed.Error,
		}
	}
	res.Features = append([]FeatureResult(nil), res.Features...)
	for f := range res.Features {
		var ms []float64
		for i := range reports {
			r := reports[i].Features[f]
			ms = append(ms, r.Ms)
			if res.Features[f].Status == "ok" && r.Status != "ok" {
				res.Features[f].Status, res.Features[f].Error = r.Status, r.Error
			}
		}
		res.Features[f].Ms = median(ms)
	}
	if res.Stress != nil {
		st := *res.Stress
		var ops []float64
		st.Ops, st.Errors = 0, 0
		for i := range reports {
			ops = append(ops, reports[i].Stress.OpsPerSec)
			st.Ops += reports[i].Stress.Ops
			st.Errors += reports[i].Stress.Errors
		}
		st.OpsPerSec = median(ops)
		res.Stress = &st
	}
	data, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(out, data, 0o644)
}

func medianStats(all []Stats) *Stats {
	if len(all) == 0 {
		return nil
	}
	of := func(get func(Stats) float64) float64 {
		v := make([]float64, len(all))
		for i, s := range all {
			v[i] = get(s)
		}
		return median(v)
	}
	out := &Stats{
		Ops:       int(of(func(s Stats) float64 { return float64(s.Ops) })),
		OpsPerSec: of(func(s Stats) float64 { return s.OpsPerSec }),
		MeanMs:    of(func(s Stats) float64 { return s.MeanMs }),
		MinMs:     of(func(s Stats) float64 { return s.MinMs }),
		P50Ms:     of(func(s Stats) float64 { return s.P50Ms }),
		P90Ms:     of(func(s Stats) float64 { return s.P90Ms }),
		P95Ms:     of(func(s Stats) float64 { return s.P95Ms }),
		P99Ms:     of(func(s Stats) float64 { return s.P99Ms }),
		MaxMs:     of(func(s Stats) float64 { return s.MaxMs }),
	}
	for _, s := range all {
		out.Errors += s.Errors
	}
	return out
}

func median(v []float64) float64 {
	v = append([]float64(nil), v...)
	sort.Float64s(v)
	mid := len(v) / 2
	if len(v)%2 == 1 {
		return v[mid]
	}
	return round((v[mid-1] + v[mid]) / 2)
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
		if r.Throughput != nil {
			fmt.Printf("  %-16s %-10s lat p50=%-8.3fms p99=%-8.3fms  thr %9.1f/s errors=%d  %s\n",
				id, r.Status, r.Latency.P50Ms, r.Latency.P99Ms, r.Throughput.OpsPerSec, r.Latency.Errors+r.Throughput.Errors, r.Error)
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
