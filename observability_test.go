package graphdb

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHistogramBucketsAndQuantiles(t *testing.T) {
	prev := -1
	for us := int64(0); us < 1<<20; us++ {
		b := histBucket(us)
		if b != prev && b != prev+1 {
			t.Fatalf("bucket jumps from %d to %d at %d", prev, b, us)
		}
		if float64(us) < histLower(b) || float64(us) >= histLower(b+1) {
			t.Fatalf("%d µs in bucket %d [%g, %g)", us, b, histLower(b), histLower(b+1))
		}
		prev = b
	}
	if histBucket(-5) != 0 || histBucket(1<<40) != histBuckets-1 {
		t.Fatal("out of range values")
	}
	var h histogram
	r := rand.New(rand.NewSource(1))
	var all []float64
	for i := 0; i < 50000; i++ {
		d := time.Duration(r.ExpFloat64()*2e6) * time.Nanosecond
		all = append(all, float64(d.Microseconds())/1000)
		h.observe(d)
	}
	sort.Float64s(all)
	s := h.snapshot()
	if s.Count != 50000 {
		t.Fatal(s.Count)
	}
	for _, q := range []float64{.5, .95, .99} {
		want := all[int(q*float64(len(all)))]
		if got := s.Quantile(q); got < want*.88 || got > want*1.12 {
			t.Errorf("p%g = %.3f ms, want about %.3f", q*100, got, want)
		}
	}
	h.observe(time.Millisecond)
	if d := h.snapshot().Sub(s); d.Count != 1 || d.Quantile(.5) < .8 || d.Quantile(.5) > 1.2 {
		t.Errorf("difference: %d samples, median %g", d.Count, d.Quantile(.5))
	}
	if (HistogramSnapshot{}).Quantile(.99) != 0 {
		t.Error("empty histogram")
	}
}

func TestQueryShape(t *testing.T) {
	for in, want := range map[string]string{
		`MATCH (n:P {id: 7}) RETURN n`:                            `MATCH (n:P {id: ?}) RETURN n`,
		"MATCH  (n:P\n {id: 'it\\'s'})\tRETURN n":                 `MATCH (n:P {id: ?}) RETURN n`,
		`MATCH (n) WHERE n.a > 1.5 AND n.b = $x RETURN n LIMIT 5`: `MATCH (n) WHERE n.a > ? AND n.b = $x RETURN n LIMIT ?`,
		`CREATE (n:M {e: vector([0.1,-2, 3])}) RETURN 1`:          `CREATE (n:M {e: vector([?])}) RETURN ?`,
	} {
		tokens, err := tokenize(in)
		if err != nil {
			t.Fatal(err)
		}
		if got := queryShape(in, tokens); got != want {
			t.Errorf("%q\n got %q\nwant %q", in, got, want)
		}
	}
	long := "MATCH (n) WHERE " + strings.Repeat("n.é = 1 AND ", 500) + "n.a = 1 RETURN n"
	tokens, err := tokenize(long)
	if err == nil {
		if s := queryShape(long, tokens); len(s) > maxShapeLen+4 || !strings.HasSuffix(s, "…") {
			t.Errorf("long shape has %d bytes", len(s))
		}
	}
	var b strings.Builder
	b.WriteString("RETURN vector([1")
	for i := 0; i < 4095; i++ {
		b.WriteString(",0.5")
	}
	b.WriteString("])")
	tokens, _ = tokenize(b.String())
	if s := queryShape(b.String(), tokens); s != "RETURN vector([?])" {
		t.Error(s)
	}
}

func obsDB(t *testing.T) *DB {
	t.Helper()
	o := DefaultOptions()
	o.Durability = DurabilityStrict
	db, err := Open(t.TempDir(), o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func statOf(t *testing.T, db *DB, shape string) QueryStat {
	t.Helper()
	all, _ := db.QueryStats()
	for _, s := range all {
		if s.Query == shape {
			return s
		}
	}
	t.Fatalf("no statistics for %q in %+v", shape, all)
	return QueryStat{}
}

func TestQueryStatsCoverEveryEntryPoint(t *testing.T) {
	db := obsDB(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if _, err := db.Cypher(ctx, fmt.Sprintf("CREATE (n:P {id: %d}) RETURN n", i)); err != nil {
			t.Fatal(err)
		}
	}
	if s := statOf(t, db, "CREATE (n:P {id: ?}) RETURN n"); s.Calls != 5 || s.Kind != QueryWrite || s.Rows != 5 || s.TotalMs <= 0 || s.P99Ms > s.MaxMs {
		t.Errorf("create: %+v", s)
	}
	const q, shape = "MATCH (n:P) WHERE n.id > $x RETURN n.id", "MATCH (n:P) WHERE n.id > $x RETURN n.id"
	p := map[string]any{"x": 1}
	db.CypherWithParams(ctx, q, p)
	db.CypherWithParams(ctx, q, nil) // missing parameter: an error
	pq, _ := db.PrepareCypher(q)
	if _, err := db.ExecutePreparedWithParams(ctx, pq, p); err != nil {
		t.Error(err)
	}
	if _, err := db.CypherBatchWithParams(ctx, []string{q}, []map[string]any{p}); err != nil {
		t.Error(err)
	}
	it, err := db.CypherStreamWithParams(ctx, q, p)
	if err != nil {
		t.Fatal(err)
	}
	for it.Next() {
	}
	it.Close()
	it.Close() // counted once
	sn, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sn.CypherWithParams(ctx, q, p); err != nil {
		t.Error(err)
	}
	sn.Release()
	if s := statOf(t, db, shape); s.Calls != 6 || s.Errors != 1 || s.Rows != 15 || s.Kind != QueryRead {
		t.Errorf("read: %+v", s)
	}
	for _, w := range []string{"MATCH (n:P) SET n.a = 1", "MERGE (n:P {id: 1}) RETURN n", "MATCH (n:P {id: 4}) DELETE n"} {
		if _, err := db.Cypher(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	db.Cypher(ctx, "THIS IS NOT CYPHER")
	m := db.Metrics()
	if r, w := m.Histograms().Reads.Count, m.Histograms().Writes.Count; r != 6 || w != 8 || m.QueriesTotal.Load() != 14 || m.ParseErrors.Load() != 1 || m.QueryErrorTotal.Load() != 1 {
		t.Errorf("reads %d writes %d total %d parse errors %d errors %d", r, w, m.QueriesTotal.Load(), m.ParseErrors.Load(), m.QueryErrorTotal.Load())
	}
	h := m.Histograms()
	if h.Commit.Count == 0 || h.LogSync.Count == 0 || m.CommittedWrites.Load() < 7 {
		t.Errorf("commits %d syncs %d writes %d", h.Commit.Count, h.LogSync.Count, m.CommittedWrites.Load())
	}
	if st := db.StorageStats(); st.FileBytes == 0 || st.LogBytes == 0 {
		t.Errorf("storage: %+v", st)
	}

	db.ResetQueryStats()
	if all, _ := db.QueryStats(); len(all) != 0 {
		t.Errorf("after reset: %+v", all)
	}
	db.CypherWithParams(ctx, q, p) // the plan is still cached
	if s := statOf(t, db, shape); s.Calls != 1 {
		t.Errorf("after reset: %+v", s)
	}
}

func TestQueryStatsAreBounded(t *testing.T) {
	db := obsDB(t)
	for i := 0; i < maxQueryShapes+200; i++ {
		db.Cypher(context.Background(), fmt.Sprintf("MATCH (n:L%d) RETURN n", i))
	}
	all, _ := db.QueryStats()
	if len(all) > maxQueryShapes || len(all) < maxQueryShapes/2 {
		t.Fatalf("%d shapes", len(all))
	}
}

func TestSlowQueryLog(t *testing.T) {
	db := obsDB(t)
	db.SetSlowQueryThreshold(time.Nanosecond)
	ctx := WithCaller(context.Background(), Caller{Name: "app", TraceID: "abc"})
	db.Cypher(ctx, "CREATE (n:P) RETURN n")
	db.CypherWithParams(ctx, "MATCH (n) WHERE n.a = $p RETURN n", nil)
	got := db.SlowQueries(10)
	if len(got) != 2 || got[1].Kind != QueryWrite || got[1].User != "app" || got[1].TraceID != "abc" || got[0].Error == "" {
		t.Fatalf("%+v", got)
	}
	db.SetSlowQueryThreshold(0)
	db.Cypher(ctx, "MATCH (n) RETURN n")
	if len(db.SlowQueries(10)) != 2 {
		t.Fatal("threshold 0 must turn the log off")
	}
}

// Prometheus rejects a scrape with malformed or duplicate series.
func TestPrometheusFormat(t *testing.T) {
	db := obsDB(t)
	for i := 0; i < 20; i++ {
		db.Cypher(context.Background(), "MATCH (n) RETURN n")
	}
	var b bytes.Buffer
	db.Metrics().WritePrometheus(&b)
	line := regexp.MustCompile(`^[a-z_]+(\{[a-z_]+="[^"]*"(,[a-z_]+="[^"]*")*\})? [-+0-9.eE]+$`)
	series, typed := map[string]bool{}, map[string]bool{}
	last, buckets := -1.0, 0
	for _, l := range strings.Split(strings.TrimSpace(b.String()), "\n") {
		if f := strings.Fields(l); f[0] == "#" {
			if f[1] == "TYPE" {
				if typed[f[2]] {
					t.Errorf("two TYPE lines for %s", f[2])
				}
				typed[f[2]] = true
			}
			continue
		}
		if !line.MatchString(l) {
			t.Errorf("malformed: %s", l)
		}
		i := strings.LastIndex(l, " ")
		if series[l[:i]] {
			t.Errorf("duplicate series %s", l[:i])
		}
		series[l[:i]] = true
		if strings.HasPrefix(l, `graphdb_query_duration_seconds_bucket{kind="read"`) {
			var v float64
			fmt.Sscan(l[i+1:], &v)
			if v < last {
				t.Errorf("buckets must be cumulative: %s", l)
			}
			last, buckets = v, buckets+1
		}
	}
	if last != 20 || buckets < 10 {
		t.Errorf("%d buckets, the last holds %g", buckets, last)
	}
}

// A stream whose first node did not match used to scan it forever.
func TestStreamSkipsNonMatchingNodes(t *testing.T) {
	for _, shards := range []int{1, 3} {
		o := DefaultOptions()
		o.ShardCount = shards
		db, err := Open(t.TempDir(), o)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2000; i++ {
			db.AddNode(Props{"age": i})
		}
		run := func(ctx context.Context, q string) (n int, err error) {
			ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			it, err := db.CypherStream(ctx, q)
			if err != nil {
				return 0, err
			}
			defer it.Close()
			for it.Next() {
				n++
			}
			return n, it.Err()
		}
		for q, want := range map[string]int{
			"MATCH (n) WHERE n.age >= 1990 RETURN n.age": 10,
			"MATCH (n) WHERE n.age < 0 RETURN n.age":     0,
			"MATCH (n) RETURN n.age":                     2000,
			"MATCH (n) WHERE n.age > 5 RETURN n LIMIT 3": 3,
		} {
			if n, err := run(context.Background(), q); n != want || err != nil {
				t.Errorf("%d shards, %s: %d rows, %v; want %d", shards, q, n, err, want)
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := run(ctx, "MATCH (n) WHERE n.age < 0 RETURN n"); err == nil {
			t.Error("a cancelled stream must stop with an error")
		}
		db.Close()
	}
}

func TestMetricsConcurrentWithCompactionAndClose(t *testing.T) {
	db := obsDB(t)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					db.Metrics().Snapshot()
					db.QueryStats()
					db.Cypher(context.Background(), "CREATE (n:P {a: 1}) RETURN n")
				}
			}
		}()
	}
	for i := 0; i < 5; i++ {
		if _, err := db.Compact(); err != nil {
			t.Fatal(err)
		}
		db.ResetQueryStats()
	}
	db.Close()
	close(stop)
	wg.Wait()
}

func BenchmarkObserveQuery(b *testing.B) {
	db, _ := Open(b.TempDir(), DefaultOptions())
	defer db.Close()
	p, _ := db.parseCached("MATCH (n) RETURN n")
	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			db.observeQuery(ctx, "", p, time.Now(), 1, nil)
		}
	})
}

// Commits of explicit transactions and of the Raft state machine count too.
func TestEveryCommitIsCounted(t *testing.T) {
	db := obsDB(t)
	before, writes := db.Metrics().Histograms().Commit.Count, db.Metrics().CommittedWrites.Load()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.AddNode(Props{"a": 1}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if c, w := db.Metrics().Histograms().Commit.Count-before, db.Metrics().CommittedWrites.Load()-writes; c != 1 || w != 1 {
		t.Errorf("transaction: %d commits, %d writes", c, w)
	}

	before, writes = db.Metrics().Histograms().Commit.Count, db.Metrics().CommittedWrites.Load()
	if err := db.raftTx(db.raftFSM.applied+1, 3, func(*fsmApply) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if c, w := db.Metrics().Histograms().Commit.Count-before, db.Metrics().CommittedWrites.Load()-writes; c != 1 || w != 3 {
		t.Errorf("raft: %d commits, %d writes", c, w)
	}
}
