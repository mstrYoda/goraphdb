package graphdb

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// snapshotGraph has persons p0..p(n-1) in a KNOWS ring, an index on idx, a
// unique constraint on Person.uid and a composite index on (city, team).
func snapshotGraph(t *testing.T, n int, opts Options) *DB {
	t.Helper()
	db := testDB(t, opts)
	queries := make([]string, 0, 1000)
	flush := func() {
		if _, err := db.CypherBatch(context.Background(), queries); err != nil {
			t.Fatal(err)
		}
		queries = queries[:0]
	}
	if err := db.CreateIndex("idx"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateCompositeIndex("city", "team"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateUniqueConstraint("Person", "uid"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		queries = append(queries, fmt.Sprintf(`CREATE (n:Person {name: "p%d", age: %d, idx: %d, uid: %d, city: "c%d", team: %d})`, i, i%50, i, i, i%2, i%3))
		if len(queries) == cap(queries) {
			flush()
		}
	}
	flush()
	for i := 0; i < 10; i++ {
		queries = append(queries, fmt.Sprintf(`MATCH (a:Person {idx: %d}), (b:Person {idx: %d}) CREATE (a)-[:KNOWS {w: %d}]->(b)`, i, (i+1)%10, i))
	}
	flush()
	return db
}

// snapshotQueries give the same rows in the same order on unchanged data.
var snapshotQueries = []string{
	`MATCH (n:Person {idx: 1}) RETURN n.name, n.age`,
	`MATCH (n:Person {idx: 1}) RETURN n`,
	`MATCH (n:Person {idx: 100001}) RETURN n.name`, // added later
	`MATCH (n:Person {uid: 2}) RETURN n.name, n.age`,
	`MATCH (n:Person {uid: 100001}) RETURN n.name`,
	`MATCH (n {city: "c1", team: 1}) RETURN count(n)`,
	`MATCH (n:Person {name: "p1"}) RETURN n.age, n.name`, // name gets an index later
	`MATCH (n:Person) WHERE n.idx >= 1 AND n.idx <= 4 RETURN n.name, n.age`,
	`MATCH (n:Person) WHERE n.name = "p3" RETURN n.age`,
	`MATCH (n:Person) RETURN n.name ORDER BY n.idx DESC LIMIT 5`,
	`MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age DESC, n.name LIMIT 5`,
	`MATCH (n:Person) RETURN n.name ORDER BY n.age LIMIT 1`,
	`MATCH (n:Person) RETURN count(*)`,
	`MATCH (n) RETURN count(n)`,
	`MATCH (n:Person) RETURN n.city, count(*) AS c, sum(n.age), max(n.idx) ORDER BY c, n.city`,
	`MATCH (n:Extra) RETURN n.name`,
	`MATCH (a:Person {idx: 1})-[r:KNOWS]->(b) RETURN a.name, r.w, b.name, b.age`,
	`MATCH (a:Person {idx: 1})<-[:KNOWS]-(b) RETURN b.name`,
	`MATCH (a:Person {idx: 1})-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN b.name, c.name`,
	`MATCH (a:Person {idx: 1})-[:KNOWS*1..3]->(b) RETURN count(b)`,
	`MATCH (a:Person)-[r:KNOWS]->(b) RETURN count(r)`,
	`MATCH (a:Person)-[:KNOWS]->(b) WITH a, count(b) AS c RETURN sum(c)`,
	`MATCH (a:Person {idx: 1}) OPTIONAL MATCH (a)-[:LIKES]->(b) RETURN a.name, b`,
	`MATCH (a:Person {idx: 1}), (b:Person {idx: 5}), p = shortestPath((a)-[:KNOWS*..9]->(b)) RETURN length(p)`,
}

// readAll runs every snapshot query and prints the rows, so later changes to
// shared nodes or freed memory cannot hide in the comparison.
func readAll(t *testing.T, run func(context.Context, string) (*CypherResult, error)) map[string]string {
	t.Helper()
	out := make(map[string]string, len(snapshotQueries))
	for _, q := range snapshotQueries {
		res, err := run(context.Background(), q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		out[q] = printRows(res)
	}
	return out
}

func printRows(res *CypherResult) string {
	var sb strings.Builder
	for _, row := range res.Rows {
		for _, c := range res.Columns {
			v := row[c]
			if n, ok := v.(*Node); ok && n != nil {
				v = fmt.Sprintf("node%d%v%v", n.ID, n.Labels, n.Props)
			}
			if e, ok := v.(*Edge); ok && e != nil {
				v = fmt.Sprintf("edge%+v", *e)
			}
			fmt.Fprintf(&sb, "%s=%v ", c, v)
		}
		sb.WriteByte('\n')
	}
	return sb.String()
}

func diffReads(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	for _, q := range snapshotQueries {
		if got[q] != want[q] {
			t.Errorf("%s: %s\n got: %s\nwant: %s", what, q, got[q], want[q])
		}
	}
}

func changeSnapshotGraph(t *testing.T, db *DB) {
	t.Helper()
	for _, q := range []string{
		`CREATE (n:Person:Extra {name: "new", age: 999, idx: 100001, uid: 100001, city: "c1", team: 1})`,
		`MATCH (a:Person {idx: 1}), (b:Person {idx: 100001}) CREATE (a)-[:KNOWS {w: 77}]->(b)`,
		`MATCH (a:Person {idx: 1}), (b:Person {idx: 100001}) CREATE (a)-[:LIKES]->(b)`,
		`MATCH (n:Person {idx: 1}) SET n.age = 777, n.name = "renamed"`,
		`MATCH (n:Person {idx: 4}) SET n.idx = 100004, n.city = "c9"`,
		`MATCH (n:Person {idx: 3}) DETACH DELETE n`,
		`MATCH (a:Person {idx: 5})-[r:KNOWS]->(b) DELETE r`,
	} {
		mustCypher(t, db, q)
	}
	if err := db.CreateIndex("name"); err != nil {
		t.Fatal(err)
	}
	if err := db.DropIndex("idx"); err != nil {
		t.Fatal(err)
	}
	if err := db.DropCompositeIndex("city", "team"); err != nil {
		t.Fatal(err)
	}
	if err := db.DropUniqueConstraint("Person", "uid"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshot_IsFrozen(t *testing.T) {
	sharded := DefaultOptions()
	sharded.ShardCount = 3
	for name, c := range map[string]struct {
		n    int
		opts Options
	}{
		"small":    {20, DefaultOptions()},
		"parallel": {parallelLabelScanThreshold + 100, DefaultOptions()},
		"sharded":  {20, sharded},
	} {
		// warm: the live caches are filled before the snapshot is taken.
		for _, warm := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/warm=%v", name, warm), func(t *testing.T) {
				db := snapshotGraph(t, c.n, c.opts)
				ref, err := db.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				old := readAll(t, ref.Cypher)
				ref.Release()
				if warm {
					diffReads(t, "live before the change", readAll(t, db.Cypher), old)
				}

				snap, err := db.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				defer snap.Release()
				unread, err := db.Snapshot() // first read only after the change
				if err != nil {
					t.Fatal(err)
				}
				defer unread.Release()
				diffReads(t, "snapshot before the change", readAll(t, snap.Cypher), old)

				changeSnapshotGraph(t, db)
				live := readAll(t, db.Cypher)
				if live[snapshotQueries[0]] == old[snapshotQueries[0]] {
					t.Fatal("the change is not visible live")
				}
				for i := 0; i < 2; i++ {
					diffReads(t, "snapshot after the change", readAll(t, snap.Cypher), old)
					diffReads(t, "unread snapshot after the change", readAll(t, unread.Cypher), old)
					// Snapshot reads must not leave old data in the live caches.
					diffReads(t, "live after snapshot reads", readAll(t, db.Cypher), live)
				}

				later, err := db.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				defer later.Release()
				diffReads(t, "new snapshot", readAll(t, later.Cypher), live)
			})
		}
	}
}

// Rows stay usable after Release: nothing may point into the mapped file.
func TestSnapshot_ResultsOutliveRelease(t *testing.T) {
	db := snapshotGraph(t, 20, DefaultOptions())
	mustCypher(t, db, `MATCH (n:Person {idx: 1}) SET n.long = "`+strings.Repeat("x", 5000)+`"`)
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	var results []*CypherResult
	var want []string
	for _, q := range append([]string{`MATCH (n:Person) RETURN n, n.long`, `MATCH (a)-[r]->(b) RETURN r, type(r)`}, snapshotQueries...) {
		res, err := snap.Cypher(context.Background(), q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		results, want = append(results, res), append(want, printRows(res))
	}
	snap.Release()
	changeSnapshotGraph(t, db)
	if err := db.Close(); err != nil { // unmaps the file
		t.Fatal(err)
	}
	for i, res := range results {
		if got := printRows(res); got != want[i] {
			t.Errorf("result %d changed after release", i)
		}
	}
}

func TestSnapshot_ConcurrentQueriesWritesAndRelease(t *testing.T) {
	db := snapshotGraph(t, parallelLabelScanThreshold+100, DefaultOptions())
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	old := readAll(t, snap.Cypher)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_, err := db.Cypher(context.Background(), fmt.Sprintf(`MATCH (n:Person {idx: %d}) SET n.age = %d`, i%10, 1000+i))
			if err != nil {
				t.Errorf("live write: %v", err)
				return
			}
		}
	}()
	var once sync.Once
	warm := make(chan struct{})
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; ; i++ {
				q := snapshotQueries[(i+g)%len(snapshotQueries)]
				res, err := snap.Cypher(context.Background(), q)
				if err != nil {
					// Only the release may end the loop, never a crash.
					if !strings.Contains(err.Error(), "snapshot has been released") {
						t.Errorf("%s: %v", q, err)
					}
					return
				}
				if got := printRows(res); got != old[q] {
					t.Errorf("%s changed: %s", q, got)
				}
				if i == len(snapshotQueries) {
					once.Do(func() { close(warm) })
				}
			}
		}(g)
	}
	<-warm
	var rel sync.WaitGroup
	for i := 0; i < 2; i++ {
		rel.Add(1)
		go func() { defer rel.Done(); snap.Release() }()
	}
	rel.Wait()
	close(stop)
	wg.Wait()
}

// waitDone fails the test if ch is not closed soon.
func waitDone(t *testing.T, what string, ch <-chan error) {
	t.Helper()
	select {
	case err := <-ch:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not finish", what)
	}
}

// Close and Compact wait for open snapshots, as for any read transaction.
func TestSnapshot_CloseWaitsForRelease(t *testing.T) {
	db := snapshotGraph(t, 20, DefaultOptions())
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- db.Close() }()
	select {
	case err := <-done:
		t.Fatalf("Close returned with a snapshot open: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if _, err := snap.Cypher(context.Background(), snapshotQueries[0]); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Errorf("query on a closing database: err = %v", err)
	}
	if _, err := db.Snapshot(); err == nil {
		t.Error("Snapshot on a closing database succeeded")
	}
	snap.Release()
	waitDone(t, "Close", done)
}

func TestSnapshot_CompactWaitsForRelease(t *testing.T) {
	db := snapshotGraph(t, 200, DefaultOptions())
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	old := readAll(t, snap.Cypher)
	done := make(chan error, 1)
	go func() { _, err := db.Compact(); done <- err }()
	select {
	case err := <-done:
		t.Fatalf("Compact returned with a snapshot open: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	diffReads(t, "snapshot during compaction", readAll(t, snap.Cypher), old)
	snap.Release()
	waitDone(t, "Compact", done)
	diffReads(t, "live after compaction", readAll(t, db.Cypher), old)
}

// An index whose entries are missing from the pinned state (the snapshot was
// taken while the index was being dropped) must not hide nodes.
func TestSnapshot_DuringIndexDrop(t *testing.T) {
	db := snapshotGraph(t, 20, DefaultOptions())
	old := readAll(t, db.Cypher)
	if err := db.DropIndex("idx"); err != nil {
		t.Fatal(err)
	}
	if err := db.DropCompositeIndex("city", "team"); err != nil {
		t.Fatal(err)
	}
	if err := db.DropUniqueConstraint("Person", "uid"); err != nil {
		t.Fatal(err)
	}
	// Definitions are removed after the entries: put them back.
	for _, k := range []string{schemaIndexPrefix + "idx", schemaRangePrefix + "idx", schemaCompositePrefix + newCompositeIndexDef([]string{"city", "team"}).Key} {
		if err := db.putSchema(k, true); err != nil {
			t.Fatal(err)
		}
	}
	err := db.primaryShard().writeUpdate(context.Background(), func(tx *bolt.Tx) error {
		return tx.Bucket(bucketUniqueMeta).Put(encodeConstraintMetaKey("Person", "uid"), nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	diffReads(t, "snapshot during drop", readAll(t, snap.Cypher), old)
}

func TestSnapshot_CannotBeModified(t *testing.T) {
	db := snapshotGraph(t, 20, DefaultOptions())
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	want := readAll(t, db.Cypher)
	if res, err := snap.Cypher(context.Background(), `EXPLAIN MATCH (n:Person {idx: 1}) RETURN n`); err != nil || res.Plan == nil {
		t.Errorf("EXPLAIN: %v %v", res, err)
	}
	if !reflect.DeepEqual(readAll(t, snap.Cypher), want) {
		t.Error("snapshot differs from the live database")
	}
}
