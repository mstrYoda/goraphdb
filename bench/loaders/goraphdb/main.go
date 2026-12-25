// Command goraphdb-loader bulk-loads the synthetic benchmark dataset directly
// into a goraphdb data directory using the public Go API (the canonical
// offline load path, analogous to neo4j-admin import and PostgreSQL COPY).
//
// Nodes are written with DB.AddNodeBatchWithLabels (nodes + labels + label
// index in one transaction per batch), edges with AddEdgeBatch. Indexes are
// created after loading.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strconv"
	"strings"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

func main() {
	dataDir := flag.String("data", "/data", "goraphdb data directory")
	dataset := flag.String("dataset", "/dataset", "dataset directory")
	batchSize := flag.Int("batch", 100_000, "batch size for nodes/edges; larger ones rewrite fewer pages but need more memory")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile of the load to this file")
	flag.Parse()
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			fatal(err)
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			fatal(err)
		}
		defer pprof.StopCPUProfile()
	}

	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		fatal(err)
	}

	opts := graphdb.DefaultOptions()
	// Bulk load skips per-commit fsync, like neo4j-admin import and PostgreSQL
	// COPY. The server then runs with its default durable config (sync).
	opts.NoSync = true
	opts.SlowQueryThreshold = 0

	t0 := time.Now()
	db, err := graphdb.Open(*dataDir, opts)
	if err != nil {
		fatal(err)
	}
	defer db.Close()
	openDur := time.Since(t0)

	personIDs := loadNodes(db, filepath.Join(*dataset, "persons.tsv"), "Person", *batchSize,
		func(f []string) graphdb.Props {
			id, _ := strconv.ParseInt(f[0], 10, 64)
			age, _ := strconv.ParseInt(f[2], 10, 64)
			return graphdb.Props{"id": id, "name": f[1], "age": age, "city": f[3]}
		})
	fmt.Printf("loaded %d Person nodes, %.1f s\n", len(personIDs), time.Since(t0).Seconds())

	movieIDs := loadNodes(db, filepath.Join(*dataset, "movies.tsv"), "Movie", *batchSize,
		func(f []string) graphdb.Props {
			id, _ := strconv.ParseInt(f[0], 10, 64)
			year, _ := strconv.ParseInt(f[2], 10, 64)
			return graphdb.Props{"id": id, "title": f[1], "year": year}
		})
	fmt.Printf("loaded %d Movie nodes\n", len(movieIDs))

	follows := loadEdges(db, filepath.Join(*dataset, "follows.tsv"), "FOLLOWS", *batchSize, personIDs, movieIDs, true)
	fmt.Printf("loaded %d FOLLOWS edges, %.1f s\n", follows, time.Since(t0).Seconds())

	acted := loadEdges(db, filepath.Join(*dataset, "acted.tsv"), "ACTED_IN", *batchSize, personIDs, movieIDs, false)
	fmt.Printf("loaded %d ACTED_IN edges\n", acted)

	tUC := time.Now()
	if err := db.CreateUniqueConstraint("Person", "name"); err != nil {
		fatal(fmt.Errorf("unique constraint: %w", err))
	}
	uniqueDur := time.Since(tUC)
	fmt.Printf("unique constraint built in %.1f ms\n", float64(uniqueDur.Microseconds())/1000)

	tIdx := time.Now()
	if err := db.CreateIndexes("name", "id"); err != nil {
		fatal(fmt.Errorf("create indexes: %w", err))
	}
	indexDur := time.Since(tIdx)

	report := map[string]any{
		"backend":         "goraphdb",
		"open_ms":         float64(openDur.Microseconds()) / 1000,
		"unique_index_ms": float64(uniqueDur.Microseconds()) / 1000,
		"indexes_ms":      float64(indexDur.Microseconds()) / 1000,
		"persons":         len(personIDs),
		"movies":          len(movieIDs),
		"follows":         follows,
		"acted_in":        acted,
		"total_ms":        float64(time.Since(t0).Microseconds()) / 1000,
		"nodes_loaded":    db.NodeCount(),
		"edges_loaded":    db.EdgeCount(),
	}
	out, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(out))
}

func loadNodes(db *graphdb.DB, path, label string, batch int, props func([]string) graphdb.Props) []graphdb.NodeID {
	f, err := os.Open(path)
	if err != nil {
		fatal(err)
	}
	defer f.Close()

	var ids []graphdb.NodeID
	var pending []graphdb.Props
	flush := func() {
		if len(pending) == 0 {
			return
		}
		batchIDs, err := db.AddNodeBatchWithLabels([]string{label}, pending)
		if err != nil {
			fatal(fmt.Errorf("add nodes: %w", err))
		}
		ids = append(ids, batchIDs...)
		pending = pending[:0]
	}

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			continue
		}
		pending = append(pending, props(strings.Split(line, "\t")))
		if len(pending) >= batch {
			flush()
		}
	}
	if err := sc.Err(); err != nil {
		fatal(err)
	}
	flush()
	return ids
}

func loadEdges(db *graphdb.DB, path, label string, batch int, personIDs, movieIDs []graphdb.NodeID, edgeProps bool) int {
	f, err := os.Open(path)
	if err != nil {
		fatal(err)
	}
	defer f.Close()

	var pending []graphdb.Edge
	total := 0
	flush := func() {
		if len(pending) == 0 {
			return
		}
		if _, err := db.AddEdgeBatch(pending); err != nil {
			fatal(fmt.Errorf("add edges: %w", err))
		}
		total += len(pending)
		pending = pending[:0]
	}

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		src, _ := strconv.Atoi(fields[0])
		dst, _ := strconv.Atoi(fields[1])
		var from, to graphdb.NodeID
		if label == "FOLLOWS" {
			from = personIDs[src]
			to = personIDs[dst]
		} else {
			from = personIDs[src]
			to = movieIDs[dst]
		}
		e := graphdb.Edge{From: from, To: to, Label: label}
		if edgeProps && len(fields) > 2 {
			since, _ := strconv.ParseInt(fields[2], 10, 64)
			e.Props = graphdb.Props{"since": since}
		}
		pending = append(pending, e)
		if len(pending) >= batch {
			flush()
		}
	}
	if err := sc.Err(); err != nil {
		fatal(err)
	}
	flush()
	return total
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "goraphdb-loader:", err)
	os.Exit(1)
}
