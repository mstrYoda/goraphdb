// Command age-loader bulk-loads the synthetic benchmark dataset into Apache AGE
// using PostgreSQL COPY (the canonical fast ingest path for AGE/Postgres) and
// creates the indexes an AGE deployment would normally create.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const graphName = "social"

func main() {
	dsn := flag.String("dsn", "postgres://bench:bench@localhost:5455/bench?sslmode=disable", "PostgreSQL DSN")
	dataset := flag.String("dataset", "dataset/out", "dataset directory")
	flag.Parse()

	ctx := context.Background()
	t0 := time.Now()
	conn, err := pgx.Connect(ctx, *dsn)
	if err != nil {
		fatal(err)
	}
	defer conn.Close(ctx)

	mustExec(ctx, conn, `SET search_path = ag_catalog, "$user", public`)
	mustExec(ctx, conn, `LOAD 'age'`)
	mustExec(ctx, conn, `CREATE EXTENSION IF NOT EXISTS age`)
	mustExec(ctx, conn, `SELECT ag_catalog.create_graph('`+graphName+`')`)
	for _, v := range []string{"Person", "Movie", "Event"} {
		mustExec(ctx, conn, fmt.Sprintf(`SELECT ag_catalog.create_vlabel('%s', '%s')`, graphName, v))
	}
	for _, e := range []string{"FOLLOWS", "ACTED_IN"} {
		mustExec(ctx, conn, fmt.Sprintf(`SELECT ag_catalog.create_elabel('%s', '%s')`, graphName, e))
	}

	labels := map[string]int64{}
	seqNames := map[string]string{}
	rows, err := conn.Query(ctx, `SELECT name, id, seq_name FROM ag_catalog.ag_label WHERE graph = (SELECT graphid FROM ag_catalog.ag_graph WHERE name = $1)`, graphName)
	if err != nil {
		fatal(err)
	}
	for rows.Next() {
		var name string
		var id int64
		var seq string
		if err := rows.Scan(&name, &id, &seq); err != nil {
			fatal(err)
		}
		labels[name] = id
		seqNames[name] = seq
	}
	rows.Close()
	for _, need := range []string{"Person", "Movie", "Event", "FOLLOWS", "ACTED_IN"} {
		if labels[need] == 0 {
			fatal(fmt.Errorf("label %s not found (ids: %v)", need, labels))
		}
	}

	// AGE graphid layout (AGE 1.7): upper 16 bits = label id, lower 48 bits = entry id.
	graphid := func(label string, seq int64) string {
		return strconv.FormatInt((labels[label]<<48)|seq, 10)
	}

	// ---- Persons ----
	tCopy := time.Now()
	personCount, err := copyFile(ctx, conn, filepath.Join(*dataset, "persons.tsv"),
		fmt.Sprintf(`COPY %s."Person" (id, properties) FROM STDIN`, graphName),
		func(f []string, seq int64) string {
			id, _ := strconv.ParseInt(f[0], 10, 64)
			age, _ := strconv.ParseInt(f[2], 10, 64)
			props := fmt.Sprintf(`{"id": %d, "name": "%s", "age": %d, "city": "%s"}`, id, f[1], age, f[3])
			return graphid("Person", seq) + "\t" + props
		})
	if err != nil {
		fatal(fmt.Errorf("copy persons: %w", err))
	}
	personsCopy := time.Since(tCopy)
	fmt.Printf("loaded %d Person nodes\n", personCount)

	// ---- Movies ----
	tCopy = time.Now()
	movieCount, err := copyFile(ctx, conn, filepath.Join(*dataset, "movies.tsv"),
		fmt.Sprintf(`COPY %s."Movie" (id, properties) FROM STDIN`, graphName),
		func(f []string, seq int64) string {
			id, _ := strconv.ParseInt(f[0], 10, 64)
			year, _ := strconv.ParseInt(f[2], 10, 64)
			props := fmt.Sprintf(`{"id": %d, "title": "%s", "year": %d}`, id, f[1], year)
			return graphid("Movie", seq) + "\t" + props
		})
	if err != nil {
		fatal(fmt.Errorf("copy movies: %w", err))
	}
	moviesCopy := time.Since(tCopy)
	fmt.Printf("loaded %d Movie nodes\n", movieCount)

	// ---- FOLLOWS ----
	tCopy = time.Now()
	followsCount, err := copyFile(ctx, conn, filepath.Join(*dataset, "follows.tsv"),
		fmt.Sprintf(`COPY %s."FOLLOWS" (id, start_id, end_id, properties) FROM STDIN`, graphName),
		func(f []string, seq int64) string {
			src, _ := strconv.ParseInt(f[0], 10, 64)
			dst, _ := strconv.ParseInt(f[1], 10, 64)
			since, _ := strconv.ParseInt(f[2], 10, 64)
			props := fmt.Sprintf(`{"since": %d}`, since)
			return graphid("FOLLOWS", seq) + "\t" + graphid("Person", src+1) + "\t" + graphid("Person", dst+1) + "\t" + props
		})
	if err != nil {
		fatal(fmt.Errorf("copy follows: %w", err))
	}
	followsCopy := time.Since(tCopy)
	fmt.Printf("loaded %d FOLLOWS edges\n", followsCount)

	// ---- ACTED_IN ----
	tCopy = time.Now()
	actedCount, err := copyFile(ctx, conn, filepath.Join(*dataset, "acted.tsv"),
		fmt.Sprintf(`COPY %s."ACTED_IN" (id, start_id, end_id, properties) FROM STDIN`, graphName),
		func(f []string, seq int64) string {
			person, _ := strconv.ParseInt(f[0], 10, 64)
			movie, _ := strconv.ParseInt(f[1], 10, 64)
			return graphid("ACTED_IN", seq) + "\t" + graphid("Person", person+1) + "\t" + graphid("Movie", movie+1) + "\t{}"
		})
	if err != nil {
		fatal(fmt.Errorf("copy acted_in: %w", err))
	}
	actedCopy := time.Since(tCopy)
	fmt.Printf("loaded %d ACTED_IN edges\n", actedCount)

	// ---- Advance label sequences past the COPY'd graphids ----
	// Raw COPY bypasses the label_id_seq sequences used by Cypher CREATE; without
	// this, new Person/Movie graphids would collide with imported rows.
	tSeq := time.Now()
	for _, lbl := range []string{"Person", "Movie", "Event", "FOLLOWS", "ACTED_IN"} {
		var maxEntry int64
		if err := conn.QueryRow(ctx,
			fmt.Sprintf(`SELECT COALESCE(MAX((id::text)::bigint & 281474976710655), 0) FROM %s."%s"`, graphName, lbl),
		).Scan(&maxEntry); err != nil {
			fatal(fmt.Errorf("max entry %s: %w", lbl, err))
		}
		seq := seqNames[lbl]
		if seq == "" {
			continue
		}
		mustExec(ctx, conn, fmt.Sprintf(`SELECT setval('%s."%s"', %d, false)`, graphName, seq, maxEntry+1))
	}
	seqDur := time.Since(tSeq)

	// ---- Indexes ----
	// AGE 1.7 already creates btree indexes on edge start_id/end_id automatically,
	// so only vertex property indexes are created here.
	tIdx := time.Now()
	stmts := []string{
		// Inline map matches (MATCH (n:Person {name: ...})) compile to agtype containment.
		fmt.Sprintf(`CREATE INDEX person_props_gin ON %s."Person" USING gin (properties)`, graphName),
		// WHERE n.name = ... compiles to agtype_access_operator(...).
		fmt.Sprintf(`CREATE UNIQUE INDEX person_name_uniq ON %s."Person" USING btree (ag_catalog.agtype_access_operator(VARIADIC ARRAY[properties, '"name"'::agtype]))`, graphName),
		fmt.Sprintf(`CREATE INDEX person_id_idx ON %s."Person" USING btree (ag_catalog.agtype_access_operator(VARIADIC ARRAY[properties, '"id"'::agtype]))`, graphName),
		fmt.Sprintf(`CREATE INDEX movie_title_idx ON %s."Movie" USING btree (ag_catalog.agtype_access_operator(VARIADIC ARRAY[properties, '"title"'::agtype]))`, graphName),
	}
	for _, s := range stmts {
		mustExec(ctx, conn, s)
	}
	for _, tbl := range []string{"Person", "Movie", "FOLLOWS", "ACTED_IN", "Event"} {
		mustExec(ctx, conn, fmt.Sprintf(`ANALYZE %s."%s"`, graphName, tbl))
	}
	indexDur := time.Since(tIdx)

	report := map[string]any{
		"backend":         "age",
		"persons":         personCount,
		"movies":          movieCount,
		"follows":         followsCount,
		"acted_in":        actedCount,
		"copy_persons_ms": float64(personsCopy.Microseconds()) / 1000,
		"copy_movies_ms":  float64(moviesCopy.Microseconds()) / 1000,
		"copy_follows_ms": float64(followsCopy.Microseconds()) / 1000,
		"copy_acted_ms":   float64(actedCopy.Microseconds()) / 1000,
		"sequences_ms":    float64(seqDur.Microseconds()) / 1000,
		"indexes_ms":      float64(indexDur.Microseconds()) / 1000,
		"total_ms":        float64(time.Since(t0).Microseconds()) / 1000,
		"labels_created":  labels,
	}
	out, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(out))
}

// copyFile streams a TSV file to a COPY FROM STDIN statement as text rows.
func copyFile(ctx context.Context, conn *pgx.Conn, path, copySQL string, render func(fields []string, seq int64) string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	pr, pw := io.Pipe()
	go func() {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		var seq int64 = 1
		var err error
		for sc.Scan() {
			line := sc.Text()
			if line == "" {
				continue
			}
			_, err = pw.Write([]byte(render(strings.Split(line, "\t"), seq) + "\n"))
			if err != nil {
				break
			}
			seq++
		}
		if serr := sc.Err(); err == nil {
			err = serr
		}
		pw.CloseWithError(err)
	}()

	tag, err := conn.PgConn().CopyFrom(ctx, pr, copySQL)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func mustExec(ctx context.Context, conn *pgx.Conn, sql string) {
	if _, err := conn.Exec(ctx, sql); err != nil {
		fatal(fmt.Errorf("%s: %w", sql, err))
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "age-loader:", err)
	os.Exit(1)
}
