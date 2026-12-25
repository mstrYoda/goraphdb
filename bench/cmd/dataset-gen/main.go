// Command dataset-gen generates a deterministic synthetic social graph used by
// the goraphdb-vs-neo4j-vs-age benchmark.
//
// Outputs (in -out):
//
//	persons.tsv   id \t name \t age \t city
//	movies.tsv    id \t title \t year
//	follows.tsv   src \t dst \t since
//	acted.tsv     person \t movie
//
//	neo4j/persons.csv  id:ID,name,age:long,city,:LABEL
//	neo4j/movies.csv   id:ID,title,year:long,:LABEL
//	neo4j/follows.csv  :START_ID,:END_ID,since:long,:TYPE
//	neo4j/acted.csv    :START_ID,:END_ID,:TYPE
//
// The graph is fixed (times -scale):
//   - 100,000 Person nodes (each has exactly 5 outgoing FOLLOWS edges)
//   - 10,000 Movie nodes
//   - 500,000 FOLLOWS edges (Person -> Person)
//   - 50,000 ACTED_IN edges (Person -> Movie; persons 0..49999 act in one movie)
package main

import (
	"bufio"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
)

var (
	numPersons = 100_000
	numMovies  = 10_000
	numFollows = 500_000
	numActed   = 50_000
)

func main() {
	out := flag.String("out", "dataset/out", "output directory")
	scale := flag.Int("scale", 1, "multiply all sizes, e.g. 10 for 1M persons and 5M follows")
	flag.Parse()
	if *scale < 1 {
		fmt.Fprintln(os.Stderr, "-scale must be at least 1")
		os.Exit(2)
	}
	numPersons *= *scale
	numMovies *= *scale
	numFollows *= *scale
	numActed *= *scale

	for _, dir := range []string{*out, filepath.Join(*out, "neo4j")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}

	rng := rand.New(rand.NewPCG(42, 99))

	// ---- Persons ----
	{
		tsv := newWriter(filepath.Join(*out, "persons.tsv"))
		csv := newWriter(filepath.Join(*out, "neo4j", "persons.csv"))
		csv.line("import_id:ID,id:long,name,age:long,city,:LABEL")
		for i := 0; i < numPersons; i++ {
			name := fmt.Sprintf("Person_%d", i)
			age := 18 + (i*7+3)%48
			city := fmt.Sprintf("City_%d", (i*31+7)%50)
			tsv.line(fmt.Sprintf("%d\t%s\t%d\t%s", i, name, age, city))
			csv.line(fmt.Sprintf("p%d,%d,%s,%d,%s,Person", i, i, name, age, city))
		}
		tsv.close()
		csv.close()
	}

	// ---- Movies ----
	{
		tsv := newWriter(filepath.Join(*out, "movies.tsv"))
		csv := newWriter(filepath.Join(*out, "neo4j", "movies.csv"))
		csv.line("import_id:ID,id:long,title,year:long,:LABEL")
		for j := 0; j < numMovies; j++ {
			title := fmt.Sprintf("Movie_%d", j)
			year := 1970 + j%56
			tsv.line(fmt.Sprintf("%d\t%s\t%d", j, title, year))
			csv.line(fmt.Sprintf("m%d,%d,%s,%d,Movie", j, j, title, year))
		}
		tsv.close()
		csv.close()
	}

	// ---- FOLLOWS (every person has exactly 5 outgoing edges) ----
	{
		tsv := newWriter(filepath.Join(*out, "follows.tsv"))
		csv := newWriter(filepath.Join(*out, "neo4j", "follows.csv"))
		csv.line(":START_ID,:END_ID,since:long,:TYPE")
		for i := 0; i < numFollows; i++ {
			src := i % numPersons
			dst := rng.IntN(numPersons)
			if dst == src {
				dst = (dst + 1) % numPersons
			}
			since := 2000 + rng.IntN(26)
			tsv.line(fmt.Sprintf("%d\t%d\t%d", src, dst, since))
			csv.line(fmt.Sprintf("p%d,p%d,%d,FOLLOWS", src, dst, since))
		}
		tsv.close()
		csv.close()
	}

	// ---- ACTED_IN ----
	{
		tsv := newWriter(filepath.Join(*out, "acted.tsv"))
		csv := newWriter(filepath.Join(*out, "neo4j", "acted.csv"))
		csv.line(":START_ID,:END_ID,:TYPE")
		for i := 0; i < numActed; i++ {
			person := i % numPersons // persons 0..49999 each act in one movie
			movie := rng.IntN(numMovies)
			tsv.line(fmt.Sprintf("%d\t%d", person, movie))
			csv.line(fmt.Sprintf("p%d,m%d,ACTED_IN", person, movie))
		}
		tsv.close()
		csv.close()
	}

	fmt.Printf("dataset written to %s\n", *out)
}

type writer struct {
	f *os.File
	w *bufio.Writer
}

func newWriter(path string) *writer {
	f, err := os.Create(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	return &writer{f: f, w: bufio.NewWriterSize(f, 1<<20)}
}

func (w *writer) line(s string) {
	if _, err := w.w.WriteString(s); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := w.w.WriteByte('\n'); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func (w *writer) close() {
	if err := w.w.Flush(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := w.f.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
