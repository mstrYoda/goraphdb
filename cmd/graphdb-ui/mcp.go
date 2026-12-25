package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
	"github.com/mstrYoda/goraphdb/server"
)

// runMCP serves the database to the program that started this one. Only
// protocol messages may go to standard output.
func runMCP(dbPath string, opts graphdb.Options) {
	opts.LockTimeout = 3 * time.Second // the agent's application shows a failed start, but not a waiting one
	db, err := graphdb.Open(dbPath, opts)
	if errors.Is(err, graphdb.ErrDatabaseInUse) {
		log.Fatalf("the database at %s is open in another process. To share it between several applications, start one server (graphdb-ui -db %s) and connect them to http://127.0.0.1:7474/mcp", dbPath, dbPath)
	}
	if err != nil {
		log.Fatalf("failed to open database at %s: %v", dbPath, err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	err = server.New(db, "").ServeMCP(ctx, os.Stdin, os.Stdout)
	if cerr := db.Close(); cerr != nil {
		log.Printf("database close error (the next start recovers): %v", cerr)
	}
	if err != nil {
		log.Fatal(err)
	}
}
