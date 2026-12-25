package main

import (
	"fmt"
	"io"
	"log"
	"os"

	"github.com/mstrYoda/goraphdb"
	"github.com/mstrYoda/goraphdb/replication"
)

func openBackup(path string) io.ReadCloser {
	if path == "-" {
		return os.Stdin
	}
	f, err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	return f
}

func describeBackup(i graphdb.BackupInfo) string {
	s := fmt.Sprintf("%d nodes, %d edges, %d shard(s), %.1f MB, made %s", i.Nodes, i.Edges, i.Shards, float64(i.Bytes)/1e6, i.CreatedAt.Format("2006-01-02 15:04:05 MST"))
	if i.RaftIndex > 0 {
		s += fmt.Sprintf(", Raft index %d", i.RaftIndex)
	}
	return s
}

// runVerifyBackup implements -verify-backup.
func runVerifyBackup(path string) {
	f := openBackup(path)
	defer f.Close()
	info, err := graphdb.VerifyBackup(f)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("The backup is complete and undamaged:", describeBackup(info))
}

// runRestore implements -restore.
func runRestore(path, dst, nodeID, raftAddr, raftAdvertise, httpAddr string, snapshots replication.SnapshotConfig) {
	if (nodeID == "") != (raftAddr == "") {
		log.Fatal("-restore for a cluster needs both -node-id and -raft-addr; for a standalone server neither")
	}
	f := openBackup(path)
	defer f.Close()
	info, err := graphdb.Restore(f, dst, graphdb.RestoreOptions{ForRaft: nodeID != ""})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Restored and checked:", describeBackup(info))
	if nodeID == "" {
		fmt.Printf("Start it with:   graphdb-ui -db %s -shards %d ...\n", dst, info.Shards)
		return
	}
	firstMember(dst, nodeID, raftAddr, raftAdvertise, httpAddr, snapshots)
}
