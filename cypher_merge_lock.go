package graphdb

import (
	"errors"
	"fmt"
	"hash/maphash"
	"maps"
	"slices"
	"strings"
	"sync"
)

// ---------------------------------------------------------------------------
// MERGE under concurrency
//
// MERGE looks for a node or relationship and creates it if there is none. Two
// callers that look at the same time must not both create it, so a MERGE locks
// what it may create, from its lookup until its commit:
//
//   - a node: its labels and properties
//   - a relationship: its two nodes
//
// Callers that merge different things do not wait for each other (apart from
// rare hash collisions) and share commits as other writes do. A node with a
// unique constraint needs no lock: the constraint refuses the second one, and
// the statement runs again. Shards check constraints on their own, so
// this only holds for a single shard.
//
// What a MERGE has to create is only known after its lookup. So a statement runs
// without locks first; before it writes, it checks that it holds the locks for
// all it created, and if not takes them and starts again (cyExec.runMerging).
//
// All writes run on one node, the leader, so locks in memory are enough. They do
// not cover a plain CREATE; only a unique constraint does.
// ---------------------------------------------------------------------------

type mergeLocks struct {
	// batch is held for writing by a CypherBatch with a MERGE: it commits after
	// its last statement, and would otherwise collect locks in any order.
	batch sync.RWMutex
	// Locked by index, so that callers cannot wait for each other in a circle.
	nodes [256]sync.Mutex
}

var mergeSeed = maphash.MakeSeed()

func mergeStripe(key string) int { return int(maphash.String(mergeSeed, key) % 256) }

func mergeNodeKey(labels []string, props map[string]any) string {
	var b strings.Builder
	b.WriteString("node")
	for _, l := range slices.Sorted(slices.Values(labels)) {
		fmt.Fprintf(&b, "\x00%s", l)
	}
	for _, k := range slices.Sorted(maps.Keys(props)) {
		fmt.Fprintf(&b, "\x00%s\x01%s", k, valueString(props[k]))
	}
	return b.String()
}

// constraintDecides reports whether a unique constraint alone keeps MERGE from
// creating a node of this pattern twice.
func (db *DB) constraintDecides(labels []string, props map[string]any) bool {
	if len(db.shards) != 1 || !db.atomicWrites() {
		return false
	}
	for _, l := range labels {
		for p := range props {
			if db.HasUniqueConstraint(l, p) {
				return true
			}
		}
	}
	return false
}

// mergeRaceError reports that nothing was written, because a unique value that
// was free at the lookup is taken now: another caller may have created the node.
type mergeRaceError struct{ err error }

func (e *mergeRaceError) Error() string { return e.err.Error() }
func (e *mergeRaceError) Unwrap() error { return e.err }

// raceIfTaken marks a refusal by a unique constraint as worth another attempt.
func raceIfTaken(err error) error {
	if errors.Is(err, ErrUniqueConstraintViolation) {
		return &mergeRaceError{err}
	}
	return err
}

const mergeAttempts = 5
