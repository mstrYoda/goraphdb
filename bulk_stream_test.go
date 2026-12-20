package graphdb

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestStreamNodesBatchesAndIndexes(t *testing.T) {
	db := testDB(t)
	if err := db.CreateIndex("name"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateUniqueConstraint("Person", "email"); err != nil {
		t.Fatal(err)
	}
	const total = 23
	next := 0
	var batchSizes []int
	var allIDs []NodeID
	n, err := db.StreamNodes(context.Background(), []string{"Person"}, 7,
		func() (Props, bool, error) {
			if next >= total {
				return nil, false, nil
			}
			i := next
			next++
			return Props{
				"name":  fmt.Sprintf("S%d", i),
				"email": fmt.Sprintf("s%d@example.com", i),
				"age":   int64(i),
			}, true, nil
		},
		func(ids []NodeID) error {
			batchSizes = append(batchSizes, len(ids))
			allIDs = append(allIDs, ids...)
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if n != total || len(allIDs) != total {
		t.Fatalf("imported %d ids=%d, want %d", n, len(allIDs), total)
	}
	wantBatches := []int{7, 7, 7, 2}
	if len(batchSizes) != len(wantBatches) {
		t.Fatalf("batch sizes = %v, want %v", batchSizes, wantBatches)
	}
	for i := range wantBatches {
		if batchSizes[i] != wantBatches[i] {
			t.Fatalf("batch sizes = %v, want %v", batchSizes, wantBatches)
		}
	}
	got, err := db.FindByProperty("name", "S12")
	if err != nil || len(got) != 1 || got[0].ID != allIDs[12] {
		t.Fatalf("indexed lookup = %v, err=%v", got, err)
	}
	uniq, err := db.FindByUniqueConstraint("Person", "email", "s20@example.com")
	if err != nil || uniq == nil || uniq.ID != allIDs[20] {
		t.Fatalf("unique lookup = %v, err=%v", uniq, err)
	}
}

func TestStreamNodesAtomicBatchAndErrors(t *testing.T) {
	db := testDB(t)
	if err := db.CreateUniqueConstraint("Person", "email"); err != nil {
		t.Fatal(err)
	}
	// A duplicate inside a batch rolls back the whole batch.
	i := 0
	props := []Props{
		{"email": "a@x"}, {"email": "b@x"}, {"email": "a@x"}, {"email": "c@x"},
	}
	_, err := db.StreamNodes(context.Background(), []string{"Person"}, 10,
		func() (Props, bool, error) {
			if i >= len(props) {
				return nil, false, nil
			}
			p := props[i]
			i++
			return p, true, nil
		}, nil)
	if !errors.Is(err, ErrUniqueConstraintViolation) {
		t.Fatalf("err = %v, want unique violation", err)
	}
	if db.NodeCount() != 0 {
		t.Fatalf("node count after failed batch = %d, want 0", db.NodeCount())
	}

	// Error from next aborts before flushing partial pending batch.
	j := 0
	boom := errors.New("boom")
	_, err = db.StreamNodes(context.Background(), []string{"Person"}, 5,
		func() (Props, bool, error) {
			j++
			if j == 3 {
				return nil, false, boom
			}
			return Props{"email": fmt.Sprintf("n%d@x", j)}, true, nil
		}, nil)
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if db.NodeCount() != 0 {
		t.Fatalf("pending rows flushed after next error: %d", db.NodeCount())
	}

	// Cancelled context stops before importing.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = db.StreamNodes(ctx, []string{"Person"}, 2,
		func() (Props, bool, error) { return Props{"email": "z@x"}, true, nil }, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel err = %v", err)
	}
	if db.NodeCount() != 0 {
		t.Fatalf("cancelled stream imported %d nodes", db.NodeCount())
	}

	// Error from onBatch stops the stream after the batch that triggered it.
	batches := 0
	cb := 0
	_, err = db.StreamNodes(context.Background(), []string{"Person"}, 2,
		func() (Props, bool, error) {
			cb++
			return Props{"email": fmt.Sprintf("cb%d@x", cb)}, true, nil
		},
		func(ids []NodeID) error {
			batches++
			if batches == 1 {
				return boom
			}
			return nil
		})
	if !errors.Is(err, boom) {
		t.Fatalf("onBatch err = %v, want boom", err)
	}
	if batches != 1 || db.NodeCount() != 2 {
		t.Fatalf("onBatch abort batches=%d nodes=%d, want 1/2", batches, db.NodeCount())
	}
}

func TestStreamEdgesBatchesAndErrors(t *testing.T) {
	db := testDB(t)
	ids := make([]NodeID, 5)
	for i := range ids {
		id, err := db.AddNode(Props{"i": i})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	var next int
	var batchSizes []int
	var edgeIDs []EdgeID
	n, err := db.StreamEdges(context.Background(), 2,
		func() (Edge, bool, error) {
			if next >= len(ids)-1 {
				return Edge{}, false, nil
			}
			e := Edge{From: ids[next], To: ids[next+1], Label: "R", Props: Props{"i": int64(next)}}
			next++
			return e, true, nil
		},
		func(got []EdgeID) error {
			batchSizes = append(batchSizes, len(got))
			edgeIDs = append(edgeIDs, got...)
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if n != 4 || len(edgeIDs) != 4 {
		t.Fatalf("imported edges=%d ids=%d, want 4", n, len(edgeIDs))
	}
	for i, want := range []int{2, 2} {
		if i >= len(batchSizes) || batchSizes[i] != want {
			t.Fatalf("edge batch sizes = %v, want [2 2]", batchSizes)
		}
	}
	if db.EdgeCount() != 4 {
		t.Fatalf("edge count = %d, want 4", db.EdgeCount())
	}
	out, err := db.OutEdges(ids[0])
	if err != nil || len(out) != 1 || out[0].To != ids[1] {
		t.Fatalf("out edges = %v err=%v", out, err)
	}

	// onBatch error aborts after committing the current batch.
	next = 0
	boom := errors.New("edge callback abort")
	_, err = db.StreamEdges(context.Background(), 3,
		func() (Edge, bool, error) {
			if next >= 2 {
				return Edge{}, false, nil
			}
			e := Edge{From: ids[0], To: ids[2], Label: "R2"}
			next++
			return e, true, nil
		}, func([]EdgeID) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("onBatch edge err = %v, want boom", err)
	}
	if db.EdgeCount() != 6 {
		t.Fatalf("edge count after aborted onBatch = %d, want 6", db.EdgeCount())
	}

	// Cancelled context stops before importing a partial batch.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = db.StreamEdges(ctx, 3, func() (Edge, bool, error) {
		return Edge{From: ids[1], To: ids[2], Label: "R3"}, true, nil
	}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled edge stream err = %v", err)
	}
	if db.EdgeCount() != 6 {
		t.Fatalf("edge count after cancel = %d, want 6", db.EdgeCount())
	}
}
