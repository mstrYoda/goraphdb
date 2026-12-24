package graphdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"unsafe"

	bolt "github.com/mstrYoda/goraphdb/internal/bbolt"
)

// ---------------------------------------------------------------------------
// Vectors (embeddings)
//
// A node can hold one vector per property name. Vectors are stored apart from
// the node's properties, in bucketVectors:
//
//	property \0 nodeID(8)  →  version(1) zero(3) length(4) float32...
//
// so all vectors of a property are contiguous, and reading or updating a node
// does not touch them. Numbers are little-endian. "length" is the vector's
// Euclidean length as float32; it saves computing it for every comparison and
// is stored by the writer, so replicas hold identical bytes.
//
// Search is exact: it compares the query with every candidate (vector_search.go).
// See vector-search-plan.md.
// ---------------------------------------------------------------------------

// Vector is an embedding. In Cypher, vector(list) creates one; assigning it to
// a node property stores it in the vector storage.
type Vector []float32

// MaxVectorDimensions is the largest supported number of dimensions.
const MaxVectorDimensions = 4096

const (
	vectorVersion    = 1
	vectorHeaderSize = 8
)

var (
	// ErrInvalidVector is returned for a vector that cannot be stored or
	// searched for: empty, too long, all zero, or with NaN or infinite numbers.
	ErrInvalidVector = errors.New("graphdb: invalid vector")
	// ErrVectorDimensions is returned when a vector does not have the same
	// number of dimensions as the vectors stored under the property.
	ErrVectorDimensions = errors.New("graphdb: wrong number of vector dimensions")
)

// checkVector validates v and returns its Euclidean length.
func checkVector(v []float32) (float32, error) {
	if len(v) == 0 || len(v) > MaxVectorDimensions {
		return 0, fmt.Errorf("%w: %d dimensions, want 1 to %d", ErrInvalidVector, len(v), MaxVectorDimensions)
	}
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	norm := float32(math.Sqrt(sum))
	// NaN and infinite elements end up here too. A squared length outside the
	// float32 range would break the float32 arithmetic of the search.
	if !(sum >= math.SmallestNonzeroFloat32 && sum <= math.MaxFloat32) {
		return 0, fmt.Errorf("%w: its length is zero, too small, too large or not a number", ErrInvalidVector)
	}
	return norm, nil
}

func checkVectorProperty(name string) error {
	if name == "" || len(name) > 1024 || strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("graphdb: invalid vector property name %q", name)
	}
	return nil
}

func encodeVector(v []float32) ([]byte, error) {
	norm, err := checkVector(v)
	if err != nil {
		return nil, err
	}
	out := make([]byte, vectorHeaderSize, vectorHeaderSize+4*len(v))
	out[0] = vectorVersion
	binary.LittleEndian.PutUint32(out[4:], math.Float32bits(norm))
	for _, x := range v {
		out = binary.LittleEndian.AppendUint32(out, math.Float32bits(x))
	}
	return out, nil
}

// checkVectorData validates the encoding of a stored or replicated vector.
func checkVectorData(data []byte) error {
	if len(data) <= vectorHeaderSize || len(data)%4 != 0 || data[0] != vectorVersion {
		return errors.New("graphdb: unknown or damaged vector encoding")
	}
	return nil
}

// rawFloats is true where float32 values can be read in place from the
// (unaligned) pages of the database file.
const rawFloats = runtime.GOARCH == "amd64" || runtime.GOARCH == "arm64"

// vectorValues returns the numbers of an encoded vector and its length. The
// slice may point into data (never write to it) or into *scratch.
func vectorValues(data []byte, scratch *[]float32) ([]float32, float32, error) {
	if err := checkVectorData(data); err != nil {
		return nil, 0, err
	}
	norm := math.Float32frombits(binary.LittleEndian.Uint32(data[4:]))
	data = data[vectorHeaderSize:]
	n := len(data) / 4
	if rawFloats {
		return unsafe.Slice((*float32)(unsafe.Pointer(unsafe.SliceData(data))), n), norm, nil
	}
	if cap(*scratch) < n {
		*scratch = make([]float32, n)
	}
	out := (*scratch)[:n]
	for i := range out {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(data[4*i:]))
	}
	return out, norm, nil
}

func vectorPrefix(name string) []byte { return append([]byte(name), 0) }

func vectorKey(name string, id NodeID) []byte {
	key := make([]byte, 0, len(name)+9)
	key = append(append(key, name...), 0)
	return binary.BigEndian.AppendUint64(key, uint64(id))
}

// setVectorInTx stores an encoded vector, or removes it if data is empty.
func setVectorInTx(tx *bolt.Tx, id NodeID, name string, data []byte) error {
	b := tx.Bucket(bucketVectors)
	if len(data) == 0 {
		return b.Delete(vectorKey(name, id))
	}
	if err := checkVectorData(data); err != nil {
		return err
	}
	if tx.Bucket(bucketNodes).Get(encodeNodeID(id)) == nil {
		return fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	// Compare with any other vector of the property. The node's own vector may
	// be replaced by one of another size.
	key, prefix := vectorKey(name, id), vectorPrefix(name)
	c := b.Cursor()
	k, v := c.Seek(prefix)
	if bytes.Equal(k, key) {
		k, v = c.Next()
	}
	if bytes.HasPrefix(k, prefix) && len(v) != len(data) {
		return vectorDimsError(name, len(data), len(v))
	}
	return b.Put(key, data)
}

func vectorDimsError(name string, got, want int) error {
	return fmt.Errorf("%w: got %d, property %q has %d", ErrVectorDimensions,
		(got-vectorHeaderSize)/4, name, (want-vectorHeaderSize)/4)
}

// deleteNodeVectors removes every vector of a node.
func deleteNodeVectors(tx *bolt.Tx, id NodeID) error {
	b := tx.Bucket(bucketVectors)
	c := b.Cursor()
	var keys [][]byte
	// One stop per property name: jump behind its last possible key.
	for k, _ := c.First(); len(k) > 9; {
		name := string(k[:len(k)-9])
		if key := vectorKey(name, id); b.Get(key) != nil {
			keys = append(keys, key)
		}
		k, _ = c.Seek(append(vectorKey(name, math.MaxUint64), 0))
	}
	for _, key := range keys {
		if err := b.Delete(key); err != nil {
			return err
		}
	}
	return nil
}

// deleteNilVectors removes the vectors named by nil values of a property
// update: nil removes the property, whichever way it is stored.
func deleteNilVectors(tx *bolt.Tx, id NodeID, props Props) error {
	for name, v := range props {
		if v == nil {
			if err := tx.Bucket(bucketVectors).Delete(vectorKey(name, id)); err != nil {
				return err
			}
		}
	}
	return nil
}

// readVector calls fn with a stored vector; fn must not keep or modify it.
// It is not called if there is none.
func (db *DB) readVector(id NodeID, name string, fn func(v []float32, norm float32) error) error {
	return db.shardFor(id).view(func(tx *bolt.Tx) error {
		data := tx.Bucket(bucketVectors).Get(vectorKey(name, id))
		if data == nil {
			return nil
		}
		var scratch []float32
		v, norm, err := vectorValues(data, &scratch)
		if err != nil {
			return fmt.Errorf("node %d, vector %q: %w", id, name, err)
		}
		return fn(v, norm)
	})
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

// GetVector returns a node's vector, or nil if it has none under this name.
func (db *DB) GetVector(id NodeID, property string) (Vector, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	var out Vector
	err := db.readVector(id, property, func(v []float32, _ float32) error {
		out = slices.Clone(v)
		return nil
	})
	return out, err
}

// SetVector stores a node's vector under a property name, replacing any
// previous one. All vectors of a property must have the same number of
// dimensions. Vectors do not appear in Node.Props; read them with GetVector.
func (db *DB) SetVector(ctx context.Context, id NodeID, property string, v []float32) error {
	return db.SetVectors(ctx, property, map[NodeID][]float32{id: v})
}

// DeleteVector removes a node's vector, if it has one.
func (db *DB) DeleteVector(ctx context.Context, id NodeID, property string) error {
	return db.writeVectors(ctx, property, []WALSetVector{{ID: id, Property: property}})
}

// vectorBatchBytes bounds how much one transaction or Raft entry of SetVectors
// holds.
const vectorBatchBytes = 1 << 20

// SetVectors stores vectors of many nodes under one property name. Everything
// is validated first; the vectors are then written in transactions of about
// 1 MiB, so an error in a later one leaves the earlier ones stored.
func (db *DB) SetVectors(ctx context.Context, property string, vectors map[NodeID][]float32) error {
	ops := make([]WALSetVector, 0, len(vectors))
	for id, v := range vectors {
		data, err := encodeVector(v)
		if err != nil {
			return fmt.Errorf("node %d: %w", id, err)
		}
		if len(ops) > 0 && len(data) != len(ops[0].Data) {
			return vectorDimsError(property, len(data), len(ops[0].Data))
		}
		ops = append(ops, WALSetVector{ID: id, Property: property, Data: data})
	}
	slices.SortFunc(ops, func(a, b WALSetVector) int {
		if a.ID < b.ID {
			return -1
		}
		return 1
	})
	for len(ops) > 0 {
		n, size := 0, 0
		for n < len(ops) && size < vectorBatchBytes {
			size += len(ops[n].Data)
			n++
		}
		if err := db.writeVectors(ctx, property, ops[:n]); err != nil {
			return err
		}
		ops = ops[n:]
	}
	return nil
}

// writeVectors applies ops, all for the same property. Atomic, except across
// shards.
func (db *DB) writeVectors(ctx context.Context, property string, ops []WALSetVector) error {
	if db.isClosed() {
		return fmt.Errorf("graphdb: database is closed")
	}
	if err := checkVectorProperty(property); err != nil {
		return err
	}
	if err := db.writeGuard(); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if db.RaftMode() {
		pairs := make([]any, 0, 2*len(ops))
		for _, op := range ops {
			pairs = append(pairs, OpSetVector, op)
		}
		_, err := db.propose(ctx, pairs...)
		return err
	}
	defer db.lockWriteOrder()()
	if err := db.checkVectorDimsAllShards(property, ops); err != nil {
		return err
	}
	byShard := make(map[*shard][]WALSetVector, 1)
	for _, op := range ops {
		s := db.shardFor(op.ID)
		byShard[s] = append(byShard[s], op)
	}
	for _, s := range db.shards {
		part := byShard[s]
		if len(part) == 0 {
			continue
		}
		err := s.writeUpdate(ctx, func(tx *bolt.Tx) error {
			for _, op := range part {
				if err := setVectorInTx(tx, op.ID, property, op.Data); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, op := range part {
			if err := db.walAppend(OpSetVector, op); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkVectorDimsAllShards compares new vectors with those on every shard;
// setVectorInTx only sees its own, but knows which one is being replaced. Two first writes at the same time can still
// disagree, which a search then reports.
func (db *DB) checkVectorDimsAllShards(property string, ops []WALSetVector) error {
	data := ops[0].Data
	if len(db.shards) == 1 || len(data) == 0 {
		return nil
	}
	prefix := vectorPrefix(property)
	for _, s := range db.shards {
		if len(ops) == 1 && s == db.shardFor(ops[0].ID) {
			continue
		}
		err := s.view(func(tx *bolt.Tx) error {
			k, v := tx.Bucket(bucketVectors).Cursor().Seek(prefix)
			if bytes.HasPrefix(k, prefix) && len(v) != len(data) {
				return vectorDimsError(property, len(data), len(v))
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// SetVector stores a node's vector within the transaction; an empty v removes
// it.
func (t *Tx) SetVector(id NodeID, property string, v []float32) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActive(); err != nil {
		return err
	}
	if err := checkVectorProperty(property); err != nil {
		return err
	}
	var data []byte
	if len(v) > 0 {
		var err error
		if data, err = encodeVector(v); err != nil {
			return err
		}
	}
	if t.rb != nil {
		return t.rb.setVector(id, property, data)
	}
	btx, err := t.shardTx(t.shardIdxFor(id))
	if err != nil {
		return err
	}
	if err := setVectorInTx(btx, id, property, data); err != nil {
		return err
	}
	t.record(OpSetVector, WALSetVector{ID: id, Property: property, Data: data}, id)
	return nil
}
