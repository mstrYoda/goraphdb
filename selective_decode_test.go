package graphdb

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

func TestDecodePropsSelectiveMatchesFullDecode(t *testing.T) {
	full := Props{
		"name":   "Person_7",
		"age":    int64(42),
		"city":   "Istanbul",
		"active": true,
		"nilv":   nil,
		"score":  3.5,
		"f32":    float32(1.5),
		"u64":    uint64(1 << 40),
		"i32":    int32(7),
		"goInt":  int(9),
		"nested": map[string]any{"k": []any{int64(1), "two"}},
		"other":  "skip-me",
	}
	data, err := encodeProps(full)
	if err != nil {
		t.Fatal(err)
	}
	wanted := map[string]bool{
		"name": true, "age": true, "active": true, "nilv": true,
		"score": true, "f32": true, "u64": true, "i32": true, "goInt": true,
	}
	got, err := decodePropsSelective(data, wanted)
	if err != nil {
		t.Fatal(err)
	}
	decodedFull, err := decodeProps(data)
	if err != nil {
		t.Fatal(err)
	}
	for k := range wanted {
		if !reflect.DeepEqual(got[k], decodedFull[k]) {
			t.Fatalf("property %q = %#v (%T), want %#v (%T)", k, got[k], got[k], decodedFull[k], decodedFull[k])
		}
	}
	for k := range got {
		if !wanted[k] {
			t.Fatalf("unexpected decoded property %q", k)
		}
	}
}

func TestDecodePropsSelectiveLegacyAndIntegrity(t *testing.T) {
	props := Props{"name": "Alice", "age": int64(30), "other": "x"}
	wanted := map[string]bool{"name": true}

	raw, err := msgpack.Marshal(props)
	if err != nil {
		t.Fatal(err)
	}
	// Legacy v1: magic 0x01 followed by plain msgpack.
	v1 := append([]byte{propsMagic}, raw...)
	got, err := decodePropsSelective(v1, wanted)
	if err != nil || !reflect.DeepEqual(got, Props{"name": "Alice"}) {
		t.Fatalf("v1 decode = %#v, err=%v", got, err)
	}

	// Legacy JSON.
	jsonData, err := json.Marshal(props)
	if err != nil {
		t.Fatal(err)
	}
	got, err = decodePropsSelective(jsonData, wanted)
	if err != nil || !reflect.DeepEqual(got, Props{"name": "Alice"}) {
		t.Fatalf("json decode = %#v, err=%v", got, err)
	}

	// Current v2 checksum must still be verified.
	v2, err := encodeProps(props)
	if err != nil {
		t.Fatal(err)
	}
	v2[len(v2)-1] ^= 0xff
	if _, err := decodePropsSelective(v2, wanted); err == nil {
		t.Fatal("corrupted checksum was accepted")
	}
}

func TestDecodeNodePropFastMatchesFullDecode(t *testing.T) {
	full := Props{
		"name":   "Person_7",
		"age":    int64(42),
		"active": true,
		"nilv":   nil,
		"score":  3.5,
		"nested": map[string]any{"k": []any{int64(1), "two"}},
	}
	data, err := encodeProps(full)
	if err != nil {
		t.Fatal(err)
	}
	decodedFull, err := decodeProps(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, prop := range []string{"name", "age", "active", "nilv", "score", "nested", "missing"} {
		got, ok := decodeNodePropFast(data, prop)
		if !ok {
			t.Fatalf("decodeNodePropFast(%q) failed", prop)
		}
		if prop == "missing" {
			if got != nil {
				t.Fatalf("missing property = %#v, want nil", got)
			}
			continue
		}
		if !reflect.DeepEqual(got, decodedFull[prop]) {
			t.Fatalf("property %q = %#v (%T), want %#v (%T)", prop, got, got, decodedFull[prop], decodedFull[prop])
		}
	}

	// Legacy v1 and JSON stay compatible.
	raw, err := msgpack.Marshal(full)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := decodeNodePropFast(append([]byte{propsMagic}, raw...), "name"); !ok || got != "Person_7" {
		t.Fatalf("v1 fast decode = %#v, ok=%v", got, ok)
	}
	jsonData, err := json.Marshal(full)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := decodeNodePropFast(jsonData, "age"); !ok || got != float64(42) {
		t.Fatalf("json fast decode = %#v, ok=%v", got, ok)
	}

	// Corrupted checksum is rejected.
	corrupt := append([]byte(nil), data...)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, ok := decodeNodePropFast(corrupt, "name"); ok {
		t.Fatal("corrupted checksum accepted by decodeNodePropFast")
	}
}
