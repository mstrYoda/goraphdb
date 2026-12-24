package graphdb

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math"
	"sync"

	"github.com/vmihailenco/msgpack/v5"
)

// Key encoding helpers for bbolt.
// All integer keys use big-endian encoding for proper byte-ordering in B+tree.

// encodeUint64 encodes a uint64 as 8-byte big-endian.
func encodeUint64(v uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, v)
	return buf
}

// decodeUint64 decodes 8-byte big-endian to uint64.
func decodeUint64(b []byte) uint64 {
	return binary.BigEndian.Uint64(b)
}

// encodeNodeID encodes a NodeID as 8-byte big-endian key.
func encodeNodeID(id NodeID) []byte {
	return encodeUint64(uint64(id))
}

// decodeNodeID decodes an 8-byte key to NodeID.
func decodeNodeID(b []byte) NodeID {
	return NodeID(decodeUint64(b))
}

// putNodeID writes id into the first 8 bytes of buf and returns that slice.
// Callers can reuse a local/loop buffer to avoid an allocation per lookup.
func putNodeID(buf []byte, id NodeID) []byte {
	binary.BigEndian.PutUint64(buf[:8], uint64(id))
	return buf[:8]
}

// putEdgeID writes id into the first 8 bytes of buf and returns that slice.
func putEdgeID(buf []byte, id EdgeID) []byte {
	binary.BigEndian.PutUint64(buf[:8], uint64(id))
	return buf[:8]
}

// encodeEdgeID encodes an EdgeID as 8-byte big-endian key.
func encodeEdgeID(id EdgeID) []byte {
	return encodeUint64(uint64(id))
}

// decodeEdgeID decodes an 8-byte key to EdgeID.
func decodeEdgeID(b []byte) EdgeID {
	return EdgeID(decodeUint64(b))
}

// encodeAdjKey creates a composite adjacency key: nodeID(8) + edgeID(8).
// This allows efficient prefix scans for all edges of a given node.
func encodeAdjKey(nodeID NodeID, edgeID EdgeID) []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint64(buf[:8], uint64(nodeID))
	binary.BigEndian.PutUint64(buf[8:], uint64(edgeID))
	return buf
}

// decodeAdjKey decodes a 16-byte adjacency key into nodeID and edgeID.
func decodeAdjKey(b []byte) (NodeID, EdgeID) {
	nodeID := NodeID(binary.BigEndian.Uint64(b[:8]))
	edgeID := EdgeID(binary.BigEndian.Uint64(b[8:]))
	return nodeID, edgeID
}

// encodeAdjValue encodes an adjacency value as binary: nodeID(8) + label bytes.
// This is much faster than JSON — no allocs for label when decoding.
func encodeAdjValue(targetID NodeID, label string) []byte {
	buf := make([]byte, 8+len(label))
	binary.BigEndian.PutUint64(buf[:8], uint64(targetID))
	copy(buf[8:], label)
	return buf
}

// decodeAdjValue decodes a binary adjacency value.
func decodeAdjValue(data []byte) (NodeID, string) {
	if len(data) < 8 {
		return 0, ""
	}
	id := NodeID(binary.BigEndian.Uint64(data[:8]))
	label := string(data[8:])
	return id, label
}

// encodeIndexKey creates a composite index key: prefix + ID.
// Used for label->nodeID and edgeType->edgeID indexes.
func encodeIndexKey(prefix string, id uint64) []byte {
	prefixBytes := []byte(prefix)
	buf := make([]byte, len(prefixBytes)+1+8) // prefix + separator + id
	copy(buf, prefixBytes)
	buf[len(prefixBytes)] = 0x00 // null separator
	binary.BigEndian.PutUint64(buf[len(prefixBytes)+1:], id)
	return buf
}

// encodeIndexPrefix creates just the prefix part of an index key for scanning.
func encodeIndexPrefix(prefix string) []byte {
	prefixBytes := []byte(prefix)
	buf := make([]byte, len(prefixBytes)+1) // prefix + separator
	copy(buf, prefixBytes)
	buf[len(prefixBytes)] = 0x00
	return buf
}

// Magic bytes for property encoding format detection.
const (
	propsMagic    byte = 0x01 // MessagePack without checksum (v1)
	propsMagicCRC byte = 0x02 // MessagePack with CRC32 checksum (v2)
)

// crc32Table is the precomputed Castagnoli CRC32 table (hardware-accelerated on modern CPUs).
var crc32Table = crc32.MakeTable(crc32.Castagnoli)

// encodeScratch is a reusable deterministic MessagePack encoder pair.
// Reusing the encoder and buffer avoids allocating them per node/edge during
// bulk load and writes.
type encodeScratch struct {
	buf bytes.Buffer
	enc *msgpack.Encoder
}

var encodeScratchPool = sync.Pool{
	New: func() any {
		s := &encodeScratch{}
		s.enc = msgpack.NewEncoder(&s.buf)
		s.enc.SetSortMapKeys(true)
		return s
	},
}

var encodedEmptyProps = func() []byte {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.SetSortMapKeys(true)
	if err := enc.Encode(Props{}); err != nil {
		panic(err)
	}
	raw := buf.Bytes()
	out := make([]byte, 1+len(raw)+4)
	out[0] = propsMagicCRC
	copy(out[1:], raw)
	checksum := crc32.Checksum(out[:1+len(raw)], crc32Table)
	binary.BigEndian.PutUint32(out[1+len(raw):], checksum)
	return out
}()

// marshalSorted msgpack-encodes v with map keys in sorted order, so equal
// values always produce identical bytes. Replicas in Raft mode must be
// byte-identical (state checksums compare raw bucket contents); Go map
// iteration order would otherwise make every node encode differently.
func marshalSorted(v any) ([]byte, error) {
	s := encodeScratchPool.Get().(*encodeScratch)
	s.buf.Reset()
	s.enc.Reset(&s.buf)
	s.enc.SetSortMapKeys(true)
	err := s.enc.Encode(v)
	if err != nil {
		encodeScratchPool.Put(s)
		return nil, err
	}
	raw := s.buf.Bytes()
	out := make([]byte, len(raw))
	copy(out, raw)
	encodeScratchPool.Put(s)
	return out, nil
}

// appendProps appends the canonical property encoding to dst:
// magic(1) + msgpack_data + crc32(4).
func appendProps(dst []byte, props Props) ([]byte, error) {
	if len(props) == 0 {
		return append(dst, encodedEmptyProps...), nil
	}
	s := encodeScratchPool.Get().(*encodeScratch)
	s.buf.Reset()
	s.enc.Reset(&s.buf)
	s.enc.SetSortMapKeys(true)
	if err := s.enc.Encode(props); err != nil {
		encodeScratchPool.Put(s)
		return nil, err
	}
	raw := s.buf.Bytes()
	start := len(dst)
	dst = append(dst, propsMagicCRC)
	dst = append(dst, raw...)
	encodeScratchPool.Put(s)
	checksum := crc32.Checksum(dst[start:], crc32Table)
	var c [4]byte
	binary.BigEndian.PutUint32(c[:], checksum)
	dst = append(dst, c[:]...)
	return dst, nil
}

func encodeProps(props Props) ([]byte, error) {
	if len(props) == 0 {
		return encodedEmptyProps, nil
	}
	return appendProps(make([]byte, 0, 64), props)
}

// decodeProps deserializes properties. It auto-detects the format:
//   - 0x02 → MessagePack with CRC32 checksum (current)
//   - 0x01 → MessagePack without checksum (legacy v1)
//   - Otherwise → JSON (legacy data written before the encoding upgrade)
func decodeProps(data []byte) (Props, error) {
	var props Props
	if len(data) > 0 && data[0] == propsMagicCRC {
		// CRC32-protected msgpack.
		if len(data) < 5 {
			return nil, fmt.Errorf("graphdb: props data too short for checksum")
		}
		payload := data[:len(data)-4]
		stored := binary.BigEndian.Uint32(data[len(data)-4:])
		actual := crc32.Checksum(payload, crc32Table)
		if stored != actual {
			return nil, fmt.Errorf("graphdb: props checksum mismatch (stored=%08x actual=%08x)", stored, actual)
		}
		if err := msgpack.Unmarshal(payload[1:], &props); err != nil {
			return nil, err
		}
	} else if len(data) > 0 && data[0] == propsMagic {
		// Legacy msgpack without checksum.
		if err := msgpack.Unmarshal(data[1:], &props); err != nil {
			return nil, err
		}
	} else {
		if err := json.Unmarshal(data, &props); err != nil {
			return nil, err
		}
	}
	if props == nil {
		props = make(Props)
	}
	return props, nil
}

// decodePropsSelective decodes only the requested property keys from a
// property blob, preserving the same format detection and checksum
// verification as decodeProps. Keys not in wanted are skipped without
// allocating strings or property maps for them. Legacy JSON falls back to a
// full decode followed by filtering.
func decodePropsSelective(data []byte, wanted map[string]bool) (Props, error) {
	return decodePropsSelectiveInto(data, wanted, nil)
}

// decodePropsSelectiveInto is decodePropsSelective with an optional reusable
// destination map. When dst is non-nil it is cleared and filled in place so
// scan loops can avoid allocating a map per visited node.
func decodePropsSelectiveInto(data []byte, wanted map[string]bool, dst Props) (Props, error) {
	if len(wanted) == 0 {
		if len(data) > 0 && data[0] == propsMagicCRC {
			if len(data) < 5 {
				return nil, fmt.Errorf("graphdb: props data too short for checksum")
			}
			payload := data[:len(data)-4]
			stored := binary.BigEndian.Uint32(data[len(data)-4:])
			if crc32.Checksum(payload, crc32Table) != stored {
				return nil, fmt.Errorf("graphdb: props checksum mismatch")
			}
		}
		if dst == nil {
			dst = make(Props)
		} else {
			clear(dst)
		}
		return dst, nil
	}

	if dst == nil {
		dst = make(Props, len(wanted))
	} else {
		clear(dst)
	}
	var rawMap []byte
	// loadLegacyFull handles legacy formats through the existing decoder.
	loadLegacyFull := func() (Props, error) {
		full, err := decodeProps(data)
		if err != nil {
			return nil, err
		}
		if dst == nil {
			dst = make(Props, len(wanted))
		} else {
			clear(dst)
		}
		for k := range wanted {
			if v, ok := full[k]; ok {
				dst[k] = v
			}
		}
		return dst, nil
	}

	if len(data) > 0 && data[0] == propsMagicCRC {
		if len(data) < 5 {
			return nil, fmt.Errorf("graphdb: props data too short for checksum")
		}
		payload := data[:len(data)-4]
		stored := binary.BigEndian.Uint32(data[len(data)-4:])
		actual := crc32.Checksum(payload, crc32Table)
		if stored != actual {
			return nil, fmt.Errorf("graphdb: props checksum mismatch (stored=%08x actual=%08x)", stored, actual)
		}
		rawMap = payload[1:]
	} else if len(data) > 0 && data[0] == propsMagic {
		rawMap = data[1:]
	} else {
		return loadLegacyFull()
	}

	count, pos, ok := msgpackMapHeader(rawMap, 0)
	if !ok {
		return loadLegacyFull()
	}
	for i := 0; i < count; i++ {
		keyBytes, next, ok := msgpackStringBytes(rawMap, pos)
		if !ok {
			return loadLegacyFull()
		}
		valStart := next
		valEnd, ok := skipMsgpackValue(rawMap, valStart, 0)
		if !ok {
			return loadLegacyFull()
		}
		pos = valEnd
		if !wanted[string(keyBytes)] {
			continue
		}
		keyString, found := wantedKeyBytes(wanted, keyBytes)
		if !found {
			continue
		}
		valueRaw := rawMap[valStart:valEnd]
		if scalar, ok := decodeMsgpackScalar(valueRaw); ok {
			dst[keyString] = scalar
			continue
		}
		var v any
		if err := msgpack.Unmarshal(valueRaw, &v); err != nil {
			return nil, err
		}
		dst[keyString] = v
	}
	return dst, nil
}

// wantedKeyBytes returns the canonical key string from wanted that matches
// keyBytes without allocating a string for map insertion.
func wantedKeyBytes(wanted map[string]bool, keyBytes []byte) (string, bool) {
	for k := range wanted {
		if len(k) != len(keyBytes) {
			continue
		}
		match := true
		for i := 0; i < len(k); i++ {
			if k[i] != keyBytes[i] {
				match = false
				break
			}
		}
		if match {
			return k, true
		}
	}
	return "", false
}

// bytesEqualString compares raw bytes to a string without allocating.
func bytesEqualString(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := range b {
		if b[i] != s[i] {
			return false
		}
	}
	return true
}

// decodeNodePropFast extracts a single property value from a node property
// blob without allocating a Props map or strings for any other keys. It keeps
// the same checksum/format rules as decodePropsSelectiveInto. ok=false means
// the blob is malformed (callers skip the node just like other decode errors).
func decodeNodePropFast(data []byte, prop string) (any, bool) {
	if len(data) > 0 && data[0] == propsMagicCRC {
		if len(data) < 5 {
			return nil, false
		}
		payload := data[:len(data)-4]
		stored := binary.BigEndian.Uint32(data[len(data)-4:])
		if crc32.Checksum(payload, crc32Table) != stored {
			return nil, false
		}
		return lookupMsgpackProp(payload[1:], prop)
	}
	if len(data) > 0 && data[0] == propsMagic {
		return lookupMsgpackProp(data[1:], prop)
	}
	full, err := decodeProps(data)
	if err != nil {
		return nil, false
	}
	return full[prop], true
}

// lookupMsgpackProp scans a msgpack map for one key and decodes its scalar
// value directly. Missing keys return (nil, true).
func lookupMsgpackProp(rawMap []byte, prop string) (any, bool) {
	count, pos, ok := msgpackMapHeader(rawMap, 0)
	if !ok {
		return nil, false
	}
	for i := 0; i < count; i++ {
		keyBytes, next, ok := msgpackStringBytes(rawMap, pos)
		if !ok {
			return nil, false
		}
		valStart := next
		valEnd, ok := skipMsgpackValue(rawMap, valStart, 0)
		if !ok {
			return nil, false
		}
		pos = valEnd
		if !bytesEqualString(keyBytes, prop) {
			continue
		}
		valueRaw := rawMap[valStart:valEnd]
		if scalar, ok := decodeMsgpackScalar(valueRaw); ok {
			return scalar, true
		}
		var v any
		if err := msgpack.Unmarshal(valueRaw, &v); err != nil {
			return nil, false
		}
		return v, true
	}
	return nil, true
}

// decodeMsgpackScalar decodes common scalar MessagePack values directly,
// matching the Go types returned by msgpack.Unmarshal into interface{}.
// ok=false means the value needs the general msgpack decoder (nested
// arrays/maps/bin/ext or malformed data).
func decodeMsgpackScalar(raw []byte) (any, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	tag := raw[0]
	switch {
	case tag <= 0x7f:
		return int8(tag), true
	case tag >= 0xe0:
		return int8(int8(tag)), true
	case tag >= 0xa0 && tag <= 0xbf:
		n := int(tag & 0x1f)
		if 1+n > len(raw) {
			return nil, false
		}
		return string(raw[1 : 1+n]), true
	}
	switch tag {
	case 0xc0:
		return nil, true
	case 0xc2:
		return false, true
	case 0xc3:
		return true, true
	case 0xca:
		if len(raw) < 5 {
			return nil, false
		}
		return math.Float32frombits(binary.BigEndian.Uint32(raw[1:5])), true
	case 0xcb:
		if len(raw) < 9 {
			return nil, false
		}
		return math.Float64frombits(binary.BigEndian.Uint64(raw[1:9])), true
	case 0xcc:
		if len(raw) < 2 {
			return nil, false
		}
		return raw[1], true
	case 0xcd:
		if len(raw) < 3 {
			return nil, false
		}
		return binary.BigEndian.Uint16(raw[1:3]), true
	case 0xce:
		if len(raw) < 5 {
			return nil, false
		}
		return binary.BigEndian.Uint32(raw[1:5]), true
	case 0xcf:
		if len(raw) < 9 {
			return nil, false
		}
		return binary.BigEndian.Uint64(raw[1:9]), true
	case 0xd0:
		if len(raw) < 2 {
			return nil, false
		}
		return int8(raw[1]), true
	case 0xd1:
		if len(raw) < 3 {
			return nil, false
		}
		return int16(binary.BigEndian.Uint16(raw[1:3])), true
	case 0xd2:
		if len(raw) < 5 {
			return nil, false
		}
		return int32(binary.BigEndian.Uint32(raw[1:5])), true
	case 0xd3:
		if len(raw) < 9 {
			return nil, false
		}
		return int64(binary.BigEndian.Uint64(raw[1:9])), true
	case 0xd9:
		if len(raw) < 2 {
			return nil, false
		}
		n := int(raw[1])
		if 2+n > len(raw) {
			return nil, false
		}
		return string(raw[2 : 2+n]), true
	case 0xda:
		if len(raw) < 3 {
			return nil, false
		}
		n := int(binary.BigEndian.Uint16(raw[1:3]))
		if 3+n > len(raw) {
			return nil, false
		}
		return string(raw[3 : 3+n]), true
	case 0xdb:
		if len(raw) < 5 {
			return nil, false
		}
		n := int(binary.BigEndian.Uint32(raw[1:5]))
		if n < 0 || 5+n > len(raw) {
			return nil, false
		}
		return string(raw[5 : 5+n]), true
	}
	return nil, false
}

func msgpackMapHeader(b []byte, pos int) (int, int, bool) {
	if pos >= len(b) {
		return 0, pos, false
	}
	tag := b[pos]
	switch {
	case tag >= 0x80 && tag <= 0x8f:
		return int(tag & 0x0f), pos + 1, true
	case tag == 0xde:
		if pos+3 > len(b) {
			return 0, pos, false
		}
		return int(binary.BigEndian.Uint16(b[pos+1 : pos+3])), pos + 3, true
	case tag == 0xdf:
		if pos+5 > len(b) {
			return 0, pos, false
		}
		n := binary.BigEndian.Uint32(b[pos+1 : pos+5])
		if uint64(n) > uint64(len(b)) {
			return 0, pos, false
		}
		return int(n), pos + 5, true
	default:
		return 0, pos, false
	}
}

func msgpackStringBytes(b []byte, pos int) ([]byte, int, bool) {
	if pos >= len(b) {
		return nil, pos, false
	}
	tag := b[pos]
	var length int
	switch {
	case tag >= 0xa0 && tag <= 0xbf:
		length = int(tag & 0x1f)
		pos++
	case tag == 0xd9:
		if pos+2 > len(b) {
			return nil, pos, false
		}
		length = int(b[pos+1])
		pos += 2
	case tag == 0xda:
		if pos+3 > len(b) {
			return nil, pos, false
		}
		length = int(binary.BigEndian.Uint16(b[pos+1 : pos+3]))
		pos += 3
	case tag == 0xdb:
		if pos+5 > len(b) {
			return nil, pos, false
		}
		n := binary.BigEndian.Uint32(b[pos+1 : pos+5])
		if uint64(n) > uint64(len(b)) {
			return nil, pos, false
		}
		length = int(n)
		pos += 5
	default:
		return nil, pos, false
	}
	if length < 0 || pos+length > len(b) {
		return nil, pos, false
	}
	return b[pos : pos+length], pos + length, true
}

func skipMsgpackValue(b []byte, pos int, depth int) (int, bool) {
	if depth > 64 || pos >= len(b) {
		return pos, false
	}
	tag := b[pos]
	switch {
	case tag <= 0x7f || tag >= 0xe0: // positive/negative fixint
		return pos + 1, true
	case tag >= 0x80 && tag <= 0x8f: // fixmap
		return skipMsgpackPairs(b, pos+1, int(tag&0x0f), depth)
	case tag >= 0x90 && tag <= 0x9f: // fixarray
		return skipMsgpackItems(b, pos+1, int(tag&0x0f), depth)
	case tag >= 0xa0 && tag <= 0xbf: // fixstr
		n := int(tag & 0x1f)
		if pos+1+n > len(b) {
			return pos, false
		}
		return pos + 1 + n, true
	}
	switch tag {
	case 0xc0, 0xc2, 0xc3:
		return pos + 1, true
	case 0xc4, 0xd9:
		return skipMsgpackBytes(b, pos, 1)
	case 0xc5, 0xda:
		return skipMsgpackBytes(b, pos, 2)
	case 0xc6, 0xdb:
		return skipMsgpackBytes(b, pos, 4)
	case 0xc7:
		return skipMsgpackExt(b, pos, 1)
	case 0xc8:
		return skipMsgpackExt(b, pos, 2)
	case 0xc9:
		return skipMsgpackExt(b, pos, 4)
	case 0xca, 0xce, 0xd2:
		if pos+1+4 > len(b) {
			return pos, false
		}
		return pos + 1 + 4, true
	case 0xcb, 0xcf, 0xd3:
		if pos+1+8 > len(b) {
			return pos, false
		}
		return pos + 1 + 8, true
	case 0xcc, 0xd0:
		if pos+1+1 > len(b) {
			return pos, false
		}
		return pos + 1 + 1, true
	case 0xcd, 0xd1:
		if pos+1+2 > len(b) {
			return pos, false
		}
		return pos + 1 + 2, true
	case 0xd4:
		return skipFixedExt(b, pos, 1)
	case 0xd5:
		return skipFixedExt(b, pos, 2)
	case 0xd6:
		return skipFixedExt(b, pos, 4)
	case 0xd7:
		return skipFixedExt(b, pos, 8)
	case 0xd8:
		return skipFixedExt(b, pos, 16)
	case 0xdc:
		if pos+3 > len(b) {
			return pos, false
		}
		return skipMsgpackItems(b, pos+3, int(binary.BigEndian.Uint16(b[pos+1:pos+3])), depth)
	case 0xdd:
		if pos+5 > len(b) {
			return pos, false
		}
		n := binary.BigEndian.Uint32(b[pos+1 : pos+5])
		if uint64(n) > uint64(len(b)) {
			return pos, false
		}
		return skipMsgpackItems(b, pos+5, int(n), depth)
	case 0xde:
		if pos+3 > len(b) {
			return pos, false
		}
		return skipMsgpackPairs(b, pos+3, int(binary.BigEndian.Uint16(b[pos+1:pos+3])), depth)
	case 0xdf:
		if pos+5 > len(b) {
			return pos, false
		}
		n := binary.BigEndian.Uint32(b[pos+1 : pos+5])
		if uint64(n) > uint64(len(b)) {
			return pos, false
		}
		return skipMsgpackPairs(b, pos+5, int(n), depth)
	default:
		return pos, false
	}
}

func skipMsgpackBytes(b []byte, pos int, lenBytes int) (int, bool) {
	header := 1 + lenBytes
	if pos+header > len(b) {
		return pos, false
	}
	var n int
	switch lenBytes {
	case 1:
		n = int(b[pos+1])
	case 2:
		n = int(binary.BigEndian.Uint16(b[pos+1 : pos+3]))
	case 4:
		u := binary.BigEndian.Uint32(b[pos+1 : pos+5])
		if uint64(u) > uint64(len(b)) {
			return pos, false
		}
		n = int(u)
	}
	if n < 0 || pos+header+n > len(b) {
		return pos, false
	}
	return pos + header + n, true
}

func skipMsgpackExt(b []byte, pos int, lenBytes int) (int, bool) {
	header := 1 + lenBytes + 1 // type byte
	if pos+header > len(b) {
		return pos, false
	}
	var n int
	switch lenBytes {
	case 1:
		n = int(b[pos+1])
	case 2:
		n = int(binary.BigEndian.Uint16(b[pos+1 : pos+3]))
	case 4:
		u := binary.BigEndian.Uint32(b[pos+1 : pos+5])
		if uint64(u) > uint64(len(b)) {
			return pos, false
		}
		n = int(u)
	}
	if n < 0 || pos+header+n > len(b) {
		return pos, false
	}
	return pos + header + n, true
}

func skipFixedExt(b []byte, pos int, payload int) (int, bool) {
	// tag + type byte + payload
	if pos+2+payload > len(b) {
		return pos, false
	}
	return pos + 2 + payload, true
}

func skipMsgpackItems(b []byte, pos int, count int, depth int) (int, bool) {
	for i := 0; i < count; i++ {
		next, ok := skipMsgpackValue(b, pos, depth+1)
		if !ok {
			return pos, false
		}
		pos = next
	}
	return pos, true
}

func skipMsgpackPairs(b []byte, pos int, count int, depth int) (int, bool) {
	for i := 0; i < count; i++ {
		next, ok := skipMsgpackValue(b, pos, depth+1)
		if !ok {
			return pos, false
		}
		next, ok = skipMsgpackValue(b, next, depth+1)
		if !ok {
			return pos, false
		}
		pos = next
	}
	return pos, true
}

// encodeEdge serializes an edge to binary: ID(8) + From(8) + To(8) + labelLen(4) + label + props + crc32(4).
// Fixed-size header avoids serialization overhead for the hot fields.
func encodeEdge(e *Edge) ([]byte, error) {
	return appendEdge(make([]byte, 0, 28+len(e.Label)+48), e)
}

// appendEdge appends a serialized edge to dst and returns the extended slice.
// Callers can append many edges into one arena and hand each disjoint
// subslice to bbolt Put (bbolt retains value slices without copying them).
func appendEdge(dst []byte, e *Edge) ([]byte, error) {
	start := len(dst)
	headerLen := 28 + len(e.Label)
	if cap(dst)-len(dst) < headerLen {
		next := make([]byte, len(dst), len(dst)+headerLen+64)
		copy(next, dst)
		dst = next
	}
	dst = dst[:start+headerLen]
	payload := dst[start:]
	binary.BigEndian.PutUint64(payload[0:8], uint64(e.ID))
	binary.BigEndian.PutUint64(payload[8:16], uint64(e.From))
	binary.BigEndian.PutUint64(payload[16:24], uint64(e.To))
	binary.BigEndian.PutUint32(payload[24:28], uint32(len(e.Label)))
	copy(payload[28:], e.Label)
	var err error
	dst, err = appendProps(dst, e.Props)
	if err != nil {
		return nil, err
	}
	payloadLen := len(dst) - start
	checksum := crc32.Checksum(dst[start:start+payloadLen], crc32Table)
	var c [4]byte
	binary.BigEndian.PutUint32(c[:], checksum)
	dst = append(dst, c[:]...)
	return dst, nil
}

// encodeEdgeInto encodes an edge into dst[:0] and returns the used slice.
func encodeEdgeInto(dst []byte, e *Edge) ([]byte, error) {
	return appendEdge(dst[:0], e)
}

// decodeEdge deserializes a binary edge and verifies the CRC32 checksum.
// Backward compatible: if the CRC32 check fails, falls back to legacy decoding
// (data written before checksums were introduced).
func decodeEdge(data []byte) (*Edge, error) {
	if len(data) < 28 {
		return nil, fmt.Errorf("graphdb: edge data too short (%d bytes)", len(data))
	}

	// Try CRC32-verified decode first (new format: payload + 4-byte CRC).
	if len(data) >= 32 {
		payload := data[:len(data)-4]
		stored := binary.BigEndian.Uint32(data[len(data)-4:])
		actual := crc32.Checksum(payload, crc32Table)
		if stored == actual {
			return decodeEdgePayload(payload)
		}
	}

	// Fallback: legacy edge data without CRC32 trailer.
	return decodeEdgePayload(data)
}

// decodeEdgeHeader decodes edge identity/type fields without deserializing
// its property map. Used by scans that do not filter or project edge props.
func decodeEdgeHeader(data []byte) (*Edge, error) {
	e := &Edge{}
	if err := decodeEdgeHeaderInto(data, e); err != nil {
		return nil, err
	}
	return e, nil
}

func decodeEdgeHeaderInto(data []byte, e *Edge) error {
	if len(data) >= 32 {
		payload := data[:len(data)-4]
		stored := binary.BigEndian.Uint32(data[len(data)-4:])
		if stored == crc32.Checksum(payload, crc32Table) {
			return decodeEdgeHeaderPayloadInto(payload, e)
		}
	}
	return decodeEdgeHeaderPayloadInto(data, e)
}

func decodeEdgeHeaderPayloadInto(payload []byte, e *Edge) error {
	if len(payload) < 28 {
		return fmt.Errorf("graphdb: edge payload too short (%d bytes)", len(payload))
	}
	labelLen := int(binary.BigEndian.Uint32(payload[24:28]))
	if 28+labelLen > len(payload) {
		return fmt.Errorf("graphdb: edge data corrupted")
	}
	e.ID = EdgeID(binary.BigEndian.Uint64(payload[0:8]))
	e.From = NodeID(binary.BigEndian.Uint64(payload[8:16]))
	e.To = NodeID(binary.BigEndian.Uint64(payload[16:24]))
	e.Label = string(payload[28 : 28+labelLen])
	e.Props = nil
	return nil
}

func decodeEdgeHeaderPayload(payload []byte) (*Edge, error) {
	e := &Edge{}
	if err := decodeEdgeHeaderPayloadInto(payload, e); err != nil {
		return nil, err
	}
	return e, nil
}

// decodeEdgePayload decodes the raw edge payload (without CRC32 trailer).
func decodeEdgePayload(payload []byte) (*Edge, error) {
	e, err := decodeEdgeHeaderPayload(payload)
	if err != nil {
		return nil, err
	}
	labelLen := int(binary.BigEndian.Uint32(payload[24:28]))
	propsData := payload[28+labelLen:]
	if len(propsData) > 0 {
		props, err := decodeProps(propsData)
		if err != nil {
			return nil, err
		}
		e.Props = props
	}
	return e, nil
}

// mergeProps returns old updated with set. A nil value removes the property,
// as SET n.x = null does in Cypher. Neither argument is modified.
//
// The replicated log relies on this too: an update op carries a removal as nil.
func mergeProps(old, set Props) Props {
	out := make(Props, len(old)+len(set))
	for k, v := range old {
		out[k] = v
	}
	for k, v := range set {
		if v == nil {
			delete(out, k)
		} else {
			out[k] = v
		}
	}
	return out
}
