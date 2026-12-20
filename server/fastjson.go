package server

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strconv"
	"sync"
	"unicode/utf8"

	graphdb "github.com/mstrYoda/goraphdb"
)

var requestBufferPool = sync.Pool{
	New: func() any { return bytes.NewBuffer(make([]byte, 0, 256)) },
}

var jsonBytesPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 1024)
		return &b
	},
}

// decodeJSONBody reads and unmarshals a JSON request body using a pooled
// buffer instead of allocating a decoder/buffer per request.
func decodeJSONRequestBody(r *http.Request, v any) error {
	buf := requestBufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	_, err := io.Copy(buf, r.Body)
	if err != nil {
		requestBufferPool.Put(buf)
		return err
	}
	err = json.Unmarshal(buf.Bytes(), v)
	if buf.Cap() <= 1<<20 {
		buf.Reset()
		requestBufferPool.Put(buf)
	}
	return err
}

const hexDigits = "0123456789abcdef"

func appendHex4(dst []byte, v int) []byte {
	return append(dst, hexDigits[(v>>12)&0xf], hexDigits[(v>>8)&0xf], hexDigits[(v>>4)&0xf], hexDigits[v&0xf])
}

// appendJSONString appends a JSON-quoted string, matching encoding/json's
// escaping of quotes, control characters, HTML-sensitive characters and
// line/paragraph separators for the common valid-UTF-8 case.
func appendJSONString(dst []byte, s string) []byte {
	if !utf8.ValidString(s) {
		b, _ := json.Marshal(s)
		return append(dst, b...)
	}
	dst = append(dst, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		case '<', '>', '&':
			dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
		default:
			if c < 0x20 {
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
				continue
			}
			if c == 0xe2 && i+2 < len(s) && s[i+1] == 0x80 && (s[i+2] == 0xa8 || s[i+2] == 0xa9) {
				dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[s[i+2]&0xf])
				i += 2
				continue
			}
			dst = append(dst, c)
		}
	}
	return append(dst, '"')
}

// appendJSONValue appends a JSON value to dst without reflection for common
// scalar types; complex values fall back to encoding/json for compatibility.
func appendJSONValue(dst []byte, v any) ([]byte, error) {
	switch x := v.(type) {
	case nil:
		return append(dst, "null"...), nil
	case string:
		return appendJSONString(dst, x), nil
	case bool:
		return strconv.AppendBool(dst, x), nil
	case int:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int8:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int16:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int64:
		return strconv.AppendInt(dst, x, 10), nil
	case uint:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint8:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint16:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint32:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint64:
		return strconv.AppendUint(dst, x, 10), nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			b, err := json.Marshal(x)
			if err != nil {
				return nil, err
			}
			return append(dst, b...), nil
		}
		return strconv.AppendFloat(dst, f, 'g', -1, 32), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			b, err := json.Marshal(x)
			if err != nil {
				return nil, err
			}
			return append(dst, b...), nil
		}
		return strconv.AppendFloat(dst, x, 'g', -1, 64), nil
	case json.Number:
		return append(dst, x...), nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return append(dst, b...), nil
	}
}

func appendJSONStringArray(dst []byte, values []string) []byte {
	dst = append(dst, '[')
	for i, s := range values {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONString(dst, s)
	}
	return append(dst, ']')
}

// encodeCypherResponseJSON encodes the standard cyper response envelope. Row
// objects are written column-by-column to avoid per-row map reflection/sorting;
// unexpected row shapes fall back to encoding/json for compatibility.
func encodeCypherResponseJSON(dst []byte, columns []string, rows []map[string]any, graph *graphData, execTimeMs float64) ([]byte, error) {
	dst = append(dst, `{"columns":`...)
	dst = appendJSONStringArray(dst, columns)
	dst = append(dst, `,"rows":[`...)
	for i, row := range rows {
		if i > 0 {
			dst = append(dst, ',')
		}
		fastRow := len(row) == len(columns)
		if fastRow {
			for _, c := range columns {
				if _, ok := row[c]; !ok {
					fastRow = false
					break
				}
			}
		}
		if !fastRow {
			b, err := json.Marshal(row)
			if err != nil {
				return nil, err
			}
			dst = append(dst, b...)
			continue
		}
		dst = append(dst, '{')
		for j, c := range columns {
			if j > 0 {
				dst = append(dst, ',')
			}
			dst = appendJSONString(dst, c)
			dst = append(dst, ':')
			var err error
			dst, err = appendJSONValue(dst, row[c])
			if err != nil {
				return nil, err
			}
		}
		dst = append(dst, '}')
	}
	dst = append(dst, `],"rowCount":`...)
	dst = strconv.AppendInt(dst, int64(len(rows)), 10)
	if graph != nil {
		dst = append(dst, `,"graph":`...)
		b, err := json.Marshal(graph)
		if err != nil {
			return nil, err
		}
		dst = append(dst, b...)
	}
	dst = append(dst, `,"execTimeMs":`...)
	if math.IsNaN(execTimeMs) || math.IsInf(execTimeMs, 0) {
		dst = append(dst, "null"...)
	} else {
		dst = strconv.AppendFloat(dst, execTimeMs, 'g', -1, 64)
	}
	dst = append(dst, '}')
	return dst, nil
}

func encodeCypherBatchResponseJSON(dst []byte, results []*graphdb.CypherResult, graphs []*graphData, execTimeMs float64) ([]byte, error) {
	dst = append(dst, `{"results":[`...)
	totalRows := 0
	for i, result := range results {
		if i > 0 {
			dst = append(dst, ',')
		}
		cols := result.Columns
		if cols == nil {
			cols = []string{}
		}
		rows := result.Rows
		if rows == nil {
			rows = []map[string]any{}
		}
		totalRows += len(rows)
		var graph *graphData
		if i < len(graphs) {
			graph = graphs[i]
		}
		var err error
		dst, err = encodeCypherResponseJSON(dst, cols, rows, graph, execTimeMs)
		if err != nil {
			return nil, err
		}
	}
	dst = append(dst, `],"rowCount":`...)
	dst = strconv.AppendInt(dst, int64(totalRows), 10)
	dst = append(dst, `,"execTimeMs":`...)
	dst = strconv.AppendFloat(dst, execTimeMs, 'g', -1, 64)
	dst = append(dst, '}')
	return dst, nil
}

func writeCypherJSONResponse(w http.ResponseWriter, buf *[]byte, data []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
	if cap(*buf) <= 1<<20 {
		*buf = (*buf)[:0]
		jsonBytesPool.Put(buf)
	}
}
