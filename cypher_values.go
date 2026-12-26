package graphdb

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Rules for Cypher values, shared by every part of the engine.

// plainValue gives stored numbers the types int64 and float64.
func plainValue(v any) any {
	switch v.(type) {
	case nil, string, int64, float64, bool, *Node, *Edge, *PathValue, Vector:
		return v
	}
	switch x := v.(type) {
	case []string:
		out := make([]any, len(x))
		for i := range x {
			out[i] = x[i]
		}
		return out
	case Props:
		return normalizeParam(map[string]any(x))
	}
	return normalizeParam(v)
}

// equalValues compares like the operator =. The result is null if it depends on
// a null, also inside lists and maps.
func equalValues(a, b any) any {
	if isNull(a) || isNull(b) {
		return nil
	}
	a, b = plainValue(a), plainValue(b)
	if af, ok := toFloat64(a); ok {
		bf, ok := toFloat64(b)
		if !ok {
			return false
		}
		ai, aok := a.(int64)
		bi, bok := b.(int64)
		if aok && bok {
			return ai == bi
		}
		return af == bf
	}
	switch x := a.(type) {
	case string:
		y, ok := b.(string)
		return ok && x == y
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	case *Node:
		y, ok := b.(*Node)
		return ok && x.ID == y.ID
	case *Edge:
		y, ok := b.(*Edge)
		return ok && x.ID == y.ID
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		var res any = true
		for i := range x {
			switch equalValues(x[i], y[i]) {
			case false:
				return false
			case nil:
				res = nil
			}
		}
		return res
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		var res any = true
		for k := range x {
			v, ok := y[k]
			if !ok {
				return false
			}
			switch equalValues(x[k], v) {
			case false:
				return false
			case nil:
				res = nil
			}
		}
		return res
	}
	return orderValues(a, b) == 0
}

// The order of types in ORDER BY, min() and max(): null is the largest value.
func orderRank(v any) int {
	if isNull(v) {
		return 9
	}
	switch x := v.(type) {
	case map[string]any, Props:
		return 0
	case *Node:
		return 1
	case *Edge:
		return 2
	case []any:
		return 3
	case *PathValue:
		return 4
	case string:
		return 5
	case bool:
		return 6
	case float64:
		if math.IsNaN(x) {
			return 8
		}
		return 7
	}
	if _, ok := toFloat64(v); ok {
		return 7
	}
	return 4
}

// orderValues orders all values, for ORDER BY, min() and max().
func orderValues(a, b any) int {
	// The common cases first.
	switch x := a.(type) {
	case int64:
		if y, ok := b.(int64); ok {
			return cmp.Compare(x, y)
		}
	case string:
		if y, ok := b.(string); ok {
			return strings.Compare(x, y)
		}
	case float64:
		if y, ok := b.(float64); ok {
			return cmp.Compare(x, y)
		}
	}
	a, b = plainValue(a), plainValue(b)
	ra, rb := orderRank(a), orderRank(b)
	if ra != rb {
		return cmp.Compare(ra, rb)
	}
	switch ra {
	case 0:
		x, y := a.(map[string]any), b.(map[string]any)
		kx, ky := slices.Sorted(maps.Keys(x)), slices.Sorted(maps.Keys(y))
		if c := slices.Compare(kx, ky); c != 0 {
			return c
		}
		for _, k := range kx {
			if c := orderValues(x[k], y[k]); c != 0 {
				return c
			}
		}
		return 0
	case 1:
		return cmp.Compare(a.(*Node).ID, b.(*Node).ID)
	case 2:
		return cmp.Compare(a.(*Edge).ID, b.(*Edge).ID)
	case 3:
		return slices.CompareFunc(a.([]any), b.([]any), orderValues)
	case 5:
		return strings.Compare(a.(string), b.(string))
	case 6:
		x, y := a.(bool), b.(bool)
		switch {
		case x == y:
			return 0
		case y:
			return -1
		}
		return 1
	case 7:
		if x, ok := a.(int64); ok {
			if y, ok := b.(int64); ok {
				return cmp.Compare(x, y)
			}
		}
		x, _ := toFloat64(a)
		y, _ := toFloat64(b)
		return cmp.Compare(x, y)
	case 8, 9:
		return 0
	}
	return strings.Compare(string(appendValueKey(nil, a)), string(appendValueKey(nil, b)))
}

// orderScores orders search scores: none is the lowest, so that ORDER BY score
// DESC starts with the best match and not with what does not match.
func orderScores(a, b any) int {
	if isNull(a) != isNull(b) {
		return -orderValues(a, b)
	}
	return orderValues(a, b)
}

// appendValueKey appends a key that is equal for values that DISTINCT and
// grouping treat as the same.
func appendValueKey(b []byte, v any) []byte {
	if isNull(v) {
		return append(b, 'z')
	}
	text := func(tag byte, s string) []byte {
		b = append(b, tag)
		b = binary.AppendUvarint(b, uint64(len(s)))
		return append(b, s...)
	}
	switch x := plainValue(v).(type) {
	case string:
		return text('s', x)
	case bool:
		if x {
			return append(b, 't')
		}
		return append(b, 'f')
	case int64:
		return binary.BigEndian.AppendUint64(append(b, 'i'), uint64(x))
	case float64:
		if i := int64(x); float64(i) == x && math.Abs(x) < 1<<63 {
			return binary.BigEndian.AppendUint64(append(b, 'i'), uint64(i))
		}
		return binary.BigEndian.AppendUint64(append(b, 'd'), math.Float64bits(x))
	case *Node:
		return binary.BigEndian.AppendUint64(append(b, 'n'), uint64(x.ID))
	case *Edge:
		return binary.BigEndian.AppendUint64(append(b, 'e'), uint64(x.ID))
	case *PathValue:
		b = binary.AppendUvarint(append(b, 'p'), uint64(len(x.Nodes)))
		for _, n := range x.Nodes {
			b = binary.BigEndian.AppendUint64(b, uint64(n.ID))
		}
		for _, e := range x.Edges {
			b = binary.BigEndian.AppendUint64(b, uint64(e.ID))
		}
		return b
	case []any:
		b = binary.AppendUvarint(append(b, 'l'), uint64(len(x)))
		for _, v := range x {
			b = appendValueKey(b, v)
		}
		return b
	case map[string]any:
		b = binary.AppendUvarint(append(b, 'm'), uint64(len(x)))
		for _, k := range slices.Sorted(maps.Keys(x)) {
			b = text('s', k)
			b = appendValueKey(b, x[k])
		}
		return b
	default:
		return text('?', fmt.Sprintf("%T%v", x, x))
	}
}

// floatText writes a float like toString().
func floatText(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	if a := math.Abs(f); a != 0 && (a < 1e-3 || a >= 1e7) {
		s := strings.Replace(strconv.FormatFloat(f, 'E', -1, 64), "E+", "E", 1)
		mant, exp, _ := strings.Cut(s, "E")
		if !strings.Contains(mant, ".") {
			mant += ".0"
		}
		n, _ := strconv.Atoi(exp)
		return mant + "E" + strconv.Itoa(n)
	}
	s := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

// typeName names the type of a value in error messages.
func typeName(v any) string {
	if isNull(v) {
		return "null"
	}
	switch v.(type) {
	case string:
		return "a string"
	case bool:
		return "a boolean"
	case int64:
		return "an integer"
	case float64:
		return "a float"
	case []any:
		return "a list"
	case map[string]any:
		return "a map"
	case *Node:
		return "a node"
	case *Edge:
		return "a relationship"
	case *PathValue:
		return "a path"
	case Vector:
		return "a vector"
	}
	return fmt.Sprintf("%T", v)
}

// arithmetic applies + - * / % ^.
func arithmetic(op string, a, b any) (any, error) {
	if isNull(a) || isNull(b) {
		return nil, nil
	}
	a, b = plainValue(a), plainValue(b)
	bad := func() (any, error) {
		return nil, fmt.Errorf("cypher exec: cannot apply %s to %s and %s", op, typeName(a), typeName(b))
	}
	x, xi := a.(int64)
	y, yi := b.(int64)
	if xi && yi && op != "^" {
		overflow := func(ok bool, v int64) (any, error) {
			if !ok {
				return nil, fmt.Errorf("cypher exec: %d %s %d is too large for an integer", x, op, y)
			}
			return v, nil
		}
		switch op {
		case "+":
			r := x + y
			return overflow((r > x) == (y > 0), r)
		case "-":
			r := x - y
			return overflow((r < x) == (y > 0), r)
		case "*":
			r := x * y
			return overflow(x == 0 || r/x == y && !(x == -1 && y == math.MinInt64), r)
		}
		if y == 0 {
			return nil, fmt.Errorf("cypher exec: division by zero")
		}
		if op == "/" {
			return overflow(!(x == math.MinInt64 && y == -1), x/y)
		}
		if y == -1 {
			return int64(0), nil
		}
		return x % y, nil
	}
	fx, xok := toFloat64(a)
	fy, yok := toFloat64(b)
	if xok && yok {
		switch op {
		case "+":
			return fx + fy, nil
		case "-":
			return fx - fy, nil
		case "*":
			return fx * fy, nil
		case "/":
			return fx / fy, nil
		case "%":
			return math.Mod(fx, fy), nil
		case "^":
			return math.Pow(fx, fy), nil
		}
	}
	if op != "+" {
		return bad()
	}
	la, aList := a.([]any)
	lb, bList := b.([]any)
	switch {
	case aList && bList:
		return append(slices.Clone(la), lb...), nil
	case aList:
		return append(slices.Clone(la), b), nil
	case bList:
		return append([]any{a}, lb...), nil
	}
	sa, aStr := a.(string)
	sb, bStr := b.(string)
	number := func(v any) string {
		if f, ok := v.(float64); ok {
			return floatText(f)
		}
		return fmt.Sprint(v)
	}
	switch {
	case aStr && bStr:
		return sa + sb, nil
	case aStr && yok:
		return sa + number(b), nil
	case bStr && xok:
		return number(a) + sb, nil
	}
	return bad()
}
