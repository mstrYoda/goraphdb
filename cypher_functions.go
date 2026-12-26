package graphdb

import (
	"crypto/rand"
	"fmt"
	"maps"
	"math"
	mrand "math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// cyFunc is a function that can be called in an expression.
type cyFunc struct {
	min, max int  // number of arguments
	nulls    bool // called with null arguments; others return null for them
	fn       func(x *cyExec, a []any) (any, error)
}

func badArg(name string, v any) error {
	return fmt.Errorf("cypher exec: %s() cannot take %s", name, typeName(v))
}

func (c *cyCompiler) call(e *ex, scope *cyScope) (evalFn, error) {
	if isVectorFunc(e.name) {
		return c.vectorCall(e, scope)
	}
	if isSearchFunc(e.name) {
		return nil, compileError(e.pos, "search.text() and search.hybrid() score all rows together, so they can only be used in the RETURN and ORDER BY of a statement")
	}
	f, ok := cyFuncs[e.name]
	if !ok {
		return nil, compileError(e.pos, "unknown function %s()", e.name2)
	}
	if e.star || e.distinct {
		return nil, compileError(e.pos, "%s() is not an aggregate function", e.name2)
	}
	if len(e.args) < f.min || f.max >= 0 && len(e.args) > f.max {
		want := strconv.Itoa(f.min)
		if f.max > f.min {
			want += " to " + strconv.Itoa(f.max)
		}
		return nil, compileError(e.pos, "%s() takes %s argument(s), got %d", e.name2, want, len(e.args))
	}
	if e.name == "id" || e.name == "elementid" {
		c.st.usesID = true
	}
	args, err := c.operands(e, scope)
	if err != nil {
		return nil, err
	}
	return func(x *cyExec, row []any) (any, error) {
		vals := make([]any, len(args))
		for i, a := range args {
			var err error
			if vals[i], err = a(x, row); err != nil {
				return nil, err
			}
			if isNull(vals[i]) {
				if !f.nulls {
					return nil, nil
				}
				vals[i] = nil
			}
		}
		return f.fn(x, vals)
	}, nil
}

func stringFn(name string, f func(string) any) cyFunc {
	return cyFunc{min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
		s, ok := a[0].(string)
		if !ok {
			return nil, badArg(name, a[0])
		}
		return f(s), nil
	}}
}

func floatFn(name string, f func(float64) float64) cyFunc {
	return cyFunc{min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
		v, ok := toFloat64(a[0])
		if !ok {
			return nil, badArg(name, a[0])
		}
		return f(v), nil
	}}
}

func constFn(v float64) cyFunc {
	return cyFunc{fn: func(*cyExec, []any) (any, error) { return v, nil }}
}

func listFn(name string, f func([]any) any) cyFunc {
	return cyFunc{min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
		l, ok := a[0].([]any)
		if !ok {
			return nil, badArg(name, a[0])
		}
		return f(l), nil
	}}
}

// convertFn makes toInteger(), toIntegerOrNull() and toIntegerList() of one
// conversion. It returns false for a type that cannot be converted.
func convertFn(into map[string]cyFunc, name string, f func(any) (any, bool)) {
	lower := strings.ToLower(name)
	into[lower] = cyFunc{min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
		v, ok := f(a[0])
		if !ok {
			return nil, badArg(name, a[0])
		}
		return v, nil
	}}
	into[lower+"ornull"] = cyFunc{min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
		v, _ := f(a[0])
		return v, nil
	}}
	into[lower+"list"] = listFn(name+"List", func(l []any) any {
		out := make([]any, len(l))
		for i, v := range l {
			if !isNull(v) {
				out[i], _ = f(v)
			}
		}
		return out
	})
}

func toIntegerValue(v any) (any, bool) {
	fromFloat := func(f float64) any {
		switch {
		case math.IsNaN(f):
			return int64(0)
		case f >= math.MaxInt64:
			return int64(math.MaxInt64)
		case f <= math.MinInt64:
			return int64(math.MinInt64)
		}
		return int64(f)
	}
	switch v := v.(type) {
	case int64:
		return v, true
	case float64:
		return fromFloat(v), true
	case bool:
		if v {
			return int64(1), true
		}
		return int64(0), true
	case string:
		s := v
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, true
		}
		if f, ok := parseDecimal(s); ok {
			return fromFloat(f), true
		}
		return nil, true
	}
	return nil, false
}

// parseDecimal accepts what a query accepts, not Go's hexadecimal and 1_000.
func parseDecimal(s string) (float64, bool) {
	if strings.ContainsAny(s, "_xXpP") {
		return 0, false
	}
	f, err := strconv.ParseFloat(s, 64)
	return f, err == nil
}

func toFloatValue(v any) (any, bool) {
	if f, ok := toFloat64(v); ok {
		return f, true
	}
	if s, ok := v.(string); ok {
		if f, ok := parseDecimal(strings.TrimSpace(s)); ok {
			return f, true
		}
		return nil, true
	}
	return nil, false
}

func toBooleanValue(v any) (any, bool) {
	switch v := v.(type) {
	case bool:
		return v, true
	case int64:
		return v != 0, true
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true":
			return true, true
		case "false":
			return false, true
		}
		return nil, true
	}
	return nil, false
}

func toStringValue(v any) (any, bool) {
	switch v := v.(type) {
	case string:
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case float64:
		return floatText(v), true
	}
	return nil, false
}

func entityID(v any) (int64, bool, error) {
	id := uint64(0)
	switch v := v.(type) {
	case *Node:
		id = uint64(v.ID)
	case *Edge:
		id = uint64(v.ID)
	default:
		return 0, false, nil
	}
	if id >= firstTemp {
		return 0, true, fmt.Errorf("cypher exec: the ID of something created in the same statement is only known after the last write clause")
	}
	return int64(id), true, nil
}

func intArg(name string, v any) (int64, error) {
	n, ok := v.(int64)
	if !ok {
		return 0, badArg(name, v)
	}
	return n, nil
}

func endNode(name string, end func(*Edge) NodeID) cyFunc {
	return cyFunc{min: 1, max: 1, fn: func(x *cyExec, a []any) (any, error) {
		e, ok := a[0].(*Edge)
		if !ok {
			return nil, badArg(name, a[0])
		}
		n, err := x.view.node(end(e))
		if err != nil || n == nil {
			return nil, err
		}
		return n, nil
	}}
}

var cyFuncs = buildFuncs()

func buildFuncs() map[string]cyFunc {
	f := map[string]cyFunc{
		"id": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			id, ok, err := entityID(a[0])
			if !ok {
				return nil, badArg("id", a[0])
			}
			return id, err
		}},
		"elementid": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			id, ok, err := entityID(a[0])
			if !ok {
				return nil, badArg("elementId", a[0])
			}
			return strconv.FormatInt(id, 10), err
		}},
		"labels": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			n, ok := a[0].(*Node)
			if !ok {
				return nil, badArg("labels", a[0])
			}
			return plainValue(n.Labels), nil
		}},
		"type": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			e, ok := a[0].(*Edge)
			if !ok {
				return nil, badArg("type", a[0])
			}
			return e.Label, nil
		}},
		"keys": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			m, ok := mapOf(a[0])
			if !ok {
				return nil, badArg("keys", a[0])
			}
			return plainValue(slices.Sorted(maps.Keys(m))), nil
		}},
		"properties": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			m, ok := mapOf(a[0])
			if !ok {
				return nil, badArg("properties", a[0])
			}
			if m == nil {
				return map[string]any{}, nil
			}
			return normalizeParam(m), nil
		}},
		"size": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			switch v := a[0].(type) {
			case string:
				return int64(utf8.RuneCountInString(v)), nil
			case []any:
				return int64(len(v)), nil
			}
			return nil, badArg("size", a[0])
		}},
		"length": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			p, ok := a[0].(*PathValue)
			if !ok {
				return nil, badArg("length", a[0])
			}
			return int64(len(p.Edges)), nil
		}},
		"nodes": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			p, ok := a[0].(*PathValue)
			if !ok {
				return nil, badArg("nodes", a[0])
			}
			out := make([]any, len(p.Nodes))
			for i, n := range p.Nodes {
				out[i] = n
			}
			return out, nil
		}},
		"relationships": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			p, ok := a[0].(*PathValue)
			if !ok {
				return nil, badArg("relationships", a[0])
			}
			out := make([]any, len(p.Edges))
			for i, e := range p.Edges {
				out[i] = e
			}
			return out, nil
		}},
		"startnode": endNode("startNode", func(e *Edge) NodeID { return e.From }),
		"endnode":   endNode("endNode", func(e *Edge) NodeID { return e.To }),
		"coalesce": {min: 1, max: -1, nulls: true, fn: func(_ *cyExec, a []any) (any, error) {
			for _, v := range a {
				if v != nil {
					return v, nil
				}
			}
			return nil, nil
		}},
		"nullif": {min: 2, max: 2, nulls: true, fn: func(_ *cyExec, a []any) (any, error) {
			if equalValues(a[0], a[1]) == true {
				return nil, nil
			}
			return a[0], nil
		}},
		"isempty": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			switch v := a[0].(type) {
			case string:
				return v == "", nil
			case []any:
				return len(v) == 0, nil
			case map[string]any:
				return len(v) == 0, nil
			}
			return nil, badArg("isEmpty", a[0])
		}},

		"toupper": stringFn("toUpper", func(s string) any { return strings.ToUpper(s) }),
		"tolower": stringFn("toLower", func(s string) any { return strings.ToLower(s) }),
		"trim":    stringFn("trim", func(s string) any { return strings.TrimSpace(s) }),
		"ltrim":   stringFn("lTrim", func(s string) any { return strings.TrimLeft(s, " \t\r\n") }),
		"rtrim":   stringFn("rTrim", func(s string) any { return strings.TrimRight(s, " \t\r\n") }),
		"reverse": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			switch v := a[0].(type) {
			case string:
				r := []rune(v)
				slices.Reverse(r)
				return string(r), nil
			case []any:
				v = slices.Clone(v)
				slices.Reverse(v)
				return v, nil
			}
			return nil, badArg("reverse", a[0])
		}},
		"replace": {min: 3, max: 3, fn: func(_ *cyExec, a []any) (any, error) {
			var s [3]string
			for i := range s {
				var ok bool
				if s[i], ok = a[i].(string); !ok {
					return nil, badArg("replace", a[i])
				}
			}
			if n := strings.Count(s[0], s[1]); len(s[0])+n*len(s[2]) > maxStringLen {
				return nil, fmt.Errorf("cypher exec: the result of replace() is too long")
			}
			return strings.ReplaceAll(s[0], s[1], s[2]), nil
		}},
		"split": {min: 2, max: 2, fn: func(_ *cyExec, a []any) (any, error) {
			s, ok := a[0].(string)
			sep, ok2 := a[1].(string)
			if !ok || !ok2 {
				return nil, badArg("split", a[0])
			}
			return plainValue(strings.Split(s, sep)), nil
		}},
		"substring": {min: 2, max: 3, fn: func(_ *cyExec, a []any) (any, error) {
			s, ok := a[0].(string)
			if !ok {
				return nil, badArg("substring", a[0])
			}
			r := []rune(s)
			from, err := intArg("substring", a[1])
			if err != nil {
				return nil, err
			}
			n := int64(len(r))
			if len(a) == 3 {
				if n, err = intArg("substring", a[2]); err != nil {
					return nil, err
				}
			}
			if from < 0 || n < 0 {
				return nil, fmt.Errorf("cypher exec: substring() needs a start and a length that are not negative")
			}
			from = min(from, int64(len(r)))
			return string(r[from : from+min(n, int64(len(r))-from)]), nil
		}},
		"left":  sideFn("left", func(r []rune, n int) []rune { return r[:n] }),
		"right": sideFn("right", func(r []rune, n int) []rune { return r[len(r)-n:] }),

		"head": listFn("head", func(l []any) any {
			if len(l) == 0 {
				return nil
			}
			return l[0]
		}),
		"last": listFn("last", func(l []any) any {
			if len(l) == 0 {
				return nil
			}
			return l[len(l)-1]
		}),
		"tail": listFn("tail", func(l []any) any {
			if len(l) == 0 {
				return l
			}
			return l[1:]
		}),
		"range": {min: 2, max: 3, nulls: true, fn: rangeList},

		"abs": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			switch v := a[0].(type) {
			case int64:
				if v < 0 {
					return arithmetic("-", int64(0), v)
				}
				return v, nil
			case float64:
				return math.Abs(v), nil
			}
			return nil, badArg("abs", a[0])
		}},
		"sign": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			v, ok := toFloat64(a[0])
			if !ok {
				return nil, badArg("sign", a[0])
			}
			switch {
			case v > 0:
				return int64(1), nil
			case v < 0:
				return int64(-1), nil
			}
			return int64(0), nil
		}},
		"round": {min: 1, max: 2, fn: func(_ *cyExec, a []any) (any, error) {
			v, ok := toFloat64(a[0])
			if !ok {
				return nil, badArg("round", a[0])
			}
			if len(a) == 1 {
				return math.Floor(v + 0.5), nil
			}
			places, err := intArg("round", a[1])
			if err != nil {
				return nil, err
			}
			if places == 0 {
				return math.Floor(v + 0.5), nil
			}
			if math.IsNaN(v) || math.IsInf(v, 0) || places > 300 {
				return v, nil
			}
			// Round the decimal text: 1.005*100 is not 100.5.
			p := math.Pow(10, float64(max(places, 0)))
			scaled, _ := strconv.ParseFloat(strconv.FormatFloat(v*p, 'g', 15, 64), 64)
			return math.Round(scaled) / p, nil
		}},
		"ceil":    floatFn("ceil", math.Ceil),
		"floor":   floatFn("floor", math.Floor),
		"sqrt":    floatFn("sqrt", math.Sqrt),
		"exp":     floatFn("exp", math.Exp),
		"log":     floatFn("log", math.Log),
		"log10":   floatFn("log10", math.Log10),
		"sin":     floatFn("sin", math.Sin),
		"cos":     floatFn("cos", math.Cos),
		"tan":     floatFn("tan", math.Tan),
		"cot":     floatFn("cot", func(v float64) float64 { return 1 / math.Tan(v) }),
		"asin":    floatFn("asin", math.Asin),
		"acos":    floatFn("acos", math.Acos),
		"atan":    floatFn("atan", math.Atan),
		"degrees": floatFn("degrees", func(v float64) float64 { return v * 180 / math.Pi }),
		"radians": floatFn("radians", func(v float64) float64 { return v * math.Pi / 180 }),
		"atan2": {min: 2, max: 2, fn: func(_ *cyExec, a []any) (any, error) {
			y, ok := toFloat64(a[0])
			v, ok2 := toFloat64(a[1])
			if !ok || !ok2 {
				return nil, badArg("atan2", a[0])
			}
			return math.Atan2(y, v), nil
		}},
		"isnan": {min: 1, max: 1, fn: func(_ *cyExec, a []any) (any, error) {
			v, ok := toFloat64(a[0])
			if !ok {
				return nil, badArg("isNaN", a[0])
			}
			return math.IsNaN(v), nil
		}},
		"pi":   constFn(math.Pi),
		"e":    constFn(math.E),
		"rand": {fn: func(*cyExec, []any) (any, error) { return mrand.Float64(), nil }},
		"timestamp": {fn: func(x *cyExec, _ []any) (any, error) {
			if x.now == 0 {
				x.now = time.Now().UnixMilli()
			}
			return x.now, nil
		}},
		"randomuuid": {fn: func(*cyExec, []any) (any, error) {
			var b [16]byte
			_, _ = rand.Read(b[:])
			b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
			return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
		}},
	}
	convertFn(f, "toInteger", toIntegerValue)
	convertFn(f, "toFloat", toFloatValue)
	convertFn(f, "toBoolean", toBooleanValue)
	convertFn(f, "toString", toStringValue)
	f["upper"], f["lower"] = f["toupper"], f["tolower"]
	f["char_length"], f["character_length"] = f["size"], f["size"]
	f["rels"] = f["relationships"]
	return f
}

const (
	maxStringLen = 64 << 20
	maxRangeLen  = 10_000_000
)

func sideFn(name string, f func([]rune, int) []rune) cyFunc {
	return cyFunc{min: 2, max: 2, fn: func(_ *cyExec, a []any) (any, error) {
		s, ok := a[0].(string)
		if !ok {
			return nil, badArg(name, a[0])
		}
		n, err := intArg(name, a[1])
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, fmt.Errorf("cypher exec: %s() needs a length that is not negative", name)
		}
		r := []rune(s)
		return string(f(r, int(min(n, int64(len(r)))))), nil
	}}
}

func rangeList(_ *cyExec, a []any) (any, error) {
	n := [3]int64{0, 0, 1}
	for i, v := range a {
		var err error
		if n[i], err = intArg("range", v); err != nil {
			return nil, err
		}
	}
	from, to, step := n[0], n[1], n[2]
	if step == 0 {
		return nil, fmt.Errorf("cypher exec: the step of range() cannot be 0")
	}
	if step > 0 && from > to || step < 0 && from < to {
		return []any{}, nil
	}
	count := (float64(to)-float64(from))/float64(step) + 1
	if count > maxRangeLen {
		return nil, fmt.Errorf("cypher exec: range() with more than %d elements", maxRangeLen)
	}
	out := make([]any, int(count))
	for i := range out {
		out[i] = from + int64(i)*step
	}
	return out, nil
}

// ---------------- vectors -------------------------------------------------

// vectorArg calls a function with a vector: the stored one if the argument is
// node.property, otherwise the value. It does not call it for null.
type vectorArg func(x *cyExec, row []any, fn func(v []float32, norm float32) error) error

func (c *cyCompiler) vectorCall(e *ex, scope *cyScope) (evalFn, error) {
	want := 2
	switch e.name {
	case vectorFuncNew:
		want = 1
	case vectorFuncCosine, vectorFuncEuclidean:
	default:
		return nil, compileError(e.pos, "unknown function %s()", e.name2)
	}
	if len(e.args) != want {
		return nil, compileError(e.pos, "%s() takes %d argument(s), got %d", e.name2, want, len(e.args))
	}
	args := make([]vectorArg, len(e.args))
	for i, a := range e.args {
		var err error
		if args[i], err = c.vectorArg(a, scope); err != nil {
			return nil, err
		}
	}
	if e.name == vectorFuncNew {
		return func(x *cyExec, row []any) (any, error) {
			var out any
			err := args[0](x, row, func(v []float32, _ float32) error {
				out = Vector(slices.Clone(v))
				return nil
			})
			return out, err
		}, nil
	}
	metric := CosineSimilarity
	if e.name == vectorFuncEuclidean {
		metric = EuclideanSimilarity
	}
	return func(x *cyExec, row []any) (any, error) {
		var out any
		err := args[0](x, row, func(a []float32, normA float32) error {
			return args[1](x, row, func(b []float32, normB float32) error {
				if len(a) != len(b) {
					return fmt.Errorf("%w: %s() got %d and %d", ErrVectorDimensions, e.name, len(a), len(b))
				}
				out = metric.score(a, b, normA, normB)
				return nil
			})
		})
		return out, err
	}, nil
}

func (c *cyCompiler) vectorArg(e *ex, scope *cyScope) (vectorArg, error) {
	value := func(v any, fn func([]float32, float32) error) error {
		if isNull(v) {
			return nil
		}
		b, err := toBoundVector(v)
		if err != nil {
			return err
		}
		return fn(b.v, b.norm)
	}
	if e.kind == exProp {
		if e.args[0].kind == exVar && scope.vars[e.args[0].name].kind != 'n' {
			scope.vars[e.args[0].name].use.needProp(e.name)
		}
		of, err := c.light(e.args[0], scope)
		if err != nil {
			return nil, err
		}
		return func(x *cyExec, row []any, fn func([]float32, float32) error) error {
			v, err := of(x, row)
			if err != nil || isNull(v) {
				return err
			}
			if n, ok := v.(*Node); ok {
				return x.view.vector(n.ID, e.name, fn)
			}
			if v, err = propertyOf(v, e.name); err != nil {
				return err
			}
			return value(v, fn)
		}, nil
	}
	f, err := c.expr(e, scope)
	if err != nil {
		return nil, err
	}
	constant := e.kind == exParam
	return func(x *cyExec, row []any, fn func([]float32, float32) error) error {
		if constant {
			// Convert the vector of a parameter once, not for every row.
			if b := x.vectors[e.name]; b != nil {
				return fn(b.v, b.norm)
			}
		}
		v, err := f(x, row)
		if err != nil || isNull(v) {
			return err
		}
		b, err := toBoundVector(v)
		if err != nil {
			return err
		}
		if constant {
			if x.vectors == nil {
				x.vectors = map[string]*boundVector{}
			}
			x.vectors[e.name] = b
		}
		return fn(b.v, b.norm)
	}, nil
}

// ---------------- aggregates ----------------------------------------------

type aggState struct {
	n    int64
	val  any
	list []any
	seen map[string]bool
	// stDev, by Welford's method
	mean, m2 float64
	p        float64
}

func (s *aggState) add(x *cyExec, a *cyAgg, row []any) error {
	if a.star {
		s.n++
		return nil
	}
	v, err := a.arg(x, row)
	if err != nil || isNull(v) {
		return err
	}
	v = plainValue(v)
	if a.distinct {
		key := string(appendValueKey(nil, v))
		if s.seen[key] {
			return nil
		}
		if s.seen == nil {
			s.seen = map[string]bool{}
		}
		s.seen[key] = true
	}
	s.n++
	number := func() (float64, error) {
		f, ok := toFloat64(v)
		if !ok {
			return 0, badArg(a.name, v)
		}
		return f, nil
	}
	switch a.name {
	case "count":
	case "sum", "avg":
		if _, err := number(); err != nil {
			return err
		}
		if s.val == nil {
			s.val = int64(0)
		}
		if a.name == "avg" {
			if n, ok := v.(int64); ok {
				v = float64(n)
			}
		}
		s.val, err = arithmetic("+", s.val, v)
		return err
	case "min":
		if s.val == nil || orderValues(v, s.val) < 0 {
			s.val = v
		}
	case "max":
		if s.val == nil || orderValues(v, s.val) > 0 {
			s.val = v
		}
	case "collect":
		s.list = append(s.list, v)
		return x.checkRows(len(s.list))
	case "stdev", "stdevp":
		f, err := number()
		if err != nil {
			return err
		}
		d := f - s.mean
		s.mean += d / float64(s.n)
		s.m2 += d * (f - s.mean)
	default:
		if _, err := number(); err != nil {
			return err
		}
		p, err := a.arg2(x, row)
		if err != nil {
			return err
		}
		f, ok := toFloat64(p)
		if !ok || !(f >= 0 && f <= 1) {
			return fmt.Errorf("cypher exec: the percentile must be between 0 and 1, got %v", p)
		}
		s.p = f
		s.list = append(s.list, v)
	}
	return nil
}

func (s *aggState) result(a *cyAgg) (any, error) {
	switch a.name {
	case "count":
		return s.n, nil
	case "sum":
		if s.val == nil {
			return int64(0), nil
		}
	case "avg":
		if s.n == 0 {
			return nil, nil
		}
		f, _ := toFloat64(s.val)
		return f / float64(s.n), nil
	case "collect":
		if s.list == nil {
			return []any{}, nil
		}
		return s.list, nil
	case "stdev", "stdevp":
		if s.n == 0 {
			return nil, nil
		}
		if a.name == "stdevp" {
			return math.Sqrt(s.m2 / float64(s.n)), nil
		}
		if s.n < 2 {
			return 0.0, nil
		}
		return math.Sqrt(s.m2 / float64(s.n-1)), nil
	case "percentilecont", "percentiledisc":
		if s.n == 0 {
			return nil, nil
		}
		slices.SortFunc(s.list, orderValues)
		if a.name == "percentiledisc" {
			return s.list[max(int(math.Ceil(s.p*float64(s.n)))-1, 0)], nil
		}
		at := s.p * float64(s.n-1)
		lo, _ := toFloat64(s.list[int(at)])
		hi, _ := toFloat64(s.list[int(math.Ceil(at))])
		return lo + (hi-lo)*(at-math.Floor(at)), nil
	}
	return s.val, nil
}
