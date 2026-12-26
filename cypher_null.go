package graphdb

import "strings"

// The rules for missing values, shared by all evaluators. A comparison with null
// is neither true nor false but null, and WHERE keeps only rows that are true:
// neither n.age < 5 nor NOT n.age < 5 selects a node without an age. IS NULL and
// IS NOT NULL are the way to ask for it.

// isNull reports whether v is null, or a node or relationship that an OPTIONAL
// MATCH did not find.
func isNull(v any) bool {
	switch x := v.(type) {
	case nil:
		return true
	case *Node:
		return x == nil
	case *Edge:
		return x == nil
	}
	return false
}

// evalComparisonValues returns true, false or null (nil).
func evalComparisonValues(op CompOp, left, right any) any {
	switch op {
	case OpIsNull:
		return isNull(left)
	case OpIsNotNull:
		return !isNull(left)
	}
	if isNull(left) || isNull(right) {
		return nil
	}
	switch op {
	case OpEq:
		return compareValues(left, right) == 0
	case OpNeq:
		return compareValues(left, right) != 0
	case OpContains, OpStartsWith, OpEndsWith:
		l, lok := left.(string)
		r, rok := right.(string)
		if !lok || !rok {
			return nil
		}
		switch op {
		case OpContains:
			return strings.Contains(l, r)
		case OpStartsWith:
			return strings.HasPrefix(l, r)
		}
		return strings.HasSuffix(l, r)
	}
	if !ordered(left, right) {
		return nil
	}
	c := compareValues(left, right)
	switch op {
	case OpLt:
		return c < 0
	case OpGt:
		return c > 0
	case OpLte:
		return c <= 0
	case OpGte:
		return c >= 0
	}
	return nil
}

// ordered reports whether one value can be less than the other: a number and a
// string, for example, cannot be compared that way.
func ordered(a, b any) bool {
	if _, ok := toFloat64(a); ok {
		_, ok = toFloat64(b)
		return ok
	}
	switch a.(type) {
	case string:
		_, ok := b.(string)
		return ok
	case bool:
		_, ok := b.(bool)
		return ok
	}
	return typeRank(a) == typeRank(b)
}

// logic collects the operands of AND (stop = false) or OR (stop = true): the
// first operand equal to stop decides, otherwise the result is null if any is.
type logic struct {
	stop bool
	null bool
}

// add reports whether the operand decides the result.
func (l *logic) add(v any) bool {
	if isNull(v) {
		l.null = true
		return false
	}
	return toBool(v) == l.stop
}

func (l *logic) result() any {
	if l.null {
		return nil
	}
	return !l.stop
}

func notValue(v any) any {
	if isNull(v) {
		return nil
	}
	return !toBool(v)
}

// caseMatches reports whether a WHEN branch of a CASE applies.
func caseMatches(hasOperand bool, operand, when any) bool {
	if hasOperand {
		return toBool(evalComparisonValues(OpEq, operand, when))
	}
	return toBool(when)
}
