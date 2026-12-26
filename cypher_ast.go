package graphdb

// --------------------------------------------------------------------------
// Cypher AST — Abstract Syntax Tree types for a subset of the Cypher query
// language.  These are produced by the parser and consumed by the executor.
// --------------------------------------------------------------------------

// ExplainMode controls whether the query is explained, profiled, or executed normally.
type ExplainMode int

const (
	ExplainNone    ExplainMode = iota // normal execution
	ExplainOnly                       // return plan without executing
	ExplainProfile                    // execute and return plan with stats
)

// CypherQuery is the top-level AST node for a read query.
//
//	[EXPLAIN|PROFILE] MATCH <pattern> [WHERE <expr>] [OPTIONAL MATCH <pattern>]
//	    [SET <items> | REMOVE <items>]... [[DETACH] DELETE <vars>]
//	    RETURN <items> [ORDER BY <items>] [SKIP <n>] [LIMIT <n>]
//
// RETURN is optional after SET/REMOVE/DELETE; Return.Items is then empty.
type CypherQuery struct {
	Explain       ExplainMode // ExplainNone, ExplainOnly, or ExplainProfile
	Match         MatchClause
	Where         *Expression   // nil when there is no WHERE
	OptionalMatch *MatchClause  // nil when there is no OPTIONAL MATCH
	OptionalWhere *Expression   // nil when there is no WHERE after OPTIONAL MATCH
	Set           []SetItem     // SET and REMOVE items in query order; nil when there are none
	Delete        []string      // variable names to delete; nil when no DELETE
	With          *WithClause   // nil when there is no WITH clause
	Unwind        *UnwindClause // nil when there is no UNWIND clause
	ExtraMatches  []MatchStage  // additional MATCH ... [WHERE ...] clauses
	ExtraWiths    []*WithClause // additional WITH stages after the first
	// UNION chain: when UnionNext is non-nil this query is one branch and
	// UnionNext is the following branch. UnionAll is true when the edge to
	// UnionNext was written UNION ALL (duplicates preserved) rather than UNION.
	UnionNext *CypherQuery
	UnionAll  bool
	Return    ReturnClause
	OrderBy   []OrderItem // nil when there is no ORDER BY
	Skip      int         // 0 means no skip
	Limit     int         // 0 means no limit (or LIMIT 0, see ZeroLimit)
	// ZeroLimit is set for LIMIT 0: the query returns no rows. Limit stays 0,
	// so fast paths that only look at Limit see an unlimited query; reads never
	// reach them (executeCypherNormal), writes drop the rows at the end.
	ZeroLimit bool
	// SkipParam/LimitParam name the parameter of SKIP $n / LIMIT $n until
	// binding replaces it with Skip/Limit.
	SkipParam, LimitParam string
	// ranked is set if RETURN or ORDER BY calls a search function, which needs
	// all rows (cypher_search.go).
	ranked bool
	// observedBy is set on the match part of a query with search functions: it
	// returns whole variables, but only what observedBy uses of them is read.
	// Never set it for writes: they need to know the old properties.
	observedBy *CypherQuery
}

// mutates reports whether the query has SET, REMOVE or DELETE clauses.
func (q *CypherQuery) mutates() bool { return len(q.Set) > 0 || len(q.Delete) > 0 }

// noRows returns the result of a query whose LIMIT is 0.
func (q *CypherQuery) noRows() *CypherResult {
	cols := make([]string, len(q.Return.Items))
	for i := range q.Return.Items {
		cols[i] = returnItemName(q.Return.Items[i])
	}
	return &CypherResult{Columns: cols, Rows: []map[string]any{}}
}

// WithClause is an intermediate projection stage:
//
//	WITH [DISTINCT] items [WHERE expr] [ORDER BY ...] [SKIP n] [LIMIT n]
type WithClause struct {
	Items    []ReturnItem
	Distinct bool
	Where    *Expression
	OrderBy  []OrderItem
	Skip     int
	Limit    int // 0 means no limit; LIMIT 0 is turned into WHERE false (dropRows)
	// See CypherQuery.SkipParam.
	SkipParam, LimitParam string
}

// dropRows makes the stage pass no rows on (LIMIT 0). WHERE runs after LIMIT,
// so this is exactly WHERE false, which every execution path honors. The
// original filter is kept for its parameters.
func (w *WithClause) dropRows() {
	where := litExpr(false)
	if w.Where != nil {
		where = andExpr(where, *w.Where)
	}
	w.Where = &where
}

// UnwindClause expands a list expression into one binding row per element:
//
//	UNWIND expr AS variable
type UnwindClause struct {
	Expr     Expression
	Variable string
}

// SetItem represents a single item of a SET or REMOVE clause.
//
//	SET n.name = "Alice"   → Variable="n", Property="name", Value=litExpr("Alice")
//	SET n.age  = 30        → Variable="n", Property="age",  Value=litExpr(30)
//	REMOVE n.age   → the same as SET n.age = null
//	REMOVE n:A:B   → Variable="n", RemoveLabels=["A", "B"]
type SetItem struct {
	Variable string     // the bound variable (e.g., "n")
	Property string     // the property key   (e.g., "name")
	Value    Expression // the new value; null removes the property

	RemoveLabels []string // set instead of Property and Value
	Clause       int      // which SET/REMOVE clause of the query it belongs to
}

// MatchClause holds the pattern that follows the MATCH keyword.
type MatchClause struct {
	Pattern Pattern
	// Parts is populated when MATCH contains comma-separated patterns or
	// path assignments (e.g. p = shortestPath(...)). When empty, Pattern is
	// the complete clause.
	Parts []MatchPart
}

// MatchStage is one MATCH clause together with its optional WHERE filter.
type MatchStage struct {
	Match MatchClause
	Where *Expression
}

// MatchPart is one comma-separated element of a MATCH clause.
type MatchPart struct {
	Pattern        Pattern
	PathVar        string // variable bound to the path (p = ...)
	IsShortestPath bool
}

// PathValue is the value bound by a path assignment such as
// p = shortestPath((a)-[:FOLLOWS*..5]->(b)).
type PathValue struct {
	Nodes []*Node
	Edges []*Edge
}

// ---------------------------------------------------------------------------
// Pattern — a chain of alternating nodes and relationships.
//
//   (a)-[:FOLLOWS]->(b)-[:LIKES]->(c)
//
// is represented as:
//   Nodes: [a, b, c]
//   Rels:  [FOLLOWS, LIKES]       (len = len(Nodes)-1)
// ---------------------------------------------------------------------------

// Pattern is a sequence of node–rel–node–rel–…–node.
type Pattern struct {
	Nodes []NodePattern
	Rels  []RelPattern // len(Rels) == len(Nodes)-1
}

// NodePattern represents a single node in a MATCH pattern.
//
//	(n)                → Variable="n", Labels=nil, Props=nil
//	(n:Person)         → Variable="n", Labels=["Person"], Props=nil
//	(n:Person:Actor)   → Variable="n", Labels=["Person","Actor"], Props=nil
//	(n {name:"Alice"}) → Variable="n", Labels=nil, Props={"name":"Alice"}
//	()                 → anonymous node
type NodePattern struct {
	Variable string         // binding variable, may be ""
	Labels   []string       // label constraints, may be nil
	Props    map[string]any // inline property constraints, may be nil
}

// RelPattern represents a relationship (edge) in a MATCH pattern.
//
//	-[:FOLLOWS]->       → Label="FOLLOWS", Dir=Outgoing
//	-[r:FOLLOWS]->      → Variable="r", Label="FOLLOWS", Dir=Outgoing
//	-[r]->              → Variable="r", Label="" (any label)
//	-[:FOLLOWS*1..3]->  → VarLength=true, MinHops=1, MaxHops=3
//	<-[:FOLLOWS]-       → Dir=Incoming
//	-[:FOLLOWS]-        → Dir=Both
type RelPattern struct {
	Variable  string
	Label     string         // empty = match any edge label
	Dir       Direction      // Outgoing, Incoming, Both
	VarLength bool           // true when * is present
	MinHops   int            // default 1
	MaxHops   int            // default -1 (unlimited)
	Props     map[string]any // inline relationship property constraints
}

// ---------------------------------------------------------------------------
// RETURN clause
// ---------------------------------------------------------------------------

// ReturnClause holds the items after RETURN.
type ReturnClause struct {
	Items    []ReturnItem
	Distinct bool
}

// ReturnItem is a single expression in the RETURN clause, optionally aliased.
//
//	RETURN a            → Expr=VarRef("a"), Alias=""
//	RETURN b.name       → Expr=PropAccess("b","name"), Alias=""
//	RETURN type(r)      → Expr=FuncCall("type", VarRef("r")), Alias=""
//	RETURN a AS person  → Expr=VarRef("a"), Alias="person"
type ReturnItem struct {
	Expr  Expression
	Alias string // "" if no AS

	// columnName caches exprName(Expr) at parse time so repeated query
	// executions do not allocate column-name strings per row/result.
	columnName string
}

// OrderItem is a single expression in ORDER BY.
type OrderItem struct {
	Expr Expression
	Desc bool // true for DESC, false for ASC (default)
}

// ---------------------------------------------------------------------------
// Expressions
// ---------------------------------------------------------------------------

// ExprKind distinguishes different expression types.
type ExprKind int

const (
	ExprLiteral    ExprKind = iota // string, int, float, bool, nil
	ExprVarRef                     // n
	ExprPropAccess                 // n.name
	ExprFuncCall                   // type(r)
	ExprComparison                 // n.age > 25
	ExprAnd                        // expr AND expr
	ExprOr                         // expr OR expr
	ExprNot                        // NOT expr
	ExprParam                      // $paramName
	ExprList                       // [a, b, c]
	ExprStar                       // * (as in count(*))
	ExprCase                       // CASE [expr] WHEN ... THEN ... [ELSE ...] END
)

// CaseWhen is one WHEN/THEN branch of a CASE expression.
type CaseWhen struct {
	When Expression
	Then Expression
}

// CompOp is a comparison operator.
type CompOp int

const (
	OpEq         CompOp = iota // =
	OpNeq                      // <>
	OpLt                       // <
	OpGt                       // >
	OpLte                      // <=
	OpGte                      // >=
	OpContains                 // CONTAINS
	OpStartsWith               // STARTS WITH
	OpEndsWith                 // ENDS WITH
	OpIsNull                   // IS NULL; the right side is a null literal
	OpIsNotNull                // IS NOT NULL; the right side is a null literal
)

// Expression is a polymorphic AST node for all expression types.
// Only the fields relevant to the Kind are populated.
type Expression struct {
	Kind ExprKind

	// ExprLiteral
	LitValue any // string | float64 | int64 | bool | nil

	// ExprVarRef
	Variable string

	// ExprPropAccess
	Object   string // variable name
	Property string // property key

	// ExprFuncCall
	FuncName     string
	Args         []Expression
	FuncDistinct bool // true for count(DISTINCT x) / collect(DISTINCT x)
	db           *DB  // vector functions: where they read vectors, set by binding

	// ExprCase (searched when CaseOperand == nil, simple otherwise)
	CaseOperand *Expression
	CaseWhens   []CaseWhen
	CaseElse    *Expression

	// ExprComparison
	Left  *Expression
	Op    CompOp
	Right *Expression

	// ExprAnd / ExprOr
	Operands []Expression

	// ExprNot
	Inner *Expression

	// ExprParam
	ParamName string // parameter name without the '$' prefix
}

// paramRef is a sentinel type used in property maps to represent a $param reference.
// When the query is executed with parameters, paramRef values are resolved to actual values.
type paramRef string

// Convenience constructors ------------------------------------------------

func litExpr(v any) Expression {
	return Expression{Kind: ExprLiteral, LitValue: v}
}

func varRefExpr(name string) Expression {
	return Expression{Kind: ExprVarRef, Variable: name}
}

func propExpr(obj, prop string) Expression {
	return Expression{Kind: ExprPropAccess, Object: obj, Property: prop}
}

func funcCallExpr(name string, args ...Expression) Expression {
	return Expression{Kind: ExprFuncCall, FuncName: name, Args: args}
}

func compExpr(left Expression, op CompOp, right Expression) Expression {
	return Expression{Kind: ExprComparison, Left: &left, Op: op, Right: &right}
}

func andExpr(operands ...Expression) Expression {
	return Expression{Kind: ExprAnd, Operands: operands}
}

func orExpr(operands ...Expression) Expression {
	return Expression{Kind: ExprOr, Operands: operands}
}

func notExpr(inner Expression) Expression {
	return Expression{Kind: ExprNot, Inner: &inner}
}

// ---------------------------------------------------------------------------
// Write queries — CREATE
// ---------------------------------------------------------------------------

// CypherWrite is the top-level AST node for a write query (CREATE).
//
//	CREATE <pattern> [RETURN <items>]
//
// A CREATE pattern is a chain of nodes and relationships to be inserted.
// Each node may have labels and properties; each relationship has a label,
// direction, and optional properties.
type CypherWrite struct {
	Explain ExplainMode     // EXPLAIN / PROFILE mode
	Match   *CypherQuery    // optional MATCH clauses binding CREATE endpoints
	Creates []CreatePattern // one or more comma-separated patterns
	Return  *ReturnClause   // nil if no RETURN
}

// CreatePattern is a chain of alternating nodes and relationships to create.
// Same structure as a MATCH pattern, but nodes/edges will be inserted rather
// than matched.
type CreatePattern struct {
	Nodes []NodePattern
	Rels  []RelPattern
}

// ---------------------------------------------------------------------------
// Write queries — MERGE
// ---------------------------------------------------------------------------

// CypherMerge is the top-level AST node for a MERGE query.
//
//	MERGE (n:Label {key: value})
//	  [ON CREATE SET n.prop = val, ...]
//	  [ON MATCH  SET n.prop = val, ...]
//	  [RETURN ...]
//
// MERGE finds or creates a node. It first tries to match a node with the
// given labels and properties. If found, it binds it. If not found, it
// creates a new node with those labels and properties and binds it.
//
// ON CREATE SET is applied only when a new node is created.
// ON MATCH SET  is applied only when an existing node is matched.
//
// This provides upsert semantics and is typically used with unique constraints
// to implement "get-or-create" patterns.
type CypherMerge struct {
	Explain      ExplainMode  // EXPLAIN / PROFILE mode
	Match        *CypherQuery // preceding MATCH clauses (MATCH ... MERGE ...)
	Pattern      MergePattern // the node pattern to match or create
	Relationship *MergeRelPattern
	OnCreateSet  []SetItem     // applied when created
	OnMatchSet   []SetItem     // applied when matched
	Return       *ReturnClause // optional RETURN clause
}

// MergeRelPattern describes a relationship pattern to match or create:
//
//	MERGE (a)-[r:TYPE {props}]->(b)
type MergeRelPattern struct {
	From NodePattern
	Rel  RelPattern
	To   NodePattern
}

// MergePattern describes a single node to be merged (matched or created).
// Must have at least one label for the lookup.
type MergePattern struct {
	Variable string         // binding variable, may be ""
	Labels   []string       // required: at least one label
	Props    map[string]any // match criteria + creation defaults
}
