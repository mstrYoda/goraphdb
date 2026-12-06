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
//	    [SET <items>] [DELETE <items>] [REMOVE <items>]
//	    RETURN <items> [ORDER BY <items>] [SKIP <n>] [LIMIT <n>]
type CypherQuery struct {
	Explain       ExplainMode // ExplainNone, ExplainOnly, or ExplainProfile
	Match         MatchClause
	Where         *Expression  // nil when there is no WHERE
	OptionalMatch *MatchClause // nil when there is no OPTIONAL MATCH
	OptionalWhere *Expression  // nil when there is no WHERE after OPTIONAL MATCH
	Set           []SetItem    // nil when there is no SET
	Delete        []string     // variable names to delete; nil when no DELETE
	Return        ReturnClause
	OrderBy       []OrderItem // nil when there is no ORDER BY
	Skip          int         // 0 means no skip
	Limit         int         // 0 means no limit
}

// SetItem represents a single property assignment in a SET clause.
//
//	SET n.name = "Alice"   → Variable="n", Property="name", Value=litExpr("Alice")
//	SET n.age  = 30        → Variable="n", Property="age",  Value=litExpr(30)
type SetItem struct {
	Variable string     // the bound variable (e.g., "n")
	Property string     // the property key   (e.g., "name")
	Value    Expression // the new value
}

// MatchClause holds the pattern that follows the MATCH keyword.
type MatchClause struct {
	Pattern Pattern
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
	Label     string    // empty = match any edge label
	Dir       Direction // Outgoing, Incoming, Both
	VarLength bool      // true when * is present
	MinHops   int       // default 1
	MaxHops   int       // default -1 (unlimited)
}

// ---------------------------------------------------------------------------
// RETURN clause
// ---------------------------------------------------------------------------

// ReturnClause holds the items after RETURN.
type ReturnClause struct {
	Items []ReturnItem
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
)

// CompOp is a comparison operator.
type CompOp int

const (
	OpEq  CompOp = iota // =
	OpNeq               // <>
	OpLt                // <
	OpGt                // >
	OpLte               // <=
	OpGte               // >=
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
	FuncName string
	Args     []Expression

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
// WITH queries — narrow "rank then expand" two-stage shape
// ---------------------------------------------------------------------------

// WithClause is the single WITH stage this AST supports.
//
//	WITH <var>, COUNT(<expr>) AS <alias> [ORDER BY <items>] [LIMIT <n>]
type WithClause struct {
	CarryVar   string     // variable carried into stage 2 (e.g. "e")
	CountArg   Expression // argument to COUNT(...)
	CountAlias string     // AS alias for the count
	OrderBy    []OrderItem
	Limit      int
}

// CypherWithQuery is the top-level AST node for the two-stage "rank then
// expand" query shape:
//
//	MATCH <pattern1> [WHERE <expr>]
//	WITH <var>, COUNT(<expr>) AS <alias> [ORDER BY <items>] [LIMIT <n>]
//	MATCH <pattern2> [WHERE <expr>]
//	RETURN <items> [ORDER BY <items>] [SKIP <n>] [LIMIT <n>]
//
// pattern2 must be a single-hop pattern whose first node's variable equals
// WithClause.CarryVar. This is deliberately not general Cypher WITH: exactly
// one WITH stage, exactly one carried variable, exactly one COUNT.
type CypherWithQuery struct {
	Stage1Match MatchClause
	Stage1Where *Expression
	With        WithClause
	Stage2Match MatchClause
	Stage2Where *Expression
	Return      ReturnClause
	OrderBy     []OrderItem
	Skip        int
	Limit       int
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
	Pattern     MergePattern  // the node pattern to match or create
	OnCreateSet []SetItem     // applied when node is created
	OnMatchSet  []SetItem     // applied when node is matched
	Return      *ReturnClause // optional RETURN clause
}

// MergePattern describes a single node to be merged (matched or created).
// Must have at least one label for the lookup.
type MergePattern struct {
	Variable string         // binding variable, may be ""
	Labels   []string       // required: at least one label
	Props    map[string]any // match criteria + creation defaults
}
