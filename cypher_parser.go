package graphdb

import (
	"fmt"
	"strconv"
	"strings"
)

// --------------------------------------------------------------------------
// Cypher Parser — recursive descent parser that turns a token stream into
// an AST (CypherQuery).
//
// Supported grammar (read-only subset):
//
//   Query       → MATCH Pattern [WHERE Expr] RETURN ReturnItems [ORDER BY OrderItems] [LIMIT int]
//   WithQuery   → MATCH Pattern [WHERE Expr] WithClause MATCH Pattern [WHERE Expr]
//                     RETURN ReturnItems [ORDER BY OrderItems] [SKIP int] [LIMIT int]
//   WithClause  → WITH ident ',' COUNT '(' Expr ')' AS ident [ORDER BY OrderItems] [LIMIT int]
//                 (stage-2 Pattern's first node must be the WITH's carried ident)
//   Pattern     → NodePat ( RelPat NodePat )*
//   NodePat     → '(' [ident] ['{' PropMap '}'] ')'
//   RelPat      → '-[' [ident] [':' label] ['*' [int] ['..' [int]] ] ']->'
//               |  '<-[' ... ']-'
//               |  '-[' ... ']-'
//   PropMap     → ident ':' Literal ( ',' ident ':' Literal )*
//   Expr        → OrExpr
//   OrExpr      → AndExpr ( OR AndExpr )*
//   AndExpr     → NotExpr ( AND NotExpr )*
//   NotExpr     → [NOT] Comparison
//   Comparison  → Primary [ ('=' | '<>' | '<' | '>' | '<=' | '>=') Primary ]
//   Primary     → ident '.' ident
//               |  ident '(' Expr ')'
//               |  ident
//               |  Literal
//   Literal     → STRING | INT | FLOAT | TRUE | FALSE | NULL
//   ReturnItems → ReturnItem ( ',' ReturnItem )*
//   ReturnItem  → Expr [ AS ident ]
//   OrderItems  → OrderItem ( ',' OrderItem )*
//   OrderItem   → Expr [ ASC | DESC ]
// --------------------------------------------------------------------------

// parser holds the state for parsing a token stream.
type parser struct {
	tokens []Token
	pos    int
}

// parsedCypher holds the result of parsing — either a read, write, merge, or with query.
type parsedCypher struct {
	read  *CypherQuery     // non-nil for MATCH queries
	write *CypherWrite     // non-nil for CREATE queries
	merge *CypherMerge     // non-nil for MERGE queries
	with  *CypherWithQuery // non-nil for MATCH ... WITH ... MATCH ... queries
}

// parseCypher is the entry point: tokenise + parse a Cypher query string.
// Returns a parsedCypher with either .read or .write populated.
func parseCypher(input string) (*parsedCypher, error) {
	tokens, err := tokenize(input)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens}

	if p.is(tokCreate) {
		w, err := p.parseCreateQuery()
		if err != nil {
			return nil, err
		}
		return &parsedCypher{write: w}, nil
	}

	if p.is(tokMerge) {
		m, err := p.parseMergeQuery()
		if err != nil {
			return nil, err
		}
		return &parsedCypher{merge: m}, nil
	}

	// Optional EXPLAIN / PROFILE prefix — not supported for the narrow WITH shape.
	q := &CypherQuery{}
	if p.is(tokExplain) {
		p.advance()
		q.Explain = ExplainOnly
	} else if p.is(tokProfile) {
		p.advance()
		q.Explain = ExplainProfile
	}

	pat1, where1, err := p.parseMatchWhere()
	if err != nil {
		return nil, err
	}

	// MATCH ... WITH ... MATCH ... RETURN: the narrow two-stage shape.
	if q.Explain == ExplainNone && p.is(tokWith) {
		withQ, err := p.parseWithTail(pat1, where1)
		if err != nil {
			return nil, err
		}
		return &parsedCypher{with: withQ}, nil
	}

	q.Match = MatchClause{Pattern: pat1}
	q.Where = where1
	read, err := p.finishQuery(q)
	if err != nil {
		return nil, err
	}
	return &parsedCypher{read: read}, nil
}

// ---------------- helpers -------------------------------------------------

// cur returns the current token.
func (p *parser) cur() Token {
	if p.pos >= len(p.tokens) {
		return Token{Kind: tokEOF}
	}
	return p.tokens[p.pos]
}

// advance moves to the next token and returns the consumed one.
func (p *parser) advance() Token {
	t := p.cur()
	p.pos++
	return t
}

// expect consumes a token of the given kind or returns an error.
func (p *parser) expect(kind TokenKind) (Token, error) {
	t := p.cur()
	if t.Kind != kind {
		return t, fmt.Errorf("cypher parser: expected %s but got %s at position %d",
			tokenKindName(kind), tokenKindName(t.Kind), t.Pos)
	}
	p.pos++
	return t, nil
}

// is checks if the current token matches the given kind.
func (p *parser) is(kind TokenKind) bool {
	return p.cur().Kind == kind
}

// match consumes the current token if it matches the kind, returning true.
func (p *parser) match(kind TokenKind) bool {
	if p.is(kind) {
		p.pos++
		return true
	}
	return false
}

// ---------------- query ---------------------------------------------------

// parseMatchWhere parses "MATCH <pattern> [WHERE <expr>]" — the prefix shared
// by both a normal CypherQuery and the narrow WITH shape (CypherWithQuery).
func (p *parser) parseMatchWhere() (Pattern, *Expression, error) {
	if _, err := p.expect(tokMatch); err != nil {
		return Pattern{}, nil, err
	}
	pat, err := p.parsePattern()
	if err != nil {
		return pat, nil, err
	}

	var where *Expression
	if p.is(tokWhere) {
		p.advance()
		expr, err := p.parseExpr()
		if err != nil {
			return pat, nil, err
		}
		where = &expr
	}

	return pat, where, nil
}

// finishQuery parses the remainder of a normal query once q.Match/q.Where
// have already been set: OPTIONAL MATCH, SET, DELETE, RETURN, ORDER BY, SKIP, LIMIT.
func (p *parser) finishQuery(q *CypherQuery) (*CypherQuery, error) {
	// OPTIONAL MATCH (optional)
	if p.is(tokOptional) {
		p.advance()
		if _, err := p.expect(tokMatch); err != nil {
			return nil, fmt.Errorf("cypher parser: expected MATCH after OPTIONAL")
		}
		optPat, err := p.parsePattern()
		if err != nil {
			return nil, err
		}
		q.OptionalMatch = &MatchClause{Pattern: optPat}

		// Optional WHERE for the OPTIONAL MATCH.
		if p.is(tokWhere) {
			p.advance()
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			q.OptionalWhere = &expr
		}
	}

	// SET (optional) — MATCH ... WHERE ... SET n.prop = val
	if p.is(tokSet) {
		items, err := p.parseSetClause()
		if err != nil {
			return nil, err
		}
		q.Set = items
	}

	// DELETE (optional) — MATCH ... WHERE ... DELETE n
	if p.is(tokDelete) {
		vars, err := p.parseDeleteClause()
		if err != nil {
			return nil, err
		}
		q.Delete = vars
	}

	// RETURN
	ret, err := p.parseReturnClause()
	if err != nil {
		return nil, err
	}
	q.Return = ret

	// ORDER BY (optional)
	if p.is(tokOrder) {
		p.advance()
		if _, err := p.expect(tokBy); err != nil {
			return nil, err
		}
		items, err := p.parseOrderItems()
		if err != nil {
			return nil, err
		}
		q.OrderBy = items
	}

	// SKIP (optional)
	if p.is(tokSkip) {
		p.advance()
		tok, err := p.expect(tokInt)
		if err != nil {
			return nil, fmt.Errorf("cypher parser: SKIP requires an integer")
		}
		n, _ := strconv.Atoi(tok.Text)
		q.Skip = n
	}

	// LIMIT (optional)
	if p.is(tokLimit) {
		p.advance()
		tok, err := p.expect(tokInt)
		if err != nil {
			return nil, fmt.Errorf("cypher parser: LIMIT requires an integer")
		}
		n, _ := strconv.Atoi(tok.Text)
		q.Limit = n
	}

	// Should be at EOF now.
	if !p.is(tokEOF) {
		return nil, fmt.Errorf("cypher parser: unexpected token %s at position %d",
			tokenKindName(p.cur().Kind), p.cur().Pos)
	}

	return q, nil
}

// ---------------- WITH (narrow two-stage shape) ---------------------------

// parseWithTail parses the WITH clause and stage-2 MATCH/RETURN, given that
// stage 1's MATCH pattern and optional WHERE have already been parsed and the
// current token is WITH.
func (p *parser) parseWithTail(pat1 Pattern, where1 *Expression) (*CypherWithQuery, error) {
	wq := &CypherWithQuery{
		Stage1Match: MatchClause{Pattern: pat1},
		Stage1Where: where1,
	}

	with, err := p.parseWithClause()
	if err != nil {
		return nil, err
	}
	wq.With = with

	pat2, where2, err := p.parseMatchWhere()
	if err != nil {
		return nil, err
	}
	if len(pat2.Nodes) != 2 || len(pat2.Rels) != 1 {
		return nil, fmt.Errorf("cypher parser: WITH stage 2 must be a single-hop pattern")
	}
	if pat2.Nodes[0].Variable != with.CarryVar {
		return nil, fmt.Errorf("cypher parser: WITH stage 2 pattern must anchor on carried variable %q", with.CarryVar)
	}
	wq.Stage2Match = MatchClause{Pattern: pat2}
	wq.Stage2Where = where2

	ret, err := p.parseReturnClause()
	if err != nil {
		return nil, err
	}
	wq.Return = ret

	if p.is(tokOrder) {
		p.advance()
		if _, err := p.expect(tokBy); err != nil {
			return nil, err
		}
		items, err := p.parseOrderItems()
		if err != nil {
			return nil, err
		}
		wq.OrderBy = items
	}

	if p.is(tokSkip) {
		p.advance()
		tok, err := p.expect(tokInt)
		if err != nil {
			return nil, fmt.Errorf("cypher parser: SKIP requires an integer")
		}
		n, _ := strconv.Atoi(tok.Text)
		wq.Skip = n
	}

	if p.is(tokLimit) {
		p.advance()
		tok, err := p.expect(tokInt)
		if err != nil {
			return nil, fmt.Errorf("cypher parser: LIMIT requires an integer")
		}
		n, _ := strconv.Atoi(tok.Text)
		wq.Limit = n
	}

	if !p.is(tokEOF) {
		return nil, fmt.Errorf("cypher parser: unexpected token %s at position %d",
			tokenKindName(p.cur().Kind), p.cur().Pos)
	}

	return wq, nil
}

// parseWithClause parses: WITH <var> ',' COUNT '(' <expr> ')' AS <alias> [ORDER BY <items>] [LIMIT <n>]
func (p *parser) parseWithClause() (WithClause, error) {
	wc := WithClause{}

	if _, err := p.expect(tokWith); err != nil {
		return wc, err
	}

	varTok, err := p.expect(tokIdent)
	if err != nil {
		return wc, fmt.Errorf("cypher parser: WITH expects a carried variable name, got %s at position %d",
			tokenKindName(p.cur().Kind), p.cur().Pos)
	}
	wc.CarryVar = varTok.Text

	if _, err := p.expect(tokComma); err != nil {
		return wc, fmt.Errorf("cypher parser: WITH expects ',' after carried variable at position %d", p.cur().Pos)
	}

	countExpr, err := p.parseExpr()
	if err != nil {
		return wc, err
	}
	if !isCountCall(countExpr) {
		return wc, fmt.Errorf("cypher parser: WITH expects COUNT(<expr>) as its second item at position %d", p.cur().Pos)
	}
	wc.CountArg = countExpr.Args[0]

	if _, err := p.expect(tokAs); err != nil {
		return wc, fmt.Errorf("cypher parser: WITH COUNT(...) requires an AS alias at position %d", p.cur().Pos)
	}
	aliasTok, err := p.expect(tokIdent)
	if err != nil {
		return wc, fmt.Errorf("cypher parser: expected alias after AS at position %d", p.cur().Pos)
	}
	wc.CountAlias = aliasTok.Text

	if p.is(tokOrder) {
		p.advance()
		if _, err := p.expect(tokBy); err != nil {
			return wc, err
		}
		items, err := p.parseOrderItems()
		if err != nil {
			return wc, err
		}
		wc.OrderBy = items
	}

	if p.is(tokLimit) {
		p.advance()
		tok, err := p.expect(tokInt)
		if err != nil {
			return wc, fmt.Errorf("cypher parser: LIMIT requires an integer")
		}
		n, _ := strconv.Atoi(tok.Text)
		wc.Limit = n
	}

	return wc, nil
}

// ---------------- pattern -------------------------------------------------

func (p *parser) parsePattern() (Pattern, error) {
	pat := Pattern{}

	// First node is required.
	node, err := p.parseNodePattern()
	if err != nil {
		return pat, err
	}
	pat.Nodes = append(pat.Nodes, node)

	// Optionally, parse alternating (rel, node) pairs.
	for p.is(tokDash) || p.is(tokLArrow) {
		rel, err := p.parseRelPattern()
		if err != nil {
			return pat, err
		}
		pat.Rels = append(pat.Rels, rel)

		node, err := p.parseNodePattern()
		if err != nil {
			return pat, err
		}
		pat.Nodes = append(pat.Nodes, node)
	}

	return pat, nil
}

// parseNodePattern parses: '(' [ident] [':' label]* ['{' propMap '}'] ')'
func (p *parser) parseNodePattern() (NodePattern, error) {
	np := NodePattern{}

	if _, err := p.expect(tokLParen); err != nil {
		return np, err
	}

	// Optional variable name.
	if p.is(tokIdent) {
		np.Variable = p.advance().Text
	}

	// Optional labels: :Label1:Label2
	for p.is(tokColon) {
		p.advance() // consume ':'
		if !p.is(tokIdent) {
			return np, fmt.Errorf("cypher parser: expected label name after ':' at position %d", p.cur().Pos)
		}
		np.Labels = append(np.Labels, p.advance().Text)
	}

	// Optional inline properties: { key: value, ... }
	if p.is(tokLBrace) {
		p.advance()
		props, err := p.parsePropMap()
		if err != nil {
			return np, err
		}
		np.Props = props
	}

	if _, err := p.expect(tokRParen); err != nil {
		return np, err
	}

	return np, nil
}

// parsePropMap parses: ident ':' literal (',' ident ':' literal)* '}'
func (p *parser) parsePropMap() (map[string]any, error) {
	props := make(map[string]any)

	for !p.is(tokRBrace) && !p.is(tokEOF) {
		// key
		keyTok, err := p.expect(tokIdent)
		if err != nil {
			return nil, fmt.Errorf("cypher parser: expected property key, got %s", tokenKindName(p.cur().Kind))
		}
		// :
		if _, err := p.expect(tokColon); err != nil {
			return nil, err
		}
		// value (literal)
		val, err := p.parseLiteral()
		if err != nil {
			return nil, err
		}
		props[keyTok.Text] = val

		// optional comma
		p.match(tokComma)
	}

	if _, err := p.expect(tokRBrace); err != nil {
		return nil, err
	}
	return props, nil
}

// parseLiteral parses a literal value: string, int, float, true, false, null, or $param.
func (p *parser) parseLiteral() (any, error) {
	t := p.cur()
	switch t.Kind {
	case tokParam:
		p.advance()
		return paramRef(t.Text), nil
	case tokString:
		p.advance()
		return t.Text, nil
	case tokInt:
		p.advance()
		n, err := strconv.ParseInt(t.Text, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("cypher parser: invalid integer %q", t.Text)
		}
		return n, nil
	case tokFloat:
		p.advance()
		f, err := strconv.ParseFloat(t.Text, 64)
		if err != nil {
			return nil, fmt.Errorf("cypher parser: invalid float %q", t.Text)
		}
		return f, nil
	case tokTrue:
		p.advance()
		return true, nil
	case tokFalse:
		p.advance()
		return false, nil
	case tokNull:
		p.advance()
		return nil, nil
	default:
		return nil, fmt.Errorf("cypher parser: expected literal, got %s at position %d",
			tokenKindName(t.Kind), t.Pos)
	}
}

// parseRelPattern parses a relationship pattern:
//
//	-[r:FOLLOWS*1..3]->   (outgoing)
//	<-[r:FOLLOWS]-        (incoming)
//	-[r:FOLLOWS]-         (undirected / both)
func (p *parser) parseRelPattern() (RelPattern, error) {
	rp := RelPattern{
		Dir:     Outgoing,
		MinHops: 1,
		MaxHops: 1,
	}

	// Determine direction prefix.
	leftArrow := false
	if p.is(tokLArrow) {
		// <-
		leftArrow = true
		p.advance() // consume <-
	} else if p.is(tokDash) {
		p.advance() // consume -
	} else {
		return rp, fmt.Errorf("cypher parser: expected '-' or '<-' at position %d", p.cur().Pos)
	}

	// '[' ... ']'
	if _, err := p.expect(tokLBracket); err != nil {
		return rp, err
	}

	// Optional variable: [r ...]
	if p.is(tokIdent) {
		rp.Variable = p.advance().Text
	}

	// Optional label: [:FOLLOWS ...]
	if p.is(tokColon) {
		p.advance()
		labelTok, err := p.expect(tokIdent)
		if err != nil {
			return rp, fmt.Errorf("cypher parser: expected relationship label after ':'")
		}
		rp.Label = labelTok.Text
	}

	// Optional variable-length: *min..max
	if p.is(tokStar) {
		p.advance()
		rp.VarLength = true
		rp.MinHops = 1
		rp.MaxHops = -1 // unlimited by default

		// Optional min
		if p.is(tokInt) {
			n, _ := strconv.Atoi(p.advance().Text)
			rp.MinHops = n
			rp.MaxHops = n // if no .., max = min
		}

		// Optional ..max
		if p.is(tokDotDot) {
			p.advance()
			rp.MaxHops = -1 // unlimited if no max specified
			if p.is(tokInt) {
				n, _ := strconv.Atoi(p.advance().Text)
				rp.MaxHops = n
			}
		}
	}

	if _, err := p.expect(tokRBracket); err != nil {
		return rp, err
	}

	// Direction suffix: -> or -
	if leftArrow {
		// <-[...]-  → expect a dash
		if _, err := p.expect(tokDash); err != nil {
			return rp, fmt.Errorf("cypher parser: expected '-' to close '<-[...]-' pattern")
		}
		rp.Dir = Incoming
	} else {
		// -[...]-> or -[...]-
		if p.is(tokArrow) {
			p.advance()
			rp.Dir = Outgoing
		} else if p.is(tokDash) {
			p.advance()
			rp.Dir = Both
		} else {
			return rp, fmt.Errorf("cypher parser: expected '->' or '-' after relationship pattern at position %d", p.cur().Pos)
		}
	}

	return rp, nil
}

// ---------------- RETURN --------------------------------------------------

func (p *parser) parseReturnClause() (ReturnClause, error) {
	rc := ReturnClause{}

	if _, err := p.expect(tokReturn); err != nil {
		return rc, err
	}

	for {
		item, err := p.parseReturnItem()
		if err != nil {
			return rc, err
		}
		rc.Items = append(rc.Items, item)

		if !p.match(tokComma) {
			break
		}
	}

	return rc, nil
}

func (p *parser) parseReturnItem() (ReturnItem, error) {
	expr, err := p.parseExpr()
	if err != nil {
		return ReturnItem{}, err
	}
	ri := ReturnItem{Expr: expr}

	// Optional: AS alias
	if p.is(tokAs) {
		p.advance()
		aliasTok, err := p.expect(tokIdent)
		if err != nil {
			return ri, fmt.Errorf("cypher parser: expected alias after AS")
		}
		ri.Alias = aliasTok.Text
	}

	return ri, nil
}

// ---------------- ORDER BY ------------------------------------------------

func (p *parser) parseOrderItems() ([]OrderItem, error) {
	var items []OrderItem
	for {
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		item := OrderItem{Expr: expr}
		if p.is(tokDesc) {
			p.advance()
			item.Desc = true
		} else if p.is(tokAsc) {
			p.advance()
		}
		items = append(items, item)
		if !p.match(tokComma) {
			break
		}
	}
	return items, nil
}

// ---------------- expressions ---------------------------------------------

// parseExpr → parseOrExpr
func (p *parser) parseExpr() (Expression, error) {
	return p.parseOrExpr()
}

// parseOrExpr → parseAndExpr (OR parseAndExpr)*
func (p *parser) parseOrExpr() (Expression, error) {
	left, err := p.parseAndExpr()
	if err != nil {
		return Expression{}, err
	}

	if !p.is(tokOr) {
		return left, nil
	}

	operands := []Expression{left}
	for p.match(tokOr) {
		right, err := p.parseAndExpr()
		if err != nil {
			return Expression{}, err
		}
		operands = append(operands, right)
	}
	return orExpr(operands...), nil
}

// parseAndExpr → parseNotExpr (AND parseNotExpr)*
func (p *parser) parseAndExpr() (Expression, error) {
	left, err := p.parseNotExpr()
	if err != nil {
		return Expression{}, err
	}

	if !p.is(tokAnd) {
		return left, nil
	}

	operands := []Expression{left}
	for p.match(tokAnd) {
		right, err := p.parseNotExpr()
		if err != nil {
			return Expression{}, err
		}
		operands = append(operands, right)
	}
	return andExpr(operands...), nil
}

// parseNotExpr → [NOT] parseComparison
func (p *parser) parseNotExpr() (Expression, error) {
	if p.match(tokNot) {
		inner, err := p.parseComparison()
		if err != nil {
			return Expression{}, err
		}
		return notExpr(inner), nil
	}
	return p.parseComparison()
}

// parseComparison → parsePrimary [ op parsePrimary ]
func (p *parser) parseComparison() (Expression, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return Expression{}, err
	}

	var op CompOp
	switch p.cur().Kind {
	case tokEq:
		op = OpEq
	case tokNeq:
		op = OpNeq
	case tokLt:
		op = OpLt
	case tokGt:
		op = OpGt
	case tokLte:
		op = OpLte
	case tokGte:
		op = OpGte
	default:
		return left, nil // no comparison operator — just return primary
	}
	p.advance() // consume operator

	right, err := p.parsePrimary()
	if err != nil {
		return Expression{}, err
	}

	return compExpr(left, op, right), nil
}

// parsePrimary parses:
//
//	ident '.' ident    → PropAccess
//	ident '(' expr ')' → FuncCall
//	ident              → VarRef
//	literal            → Literal
func (p *parser) parsePrimary() (Expression, error) {
	t := p.cur()

	// Identifier-led expressions.
	if t.Kind == tokIdent || t.Kind == tokType {
		name := t.Text
		p.advance()

		// ident '.' ident → property access
		if p.is(tokDot) {
			p.advance()
			propTok, err := p.expect(tokIdent)
			if err != nil {
				return Expression{}, fmt.Errorf("cypher parser: expected property name after '.'")
			}
			return propExpr(name, propTok.Text), nil
		}

		// ident '(' expr ')' → function call
		if p.is(tokLParen) {
			p.advance()
			var args []Expression
			if !p.is(tokRParen) {
				arg, err := p.parseExpr()
				if err != nil {
					return Expression{}, err
				}
				args = append(args, arg)
				for p.match(tokComma) {
					arg, err := p.parseExpr()
					if err != nil {
						return Expression{}, err
					}
					args = append(args, arg)
				}
			}
			if _, err := p.expect(tokRParen); err != nil {
				return Expression{}, err
			}
			return funcCallExpr(name, args...), nil
		}

		// plain ident → variable reference
		return varRefExpr(name), nil
	}

	// Parameter reference: $paramName
	if t.Kind == tokParam {
		p.advance()
		return Expression{Kind: ExprParam, ParamName: t.Text}, nil
	}

	// Literal values.
	switch t.Kind {
	case tokString:
		p.advance()
		return litExpr(t.Text), nil
	case tokInt:
		p.advance()
		n, _ := strconv.ParseInt(t.Text, 10, 64)
		return litExpr(n), nil
	case tokFloat:
		p.advance()
		f, _ := strconv.ParseFloat(t.Text, 64)
		return litExpr(f), nil
	case tokTrue:
		p.advance()
		return litExpr(true), nil
	case tokFalse:
		p.advance()
		return litExpr(false), nil
	case tokNull:
		p.advance()
		return litExpr(nil), nil
	}

	return Expression{}, fmt.Errorf("cypher parser: unexpected token %s at position %d",
		tokenKindName(t.Kind), t.Pos)
}

// ---------------- CREATE ---------------------------------------------------

// parseCreateQuery parses:
//
//	CREATE pattern (',' pattern)* [RETURN returnItems]
//
// Supported patterns:
//
//	CREATE (n:Label {props})
//	CREATE (a:Label {props})-[:REL {props}]->(b:Label {props})
//	CREATE (a)-[:REL]->(b), (c:Label {props})
func (p *parser) parseCreateQuery() (*CypherWrite, error) {
	w := &CypherWrite{}

	if _, err := p.expect(tokCreate); err != nil {
		return nil, err
	}

	// Parse one or more comma-separated patterns.
	for {
		pat, err := p.parseCreatePattern()
		if err != nil {
			return nil, err
		}
		w.Creates = append(w.Creates, pat)

		if !p.match(tokComma) {
			break
		}
	}

	// Optional RETURN clause.
	if p.is(tokReturn) {
		ret, err := p.parseReturnClause()
		if err != nil {
			return nil, err
		}
		w.Return = &ret
	}

	// Should be at EOF now.
	if !p.is(tokEOF) {
		return nil, fmt.Errorf("cypher parser: unexpected token %s at position %d after CREATE",
			tokenKindName(p.cur().Kind), p.cur().Pos)
	}

	return w, nil
}

// parseMergeQuery parses:
//
//	MERGE (n:Label {props}) [RETURN returnItems]
//
// MERGE is an upsert operation: it matches an existing node or creates a new one.
// The node pattern MUST have at least one label for the lookup.
func (p *parser) parseMergeQuery() (*CypherMerge, error) {
	m := &CypherMerge{}

	if _, err := p.expect(tokMerge); err != nil {
		return nil, err
	}

	// Parse the single node pattern.
	node, err := p.parseNodePattern()
	if err != nil {
		return nil, fmt.Errorf("cypher parser: MERGE requires a node pattern: %w", err)
	}

	if len(node.Labels) == 0 {
		return nil, fmt.Errorf("cypher parser: MERGE node must have at least one label at position %d", p.cur().Pos)
	}

	m.Pattern = MergePattern{
		Variable: node.Variable,
		Labels:   node.Labels,
		Props:    node.Props,
	}

	// Optional ON CREATE SET / ON MATCH SET clauses (may appear in any order).
	for p.is(tokOn) {
		p.advance() // consume ON
		tok := p.cur()

		switch tok.Kind {
		case tokCreate:
			p.advance() // consume CREATE
			if _, err := p.expect(tokSet); err != nil {
				return nil, fmt.Errorf("cypher parser: expected SET after ON CREATE at position %d", tok.Pos)
			}
			items, err := p.parseSetItems()
			if err != nil {
				return nil, err
			}
			m.OnCreateSet = items

		case tokMatch:
			p.advance() // consume MATCH
			if _, err := p.expect(tokSet); err != nil {
				return nil, fmt.Errorf("cypher parser: expected SET after ON MATCH at position %d", tok.Pos)
			}
			items, err := p.parseSetItems()
			if err != nil {
				return nil, err
			}
			m.OnMatchSet = items

		default:
			return nil, fmt.Errorf("cypher parser: expected CREATE or MATCH after ON at position %d, got %s",
				tok.Pos, tokenKindName(tok.Kind))
		}
	}

	// Optional RETURN clause.
	if p.is(tokReturn) {
		ret, err := p.parseReturnClause()
		if err != nil {
			return nil, err
		}
		m.Return = &ret
	}

	// Should be at EOF now.
	if !p.is(tokEOF) {
		return nil, fmt.Errorf("cypher parser: unexpected token %s at position %d after MERGE",
			tokenKindName(p.cur().Kind), p.cur().Pos)
	}

	return m, nil
}

// parseCreatePattern parses a single CREATE pattern:
//
//	(n:Label {props}) [-[:REL {props}]-> (m:Label {props})]
func (p *parser) parseCreatePattern() (CreatePattern, error) {
	cp := CreatePattern{}

	// First node is required.
	node, err := p.parseNodePattern()
	if err != nil {
		return cp, err
	}
	cp.Nodes = append(cp.Nodes, node)

	// Optionally, parse alternating (rel, node) pairs.
	for p.is(tokDash) || p.is(tokLArrow) {
		rel, err := p.parseRelPattern()
		if err != nil {
			return cp, err
		}
		cp.Rels = append(cp.Rels, rel)

		node, err := p.parseNodePattern()
		if err != nil {
			return cp, err
		}
		cp.Nodes = append(cp.Nodes, node)
	}

	return cp, nil
}

// ---------------------------------------------------------------------------
// SET clause parsing
// ---------------------------------------------------------------------------

// parseSetClause consumes a SET keyword and one or more property assignments.
//
//	SET n.name = "Alice", n.age = 30
func (p *parser) parseSetClause() ([]SetItem, error) {
	if _, err := p.expect(tokSet); err != nil {
		return nil, err
	}
	return p.parseSetItems()
}

// parseSetItems parses one or more comma-separated SET items.
// Called after the SET keyword has already been consumed.
//
//	n.name = "Alice", n.age = 30
func (p *parser) parseSetItems() ([]SetItem, error) {
	var items []SetItem
	for {
		item, err := p.parseSetItem()
		if err != nil {
			return nil, err
		}
		items = append(items, item)

		if !p.match(tokComma) {
			break
		}
	}
	return items, nil
}

// parseSetItem parses a single property assignment: n.prop = expr
func (p *parser) parseSetItem() (SetItem, error) {
	// Variable name.
	varTok, err := p.expect(tokIdent)
	if err != nil {
		return SetItem{}, fmt.Errorf("cypher parser: SET expects a variable name, got %s at position %d",
			tokenKindName(p.cur().Kind), p.cur().Pos)
	}

	if _, err := p.expect(tokDot); err != nil {
		return SetItem{}, fmt.Errorf("cypher parser: SET expects variable.property, missing '.' at position %d", p.cur().Pos)
	}

	propTok, err := p.expect(tokIdent)
	if err != nil {
		return SetItem{}, fmt.Errorf("cypher parser: SET expects a property name after '.', got %s at position %d",
			tokenKindName(p.cur().Kind), p.cur().Pos)
	}

	if _, err := p.expect(tokEq); err != nil {
		return SetItem{}, fmt.Errorf("cypher parser: SET expects '=' after %s.%s at position %d",
			varTok.Text, propTok.Text, p.cur().Pos)
	}

	val, err := p.parsePrimary()
	if err != nil {
		return SetItem{}, fmt.Errorf("cypher parser: SET value: %w", err)
	}

	return SetItem{
		Variable: varTok.Text,
		Property: propTok.Text,
		Value:    val,
	}, nil
}

// ---------------------------------------------------------------------------
// DELETE clause parsing
// ---------------------------------------------------------------------------

// parseDeleteClause consumes a DELETE keyword and one or more variable names.
//
//	DELETE n     → ["n"]
//	DELETE n, r  → ["n", "r"]
func (p *parser) parseDeleteClause() ([]string, error) {
	if _, err := p.expect(tokDelete); err != nil {
		return nil, err
	}

	var vars []string
	for {
		tok, err := p.expect(tokIdent)
		if err != nil {
			return nil, fmt.Errorf("cypher parser: DELETE expects a variable name, got %s at position %d",
				tokenKindName(p.cur().Kind), p.cur().Pos)
		}
		vars = append(vars, tok.Text)

		if !p.match(tokComma) {
			break
		}
	}
	return vars, nil
}

// isIdentText checks if the current token is an identifier with the given text (case-insensitive).
func (p *parser) isIdentText(text string) bool {
	return p.cur().Kind == tokIdent && strings.EqualFold(p.cur().Text, text)
}
