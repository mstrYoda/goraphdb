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
//   (a query with SET or DELETE may omit RETURN and what follows it)
//   Query       → MATCH Pattern [WHERE Expr] RETURN ReturnItems [ORDER BY OrderItems] [LIMIT int]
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
	depth  int // of nested expressions
	tokens []Token
	pos    int
	write  *CypherWrite // non-nil when a MATCH ... CREATE query was parsed
	merge  *CypherMerge // non-nil when a MATCH ... MERGE query was parsed

	vectorProps bool // inside a CREATE pattern: property maps may hold vector(...)
	usesVectors bool // a vector function was parsed
	searchCalls int  // number of search functions parsed
}

// parsedCypher holds the result of parsing — either a read, write, or merge query.
type parsedCypher struct {
	read  *CypherQuery // non-nil for MATCH queries
	write *CypherWrite // non-nil for CREATE queries
	merge *CypherMerge // non-nil for MERGE queries

	hasParams bool // the text contains at least one $param
	// usesVectors is set if the statement calls a vector function, which must
	// be bound to a database.
	usesVectors bool

	kind  QueryKind
	shape string     // text without literals, see queryShape
	stat  *queryStat // statistics of the shape; set when the plan is cached
}

// parseCypher is the entry point: tokenise + parse a Cypher query string.
// Returns a parsedCypher with either .read or .write populated.
func parseCypher(input string) (*parsedCypher, error) {
	tokens, err := tokenize(input)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens}
	parsed, err := parseStatement(p)
	if err != nil {
		return nil, err
	}
	if err := markSearchCalls(parsed, p.searchCalls); err != nil {
		return nil, err
	}
	parsed.usesVectors = p.usesVectors
	parsed.kind = QueryRead
	if parsed.isWrite() && !parsed.explainOnly() {
		parsed.kind = QueryWrite
	}
	parsed.shape = queryShape(input, tokens)
	for _, t := range tokens {
		if t.Kind == tokParam {
			parsed.hasParams = true
			break
		}
	}
	return parsed, nil
}

func parseStatement(p *parser) (*parsedCypher, error) {
	// EXPLAIN / PROFILE before a leading CREATE or MERGE; parseQuery handles
	// the prefix of statements that start with MATCH or UNWIND.
	explain := ExplainNone
	if p.is(tokExplain) || p.is(tokProfile) {
		if next := p.peekKind(); next == tokCreate || next == tokMerge {
			explain = ExplainOnly
			if p.advance().Kind == tokProfile {
				explain = ExplainProfile
			}
		}
	}

	if p.is(tokCreate) {
		w, err := p.parseCreateQuery()
		if err != nil {
			return nil, err
		}
		w.Explain = explain
		return &parsedCypher{write: w}, nil
	}

	if p.is(tokMerge) {
		m, err := p.parseMergeQuery()
		if err != nil {
			return nil, err
		}
		m.Explain = explain
		return &parsedCypher{merge: m}, nil
	}

	q, err := p.parseQuery()
	if err != nil {
		return nil, err
	}
	if p.write != nil {
		return &parsedCypher{write: p.write}, nil
	}
	if p.merge != nil {
		return &parsedCypher{merge: p.merge}, nil
	}
	return &parsedCypher{read: q}, nil
}

// ---------------- helpers -------------------------------------------------

// cur returns the current token.
func (p *parser) cur() Token {
	if p.pos >= len(p.tokens) {
		return Token{Kind: tokEOF}
	}
	return p.tokens[p.pos]
}

// peekKind returns the kind of the token after the current one.
func (p *parser) peekKind() TokenKind {
	if p.pos+1 >= len(p.tokens) {
		return tokEOF
	}
	return p.tokens[p.pos+1].Kind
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

// isSoftKeyword reports whether k is a keyword that was added later and must
// remain usable as a variable/property/label/alias identifier for backward
// compatibility (e.g. {ends: ...}, n.starts, AS with).
func isSoftKeyword(k TokenKind) bool {
	switch k {
	case tokDistinct, tokWith, tokUnwind, tokContains, tokStarts, tokEnds,
		tokAll, tokUnion, tokCase, tokWhen, tokThen, tokElse, tokEnd:
		return true
	}
	return false
}

func isNameToken(k TokenKind) bool {
	return k == tokIdent || isSoftKeyword(k)
}

// expectName consumes an identifier or soft keyword token.
func (p *parser) expectName() (Token, error) {
	t := p.cur()
	if !isNameToken(t.Kind) {
		return t, fmt.Errorf("cypher parser: expected IDENT but got %s at position %d",
			tokenKindName(t.Kind), t.Pos)
	}
	p.pos++
	return t, nil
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

func (p *parser) parseQuery() (*CypherQuery, error) {
	q := &CypherQuery{}

	// Optional EXPLAIN / PROFILE prefix.
	if p.is(tokExplain) {
		p.advance()
		q.Explain = ExplainOnly
	} else if p.is(tokProfile) {
		p.advance()
		q.Explain = ExplainProfile
	}

	if p.is(tokUnwind) {
		// UNWIND ... AS x RETURN ... — list row source.
		un, err := p.parseUnwindClause()
		if err != nil {
			return nil, err
		}
		q.Unwind = un
	} else {
		// MATCH
		if _, err := p.expect(tokMatch); err != nil {
			return nil, err
		}
		matchClause, err := p.parseMatchClause()
		if err != nil {
			return nil, err
		}
		q.Match = matchClause

		// WHERE (optional)
		if p.is(tokWhere) {
			p.advance()
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			q.Where = &expr
		}

		// Additional MATCH ... [WHERE ...] clauses sharing variables.
		for p.is(tokMatch) {
			p.advance() // consume MATCH
			mc, err := p.parseMatchClause()
			if err != nil {
				return nil, err
			}
			var stageWhere *Expression
			if p.is(tokWhere) {
				p.advance()
				expr, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				stageWhere = &expr
			}
			q.ExtraMatches = append(q.ExtraMatches, MatchStage{Match: mc, Where: stageWhere})
		}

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

		// SET / REMOVE (optional, any number in any order)
		// — MATCH ... WHERE ... SET n.prop = val REMOVE n.other, n:Label
		for clause := 0; p.is(tokSet) || p.is(tokRemove); clause++ {
			parse := p.parseSetClause
			if p.is(tokRemove) {
				parse = p.parseRemoveClause
			}
			items, err := parse()
			if err != nil {
				return nil, err
			}
			for _, item := range items {
				item.Clause = clause
				q.Set = append(q.Set, item)
			}
		}

		// [DETACH] DELETE (optional) — MATCH ... WHERE ... DELETE n
		// DELETE always removes a node's relationships too, so DETACH changes
		// nothing. It is not a keyword: queries may use it as a name.
		if p.isIdentText("DETACH") {
			p.advance()
			if !p.is(tokDelete) {
				return nil, fmt.Errorf("cypher parser: expected DELETE after DETACH at position %d", p.cur().Pos)
			}
		}
		if p.is(tokDelete) {
			vars, err := p.parseDeleteClause()
			if err != nil {
				return nil, err
			}
			q.Delete = vars
		}

		// WITH (optional) — intermediate projection/aggregation stage(s).
		if p.is(tokWith) {
			wc, err := p.parseWithClause()
			if err != nil {
				return nil, err
			}
			q.With = wc

			// Optional UNWIND after WITH (e.g. WITH collect(...) AS xs UNWIND xs AS x).
			if p.is(tokUnwind) {
				un, err := p.parseUnwindClause()
				if err != nil {
					return nil, err
				}
				q.Unwind = un
			}

			// Additional chained WITH stages, e.g.
			// WITH p.city AS city WITH city, count(*) AS n WHERE n > 1 ...
			for p.is(tokWith) {
				if q.Unwind != nil {
					return nil, fmt.Errorf("cypher parser: WITH after UNWIND is not supported")
				}
				next, err := p.parseWithClause()
				if err != nil {
					return nil, err
				}
				q.ExtraWiths = append(q.ExtraWiths, next)
			}
			if q.Unwind == nil && p.is(tokUnwind) {
				un, err := p.parseUnwindClause()
				if err != nil {
					return nil, err
				}
				q.Unwind = un
			}
		}
	}

	// MATCH ... [MATCH ...] MERGE ... [RETURN ...]
	if p.is(tokMerge) {
		if q.OptionalMatch != nil || len(q.Set) > 0 || len(q.Delete) > 0 || q.With != nil || len(q.ExtraWiths) > 0 || q.Unwind != nil {
			return nil, fmt.Errorf("cypher parser: MERGE after OPTIONAL/SET/REMOVE/DELETE/WITH/UNWIND is not supported")
		}
		p.advance() // consume MERGE
		m, err := p.parseMergeBody(q)
		if err != nil {
			return nil, err
		}
		m.Explain = q.Explain
		p.merge = m
		return q, nil
	}

	// MATCH ... [MATCH ...] CREATE ... [RETURN ...] — write query whose
	// CREATE patterns may reference variables bound by the MATCH clauses.
	if p.is(tokCreate) {
		if q.OptionalMatch != nil || len(q.Set) > 0 || len(q.Delete) > 0 || q.With != nil || q.Unwind != nil {
			return nil, fmt.Errorf("cypher parser: CREATE after OPTIONAL/SET/REMOVE/DELETE/WITH/UNWIND is not supported")
		}
		p.advance() // consume CREATE
		w := &CypherWrite{Match: q, Explain: q.Explain}
		for {
			cp, err := p.parseCreatePattern()
			if err != nil {
				return nil, err
			}
			w.Creates = append(w.Creates, cp)
			if !p.match(tokComma) {
				break
			}
		}
		if p.is(tokReturn) {
			ret, err := p.parseReturnClause()
			if err != nil {
				return nil, err
			}
			w.Return = &ret
		}
		if !p.is(tokEOF) {
			return nil, fmt.Errorf("cypher parser: unexpected token %s at position %d after CREATE",
				tokenKindName(p.cur().Kind), p.cur().Pos)
		}
		p.write = w
		return q, nil
	}

	// A write may end here: it runs and returns no rows and no columns.
	if p.is(tokEOF) && q.mutates() && q.With == nil && q.Unwind == nil {
		return q, nil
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
		if err := p.parseRowCount("SKIP", &q.Skip, &q.SkipParam); err != nil {
			return nil, err
		}
	}

	// LIMIT (optional)
	if p.is(tokLimit) {
		p.advance()
		if err := p.parseRowCount("LIMIT", &q.Limit, &q.LimitParam); err != nil {
			return nil, err
		}
		q.ZeroLimit = q.Limit == 0 && q.LimitParam == ""
	}

	// UNION [ALL] branch chain.
	if p.is(tokUnion) {
		p.advance()
		all := p.match(tokAll)
		next, err := p.parseQuery()
		if err != nil {
			return nil, err
		}
		// UNION combines reads only; the executor would drop the mutations.
		if q.mutates() || next.mutates() || p.write != nil || p.merge != nil {
			return nil, fmt.Errorf("cypher parser: write clauses in UNION are not supported")
		}
		q.UnionAll = all
		q.UnionNext = next
		return q, nil
	}

	// Should be at EOF now.
	if !p.is(tokEOF) {
		return nil, fmt.Errorf("cypher parser: unexpected token %s at position %d",
			tokenKindName(p.cur().Kind), p.cur().Pos)
	}

	return q, nil
}

// parseRowCount parses the operand of SKIP or LIMIT: an integer or $param.
func (p *parser) parseRowCount(clause string, n *int, param *string) error {
	t := p.cur()
	switch t.Kind {
	case tokParam:
		*param = t.Text
	case tokInt:
		*n, _ = strconv.Atoi(t.Text)
	default:
		return fmt.Errorf("cypher parser: %s requires an integer", clause)
	}
	p.advance()
	return nil
}

// parseMatchClause parses one or more comma-separated MATCH parts:
//
//	MATCH (a:Person {name: "A"}), (b:Person {name: "B"}),
//	      p = shortestPath((a)-[:FOLLOWS*..5]->(b))
func (p *parser) parseMatchClause() (MatchClause, error) {
	mc := MatchClause{}
	first, err := p.parseMatchPart()
	if err != nil {
		return mc, err
	}
	mc.Pattern = first.Pattern
	parts := []MatchPart{first}
	for p.match(tokComma) {
		part, err := p.parseMatchPart()
		if err != nil {
			return mc, err
		}
		parts = append(parts, part)
	}
	if len(parts) > 1 || first.PathVar != "" {
		mc.Parts = parts
	}
	return mc, nil
}

// parseMatchPart parses a pattern or a path assignment:
//
//	pattern
//	var = shortestPath(pattern)
func (p *parser) parseMatchPart() (MatchPart, error) {
	// Path assignment: IDENT '=' shortestPath '(' pattern ')'
	if isNameToken(p.cur().Kind) && p.pos+1 < len(p.tokens) && p.tokens[p.pos+1].Kind == tokEq {
		varName := p.advance().Text
		p.advance() // '='
		if p.cur().Kind != tokIdent || !strings.EqualFold(p.cur().Text, "shortestPath") {
			return MatchPart{}, fmt.Errorf("cypher parser: expected shortestPath(...) after %s = at position %d",
				varName, p.cur().Pos)
		}
		p.advance() // shortestPath
		if _, err := p.expect(tokLParen); err != nil {
			return MatchPart{}, err
		}
		pat, err := p.parsePattern()
		if err != nil {
			return MatchPart{}, err
		}
		if _, err := p.expect(tokRParen); err != nil {
			return MatchPart{}, err
		}
		return MatchPart{Pattern: pat, PathVar: varName, IsShortestPath: true}, nil
	}

	pat, err := p.parsePattern()
	if err != nil {
		return MatchPart{}, err
	}
	return MatchPart{Pattern: pat}, nil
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
	if isNameToken(p.cur().Kind) {
		np.Variable = p.advance().Text
	}

	// Optional labels: :Label1:Label2
	for p.is(tokColon) {
		p.advance() // consume ':'
		if !isNameToken(p.cur().Kind) {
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
		keyTok, err := p.expectName()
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
	if p.isIdentText("vector") {
		if !p.vectorProps {
			return nil, fmt.Errorf("cypher parser: vector() at position %d: a pattern can only hold a vector in CREATE; use SET or ON CREATE SET", t.Pos)
		}
		expr, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		if expr.Kind != ExprFuncCall || !strings.EqualFold(expr.FuncName, "vector") ||
			(expr.Args[0].Kind != ExprParam && expr.Args[0].Kind != ExprList) {
			return nil, fmt.Errorf("cypher parser: expected vector($param) or vector([...]) at position %d", t.Pos)
		}
		return vectorProp{expr}, nil
	}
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
	if isNameToken(p.cur().Kind) {
		rp.Variable = p.advance().Text
	}

	// Optional label: [:FOLLOWS ...]
	if p.is(tokColon) {
		p.advance()
		labelTok, err := p.expectName()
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

	// Optional relationship property map: [:LABEL {k: v}]
	if p.is(tokLBrace) {
		p.advance()
		props, err := p.parsePropMap()
		if err != nil {
			return rp, err
		}
		rp.Props = props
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

	// Optional DISTINCT: RETURN DISTINCT items.
	if p.is(tokDistinct) {
		p.advance()
		rc.Distinct = true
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

// parseWithClause parses:
//
//	WITH [DISTINCT] item [, item]* [WHERE expr] [ORDER BY items] [SKIP n] [LIMIT n]
func (p *parser) parseWithClause() (*WithClause, error) {
	wc := &WithClause{}

	if _, err := p.expect(tokWith); err != nil {
		return nil, err
	}
	if p.is(tokDistinct) {
		p.advance()
		wc.Distinct = true
	}

	for {
		item, err := p.parseReturnItem()
		if err != nil {
			return nil, err
		}
		wc.Items = append(wc.Items, item)
		if !p.match(tokComma) {
			break
		}
	}

	// Trailing clauses may appear in any order before RETURN/UNWIND.
	zeroLimit := false
	for {
		switch p.cur().Kind {
		case tokWhere:
			p.advance()
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			wc.Where = &expr
		case tokOrder:
			p.advance()
			if _, err := p.expect(tokBy); err != nil {
				return nil, err
			}
			items, err := p.parseOrderItems()
			if err != nil {
				return nil, err
			}
			wc.OrderBy = items
		case tokSkip:
			p.advance()
			if err := p.parseRowCount("SKIP", &wc.Skip, &wc.SkipParam); err != nil {
				return nil, err
			}
		case tokLimit:
			p.advance()
			if err := p.parseRowCount("LIMIT", &wc.Limit, &wc.LimitParam); err != nil {
				return nil, err
			}
			zeroLimit = wc.Limit == 0 && wc.LimitParam == ""
		default:
			if zeroLimit {
				wc.dropRows()
			}
			return wc, nil
		}
	}
}

// parseUnwindClause parses: UNWIND expr AS variable
func (p *parser) parseUnwindClause() (*UnwindClause, error) {
	if _, err := p.expect(tokUnwind); err != nil {
		return nil, err
	}
	expr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(tokAs); err != nil {
		return nil, fmt.Errorf("cypher parser: UNWIND requires AS <variable>")
	}
	varTok, err := p.expectName()
	if err != nil {
		return nil, fmt.Errorf("cypher parser: UNWIND requires a variable name after AS")
	}
	return &UnwindClause{Expr: expr, Variable: varTok.Text}, nil
}

func (p *parser) parseReturnItem() (ReturnItem, error) {
	expr, err := p.parseExpr()
	if err != nil {
		return ReturnItem{}, err
	}
	ri := ReturnItem{Expr: expr, columnName: exprName(expr)}

	// Optional: AS alias
	if p.is(tokAs) {
		p.advance()
		aliasTok, err := p.expectName()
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
	if p.depth++; p.depth > maxExprDepth {
		return Expression{}, fmt.Errorf("cypher parser: expression is nested more than %d levels deep", maxExprDepth)
	}
	defer func() { p.depth-- }()
	return p.parseOrExpr()
}

// maxExprDepth keeps a statement from overflowing the stack, which would end the
// process.
const maxExprDepth = 500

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

	// IS NULL, IS NOT NULL. IS is not a keyword: it can still be a name.
	if t := p.cur(); t.Kind == tokIdent && strings.EqualFold(t.Text, "IS") {
		op := OpIsNull
		p.advance()
		if p.match(tokNot) {
			op = OpIsNotNull
		}
		if _, err := p.expect(tokNull); err != nil {
			return Expression{}, fmt.Errorf("cypher parser: expected NULL or NOT NULL after IS")
		}
		return compExpr(left, op, litExpr(nil)), nil
	}

	// String predicates: CONTAINS, STARTS WITH, ENDS WITH.
	switch p.cur().Kind {
	case tokContains:
		p.advance()
		right, err := p.parsePrimary()
		if err != nil {
			return Expression{}, err
		}
		return compExpr(left, OpContains, right), nil
	case tokStarts, tokEnds:
		op := OpStartsWith
		if p.cur().Kind == tokEnds {
			op = OpEndsWith
		}
		p.advance()
		if _, err := p.expect(tokWith); err != nil {
			return Expression{}, fmt.Errorf("cypher parser: expected WITH after %s", tokenKindName(p.tokens[p.pos-1].Kind))
		}
		right, err := p.parsePrimary()
		if err != nil {
			return Expression{}, err
		}
		return compExpr(left, op, right), nil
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
//	'(' expr ')'       → the inner expression
//	ident '.' ident    → PropAccess
//	ident '(' expr ')' → FuncCall
//	ident              → VarRef
//	literal            → Literal
func (p *parser) parsePrimary() (Expression, error) {
	t := p.cur()

	// ( expr )
	if p.match(tokLParen) {
		inner, err := p.parseExpr()
		if err != nil {
			return Expression{}, err
		}
		_, err = p.expect(tokRParen)
		return inner, err
	}

	// CASE expression.
	if t.Kind == tokCase {
		return p.parseCaseExpr()
	}

	// Identifier-led expressions.
	if isNameToken(t.Kind) || t.Kind == tokType {
		name := t.Text
		p.advance()

		// vector(x), vector.similarity.cosine(x, y), ...
		if call, ok, err := p.parseVectorFunc(name); ok || err != nil {
			return call, err
		}

		// search.text(x, y), search.hybrid(...)
		if call, ok, err := p.parseSearchFunc(name); ok || err != nil {
			return call, err
		}

		// ident '.' ident → property access
		if p.is(tokDot) {
			p.advance()
			propTok, err := p.expectName()
			if err != nil {
				return Expression{}, fmt.Errorf("cypher parser: expected property name after '.'")
			}
			return propExpr(name, propTok.Text), nil
		}

		// ident '(' expr ')' → function call
		if p.is(tokLParen) {
			p.advance()
			// count(*) — aggregate over all rows.
			if p.is(tokStar) {
				p.advance()
				if _, err := p.expect(tokRParen); err != nil {
					return Expression{}, err
				}
				return funcCallExpr(name, Expression{Kind: ExprStar}), nil
			}
			distinct := p.match(tokDistinct)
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
			call := funcCallExpr(name, args...)
			call.FuncDistinct = distinct
			return call, nil
		}

		// plain ident → variable reference
		return varRefExpr(name), nil
	}

	// Parameter reference: $paramName
	if t.Kind == tokParam {
		p.advance()
		return Expression{Kind: ExprParam, ParamName: t.Text}, nil
	}

	// List literal: [expr, expr, ...]
	if t.Kind == tokLBracket {
		p.advance()
		var items []Expression
		if !p.is(tokRBracket) {
			for {
				item, err := p.parseExpr()
				if err != nil {
					return Expression{}, err
				}
				items = append(items, item)
				if !p.match(tokComma) {
					break
				}
			}
		}
		if _, err := p.expect(tokRBracket); err != nil {
			return Expression{}, err
		}
		return Expression{Kind: ExprList, Operands: items}, nil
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

// parseCaseExpr parses both forms of CASE:
//
//	CASE WHEN cond THEN value ... [ELSE value] END
//	CASE expr WHEN value THEN value ... [ELSE value] END
func (p *parser) parseCaseExpr() (Expression, error) {
	if _, err := p.expect(tokCase); err != nil {
		return Expression{}, err
	}
	expr := Expression{Kind: ExprCase}
	if !p.is(tokWhen) {
		operand, err := p.parseExpr()
		if err != nil {
			return Expression{}, err
		}
		expr.CaseOperand = &operand
	}
	for p.is(tokWhen) {
		p.advance()
		when, err := p.parseExpr()
		if err != nil {
			return Expression{}, err
		}
		if _, err := p.expect(tokThen); err != nil {
			return Expression{}, fmt.Errorf("cypher parser: CASE WHEN requires THEN")
		}
		then, err := p.parseExpr()
		if err != nil {
			return Expression{}, err
		}
		expr.CaseWhens = append(expr.CaseWhens, CaseWhen{When: when, Then: then})
	}
	if len(expr.CaseWhens) == 0 {
		return Expression{}, fmt.Errorf("cypher parser: CASE requires at least one WHEN clause")
	}
	if p.is(tokElse) {
		p.advance()
		elseExpr, err := p.parseExpr()
		if err != nil {
			return Expression{}, err
		}
		expr.CaseElse = &elseExpr
	}
	if _, err := p.expect(tokEnd); err != nil {
		return Expression{}, fmt.Errorf("cypher parser: CASE expression requires END")
	}
	return expr, nil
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

// parseMergeQuery parses a standalone MERGE query:
//
//	MERGE (n:Label {props}) [ON CREATE SET ...] [ON MATCH SET ...] [RETURN ...]
//	MERGE (a)-[r:TYPE {props}]->(b) ...
func (p *parser) parseMergeQuery() (*CypherMerge, error) {
	if _, err := p.expect(tokMerge); err != nil {
		return nil, err
	}
	return p.parseMergeBody(nil)
}

// parseMergeBody parses the MERGE pattern, ON CREATE/ON MATCH SET clauses,
// optional RETURN, and trailing EOF. When match is non-nil the MERGE runs
// over the bindings produced by that preceding MATCH query.
func (p *parser) parseMergeBody(match *CypherQuery) (*CypherMerge, error) {
	m := &CypherMerge{Match: match}

	// Parse the node pattern first. If a relationship pattern follows it,
	// this is a relationship MERGE.
	node, err := p.parseNodePattern()
	if err != nil {
		return nil, fmt.Errorf("cypher parser: MERGE requires a node pattern: %w", err)
	}

	if p.is(tokDash) || p.is(tokLArrow) {
		rp, err := p.parseRelPattern()
		if err != nil {
			return nil, err
		}
		if rp.VarLength {
			return nil, fmt.Errorf("cypher parser: variable-length MERGE relationship is not supported")
		}
		if rp.Label == "" {
			return nil, fmt.Errorf("cypher parser: MERGE relationship requires a label")
		}
		toNode, err := p.parseNodePattern()
		if err != nil {
			return nil, err
		}
		if p.is(tokDash) || p.is(tokLArrow) {
			return nil, fmt.Errorf("cypher parser: MERGE supports a single relationship pattern")
		}
		m.Relationship = &MergeRelPattern{From: node, Rel: rp, To: toNode}
	} else {
		if len(node.Labels) == 0 {
			return nil, fmt.Errorf("cypher parser: MERGE node must have at least one label at position %d", p.cur().Pos)
		}
		m.Pattern = MergePattern{
			Variable: node.Variable,
			Labels:   node.Labels,
			Props:    node.Props,
		}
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

	p.vectorProps = true
	defer func() { p.vectorProps = false }()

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
	varTok, err := p.expectName()
	if err != nil {
		return SetItem{}, fmt.Errorf("cypher parser: SET expects a variable name, got %s at position %d",
			tokenKindName(p.cur().Kind), p.cur().Pos)
	}

	if _, err := p.expect(tokDot); err != nil {
		return SetItem{}, fmt.Errorf("cypher parser: SET expects variable.property, missing '.' at position %d", p.cur().Pos)
	}

	propTok, err := p.expectName()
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

// parseRemoveClause consumes a REMOVE keyword and one or more properties or
// labels to remove.
//
//	REMOVE n.age, n:Admin:Staff
func (p *parser) parseRemoveClause() ([]SetItem, error) {
	if _, err := p.expect(tokRemove); err != nil {
		return nil, err
	}
	var items []SetItem
	for {
		varTok, err := p.expectName()
		if err != nil {
			return nil, fmt.Errorf("cypher parser: REMOVE expects a variable name: %w", err)
		}
		item := SetItem{Variable: varTok.Text, Value: litExpr(nil)}
		switch {
		case p.match(tokDot):
			prop, err := p.expectName()
			if err != nil {
				return nil, fmt.Errorf("cypher parser: REMOVE expects a property name after '.': %w", err)
			}
			item.Property = prop.Text
		case p.is(tokColon):
			for p.match(tokColon) {
				label, err := p.expectName()
				if err != nil {
					return nil, fmt.Errorf("cypher parser: REMOVE expects a label after ':': %w", err)
				}
				item.RemoveLabels = append(item.RemoveLabels, label.Text)
			}
		default:
			return nil, fmt.Errorf("cypher parser: REMOVE expects %s.property or %s:Label at position %d",
				varTok.Text, varTok.Text, p.cur().Pos)
		}
		items = append(items, item)
		if !p.match(tokComma) {
			return items, nil
		}
	}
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
		tok, err := p.expectName()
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
