package graphdb

import (
	"fmt"
	"strconv"
	"strings"
)

// ---------------------------------------------------------------------------
// The full Cypher parser.
//
// Every statement is parsed and checked here. compileStatement turns the result
// into Go functions (cypher_compile.go) that can run any statement; writes always
// run that way. Reads of common shapes also have a specialised, faster
// implementation behind the older parser in cypher_parser.go, see fastRead.
// ---------------------------------------------------------------------------

type exKind uint8

const (
	exLit      exKind = iota // val
	exParam                  // name
	exVar                    // name
	exProp                   // args[0].name
	exIndex                  // args[0][args[1]]
	exSlice                  // args[0][args[1]..args[2]], either may be nil
	exList                   // [args...]
	exMap                    // {keys[i]: args[i]}
	exMapProj                // args[0] {keys[i]: args[i]}; a nil arg copies the property, key "*" all
	exCall                   // name(args...), distinct, star
	exBin                    // args[0] name args[1]
	exNot                    // args[0]
	exNeg                    // args[0]
	exIsNull                 // args[0]
	exNotNull                // args[0]
	exLabels                 // args[0]:labels
	exCase                   // args[0] operand or nil, then when/then pairs, then else or nil
	exListComp               // [name IN args[0] WHERE args[1] | args[2]]
	exQuant                  // name2(name IN args[0] WHERE args[1])
	exReduce                 // reduce(name2 = args[0], name IN args[1] | args[2])
	exExists                 // EXISTS { sub }, or a pattern used as a condition
	exCount                  // COUNT { sub }
	exCollect                // COLLECT { sub }, or a pattern comprehension
	exSlot                   // compiler: a value computed before
)

// ex is one node of an expression. text is its source without spacing, by which
// ORDER BY and aggregation recognise an expression that is used twice.
type ex struct {
	kind     exKind
	val      any
	name     string
	name2    string
	keys     []string
	args     []*ex
	labels   *labelExpr
	sub      *cyQuery
	distinct bool
	star     bool
	slot     int
	text     string
	pos      int
}

// labelExpr is a condition on labels or relationship types: A, A&B, A|B, !A.
type labelExpr struct {
	op   byte // 0, '&', '|', '!'
	name string
	args []*labelExpr
}

func (l *labelExpr) match(has func(string) bool) bool {
	if l == nil {
		return true
	}
	switch l.op {
	case '&':
		for _, a := range l.args {
			if !a.match(has) {
				return false
			}
		}
		return true
	case '|':
		for _, a := range l.args {
			if a.match(has) {
				return true
			}
		}
		return false
	case '!':
		return !l.args[0].match(has)
	}
	return has(l.name)
}

// required returns labels that every match has.
func (l *labelExpr) required() []string {
	switch {
	case l == nil:
	case l.op == 0:
		return []string{l.name}
	case l.op == '&':
		var out []string
		for _, a := range l.args {
			out = append(out, a.required()...)
		}
		return out
	}
	return nil
}

// isOnly reports whether l is just the label name.
func (l *labelExpr) isOnly(name string) bool { return l != nil && l.op == 0 && l.name == name }

func (l *labelExpr) String() string {
	if l == nil {
		return ""
	}
	parts := make([]string, len(l.args))
	for i, a := range l.args {
		if parts[i] = a.String(); a.op == '|' || a.op == '&' {
			parts[i] = "(" + parts[i] + ")"
		}
	}
	switch l.op {
	case 0:
		return l.name
	case '!':
		return "!" + parts[0]
	}
	return strings.Join(parts, string(l.op))
}

type cyNode struct {
	name   string
	labels *labelExpr
	props  *ex // exMap or exParam, or nil
	pos    int
}

type cyRel struct {
	name     string
	types    *labelExpr
	dir      Direction
	varLen   bool
	min, max int // max < 0: no limit
	props    *ex
	pos      int
}

type cyPath struct {
	name     string
	shortest bool
	all      bool // allShortestPaths
	nodes    []cyNode
	rels     []cyRel
}

type cyClauseKind uint8

const (
	clMatch cyClauseKind = iota
	clUnwind
	clWith
	clReturn
	clCreate
	clMerge
	clSet // SET and REMOVE
	clDelete
	clForeach
)

func (k cyClauseKind) writes() bool { return k >= clCreate }

type cySet struct {
	target *ex // the node or relationship; for a property its owner
	prop   string
	labels []string
	value  *ex // nil: REMOVE
	merge  bool
	remove bool // labels
	pos    int
}

type cyItem struct {
	expr    *ex
	name    string
	aliased bool
}

type cyOrder struct {
	expr *ex
	desc bool
}

type cyClause struct {
	kind     cyClauseKind
	optional bool
	paths    []cyPath
	where    *ex

	// WITH, RETURN
	star     bool
	distinct bool
	items    []cyItem
	order    []cyOrder
	skip     *ex
	limit    *ex

	expr *ex    // UNWIND, FOREACH: the list
	name string // UNWIND, FOREACH: the variable

	sets     []cySet
	onCreate []cySet
	onMatch  []cySet

	exprs  []*ex // DELETE
	detach bool

	body []*cyClause // FOREACH
	pos  int
}

type cyQuery struct {
	clauses []*cyClause
	union   *cyQuery
	all     bool
}

// cyParser works on the tokens of one statement.
type cyParser struct {
	src    string
	tokens []Token
	pos    int
	depth  int
}

func (p *cyParser) cur() Token { return p.tokens[min(p.pos, len(p.tokens)-1)] }
func (p *cyParser) at(i int) Token {
	return p.tokens[min(p.pos+i, len(p.tokens)-1)]
}
func (p *cyParser) is(k TokenKind) bool { return p.cur().Kind == k }
func (p *cyParser) match(k TokenKind) bool {
	if p.is(k) {
		p.pos++
		return true
	}
	return false
}

func (p *cyParser) errorf(format string, args ...any) error {
	return fmt.Errorf("cypher parser: %s at position %d", fmt.Sprintf(format, args...), p.cur().Pos)
}

func (p *cyParser) expect(k TokenKind) error {
	if !p.match(k) {
		return p.errorf("expected %s but got %s", tokenKindName(k), p.cur().show())
	}
	return nil
}

func (t Token) show() string {
	switch t.Kind {
	case tokIdent:
		return strconv.Quote(t.Text)
	case tokString:
		return "a string"
	}
	return tokenKindName(t.Kind)
}

func isWord(t Token, word string) bool {
	return !t.Quoted && t.Kind != tokString && t.Kind != tokParam && strings.EqualFold(t.Text, word)
}

func (p *cyParser) word(w string) bool {
	if isWord(p.cur(), w) {
		p.pos++
		return true
	}
	return false
}

// variable consumes a name that may be a variable.
func (p *cyParser) variable(what string) (string, error) {
	t := p.cur()
	if !isNameToken(t.Kind) && t.Kind != tokType {
		return "", p.errorf("expected %s but got %s", what, t.show())
	}
	p.pos++
	return t.Text, nil
}

// anyName consumes the name of a property, label or type: keywords are allowed.
func (p *cyParser) anyName(what string) (string, error) {
	t := p.cur()
	if _, keyword := keywords[strings.ToUpper(t.Text)]; t.Kind != tokIdent && (!keyword || t.Kind == tokString || t.Kind == tokParam) {
		return "", p.errorf("expected %s but got %s", what, t.show())
	}
	p.pos++
	return t.Text, nil
}

func (p *cyParser) enter() error {
	if p.depth++; p.depth > maxExprDepth {
		return fmt.Errorf("cypher parser: more than %d nested expressions", maxExprDepth)
	}
	return nil
}

// statement parses everything after an optional EXPLAIN or PROFILE.
func (p *cyParser) statement() (*cyQuery, error) {
	q, err := p.query()
	if err != nil {
		return nil, err
	}
	p.match(tokSemi)
	if !p.is(tokEOF) {
		return nil, p.errorf("unexpected %s", p.cur().show())
	}
	return q, nil
}

func (p *cyParser) query() (*cyQuery, error) {
	first, err := p.single()
	if err != nil {
		return nil, err
	}
	last := first
	for p.match(tokUnion) {
		all := p.match(tokAll)
		if last != first && all != first.all {
			return nil, p.errorf("UNION and UNION ALL cannot be combined")
		}
		next, err := p.single()
		if err != nil {
			return nil, err
		}
		last.union, last.all = next, all
		last = next
	}
	return first, nil
}

// single parses clauses up to the end, UNION or a closing brace, and checks
// their order.
func (p *cyParser) single() (*cyQuery, error) {
	q := &cyQuery{}
	wrote := false
	for {
		start := p.cur()
		if start.Kind == tokEOF || start.Kind == tokSemi || start.Kind == tokUnion || start.Kind == tokRBrace {
			break
		}
		if n := len(q.clauses); n > 0 && q.clauses[n-1].kind == clReturn {
			return nil, p.errorf("unexpected %s after RETURN", start.show())
		}
		cls, err := p.clause()
		if err != nil {
			return nil, err
		}
		for _, c := range cls {
			c.pos = start.Pos
			if wrote && (c.kind == clMatch || c.kind == clUnwind) {
				return nil, fmt.Errorf("cypher parser: WITH is required between a write clause and %s at position %d", strings.ToUpper(start.Text), start.Pos)
			}
			if c.kind == clWith {
				wrote = false
			}
			wrote = wrote || c.kind.writes()
		}
		q.clauses = append(q.clauses, cls...)
	}
	if len(q.clauses) == 0 {
		return nil, p.errorf("expected a clause such as MATCH, CREATE or RETURN but got %s", p.cur().show())
	}
	switch last := q.clauses[len(q.clauses)-1]; {
	case last.kind == clReturn || last.kind.writes():
	default:
		return nil, p.errorf("expected RETURN or a write clause but got %s", p.cur().show())
	}
	return q, nil
}

func (p *cyParser) clause() ([]*cyClause, error) {
	t := p.cur()
	one := func(c *cyClause, err error) ([]*cyClause, error) { return []*cyClause{c}, err }
	switch t.Kind {
	case tokOptional, tokMatch:
		c := &cyClause{kind: clMatch, optional: p.match(tokOptional)}
		if err := p.expect(tokMatch); err != nil {
			return nil, err
		}
		var err error
		if c.paths, err = p.paths(); err != nil {
			return nil, err
		}
		c.where, err = p.where()
		return one(c, err)
	case tokUnwind:
		p.pos++
		c := &cyClause{kind: clUnwind}
		var err error
		if c.expr, err = p.expr(); err != nil {
			return nil, err
		}
		if err := p.expect(tokAs); err != nil {
			return nil, err
		}
		c.name, err = p.variable("a variable")
		return one(c, err)
	case tokWith, tokReturn:
		p.pos++
		return one(p.projection(t.Kind == tokReturn))
	case tokCreate:
		p.pos++
		paths, err := p.paths()
		return one(&cyClause{kind: clCreate, paths: paths}, err)
	case tokMerge:
		return one(p.merge())
	case tokSet:
		p.pos++
		sets, err := p.setItems()
		return one(&cyClause{kind: clSet, sets: sets}, err)
	case tokRemove:
		p.pos++
		sets, err := p.removeItems()
		return one(&cyClause{kind: clSet, sets: sets}, err)
	case tokDelete:
		return one(p.delete())
	}
	switch {
	case isWord(t, "DETACH"):
		return one(p.delete())
	case isWord(t, "FOREACH"):
		return one(p.foreach())
	case isWord(t, "CALL"):
		return nil, p.errorf("CALL is not supported")
	}
	return nil, p.errorf("expected a clause such as MATCH, CREATE or RETURN but got %s", t.show())
}

func (p *cyParser) where() (*ex, error) {
	if !p.match(tokWhere) {
		return nil, nil
	}
	return p.expr()
}

func (p *cyParser) projection(ret bool) (*cyClause, error) {
	c := &cyClause{kind: clWith}
	if ret {
		c.kind = clReturn
	}
	c.distinct = p.match(tokDistinct)
	if p.match(tokStar) {
		c.star = true
	}
	for !c.star || p.match(tokComma) {
		start := p.pos
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		it := cyItem{expr: e, name: p.src[p.tokens[start].Pos:p.tokens[p.pos-1].End]}
		if e.kind == exVar {
			it.name = e.name
		}
		if p.match(tokAs) {
			if it.name, err = p.variable("a name after AS"); err != nil {
				return nil, err
			}
			it.aliased = true
		} else if !ret && e.kind != exVar {
			return nil, p.errorf("an expression in WITH needs a name (use AS)")
		}
		c.items = append(c.items, it)
		if c.star {
			continue
		}
		if !p.match(tokComma) {
			break
		}
	}
	if p.match(tokOrder) {
		if err := p.expect(tokBy); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			o := cyOrder{expr: e}
			switch {
			case p.match(tokDesc), p.word("DESCENDING"):
				o.desc = true
			case p.match(tokAsc), p.word("ASCENDING"):
			}
			c.order = append(c.order, o)
			if !p.match(tokComma) {
				break
			}
		}
	}
	var err error
	if p.match(tokSkip) || p.word("OFFSET") {
		if c.skip, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.match(tokLimit) {
		if c.limit, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if !ret {
		c.where, err = p.where()
	}
	return c, err
}

func (p *cyParser) merge() (*cyClause, error) {
	p.pos++
	path, err := p.path()
	if err != nil {
		return nil, err
	}
	c := &cyClause{kind: clMerge, paths: []cyPath{path}}
	for p.match(tokOn) {
		into := &c.onCreate
		if !p.match(tokCreate) {
			if err := p.expect(tokMatch); err != nil {
				return nil, p.errorf("expected CREATE or MATCH after ON")
			}
			into = &c.onMatch
		}
		if err := p.expect(tokSet); err != nil {
			return nil, err
		}
		sets, err := p.setItems()
		if err != nil {
			return nil, err
		}
		*into = append(*into, sets...)
	}
	return c, nil
}

func (p *cyParser) setItems() ([]cySet, error) {
	var out []cySet
	for {
		s := cySet{pos: p.cur().Pos}
		e, err := p.postfix()
		if err != nil {
			return nil, err
		}
		switch {
		case e.kind == exLabels:
			s.target = e.args[0]
			if s.labels, err = p.plainLabels(e.labels); err != nil {
				return nil, err
			}
			out = append(out, s)
			if !p.match(tokComma) {
				return out, nil
			}
			continue
		case e.kind == exProp:
			s.target, s.prop = e.args[0], e.name
			err = p.expect(tokEq)
		case e.kind == exVar:
			s.target = e
			if s.merge = p.match(tokPlusEq); !s.merge {
				err = p.expect(tokEq)
			}
		default:
			err = p.errorf("SET expects variable.property, variable or variable:Label")
		}
		if err != nil {
			return nil, err
		}
		if s.value, err = p.expr(); err != nil {
			return nil, err
		}
		out = append(out, s)
		if !p.match(tokComma) {
			return out, nil
		}
	}
}

func (p *cyParser) removeItems() ([]cySet, error) {
	var out []cySet
	for {
		s := cySet{pos: p.cur().Pos}
		e, err := p.postfix()
		if err != nil {
			return nil, err
		}
		switch e.kind {
		case exLabels:
			s.target, s.remove = e.args[0], true
			if s.labels, err = p.plainLabels(e.labels); err != nil {
				return nil, err
			}
		case exProp:
			s.target, s.prop = e.args[0], e.name
		default:
			return nil, p.errorf("REMOVE expects variable.property or variable:Label")
		}
		out = append(out, s)
		if !p.match(tokComma) {
			return out, nil
		}
	}
}

// plainLabels accepts A:B or A&B, the only labels that can be written.
func (p *cyParser) plainLabels(l *labelExpr) ([]string, error) {
	out := l.required()
	if want := l.String(); strings.Join(out, "&") != want {
		return nil, p.errorf("labels to write cannot use | or !: %s", want)
	}
	return out, nil
}

func (p *cyParser) delete() (*cyClause, error) {
	c := &cyClause{kind: clDelete, detach: p.word("DETACH")}
	if err := p.expect(tokDelete); err != nil {
		return nil, err
	}
	for {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		c.exprs = append(c.exprs, e)
		if !p.match(tokComma) {
			return c, nil
		}
	}
}

func (p *cyParser) foreach() (*cyClause, error) {
	p.pos++
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer func() { p.depth-- }()
	c := &cyClause{kind: clForeach}
	err := p.expect(tokLParen)
	if err != nil {
		return nil, err
	}
	if c.name, err = p.variable("a variable"); err != nil {
		return nil, err
	}
	if !p.word("IN") {
		return nil, p.errorf("expected IN")
	}
	if c.expr, err = p.expr(); err != nil {
		return nil, err
	}
	if err := p.expect(tokPipe); err != nil {
		return nil, err
	}
	for !p.is(tokRParen) {
		cls, err := p.clause()
		if err != nil {
			return nil, err
		}
		if !cls[0].kind.writes() {
			return nil, p.errorf("FOREACH can only contain write clauses")
		}
		c.body = append(c.body, cls...)
	}
	return c, p.expect(tokRParen)
}

// ---------------- patterns ------------------------------------------------

func (p *cyParser) paths() ([]cyPath, error) {
	var out []cyPath
	for {
		path, err := p.path()
		if err != nil {
			return nil, err
		}
		out = append(out, path)
		if !p.match(tokComma) {
			return out, nil
		}
	}
}

func (p *cyParser) path() (cyPath, error) {
	name := ""
	if !p.is(tokLParen) && p.at(1).Kind == tokEq {
		var err error
		if name, err = p.variable("a pattern"); err != nil {
			return cyPath{}, err
		}
		p.pos++
	}
	shortest, all := isWord(p.cur(), "shortestPath"), isWord(p.cur(), "allShortestPaths")
	if !shortest && !all {
		path, err := p.chain()
		path.name = name
		return path, err
	}
	p.pos++
	if err := p.expect(tokLParen); err != nil {
		return cyPath{}, err
	}
	path, err := p.chain()
	if err != nil {
		return path, err
	}
	if len(path.rels) != 1 {
		return path, p.errorf("shortestPath needs a pattern with one relationship")
	}
	path.name, path.shortest, path.all = name, true, all
	return path, p.expect(tokRParen)
}

func (p *cyParser) chain() (cyPath, error) {
	n, err := p.node()
	path := cyPath{nodes: []cyNode{n}}
	for err == nil && (p.is(tokDash) || p.is(tokLArrow)) {
		var r cyRel
		if r, err = p.rel(); err != nil {
			break
		}
		n, err = p.node()
		path.rels, path.nodes = append(path.rels, r), append(path.nodes, n)
	}
	return path, err
}

func (p *cyParser) node() (cyNode, error) {
	n := cyNode{pos: p.cur().Pos}
	err := p.expect(tokLParen)
	if err == nil && !p.is(tokRParen) && !p.is(tokColon) && !p.is(tokLBrace) && !p.is(tokParam) {
		n.name, err = p.variable("a variable, label or )")
	}
	if err == nil && p.match(tokColon) {
		n.labels, err = p.labelExpr()
	}
	if err == nil {
		n.props, err = p.patternProps()
	}
	if err == nil {
		err = p.expect(tokRParen)
	}
	return n, err
}

func (p *cyParser) patternProps() (*ex, error) {
	if t := p.cur(); p.match(tokParam) {
		return &ex{kind: exParam, name: t.Text, pos: t.Pos}, nil
	}
	if !p.is(tokLBrace) {
		return nil, nil
	}
	return p.mapLiteral()
}

func (p *cyParser) rel() (cyRel, error) {
	r := cyRel{pos: p.cur().Pos, min: 1, max: 1}
	left := p.match(tokLArrow)
	if !left {
		if err := p.expect(tokDash); err != nil {
			return r, err
		}
	}
	if p.match(tokLBracket) {
		var err error
		if !p.is(tokRBracket) && !p.is(tokColon) && !p.is(tokStar) && !p.is(tokLBrace) && !p.is(tokParam) {
			if r.name, err = p.variable("a variable, type or ]"); err != nil {
				return r, err
			}
		}
		if p.match(tokColon) {
			if r.types, err = p.labelExpr(); err != nil {
				return r, err
			}
		}
		if p.match(tokStar) {
			r.varLen, r.max = true, -1
			number := func(into *int) (bool, error) {
				t := p.cur()
				if !p.match(tokInt) {
					return false, nil
				}
				n, err := strconv.Atoi(t.Text)
				*into = n
				return true, err
			}
			first, err := number(&r.min)
			if err == nil && p.match(tokDotDot) {
				_, err = number(&r.max)
			} else if first {
				r.max = r.min
			}
			if err != nil {
				return r, p.errorf("invalid length of a relationship")
			}
		}
		if r.props, err = p.patternProps(); err != nil {
			return r, err
		}
		if err := p.expect(tokRBracket); err != nil {
			return r, err
		}
	}
	right := p.match(tokArrow)
	if !right {
		if err := p.expect(tokDash); err != nil {
			return r, err
		}
	}
	switch {
	case left == right:
		r.dir = Both
	case left:
		r.dir = Incoming
	default:
		r.dir = Outgoing
	}
	return r, nil
}

// labelExpr parses what follows the colon: A, A:B, A&B, A|B, A|:B, !A, (A|B)&C.
func (p *cyParser) labelExpr() (*labelExpr, error) {
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer func() { p.depth-- }()
	l, err := p.labelAnd()
	for err == nil && p.match(tokPipe) {
		p.match(tokColon)
		var r *labelExpr
		if r, err = p.labelAnd(); err == nil {
			if l.op != '|' {
				l = &labelExpr{op: '|', args: []*labelExpr{l}}
			}
			l.args = append(l.args, r)
		}
	}
	return l, err
}

func (p *cyParser) labelAnd() (*labelExpr, error) {
	l, err := p.labelAtom()
	for err == nil && (p.match(tokAmp) || p.match(tokColon)) {
		var r *labelExpr
		if r, err = p.labelAtom(); err == nil {
			if l.op != '&' {
				l = &labelExpr{op: '&', args: []*labelExpr{l}}
			}
			l.args = append(l.args, r)
		}
	}
	return l, err
}

func (p *cyParser) labelAtom() (*labelExpr, error) {
	if p.match(tokBang) {
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer func() { p.depth-- }()
		l, err := p.labelAtom()
		return &labelExpr{op: '!', args: []*labelExpr{l}}, err
	}
	if p.match(tokLParen) {
		l, err := p.labelExpr()
		if err == nil {
			err = p.expect(tokRParen)
		}
		return l, err
	}
	name, err := p.anyName("a label or type")
	return &labelExpr{name: name}, err
}

// ---------------- expressions ---------------------------------------------

func (p *cyParser) expr() (*ex, error) {
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer func() { p.depth-- }()
	return p.binary(0)
}

// done completes an expression that started at token start.
func (p *cyParser) done(start int, e *ex) *ex {
	e.pos = p.tokens[start].Pos
	var b strings.Builder
	for _, t := range p.tokens[start:p.pos] {
		switch t.Kind {
		case tokString:
			b.WriteString(strconv.Quote(t.Text))
		case tokParam:
			b.WriteString("$" + t.Text)
		default:
			if t.Quoted && strings.ContainsAny(t.Text, " `") {
				b.WriteByte('`')
			}
			b.WriteString(t.Text)
		}
		b.WriteByte(' ')
	}
	e.text = b.String()
	return e
}

var binaryLevels = [][]struct {
	kind TokenKind
	op   string
}{
	{{tokOr, "OR"}},
	{{tokIdent, "XOR"}},
	{{tokAnd, "AND"}},
	nil, // NOT
	nil, // comparisons, which can be chained
	nil, // IN, STARTS WITH, ...
	{{tokPlus, "+"}, {tokDash, "-"}},
	{{tokStar, "*"}, {tokSlash, "/"}, {tokPercent, "%"}},
	{{tokCaret, "^"}},
}

func (p *cyParser) binary(level int) (*ex, error) {
	start := p.pos
	switch level {
	case 3:
		if !p.match(tokNot) {
			return p.binary(4)
		}
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer func() { p.depth-- }()
		e, err := p.binary(3)
		if err != nil {
			return nil, err
		}
		return p.done(start, &ex{kind: exNot, args: []*ex{e}}), nil
	case 4:
		return p.comparison()
	case 5:
		return p.predicate()
	case len(binaryLevels):
		return p.unary()
	}
	left, err := p.binary(level + 1)
	for err == nil {
		op := ""
		for _, o := range binaryLevels[level] {
			if p.is(o.kind) && (o.kind != tokIdent || isWord(p.cur(), o.op)) {
				op = o.op
			}
		}
		if op == "" {
			return left, nil
		}
		p.pos++
		var right *ex
		if right, err = p.binary(level + 1); err == nil {
			left = p.done(start, &ex{kind: exBin, name: op, args: []*ex{left, right}})
		}
	}
	return nil, err
}

var comparisonOps = map[TokenKind]string{tokEq: "=", tokNeq: "<>", tokLt: "<", tokGt: ">", tokLte: "<=", tokGte: ">="}

// comparison parses a < b, and a < b < c as a < b AND b < c.
func (p *cyParser) comparison() (*ex, error) {
	start := p.pos
	left, err := p.binary(5)
	var all *ex
	for err == nil {
		op, ok := comparisonOps[p.cur().Kind]
		if !ok {
			if all != nil {
				return all, nil
			}
			return left, nil
		}
		p.pos++
		var right *ex
		if right, err = p.binary(5); err != nil {
			break
		}
		c := p.done(start, &ex{kind: exBin, name: op, args: []*ex{left, right}})
		c.text = left.text + op + " " + right.text
		if all == nil {
			all = c
		} else {
			all = p.done(start, &ex{kind: exBin, name: "AND", args: []*ex{all, c}})
		}
		left = right
	}
	return nil, err
}

func (p *cyParser) predicate() (*ex, error) {
	start := p.pos
	left, err := p.binary(6)
	for err == nil {
		op := ""
		switch t := p.cur(); {
		case t.Kind == tokContains:
			op = "CONTAINS"
		case (t.Kind == tokStarts || t.Kind == tokEnds) && p.at(1).Kind == tokWith:
			op = strings.ToUpper(t.Text)
			p.pos++
		case t.Kind == tokRegex:
			op = "=~"
		case isWord(t, "IN"):
			op = "IN"
		case isWord(t, "IS"):
			p.pos++
			kind := exIsNull
			if p.match(tokNot) {
				kind = exNotNull
			}
			if err := p.expect(tokNull); err != nil {
				return nil, err
			}
			left = p.done(start, &ex{kind: kind, args: []*ex{left}})
			continue
		default:
			return left, nil
		}
		p.pos++
		var right *ex
		if right, err = p.binary(6); err == nil {
			left = p.done(start, &ex{kind: exBin, name: op, args: []*ex{left, right}})
		}
	}
	return nil, err
}

func (p *cyParser) unary() (*ex, error) {
	start := p.pos
	neg := p.match(tokDash)
	if !neg && !p.match(tokPlus) {
		return p.postfix()
	}
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer func() { p.depth-- }()
	if t := p.cur(); neg && t.Kind == tokInt && t.Text == "9223372036854775808" {
		p.pos++
		return p.done(start, &ex{kind: exLit, val: int64(-1 << 63)}), nil
	}
	e, err := p.unary()
	if err != nil || !neg {
		return e, err
	}
	if e.kind == exLit {
		switch v := e.val.(type) {
		case int64:
			return p.done(start, &ex{kind: exLit, val: -v}), nil
		case float64:
			return p.done(start, &ex{kind: exLit, val: -v}), nil
		}
	}
	return p.done(start, &ex{kind: exNeg, args: []*ex{e}}), nil
}

func (p *cyParser) postfix() (*ex, error) {
	start := p.pos
	e, err := p.atom()
	for err == nil {
		switch {
		case p.match(tokDot):
			var name string
			if name, err = p.anyName("a property name"); err == nil {
				e = p.done(start, &ex{kind: exProp, name: name, args: []*ex{e}})
			}
		case p.match(tokLBracket):
			var from, to *ex
			if !p.is(tokDotDot) {
				if from, err = p.expr(); err != nil {
					return nil, err
				}
			}
			if !p.match(tokDotDot) {
				if err = p.expect(tokRBracket); err == nil {
					e = p.done(start, &ex{kind: exIndex, args: []*ex{e, from}})
				}
				break
			}
			if !p.is(tokRBracket) {
				if to, err = p.expr(); err != nil {
					return nil, err
				}
			}
			if err = p.expect(tokRBracket); err == nil {
				e = p.done(start, &ex{kind: exSlice, args: []*ex{e, from, to}})
			}
		case p.is(tokColon) && e.kind == exVar:
			p.pos++
			var l *labelExpr
			if l, err = p.labelExpr(); err == nil {
				e = p.done(start, &ex{kind: exLabels, args: []*ex{e}, labels: l})
			}
		case p.is(tokLBrace) && e.kind == exVar:
			e, err = p.mapProjection(start, e)
		default:
			return e, nil
		}
	}
	return nil, err
}

func (p *cyParser) mapLiteral() (*ex, error) {
	start := p.pos
	if err := p.expect(tokLBrace); err != nil {
		return nil, err
	}
	m := &ex{kind: exMap}
	for !p.is(tokRBrace) {
		key, err := p.anyName("a key")
		if err == nil {
			err = p.expect(tokColon)
		}
		if err != nil {
			return nil, err
		}
		v, err := p.expr()
		if err != nil {
			return nil, err
		}
		m.keys, m.args = append(m.keys, key), append(m.args, v)
		if !p.match(tokComma) {
			break
		}
	}
	if err := p.expect(tokRBrace); err != nil {
		return nil, err
	}
	return p.done(start, m), nil
}

func (p *cyParser) mapProjection(start int, of *ex) (*ex, error) {
	p.pos++
	m := &ex{kind: exMapProj, args: []*ex{of}}
	for !p.is(tokRBrace) {
		var key string
		var v *ex
		var err error
		switch {
		case p.match(tokDot):
			if p.match(tokStar) {
				key = "*"
			} else {
				key, err = p.anyName("a property name")
			}
		default:
			at := p.pos
			if key, err = p.anyName("a key"); err != nil {
				break
			}
			if p.match(tokColon) {
				v, err = p.expr()
			} else {
				v = p.done(at, &ex{kind: exVar, name: key})
			}
		}
		if err != nil {
			return nil, err
		}
		m.keys, m.args = append(m.keys, key), append(m.args, v)
		if !p.match(tokComma) {
			break
		}
	}
	if err := p.expect(tokRBrace); err != nil {
		return nil, err
	}
	return p.done(start, m), nil
}

func (p *cyParser) atom() (*ex, error) {
	start := p.pos
	t := p.cur()
	lit := func(v any) (*ex, error) {
		p.pos++
		return p.done(start, &ex{kind: exLit, val: v}), nil
	}
	switch t.Kind {
	case tokString:
		return lit(t.Text)
	case tokInt:
		n, err := strconv.ParseInt(t.Text, 10, 64)
		if err != nil {
			return nil, p.errorf("integer %s is too large", t.Text)
		}
		return lit(n)
	case tokFloat:
		f, err := strconv.ParseFloat(t.Text, 64)
		if err != nil {
			return nil, p.errorf("invalid number %s", t.Text)
		}
		return lit(f)
	case tokTrue:
		return lit(true)
	case tokFalse:
		return lit(false)
	case tokNull:
		return lit(nil)
	case tokParam:
		p.pos++
		return p.done(start, &ex{kind: exParam, name: t.Text}), nil
	case tokLBrace:
		return p.mapLiteral()
	case tokLBracket:
		return p.list()
	case tokCase:
		return p.caseExpr()
	case tokLParen:
		if e := p.tryPattern(); e != nil {
			return e, nil
		}
		p.pos++
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		if err := p.expect(tokRParen); err != nil {
			return nil, err
		}
		return e, nil
	}
	if !isNameToken(t.Kind) && t.Kind != tokType {
		return nil, p.errorf("expected an expression but got %s", t.show())
	}
	if e, err := p.call(); e != nil || err != nil {
		return e, err
	}
	p.pos++
	return p.done(start, &ex{kind: exVar, name: t.Text}), nil
}

// tryPattern parses a pattern used as a condition, (a)-[:R]->(). It returns nil
// and consumes nothing if this is an expression in parentheses.
func (p *cyParser) tryPattern() *ex {
	start := p.pos
	path, err := p.chain()
	if err != nil || len(path.rels) == 0 {
		p.pos = start
		return nil
	}
	return p.done(start, &ex{kind: exExists, star: true,
		sub: &cyQuery{clauses: []*cyClause{{kind: clMatch, paths: []cyPath{path}}}}})
}

func (p *cyParser) list() (*ex, error) {
	start := p.pos
	p.pos++
	// [x IN list WHERE ... | ...]
	if isNameToken(p.cur().Kind) && isWord(p.at(1), "IN") {
		name := p.cur().Text
		p.pos += 2
		e := &ex{kind: exListComp, name: name, args: make([]*ex, 3)}
		var err error
		if e.args[0], err = p.expr(); err != nil {
			return nil, err
		}
		if e.args[1], err = p.where(); err != nil {
			return nil, err
		}
		if p.match(tokPipe) {
			if e.args[2], err = p.expr(); err != nil {
				return nil, err
			}
		}
		if err := p.expect(tokRBracket); err != nil {
			return nil, err
		}
		return p.done(start, e), nil
	}
	// [(a)-->(b) WHERE ... | ...], [p = (a)-->(b) | ...]
	at := p.pos
	if p.is(tokLParen) || p.at(1).Kind == tokEq && p.at(2).Kind == tokLParen {
		path, err := p.path()
		if err == nil && len(path.rels) > 0 && (p.is(tokPipe) || p.is(tokWhere)) {
			c := &cyClause{kind: clMatch, paths: []cyPath{path}}
			if c.where, err = p.where(); err != nil {
				return nil, err
			}
			if err := p.expect(tokPipe); err != nil {
				return nil, err
			}
			out, err := p.expr()
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokRBracket); err != nil {
				return nil, err
			}
			ret := &cyClause{kind: clReturn, items: []cyItem{{expr: out, name: "x"}}}
			return p.done(start, &ex{kind: exCollect, sub: &cyQuery{clauses: []*cyClause{c, ret}}}), nil
		}
		p.pos = at
	}
	e := &ex{kind: exList}
	for !p.is(tokRBracket) {
		v, err := p.expr()
		if err != nil {
			return nil, err
		}
		e.args = append(e.args, v)
		if !p.match(tokComma) {
			break
		}
	}
	if err := p.expect(tokRBracket); err != nil {
		return nil, err
	}
	return p.done(start, e), nil
}

func (p *cyParser) caseExpr() (*ex, error) {
	start := p.pos
	p.pos++
	e := &ex{kind: exCase, args: []*ex{nil}}
	var err error
	if !p.is(tokWhen) {
		if e.args[0], err = p.expr(); err != nil {
			return nil, err
		}
	}
	for p.match(tokWhen) {
		when, err := p.expr()
		if err != nil {
			return nil, err
		}
		if err := p.expect(tokThen); err != nil {
			return nil, err
		}
		then, err := p.expr()
		if err != nil {
			return nil, err
		}
		e.args = append(e.args, when, then)
	}
	if len(e.args) == 1 {
		return nil, p.errorf("CASE needs at least one WHEN")
	}
	var other *ex
	if p.match(tokElse) {
		if other, err = p.expr(); err != nil {
			return nil, err
		}
	}
	e.args = append(e.args, other)
	if err := p.expect(tokEnd); err != nil {
		return nil, err
	}
	return p.done(start, e), nil
}

// call parses what starts with name( or name {. It returns nil and consumes
// nothing if there is no call.
func (p *cyParser) call() (*ex, error) {
	start := p.pos
	name := p.cur().Text
	n := 1
	for p.at(n).Kind == tokDot && p.at(n+1).Text != "" && n < 6 {
		name += "." + p.at(n+1).Text
		n += 2
	}
	lower := strings.ToLower(name)
	if p.at(1).Kind == tokLBrace && !p.cur().Quoted {
		kind := map[string]exKind{"exists": exExists, "count": exCount, "collect": exCollect}[lower]
		if kind != 0 {
			p.pos += 2
			return p.subquery(start, kind)
		}
	}
	if p.at(n).Kind != tokLParen || p.cur().Quoted {
		return nil, nil
	}
	p.pos += n + 1
	switch lower {
	case "all", "any", "none", "single":
		e := &ex{kind: exQuant, name2: lower, args: make([]*ex, 2)}
		var err error
		if e.name, err = p.variable("a variable"); err != nil {
			return nil, err
		}
		if !p.word("IN") {
			return nil, p.errorf("expected IN")
		}
		if e.args[0], err = p.expr(); err != nil {
			return nil, err
		}
		if !p.is(tokWhere) {
			return nil, p.errorf("%s() needs WHERE", lower)
		}
		if e.args[1], err = p.where(); err != nil {
			return nil, err
		}
		if err := p.expect(tokRParen); err != nil {
			return nil, err
		}
		return p.done(start, e), nil
	case "reduce":
		e := &ex{kind: exReduce, args: make([]*ex, 3)}
		var err error
		if e.name2, err = p.variable("a variable"); err == nil {
			err = p.expect(tokEq)
		}
		if err == nil {
			e.args[0], err = p.expr()
		}
		if err == nil {
			err = p.expect(tokComma)
		}
		if err == nil {
			e.name, err = p.variable("a variable")
		}
		if err == nil && !p.word("IN") {
			err = p.errorf("expected IN")
		}
		if err == nil {
			e.args[1], err = p.expr()
		}
		if err == nil {
			err = p.expect(tokPipe)
		}
		if err == nil {
			e.args[2], err = p.expr()
		}
		if err == nil {
			err = p.expect(tokRParen)
		}
		if err != nil {
			return nil, err
		}
		return p.done(start, e), nil
	case "exists":
		if e := p.tryPattern(); e != nil {
			return e, p.expect(tokRParen)
		}
		return nil, p.errorf("exists() takes a pattern; use IS NOT NULL for a property")
	case "shortestpath", "allshortestpaths":
		return nil, p.errorf("%s() can only be used in MATCH", name)
	}
	e := &ex{kind: exCall, name: lower, name2: name}
	if p.match(tokStar) {
		e.star = true
	} else {
		e.distinct = p.match(tokDistinct)
		for !p.is(tokRParen) {
			a, err := p.expr()
			if err != nil {
				return nil, err
			}
			e.args = append(e.args, a)
			if !p.match(tokComma) {
				break
			}
		}
	}
	if err := p.expect(tokRParen); err != nil {
		return nil, err
	}
	return p.done(start, e), nil
}

// subquery parses { MATCH ... } or { pattern WHERE ... } after the brace.
func (p *cyParser) subquery(start int, kind exKind) (*ex, error) {
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer func() { p.depth-- }()
	e := &ex{kind: kind}
	if p.is(tokLParen) || p.at(1).Kind == tokEq {
		paths, err := p.paths()
		if err != nil {
			return nil, err
		}
		c := &cyClause{kind: clMatch, paths: paths}
		if c.where, err = p.where(); err != nil {
			return nil, err
		}
		e.sub = &cyQuery{clauses: []*cyClause{c}}
	} else {
		e.sub = &cyQuery{}
		for !p.is(tokRBrace) {
			cls, err := p.clause()
			if err != nil {
				return nil, err
			}
			for _, c := range cls {
				if c.kind.writes() {
					return nil, p.errorf("a subquery cannot write")
				}
			}
			e.sub.clauses = append(e.sub.clauses, cls...)
		}
	}
	n := len(e.sub.clauses)
	if n == 0 || kind == exCollect && (e.sub.clauses[n-1].kind != clReturn || len(e.sub.clauses[n-1].items) != 1) {
		return nil, p.errorf("COLLECT { } needs a query that returns one column")
	}
	if err := p.expect(tokRBrace); err != nil {
		return nil, err
	}
	return p.done(start, e), nil
}
