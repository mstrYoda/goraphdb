package graphdb

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// --------------------------------------------------------------------------
// Cypher Lexer — tokenises a Cypher query string into a stream of tokens.
// --------------------------------------------------------------------------

// TokenKind identifies the type of a lexer token.
type TokenKind int

const (
	// Special
	tokEOF TokenKind = iota
	tokError

	// Literals
	tokIdent  // unquoted identifier: a, n, myVar
	tokString // 'Alice' or "Alice"
	tokInt    // 42
	tokFloat  // 3.14

	// Keywords (case-insensitive)
	tokMatch
	tokWhere
	tokReturn
	tokOrder
	tokBy
	tokLimit
	tokAnd
	tokOr
	tokNot
	tokAs
	tokAsc
	tokDesc
	tokTrue
	tokFalse
	tokNull
	tokType     // type() function keyword
	tokExplain  // EXPLAIN
	tokProfile  // PROFILE
	tokOptional // OPTIONAL
	tokCreate   // CREATE
	tokMerge    // MERGE
	tokSet      // SET
	tokDelete   // DELETE
	tokRemove   // REMOVE
	tokOn       // ON
	tokSkip     // SKIP
	tokDistinct // DISTINCT
	tokWith     // WITH
	tokUnwind   // UNWIND
	tokContains // CONTAINS
	tokStarts   // STARTS
	tokEnds     // ENDS
	tokAll      // ALL
	tokUnion    // UNION
	tokCase     // CASE
	tokWhen     // WHEN
	tokThen     // THEN
	tokElse     // ELSE
	tokEnd      // END

	// Operators
	tokEq  // =
	tokNeq // <>
	tokLt  // <
	tokGt  // >
	tokLte // <=
	tokGte // >=

	// Punctuation
	tokLParen   // (
	tokRParen   // )
	tokLBracket // [
	tokRBracket // ]
	tokLBrace   // {
	tokRBrace   // }
	tokColon    // :
	tokDot      // .
	tokDotDot   // ..
	tokComma    // ,
	tokStar     // *
	tokDash     // -
	tokArrow    // ->
	tokLArrow   // <-  (for incoming edges: <-[...]-  )
	tokParam    // $paramName
	tokPlus     // +
	tokSlash    // /
	tokPercent  // %
	tokCaret    // ^
	tokPipe     // |
	tokAmp      // &
	tokBang     // !
	tokRegex    // =~
	tokPlusEq   // +=
	tokSemi     // ;
)

// Token is a single lexer token with its kind, literal text, and position.
type Token struct {
	Kind TokenKind
	Text string // raw text of the token
	Pos  int    // byte offset in the input
	End  int    // byte offset after the token
	// Quoted is set for `names`, which are never keywords.
	Quoted bool
}

func (t Token) String() string {
	return fmt.Sprintf("%s(%q)@%d", tokenKindName(t.Kind), t.Text, t.Pos)
}

// tokenKindName returns a human-readable name for a token kind.
func tokenKindName(k TokenKind) string {
	switch k {
	case tokEOF:
		return "EOF"
	case tokError:
		return "ERROR"
	case tokIdent:
		return "IDENT"
	case tokString:
		return "STRING"
	case tokInt:
		return "INT"
	case tokFloat:
		return "FLOAT"
	case tokMatch:
		return "MATCH"
	case tokWhere:
		return "WHERE"
	case tokReturn:
		return "RETURN"
	case tokOrder:
		return "ORDER"
	case tokBy:
		return "BY"
	case tokLimit:
		return "LIMIT"
	case tokAnd:
		return "AND"
	case tokOr:
		return "OR"
	case tokNot:
		return "NOT"
	case tokAs:
		return "AS"
	case tokAsc:
		return "ASC"
	case tokDesc:
		return "DESC"
	case tokTrue:
		return "TRUE"
	case tokFalse:
		return "FALSE"
	case tokNull:
		return "NULL"
	case tokType:
		return "TYPE"
	case tokExplain:
		return "EXPLAIN"
	case tokProfile:
		return "PROFILE"
	case tokOptional:
		return "OPTIONAL"
	case tokCreate:
		return "CREATE"
	case tokMerge:
		return "MERGE"
	case tokSet:
		return "SET"
	case tokDelete:
		return "DELETE"
	case tokRemove:
		return "REMOVE"
	case tokOn:
		return "ON"
	case tokSkip:
		return "SKIP"
	case tokDistinct:
		return "DISTINCT"
	case tokWith:
		return "WITH"
	case tokUnwind:
		return "UNWIND"
	case tokContains:
		return "CONTAINS"
	case tokStarts:
		return "STARTS"
	case tokEnds:
		return "ENDS"
	case tokAll:
		return "ALL"
	case tokUnion:
		return "UNION"
	case tokCase:
		return "CASE"
	case tokWhen:
		return "WHEN"
	case tokThen:
		return "THEN"
	case tokElse:
		return "ELSE"
	case tokEnd:
		return "END"
	case tokEq:
		return "="
	case tokNeq:
		return "<>"
	case tokLt:
		return "<"
	case tokGt:
		return ">"
	case tokLte:
		return "<="
	case tokGte:
		return ">="
	case tokLParen:
		return "("
	case tokRParen:
		return ")"
	case tokLBracket:
		return "["
	case tokRBracket:
		return "]"
	case tokLBrace:
		return "{"
	case tokRBrace:
		return "}"
	case tokColon:
		return ":"
	case tokDot:
		return "."
	case tokDotDot:
		return ".."
	case tokComma:
		return ","
	case tokStar:
		return "*"
	case tokDash:
		return "-"
	case tokArrow:
		return "->"
	case tokLArrow:
		return "<-"
	case tokParam:
		return "PARAM"
	case tokPlus:
		return "+"
	case tokSlash:
		return "/"
	case tokPercent:
		return "%"
	case tokCaret:
		return "^"
	case tokPipe:
		return "|"
	case tokAmp:
		return "&"
	case tokBang:
		return "!"
	case tokRegex:
		return "=~"
	case tokPlusEq:
		return "+="
	case tokSemi:
		return ";"
	default:
		return "???"
	}
}

// keywords maps uppercase keyword text to token kind.
var keywords = map[string]TokenKind{
	"MATCH":    tokMatch,
	"WHERE":    tokWhere,
	"RETURN":   tokReturn,
	"ORDER":    tokOrder,
	"BY":       tokBy,
	"LIMIT":    tokLimit,
	"AND":      tokAnd,
	"OR":       tokOr,
	"NOT":      tokNot,
	"AS":       tokAs,
	"ASC":      tokAsc,
	"DESC":     tokDesc,
	"TRUE":     tokTrue,
	"FALSE":    tokFalse,
	"NULL":     tokNull,
	"TYPE":     tokType,
	"EXPLAIN":  tokExplain,
	"PROFILE":  tokProfile,
	"OPTIONAL": tokOptional,
	"CREATE":   tokCreate,
	"MERGE":    tokMerge,
	"SET":      tokSet,
	"DELETE":   tokDelete,
	"REMOVE":   tokRemove,
	"ON":       tokOn,
	"SKIP":     tokSkip,
	"DISTINCT": tokDistinct,
	"WITH":     tokWith,
	"UNWIND":   tokUnwind,
	"CONTAINS": tokContains,
	"STARTS":   tokStarts,
	"ENDS":     tokEnds,
	"ALL":      tokAll,
	"UNION":    tokUnion,
	"CASE":     tokCase,
	"WHEN":     tokWhen,
	"THEN":     tokThen,
	"ELSE":     tokElse,
	"END":      tokEnd,
}

// lexer holds the state for tokenising a Cypher string.
type lexer struct {
	input  string
	pos    int
	tokens []Token
}

// tokenize converts a Cypher query string into a slice of tokens.
func tokenize(input string) ([]Token, error) {
	l := &lexer{input: input}
	if err := l.scan(); err != nil {
		return nil, err
	}
	return l.tokens, nil
}

func (l *lexer) scan() error {
	for l.pos < len(l.input) {
		if n := len(l.tokens); n > 0 && l.tokens[n-1].End == 0 {
			l.tokens[n-1].End = l.pos
		}
		l.skipWhitespace()
		if l.pos >= len(l.input) {
			break
		}

		ch := l.input[l.pos]

		switch {
		case ch == '(':
			l.emit(tokLParen, "(")
		case ch == ')':
			l.emit(tokRParen, ")")
		case ch == '[':
			l.emit(tokLBracket, "[")
		case ch == ']':
			l.emit(tokRBracket, "]")
		case ch == '{':
			l.emit(tokLBrace, "{")
		case ch == '}':
			l.emit(tokRBrace, "}")
		case ch == ':':
			l.emit(tokColon, ":")
		case ch == ',':
			l.emit(tokComma, ",")
		case ch == '*':
			l.emit(tokStar, "*")

		case ch == '.':
			// .. or .
			if l.peek(1) == '.' {
				l.emitN(tokDotDot, "..", 2)
			} else if n := len(l.tokens); isDigit(l.peek(1)) && (n == 0 || l.tokens[n-1].End != 0 && l.tokens[n-1].End < l.pos || !endsValue(l.tokens[n-1])) {
				l.scanNumber() // .5, but not a.5
			} else {
				l.emit(tokDot, ".")
			}

		case ch == '-':
			// -> or -
			if l.peek(1) == '>' {
				l.emitN(tokArrow, "->", 2)
			} else {
				l.emit(tokDash, "-")
			}

		case ch == '<':
			// <- or <= or <> or <
			next := l.peek(1)
			switch next {
			case '-':
				l.emitN(tokLArrow, "<-", 2)
			case '=':
				l.emitN(tokLte, "<=", 2)
			case '>':
				l.emitN(tokNeq, "<>", 2)
			default:
				l.emit(tokLt, "<")
			}

		case ch == '>':
			// >= or >
			if l.peek(1) == '=' {
				l.emitN(tokGte, ">=", 2)
			} else {
				l.emit(tokGt, ">")
			}

		case ch == '=':
			if l.peek(1) == '~' {
				l.emitN(tokRegex, "=~", 2)
			} else {
				l.emit(tokEq, "=")
			}

		case ch == '+':
			if l.peek(1) == '=' {
				l.emitN(tokPlusEq, "+=", 2)
			} else {
				l.emit(tokPlus, "+")
			}
		case ch == '/':
			switch l.peek(1) {
			case '/':
				for l.pos < len(l.input) && l.input[l.pos] != '\n' {
					l.pos++
				}
			case '*':
				end := strings.Index(l.input[l.pos+2:], "*/")
				if end < 0 {
					return fmt.Errorf("cypher lexer: comment starting at position %d is not closed", l.pos)
				}
				l.pos += end + 4
			default:
				l.emit(tokSlash, "/")
			}
		case ch == '%':
			l.emit(tokPercent, "%")
		case ch == '^':
			l.emit(tokCaret, "^")
		case ch == '|':
			l.emit(tokPipe, "|")
		case ch == '&':
			l.emit(tokAmp, "&")
		case ch == '!':
			l.emit(tokBang, "!")
		case ch == ';':
			l.emit(tokSemi, ";")
		case ch == '`':
			if err := l.scanQuotedName(); err != nil {
				return err
			}

		case ch == '\'' || ch == '"':
			if err := l.scanString(ch); err != nil {
				return err
			}

		case isDigit(ch):
			l.scanNumber()

		case ch == '$':
			l.scanParam()

		case isIdentStart(ch):
			l.scanIdentOrKeyword()

		default:
			return fmt.Errorf("cypher lexer: unexpected character %q at position %d", ch, l.pos)
		}
	}

	if n := len(l.tokens); n > 0 && l.tokens[n-1].End == 0 {
		l.tokens[n-1].End = l.pos
	}
	l.tokens = append(l.tokens, Token{Kind: tokEOF, Text: "", Pos: l.pos, End: l.pos})
	return nil
}

// emit adds a single-char token and advances.
func (l *lexer) emit(kind TokenKind, text string) {
	l.tokens = append(l.tokens, Token{Kind: kind, Text: text, Pos: l.pos})
	l.pos++
}

// emitN adds a multi-char token and advances by n.
func (l *lexer) emitN(kind TokenKind, text string, n int) {
	l.tokens = append(l.tokens, Token{Kind: kind, Text: text, Pos: l.pos})
	l.pos += n
}

// peek returns the byte at pos+offset, or 0 if out of bounds.
func (l *lexer) peek(offset int) byte {
	idx := l.pos + offset
	if idx >= len(l.input) {
		return 0
	}
	return l.input[idx]
}

func (l *lexer) skipWhitespace() {
	for l.pos < len(l.input) && isWhitespace(l.input[l.pos]) {
		l.pos++
	}
}

// scanString scans a single-quoted or double-quoted string literal.
func (l *lexer) scanString(quote byte) error {
	start := l.pos
	l.pos++ // skip opening quote
	var b strings.Builder
	for l.pos < len(l.input) {
		ch := l.input[l.pos]
		if ch == '\\' && l.pos+1 < len(l.input) {
			// Simple escape sequences.
			l.pos++
			switch l.input[l.pos] {
			case '\\':
				b.WriteByte('\\')
			case '\'':
				b.WriteByte('\'')
			case '"':
				b.WriteByte('"')
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case 'r':
				b.WriteByte('\r')
			case 'b':
				b.WriteByte('\b')
			case 'f':
				b.WriteByte('\f')
			case 'u', 'U':
				n := 4
				if l.input[l.pos] == 'U' {
					n = 8
				}
				if l.pos+n >= len(l.input) {
					return fmt.Errorf("cypher lexer: invalid escape at position %d", l.pos-1)
				}
				r, err := strconv.ParseUint(l.input[l.pos+1:l.pos+1+n], 16, 32)
				if err != nil {
					return fmt.Errorf("cypher lexer: invalid escape at position %d", l.pos-1)
				}
				b.WriteRune(rune(r))
				l.pos += n
			default:
				b.WriteByte('\\')
				b.WriteByte(l.input[l.pos])
			}
			l.pos++
			continue
		}
		if ch == quote {
			l.pos++ // skip closing quote
			l.tokens = append(l.tokens, Token{Kind: tokString, Text: b.String(), Pos: start})
			return nil
		}
		b.WriteByte(ch)
		l.pos++
	}
	return fmt.Errorf("cypher lexer: unterminated string starting at position %d", start)
}

// endsValue reports whether a dot after t would access a property.
func endsValue(t Token) bool {
	switch t.Kind {
	case tokIdent, tokParam, tokString, tokRParen, tokRBracket, tokRBrace, tokInt, tokFloat:
		return true
	}
	return false
}

// scanNumber scans an integer or float literal.
func (l *lexer) scanNumber() {
	start := l.pos
	isFloat := false
	for l.pos < len(l.input) {
		ch := l.input[l.pos]
		if ch == '.' && !isFloat && l.peek(1) != '.' {
			// A single dot followed by a digit is a decimal point.
			// But ".." is the range operator, so don't consume it.
			if l.pos+1 < len(l.input) && isDigit(l.input[l.pos+1]) {
				isFloat = true
				l.pos++
				continue
			}
			break
		}
		if (ch == 'e' || ch == 'E') && l.pos > start {
			// 1e3, 1.5e-3
			next := 1
			if c := l.peek(1); c == '-' || c == '+' {
				next = 2
			}
			if !isDigit(l.peek(next)) {
				break
			}
			isFloat = true
			for l.pos += next; l.pos < len(l.input) && isDigit(l.input[l.pos]); {
				l.pos++
			}
			break
		}
		if !isDigit(ch) {
			break
		}
		l.pos++
	}
	text := l.input[start:l.pos]
	if isFloat {
		l.tokens = append(l.tokens, Token{Kind: tokFloat, Text: text, Pos: start})
	} else {
		l.tokens = append(l.tokens, Token{Kind: tokInt, Text: text, Pos: start})
	}
}

// scanIdentOrKeyword scans an identifier and promotes it to a keyword if it matches.
func (l *lexer) scanIdentOrKeyword() {
	start := l.pos
	for l.pos < len(l.input) && isIdentPart(l.input[l.pos]) {
		l.pos++
	}
	text := l.input[start:l.pos]
	upper := strings.ToUpper(text)
	if kind, ok := keywords[upper]; ok {
		l.tokens = append(l.tokens, Token{Kind: kind, Text: text, Pos: start})
	} else {
		l.tokens = append(l.tokens, Token{Kind: tokIdent, Text: text, Pos: start})
	}
}

// scanQuotedName scans `any name`; two backticks stand for one.
func (l *lexer) scanQuotedName() error {
	start := l.pos
	var b strings.Builder
	for l.pos++; l.pos < len(l.input); l.pos++ {
		if l.input[l.pos] != '`' {
			b.WriteByte(l.input[l.pos])
			continue
		}
		if l.peek(1) == '`' {
			b.WriteByte('`')
			l.pos++
			continue
		}
		l.pos++
		l.tokens = append(l.tokens, Token{Kind: tokIdent, Text: b.String(), Pos: start, Quoted: true})
		return nil
	}
	return fmt.Errorf("cypher lexer: unterminated name starting at position %d", start)
}

// scanParam scans a parameter reference: $name
func (l *lexer) scanParam() {
	start := l.pos
	l.pos++ // skip '$'
	for l.pos < len(l.input) && isIdentPart(l.input[l.pos]) {
		l.pos++
	}
	// Text stores just the name without the '$' prefix.
	text := l.input[start+1 : l.pos]
	l.tokens = append(l.tokens, Token{Kind: tokParam, Text: text, Pos: start})
}

// Character classification helpers.

func isWhitespace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}

func isDigit(ch byte) bool {
	return ch >= '0' && ch <= '9'
}

func isIdentStart(ch byte) bool {
	return ch == '_' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
		ch >= utf8.RuneSelf // part of a character such as ü
}

func isIdentPart(ch byte) bool {
	return isIdentStart(ch) || isDigit(ch)
}
