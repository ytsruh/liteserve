package store

import (
	"fmt"
	"strings"
)

// ValidationError marks a request-level SQL problem (empty statement,
// multiple statements, or a statement type not allowed on an endpoint).
// It maps to HTTP 400 in the HTTP layer.
type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

func validationErrorf(format string, args ...any) error {
	return &ValidationError{Message: fmt.Sprintf(format, args...)}
}

type stmtMode int

const (
	stmtRead stmtMode = iota
	stmtWrite
)

// token is a lexical token outside strings, quoted identifiers and comments.
type token struct {
	word  string // upper-cased keyword/identifier, or "" for punctuation
	punct byte   // punctuation byte, or 0 for words
	depth int    // parenthesis depth at token start
}

func tokenize(sql string) []token {
	var toks []token
	depth := 0
	i := 0
	for i < len(sql) {
		c := sql[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			i++
		case c == '-' && i+1 < len(sql) && sql[i+1] == '-':
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < len(sql) && sql[i+1] == '*':
			i += 2
			for i+1 < len(sql) && !(sql[i] == '*' && sql[i+1] == '/') {
				i++
			}
			i += 2 // past */ (or past end)
			if i > len(sql) {
				i = len(sql)
			}
		case c == '\'':
			i++
			for i < len(sql) {
				if sql[i] == '\'' {
					if i+1 < len(sql) && sql[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case c == '"' || c == '`':
			quote := c
			i++
			for i < len(sql) {
				if sql[i] == quote {
					if i+1 < len(sql) && sql[i+1] == quote {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case c == '[':
			for i < len(sql) && sql[i] != ']' {
				i++
			}
			if i < len(sql) {
				i++
			}
		case isWordStart(c):
			start := i
			for i < len(sql) && isWordPart(sql[i]) {
				i++
			}
			toks = append(toks, token{word: strings.ToUpper(sql[start:i]), depth: depth})
		case c == '(':
			toks = append(toks, token{punct: c, depth: depth})
			depth++
			i++
		case c == ')':
			if depth > 0 {
				depth--
			}
			toks = append(toks, token{punct: c, depth: depth})
			i++
		case c == ';' || c == '=' || c == '.':
			toks = append(toks, token{punct: c, depth: depth})
			i++
		default:
			i++
		}
	}
	return toks
}

func isWordStart(c byte) bool {
	return c == '_' || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c >= 0x80
}

func isWordPart(c byte) bool {
	return isWordStart(c) || (c >= '0' && c <= '9') || c == '$'
}

func firstWord(toks []token) string {
	for _, t := range toks {
		if t.word != "" {
			return t.word
		}
	}
	return ""
}

// statementVerb returns the main verb of a statement: the first keyword, or
// for WITH ... <verb> the data-modifying verb at parenthesis depth 0.
func statementVerb(toks []token) string {
	first := firstWord(toks)
	if first != "WITH" {
		return strings.ToLower(first)
	}
	for _, t := range toks {
		if t.depth != 0 {
			continue
		}
		switch t.word {
		case "INSERT", "UPDATE", "DELETE", "REPLACE", "SELECT", "VALUES":
			return strings.ToLower(t.word)
		}
	}
	return "with"
}

var dmlWords = map[string]bool{
	"INSERT": true, "UPDATE": true, "DELETE": true, "REPLACE": true,
}

var deniedWriteFirst = map[string]bool{
	"BEGIN": true, "COMMIT": true, "END": true, "ROLLBACK": true,
	"SAVEPOINT": true, "RELEASE": true, "VACUUM": true,
	"ATTACH": true, "DETACH": true,
}

// Pragmas whose setter form would change connection/database-wide invariants
// for every pooled connection. Bare reads (PRAGMA name) stay allowed.
var deniedPragmaSetters = map[string]bool{
	"SYNCHRONOUS": true, "JOURNAL_MODE": true, "FOREIGN_KEYS": true,
	"QUERY_ONLY": true, "LOCKING_MODE": true, "WRITABLE_SCHEMA": true,
}

func checkPragmaSetter(toks []token) error {
	// toks[0] is PRAGMA. The pragma name may be schema-qualified.
	parts := []string{}
	for _, t := range toks[1:] {
		if t.word != "" && len(parts) < 3 {
			parts = append(parts, t.word)
			continue
		}
		break
	}
	if len(parts) == 0 {
		return nil
	}
	name := parts[0]
	// schema.name form: first word followed (in token terms) by the second.
	rest := toks[1:]
	for i, t := range rest {
		if t.punct == '.' && i+1 < len(rest) && rest[i+1].word != "" {
			name = rest[i+1].word
			rest = rest[i+2:]
			goto named
		}
		if t.word != "" {
			rest = rest[i+1:]
		}
		break
	}
named:
	if !deniedPragmaSetters[name] {
		return nil
	}
	for _, t := range rest {
		if t.punct == '=' || t.punct == '(' {
			return validationErrorf("PRAGMA %s may not be changed at runtime", strings.ToLower(name))
		}
	}
	return nil
}

// hasMultipleStatements reports whether a ';' separator (outside a
// CREATE TRIGGER body, whose BEGIN...END statements are one statement)
// is followed by more tokens.
func hasMultipleStatements(toks []token) bool {
	inTrigger := isCreateTrigger(toks)
	net := 0 // open BEGIN/CASE count inside a trigger body
	for i, t := range toks {
		if inTrigger && t.word != "" {
			switch t.word {
			case "BEGIN", "CASE":
				net++
			case "END":
				if net > 0 {
					net--
				}
			}
		}
		if t.punct == ';' && (!inTrigger || net == 0) {
			if len(toks) > i+1 {
				return true
			}
			return false
		}
	}
	return false
}

func isCreateTrigger(toks []token) bool {
	words := []string{}
	for _, t := range toks {
		if t.word != "" {
			words = append(words, t.word)
			if len(words) == 3 {
				break
			}
		}
	}
	if len(words) < 2 || words[0] != "CREATE" {
		return false
	}
	return words[1] == "TRIGGER" || (len(words) == 3 && words[2] == "TRIGGER")
}

// validateStatement enforces the wire-protocol rules for one statement:
// exactly one statement; read statements on the query path; no
// transaction-control or connection-mutating statements on the write path.
func validateStatement(sql string, mode stmtMode) error {
	toks := tokenize(sql)
	first := firstWord(toks)
	if first == "" {
		return validationErrorf("sql must not be empty")
	}
	if hasMultipleStatements(toks) {
		return validationErrorf("multiple statements are not allowed in one request; use /v1/batch for atomic multi-statement writes")
	}
	if first == "PRAGMA" {
		if err := checkPragmaSetter(toks); err != nil {
			return err
		}
	}
	if mode == stmtRead {
		switch first {
		case "SELECT", "VALUES", "EXPLAIN", "PRAGMA":
		case "WITH":
			for _, t := range toks {
				if t.depth == 0 && dmlWords[t.word] {
					return validationErrorf("query endpoint only allows read statements")
				}
			}
		default:
			return validationErrorf("query endpoint only allows read statements")
		}
		return nil
	}
	// Write path.
	if deniedWriteFirst[first] {
		return validationErrorf("statement type %s is not allowed; transactions are managed by the server (use /v1/batch)", strings.ToLower(first))
	}
	return nil
}

func statementVerbOf(sql string) string {
	return statementVerb(tokenize(sql))
}

func isInsertVerb(verb string) bool {
	return verb == "insert" || verb == "replace"
}
