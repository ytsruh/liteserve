package config

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

// loadDotEnv loads KEY=value pairs from the .env file at path into the
// process environment, but only for variables that are not already set:
// the real environment (and anything that set it) always wins over the
// file. A missing file is not an error; a malformed line is.
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("%s: %w", path, err)
	}
	defer f.Close()

	pairs, err := parseEnvFile(f)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	for _, p := range pairs {
		if _, present := os.LookupEnv(p.key); !present {
			os.Setenv(p.key, p.value)
		}
	}
	return nil
}

type envPair struct {
	key, value string
}

// parseEnvFile parses .env content: blank lines and #-comments are
// skipped, an optional "export " prefix is allowed, values may be bare,
// single-quoted (literal) or double-quoted (Go-syntax escapes), and a
// whitespace+# in a bare value starts an inline comment.
func parseEnvFile(r io.Reader) ([]envPair, error) {
	var pairs []envPair
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(strings.TrimPrefix(sc.Text(), "\ufeff"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if rest, ok := strings.CutPrefix(line, "export "); ok {
			line = strings.TrimSpace(rest)
		} else if rest, ok := strings.CutPrefix(line, "export\t"); ok {
			line = strings.TrimSpace(rest)
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("line %d: missing '='", lineNo)
		}
		key = strings.TrimSpace(key)
		if !validEnvKey(key) {
			return nil, fmt.Errorf("line %d: invalid variable name %q", lineNo, key)
		}
		v, err := parseEnvValue(strings.TrimSpace(value))
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		pairs = append(pairs, envPair{key, v})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return pairs, nil
}

func validEnvKey(key string) bool {
	if key == "" {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		isLetter := c == '_' || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
		isDigit := c >= '0' && c <= '9'
		if !isLetter && !(isDigit && i > 0) {
			return false
		}
	}
	return true
}

func parseEnvValue(v string) (string, error) {
	switch {
	case strings.HasPrefix(v, "\""):
		u, err := strconv.Unquote(v)
		if err != nil {
			return "", fmt.Errorf("invalid double-quoted value")
		}
		return u, nil
	case strings.HasPrefix(v, "'"):
		if len(v) < 2 || !strings.HasSuffix(v, "'") {
			return "", fmt.Errorf("unterminated single-quoted value")
		}
		return v[1 : len(v)-1], nil
	default:
		// Bare value: whitespace + '#' starts an inline comment.
		for i := 0; i+1 < len(v); i++ {
			if (v[i] == ' ' || v[i] == '\t') && v[i+1] == '#' {
				return strings.TrimSpace(v[:i]), nil
			}
		}
		return v, nil
	}
}
