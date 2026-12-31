// Package liteserve is a minimal Go client for a LiteServe server.
//
// It speaks the same HTTP/JSON protocol as any other client: single
// statements plus atomic batches. A database/sql driver built on this
// package is planned as a later phase.
package liteserve

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Client talks to one LiteServe server with one bearer token.
type Client struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
}

// New returns a Client for baseURL (e.g. "https://db.example.com").
func New(baseURL, token string) *Client {
	return &Client{BaseURL: strings.TrimRight(baseURL, "/"), Token: token}
}

func (c *Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return http.DefaultClient
}

// Error is a structured error returned by the server.
type Error struct {
	StatusCode     int
	Code           string
	Message        string
	SQLiteCode     int
	Retryable      bool
	StatementIndex *int
}

func (e *Error) Error() string {
	return fmt.Sprintf("liteserve: %s (HTTP %d)", e.Message, e.StatusCode)
}

// QueryResult mirrors the server's /v1/query response. Blob values are
// decoded to []byte; JSON numbers become int64 when integral, else float64.
type QueryResult struct {
	Columns   []string
	Rows      [][]any
	Truncated bool
}

// ExecResult mirrors one executed statement's outcome.
type ExecResult struct {
	RowsAffected int64 `json:"rows_affected"`
	LastInsertID int64 `json:"last_insert_id"`
}

// Statement is one SQL statement with parameters. Parameters are either
// positional values (for ?) or Named values (for :name / @name / $name);
// mixing the two styles in one statement is an error.
type Statement struct {
	SQL    string
	Params []any
}

// Named is a named SQL parameter, e.g. Named{"name", "alice"} for :name.
// database/sql's sql.NamedArg is also accepted.
type Named struct {
	Name  string
	Value any
}

func normalizeValue(p any) (any, error) {
	switch t := p.(type) {
	case []byte:
		return map[string]string{"$blob": base64.StdEncoding.EncodeToString(t)}, nil
	case time.Time:
		return t.Format(time.RFC3339Nano), nil
	case nil, bool, string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return p, nil
	default:
		return nil, fmt.Errorf("unsupported parameter type %T", p)
	}
}

// normalizeParams returns a JSON array for positional params or a JSON
// object for named params.
func normalizeParams(params []any) (any, error) {
	if len(params) == 0 {
		return nil, nil
	}
	named := make(map[string]any)
	positional := make([]any, 0, len(params))
	for _, p := range params {
		name, value, isNamed := namedParam(p)
		v, err := normalizeValue(value)
		if err != nil {
			return nil, err
		}
		if isNamed {
			if name == "" {
				return nil, fmt.Errorf("named parameter name must not be empty")
			}
			if len(positional) > 0 {
				return nil, fmt.Errorf("cannot mix positional and named parameters")
			}
			if _, dup := named[name]; dup {
				return nil, fmt.Errorf("duplicate named parameter %q", name)
			}
			named[name] = v
		} else {
			if len(named) > 0 {
				return nil, fmt.Errorf("cannot mix positional and named parameters")
			}
			positional = append(positional, v)
		}
	}
	if len(named) > 0 {
		return named, nil
	}
	return positional, nil
}

func namedParam(p any) (name string, value any, ok bool) {
	switch t := p.(type) {
	case Named:
		return t.Name, t.Value, true
	case sql.NamedArg:
		return t.Name, t.Value, true
	default:
		return "", p, false
	}
}

type statementJSON struct {
	SQL    string `json:"sql"`
	Params any    `json:"params,omitempty"`
}

func (s Statement) toJSON() (statementJSON, error) {
	params, err := normalizeParams(s.Params)
	if err != nil {
		return statementJSON{}, err
	}
	return statementJSON{SQL: s.SQL, Params: params}, nil
}

func (c *Client) do(ctx context.Context, path string, reqBody any, out any) error {
	var body io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var env struct {
			Error struct {
				Code           string `json:"code"`
				Message        string `json:"message"`
				SQLiteCode     int    `json:"sqlite_code"`
				Retryable      bool   `json:"retryable"`
				StatementIndex *int   `json:"statement_index"`
			} `json:"error"`
		}
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = json.Unmarshal(data, &env)
		msg := env.Error.Message
		if msg == "" {
			msg = strings.TrimSpace(string(data))
		}
		return &Error{
			StatusCode:     resp.StatusCode,
			Code:           env.Error.Code,
			Message:        msg,
			SQLiteCode:     env.Error.SQLiteCode,
			Retryable:      env.Error.Retryable,
			StatementIndex: env.Error.StatementIndex,
		}
	}
	if out == nil {
		io.Copy(io.Discard, resp.Body)
		return nil
	}
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	return dec.Decode(out)
}

// Query runs a single read statement with positional parameters.
func (c *Client) Query(ctx context.Context, sqlText string, params ...any) (*QueryResult, error) {
	st, err := Statement{SQL: sqlText, Params: params}.toJSON()
	if err != nil {
		return nil, err
	}
	var raw struct {
		Columns   []string `json:"columns"`
		Rows      [][]any  `json:"rows"`
		Truncated bool     `json:"truncated"`
	}
	if err := c.do(ctx, "/v1/query", st, &raw); err != nil {
		return nil, err
	}
	res := &QueryResult{Columns: raw.Columns, Truncated: raw.Truncated}
	res.Rows = make([][]any, len(raw.Rows))
	for i, row := range raw.Rows {
		res.Rows[i] = make([]any, len(row))
		for j, v := range row {
			res.Rows[i][j] = decodeValue(v)
		}
	}
	return res, nil
}

// Exec runs a single write statement.
func (c *Client) Exec(ctx context.Context, sqlText string, params ...any) (ExecResult, error) {
	st, err := Statement{SQL: sqlText, Params: params}.toJSON()
	if err != nil {
		return ExecResult{}, err
	}
	var out ExecResult
	if err := c.do(ctx, "/v1/execute", st, &out); err != nil {
		return ExecResult{}, err
	}
	return out, nil
}

// Batch runs statements atomically: all commit or none do.
func (c *Client) Batch(ctx context.Context, stmts []Statement) ([]ExecResult, error) {
	js := make([]statementJSON, 0, len(stmts))
	for _, s := range stmts {
		j, err := s.toJSON()
		if err != nil {
			return nil, err
		}
		js = append(js, j)
	}
	var out struct {
		Results []ExecResult `json:"results"`
	}
	if err := c.do(ctx, "/v1/batch", map[string]any{"statements": js}, &out); err != nil {
		return nil, err
	}
	return out.Results, nil
}

// Tx buffers Exec calls and flushes them as one atomic batch. Queries are
// not supported inside a Tx: buffered writes are invisible until commit, so
// a Query would not see them. Use Client.Query outside Transact instead.
type Tx struct {
	client *Client
	stmts  []Statement
}

// Exec buffers a statement in the transaction.
func (t *Tx) Exec(sqlText string, params ...any) {
	t.stmts = append(t.stmts, Statement{SQL: sqlText, Params: params})
}

// Query is unsupported inside a buffered transaction.
func (t *Tx) Query(sqlText string, params ...any) (*QueryResult, error) {
	return nil, fmt.Errorf("Query is not supported inside a buffered transaction; use Client.Query outside Transact")
}

// Transact runs fn with a buffered Tx and commits its statements as a single
// atomic batch. If fn returns an error, nothing is sent.
func (c *Client) Transact(ctx context.Context, fn func(tx *Tx) error) ([]ExecResult, error) {
	tx := &Tx{client: c}
	if err := fn(tx); err != nil {
		return nil, err
	}
	if len(tx.stmts) == 0 {
		return nil, nil
	}
	return c.Batch(ctx, tx.stmts)
}

// Ping checks GET /healthz.
func (c *Client) Ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("liteserve: healthcheck returned %d", resp.StatusCode)
	}
	return nil
}

func decodeValue(v any) any {
	switch t := v.(type) {
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i
		}
		if f, err := t.Float64(); err == nil {
			return f
		}
		return t.String()
	case map[string]any:
		if len(t) == 1 {
			if raw, ok := t["$blob"]; ok {
				if s, ok := raw.(string); ok {
					if b, err := base64.StdEncoding.DecodeString(s); err == nil {
						return b
					}
				}
			}
		}
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[k] = decodeValue(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, el := range t {
			out[i] = decodeValue(el)
		}
		return out
	default:
		return v
	}
}
