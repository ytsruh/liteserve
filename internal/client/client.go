// Package client is the internal HTTP client for a LiteServe server: the
// implementation behind the public database/sql driver (pkg/driver.go) and
// the test suites. It is not a public API — application code should use
// database/sql with the liteserve driver.
package client

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Client talks to one LiteServe server with one bearer token.
type Client struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
}

// New returns a Client for baseURL (e.g. "https://db.example.com"). The
// default HTTP client has no timeout: pass a context with a deadline to
// calls. (The server enforces its own per-operation timeout, and backups
// may legitimately run for minutes, so a fixed client timeout would
// break Backup.) Override HTTPClient to change this.
func New(baseURL, token string) *Client {
	return &Client{
		BaseURL:    strings.TrimRight(baseURL, "/"),
		Token:      token,
		HTTPClient: &http.Client{},
	}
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
	// RetryAfter is the server's Retry-After hint (e.g. on 429), if any.
	RetryAfter time.Duration
}

func (e *Error) Error() string {
	return fmt.Sprintf("liteserve: %s (HTTP %d)", e.Message, e.StatusCode)
}

// parseRetryAfter parses a Retry-After header value (delta-seconds or
// HTTP-date) into a duration; unparseable or past values yield 0.
func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

// QueryResult mirrors the server's /v1/query response. Blob values are
// decoded to []byte; JSON numbers become int64 when integral, else float64.
// ColumnTypes holds each column's declared type name ("" when the server
// did not report one, e.g. for expression columns).
type QueryResult struct {
	Columns     []string
	ColumnTypes []string
	Rows        [][]any
	Truncated   bool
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

func normalizeFloat(f float64) (any, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, fmt.Errorf("non-finite float parameter %v is not representable in JSON", f)
	}
	return f, nil
}

func normalizeValue(p any) (any, error) {
	switch t := p.(type) {
	case []byte:
		return map[string]string{"$blob": base64.StdEncoding.EncodeToString(t)}, nil
	case time.Time:
		return t.Format(time.RFC3339Nano), nil
	case nil, bool, string, int, int8, int16, int32, int64, uint8, uint16, uint32:
		return p, nil
	case uint, uint64:
		var u uint64
		if v, ok := p.(uint64); ok {
			u = v
		} else {
			u = uint64(p.(uint))
		}
		if u > math.MaxInt64 {
			// JSON numbers decode server-side as int64, else float64 with
			// silent precision loss; refuse instead.
			return nil, fmt.Errorf("unsigned integer parameter %d exceeds int64 range", u)
		}
		return int64(u), nil
	case float32:
		return normalizeFloat(float64(t))
	case float64:
		return normalizeFloat(t)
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
	return c.doMethod(ctx, http.MethodPost, path, reqBody, out)
}

func (c *Client) doMethod(ctx context.Context, method, path string, reqBody any, out any) error {
	var body io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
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
			RetryAfter:     parseRetryAfter(resp.Header.Get("Retry-After")),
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

// Query runs a single statement and returns its rows: a read statement, or
// a write statement with a RETURNING clause (executed on the server's write
// pool). Reads are idempotent, so a retryable server error
// (locked/timeout/rate-limited) is retried up to 3 attempts with
// exponential backoff. NOTE: a retryable error after a RETURNING write may
// mean the write already committed server-side — the retry re-executes it.
func (c *Client) Query(ctx context.Context, sqlText string, params ...any) (*QueryResult, error) {
	st, err := Statement{SQL: sqlText, Params: params}.toJSON()
	if err != nil {
		return nil, err
	}
	run := func() (*QueryResult, error) {
		var raw struct {
			Columns     []string `json:"columns"`
			ColumnTypes []string `json:"column_types"`
			Rows        [][]any  `json:"rows"`
			Truncated   bool     `json:"truncated"`
		}
		if err := c.do(ctx, "/v1/query", st, &raw); err != nil {
			return nil, err
		}
		res := &QueryResult{Columns: raw.Columns, ColumnTypes: raw.ColumnTypes, Truncated: raw.Truncated}
		res.Rows = make([][]any, len(raw.Rows))
		for i, row := range raw.Rows {
			res.Rows[i] = make([]any, len(row))
			for j, v := range row {
				res.Rows[i][j] = decodeValue(v)
			}
		}
		return res, nil
	}
	delay := 100 * time.Millisecond
	for attempt := 0; ; attempt++ {
		res, err := run()
		if err == nil {
			return res, nil
		}
		var le *Error
		if attempt >= 2 || !errors.As(err, &le) || !le.Retryable {
			return nil, err
		}
		wait := delay
		if le.RetryAfter > wait {
			wait = le.RetryAfter
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		delay *= 2
	}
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

// BackupStatus mirrors the backup section of /admin/status.
type BackupStatus struct {
	Enabled          bool       `json:"enabled"`
	LastBackupAt     *time.Time `json:"last_backup_at,omitempty"`
	LastBackupObject string     `json:"last_backup_object,omitempty"`
	LastBackupError  string     `json:"last_backup_error,omitempty"`
}

// Status mirrors the /admin/status response.
type Status struct {
	Database    string       `json:"database"`
	Synchronous string       `json:"synchronous"`
	Backup      BackupStatus `json:"backup"`
}

// Ready checks GET /readyz (database reachable on the read pool).
func (c *Client) Ready(ctx context.Context) error {
	return c.doMethod(ctx, http.MethodGet, "/readyz", nil, nil)
}

// Status fetches GET /admin/status.
func (c *Client) Status(ctx context.Context) (*Status, error) {
	var out Status
	if err := c.doMethod(ctx, http.MethodGet, "/admin/status", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Backup triggers POST /admin/backup and returns the object key created.
func (c *Client) Backup(ctx context.Context) (string, error) {
	var out struct {
		Object string `json:"object"`
	}
	if err := c.do(ctx, "/admin/backup", nil, &out); err != nil {
		return "", err
	}
	return out.Object, nil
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
