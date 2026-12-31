// Package driver is a database/sql driver for LiteServe: SQLite served
// over HTTP from a single-node LiteServe server.
//
// Importing this package registers the driver under the name "liteserve":
//
//	db, err := sql.Open("liteserve", "liteserve://db.example.com:8080?token=SECRET")
//	// or, with a custom HTTP client (TLS, timeouts, transport):
//	db := sql.OpenDB(driver.NewConnector("https://db.example.com", token, httpClient))
//
// The DSN is a URL: scheme "liteserve" (plain HTTP), "http" or "https";
// host and optional port; an optional base path (for servers behind a
// path-prefix proxy); and a required "token" query parameter carrying the
// bearer token. No other parameters are accepted. The token travels in
// the DSN string — beware that DSNs are often logged by applications, and
// like any HTTP driver this sends the token in cleartext unless the
// scheme (and the server's deployment) provides TLS. Driver errors never
// echo the DSN or the token. Prefer NewConnector with a custom
// *http.Client when that matters.
//
// Transactions: LiteServe has no server-side sessions, so a writable
// sql.Tx buffers its Exec calls locally and flushes them as one atomic
// /v1/batch on Commit (all statements commit or none do; a failure returns
// the server's *Error with StatementIndex set). Consequences, all
// deliberate:
//
//   - Query/QueryRow inside a writable transaction return an error:
//     buffered writes are invisible until commit, so a read would silently
//     miss them. Read-only transactions (sql.TxOptions{ReadOnly: true})
//     pass queries through and reject writes.
//   - Exec inside a transaction returns a placeholder Result{0, 0}:
//     RowsAffected/LastInsertId are unknowable until the batch runs at
//     Commit, and database/sql offers no way to surface them afterwards.
//   - RETURNING rows produced by a statement executed inside a
//     transaction are discarded (writes inside a tx go through Exec);
//     outside a transaction, Query/QueryRow support
//     INSERT/UPDATE/DELETE … RETURNING and return the produced rows.
//
// Other limitations inherited from the wire protocol: exactly one
// statement per Exec/Query (use a transaction for multi-statement
// writes); transaction-control verbs (BEGIN, COMMIT, SAVEPOINT, …) and
// most PRAGMA setters are rejected by the server; results are fully
// materialized before iteration (no streaming); a result exceeding the
// server's row/response caps ends with ErrTruncated from Rows.Next (in
// a RETURNING query the write has already committed when this happens);
// non-finite REALs (Inf/NaN) surface as the strings "Inf"/"NaN", exactly
// as the internal client reports them.
package driver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/ytsruh/liteserve/internal/client"
)

// Error is the structured server error returned by driver operations.
// It is an alias for the internal client's error type, so callers can use
// errors.As with *driver.Error and inspect Code, SQLiteCode, Retryable,
// StatementIndex and RetryAfter.
type Error = client.Error

// ErrTruncated is returned by Rows.Next after the last delivered row when
// the server truncated the result set (max-rows or max-response-bytes
// exceeded). Scanning a result that ends with ErrTruncated means the rows
// seen so far are incomplete; check rows.Err() after iteration.
var ErrTruncated = errors.New("liteserve: query result truncated by server limits (max rows or response size exceeded)")

// maxBatchStatements mirrors the server's atomic-batch limit
// (store.MaxBatchStatements). A transaction that would exceed it fails on
// the offending Exec instead of at Commit.
const maxBatchStatements = 1000

func init() {
	sql.Register("liteserve", &Driver{})
}

// Driver is a database/sql driver.Driver. sql.Open uses the registered
// instance; connections are opened from DSNs (see package docs).
type Driver struct{}

// Open parses dsn and returns a connection. Parsing happens per
// connection (sql.Open itself is lazy), but the resulting HTTP client is
// cheap: a nil Transport shares http.DefaultTransport's connection pool.
func (d *Driver) Open(dsn string) (driver.Conn, error) {
	cl, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return &conn{cl: cl}, nil
}

// Connector is a database/sql driver.Connector bound to one LiteServe
// server. Construct it with NewConnector and pass it to sql.OpenDB.
type Connector struct {
	cl *client.Client
}

// NewConnector returns a Connector for baseURL (e.g.
// "https://db.example.com" or "http://host:8080/prefix") using token for
// authentication. httpClient may be nil for the default (which shares
// http.DefaultTransport); pass one to control TLS, timeouts or transport.
func NewConnector(baseURL, token string, httpClient *http.Client) *Connector {
	cl := client.New(baseURL, token)
	if httpClient != nil {
		cl.HTTPClient = httpClient
	}
	return &Connector{cl: cl}
}

// Connect returns a new connection. Connections are stateless (each
// operation is one HTTP request) and share the connector's client.
func (c *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	return &conn{cl: c.cl}, nil
}

// Driver returns the driver that created this connector.
func (c *Connector) Driver() driver.Driver {
	return &Driver{}
}

var (
	_ driver.Driver                         = (*Driver)(nil)
	_ driver.Connector                      = (*Connector)(nil)
	_ driver.Conn                           = (*conn)(nil)
	_ driver.ConnPrepareContext             = (*conn)(nil)
	_ driver.ConnBeginTx                    = (*conn)(nil)
	_ driver.ExecerContext                  = (*conn)(nil)
	_ driver.QueryerContext                 = (*conn)(nil)
	_ driver.Pinger                         = (*conn)(nil)
	_ driver.SessionResetter                = (*conn)(nil)
	_ driver.Stmt                           = (*stmt)(nil)
	_ driver.StmtExecContext                = (*stmt)(nil)
	_ driver.StmtQueryContext               = (*stmt)(nil)
	_ driver.Tx                             = (*tx)(nil)
	_ driver.Rows                           = (*rows)(nil)
	_ driver.RowsColumnTypeScanType         = (*rows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*rows)(nil)
	_ driver.RowsColumnTypeNullable         = (*rows)(nil)
)

// parseDSN turns a driver DSN into a client. Error messages never include
// the DSN itself or any query values, so a token cannot leak through them.
func parseDSN(dsn string) (*client.Client, error) {
	if !strings.Contains(dsn, "://") {
		dsn = "liteserve://" + dsn
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, fmt.Errorf("liteserve: invalid DSN")
	}
	scheme := u.Scheme
	switch scheme {
	case "liteserve":
		scheme = "http"
	case "http", "https":
	default:
		return nil, fmt.Errorf("liteserve: unsupported DSN scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("liteserve: DSN missing host")
	}
	if u.User != nil {
		return nil, errors.New("liteserve: DSN userinfo is not supported (pass ?token=…)")
	}
	if u.Fragment != "" {
		return nil, errors.New("liteserve: DSN fragments are not supported")
	}
	q := u.Query()
	token := q.Get("token")
	if token == "" {
		return nil, errors.New("liteserve: DSN missing required token parameter (?token=…)")
	}
	for name := range q {
		if name != "token" {
			return nil, fmt.Errorf("liteserve: unsupported DSN parameter %q", name)
		}
	}
	base := scheme + "://" + u.Host
	if p := strings.TrimRight(u.EscapedPath(), "/"); p != "" {
		base += p
	}
	return client.New(base, token), nil
}

// -- connections ------------------------------------------------------------

var errConnClosed = errors.New("liteserve: connection is closed")

type txState struct {
	readOnly bool
	stmts    []client.Statement
}

type conn struct {
	cl     *client.Client
	tx     *txState
	closed bool
}

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext returns a statement handle without contacting the server;
// SQL validation errors surface at Exec/Query time, not Prepare time.
func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if c.closed {
		return nil, errConnClosed
	}
	return &stmt{conn: c, query: query}, nil
}

// Close marks the connection closed. It does not close the shared HTTP
// client, which is owned by the connector/driver, not the connection.
func (c *conn) Close() error {
	c.closed = true
	c.tx = nil
	return nil
}

func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.closed {
		return nil, errConnClosed
	}
	if c.tx != nil {
		return nil, errors.New("liteserve: transaction already in progress on this connection")
	}
	if opts.Isolation != driver.IsolationLevel(sql.LevelDefault) {
		return nil, fmt.Errorf("liteserve: isolation level %v not supported (only the default): LiteServe transactions are a single atomic batch", opts.Isolation)
	}
	c.tx = &txState{readOnly: opts.ReadOnly}
	return &tx{conn: c}, nil
}

func (c *conn) exec(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.closed {
		return nil, errConnClosed
	}
	anyArgs := namedToAny(args)
	if c.tx != nil {
		if c.tx.readOnly {
			return nil, errors.New("liteserve: cannot execute a write in a read-only transaction")
		}
		if len(c.tx.stmts) >= maxBatchStatements {
			return nil, fmt.Errorf("liteserve: transaction exceeds the maximum batch size of %d statements", maxBatchStatements)
		}
		c.tx.stmts = append(c.tx.stmts, client.Statement{SQL: query, Params: anyArgs})
		// Placeholder: real RowsAffected/LastInsertId are only known when
		// the batch runs at Commit, and cannot be surfaced afterwards.
		return result{}, nil
	}
	res, err := c.cl.Exec(ctx, query, anyArgs...)
	if err != nil {
		return nil, err
	}
	return result{rowsAffected: res.RowsAffected, lastInsertID: res.LastInsertID}, nil
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.exec(ctx, query, args)
}

func (c *conn) query(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.closed {
		return nil, errConnClosed
	}
	if c.tx != nil && !c.tx.readOnly {
		return nil, errors.New("liteserve: Query is not supported inside a transaction: buffered writes are invisible until commit; run queries outside the transaction (or use a read-only transaction)")
	}
	qr, err := c.cl.Query(ctx, query, namedToAny(args)...)
	if err != nil {
		return nil, err
	}
	return &rows{
		cols:      qr.Columns,
		colTypes:  qr.ColumnTypes,
		data:      qr.Rows,
		truncated: qr.Truncated,
		ctx:       ctx,
	}, nil
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.query(ctx, query, args)
}

// Ping verifies the server is reachable, the token is accepted and the
// database responds, by running SELECT 1 over the authenticated query
// endpoint (the unauthenticated /readyz cannot detect a bad token).
func (c *conn) Ping(ctx context.Context) error {
	if c.closed {
		return errConnClosed
	}
	_, err := c.cl.Query(ctx, "SELECT 1")
	return err
}

// ResetSession is a no-op: connections are stateless, so there is no
// session state to reset between pool checkouts.
func (c *conn) ResetSession(ctx context.Context) error {
	if c.closed {
		return driver.ErrBadConn
	}
	return nil
}

// namedToAny converts database/sql arguments to client arguments,
// preserving named parameters as sql.NamedArg (which the client accepts).
// database/sql has already converted values to driver.Value (int64,
// float64, bool, []byte, string, time.Time, nil), so the client's own
// normalization (blobs, times, ranges) applies unchanged.
func namedToAny(args []driver.NamedValue) []any {
	if len(args) == 0 {
		return nil
	}
	out := make([]any, len(args))
	for i, a := range args {
		if a.Name != "" {
			out[i] = sql.Named(a.Name, a.Value)
		} else {
			out[i] = a.Value
		}
	}
	return out
}

func valuesToNamed(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}

// -- statements -------------------------------------------------------------

type stmt struct {
	conn  *conn
	query string
}

func (s *stmt) Close() error { return nil }

// NumInput returns -1: the driver does not count placeholders; the server
// (and SQLite) report mismatches as errors at execution time.
func (s *stmt) NumInput() int { return -1 }

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.conn.exec(context.Background(), s.query, valuesToNamed(args))
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.conn.query(context.Background(), s.query, valuesToNamed(args))
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.exec(ctx, s.query, args)
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.query(ctx, s.query, args)
}

// -- transactions -----------------------------------------------------------

type tx struct {
	conn *conn
}

// Commit flushes the buffered statements as one atomic batch. driver.Tx
// carries no context, so the batch runs on a background context (the
// server still enforces its own per-operation timeout). Per-statement
// results are discarded — see the package docs.
func (t *tx) Commit() error {
	state := t.conn.tx
	t.conn.tx = nil
	if state == nil || state.readOnly || len(state.stmts) == 0 {
		return nil
	}
	_, err := t.conn.cl.Batch(context.Background(), state.stmts)
	return err
}

func (t *tx) Rollback() error {
	t.conn.tx = nil
	return nil
}

// -- results ----------------------------------------------------------------

type result struct {
	rowsAffected int64
	lastInsertID int64
}

func (r result) LastInsertId() (int64, error) { return r.lastInsertID, nil }
func (r result) RowsAffected() (int64, error) { return r.rowsAffected, nil }

// -- rows -------------------------------------------------------------------

type rows struct {
	cols      []string
	colTypes  []string
	data      [][]any
	pos       int
	truncated bool
	truncErr  bool // ErrTruncated already returned
	ctx       context.Context
}

func (r *rows) Columns() []string { return r.cols }

func (r *rows) Close() error { return nil }

func (r *rows) Next(dest []driver.Value) error {
	if r.pos < len(r.data) {
		if err := r.ctx.Err(); err != nil {
			return err
		}
		row := r.data[r.pos]
		r.pos++
		for i, v := range row {
			// Copy blobs so callers may retain dest values safely.
			if b, ok := v.([]byte); ok {
				v = slices.Clone(b)
			}
			dest[i] = v
		}
		return nil
	}
	if r.truncated && !r.truncErr {
		r.truncErr = true
		return ErrTruncated
	}
	return io.EOF
}

// ColumnTypeDatabaseTypeName returns the column's declared type name as
// reported by the server ("" for expressions and when the server predates
// column_types).
func (r *rows) ColumnTypeDatabaseTypeName(index int) string {
	if index >= 0 && index < len(r.colTypes) {
		return r.colTypes[index]
	}
	return ""
}

func (r *rows) ColumnTypeScanType(index int) reflect.Type {
	return scanTypeFor(r.ColumnTypeDatabaseTypeName(index))
}

// ColumnTypeNullable reports that null is possible and the answer is
// present: SQLite typing is dynamic, so any column may hold NULL.
func (r *rows) ColumnTypeNullable(index int) (bool, bool) {
	return true, true
}

var (
	scanTypeInt64   = reflect.TypeOf(int64(0))
	scanTypeFloat64 = reflect.TypeOf(float64(0))
	scanTypeBool    = reflect.TypeOf(true)
	scanTypeBytes   = reflect.TypeOf([]byte(nil))
	scanTypeString  = reflect.TypeOf("")
	scanTypeTime    = reflect.TypeOf(time.Time{})
)

// scanTypeFor maps a SQLite declared type to a scan type using SQLite's
// affinity rules, mirroring the embedded modernc.org/sqlite driver.
func scanTypeFor(decl string) reflect.Type {
	t := strings.ToUpper(decl)
	switch {
	case strings.Contains(t, "INT"):
		return scanTypeInt64
	case strings.Contains(t, "CHAR"), strings.Contains(t, "CLOB"), strings.Contains(t, "TEXT"):
		return scanTypeString
	case strings.Contains(t, "BLOB"), t == "":
		return scanTypeBytes
	case strings.Contains(t, "REAL"), strings.Contains(t, "FLOA"), strings.Contains(t, "DOUB"):
		return scanTypeFloat64
	case strings.Contains(t, "BOOL"):
		return scanTypeBool
	case strings.Contains(t, "DATE"), strings.Contains(t, "TIME"):
		return scanTypeTime
	default:
		return scanTypeBytes
	}
}
