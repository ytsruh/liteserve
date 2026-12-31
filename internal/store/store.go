// Package store wraps SQLite access behind separate read and write pools.
package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"modernc.org/sqlite"
)

// Blob is a SQLite BLOB value, JSON-encoded as {"$blob": "<base64>"}.
type Blob []byte

func (b Blob) MarshalJSON() ([]byte, error) {
	return []byte(`{"$blob":"` + base64.StdEncoding.EncodeToString([]byte(b)) + `"}`), nil
}

// Statement is a single SQL statement with bound parameters.
type Statement struct {
	SQL    string
	Params []any
}

// ExecResult reports the outcome of an Exec or one batch statement.
type ExecResult struct {
	RowsAffected int64 `json:"rows_affected"`
	LastInsertID int64 `json:"last_insert_id"`
}

// QueryResult is the outcome of a query.
type QueryResult struct {
	Columns     []string `json:"columns"`
	ColumnTypes []string `json:"column_types,omitempty"`
	Rows        [][]any  `json:"rows"`
	Truncated   bool     `json:"truncated"`
}

// BatchError annotates a failure with the index of the offending statement.
type BatchError struct {
	Index int
	Err   error
}

func (e *BatchError) Error() string { return fmt.Sprintf("statement %d: %v", e.Index, e.Err) }
func (e *BatchError) Unwrap() error { return e.Err }

// ErrorCode returns the SQLite error code for err, or 0 if err is not an
// SQLite error.
func ErrorCode(err error) int {
	var se *sqlite.Error
	if errors.As(err, &se) {
		return se.Code()
	}
	return 0
}

// Store owns the read and write connection pools for one database file.
type Store struct {
	readDB      *sql.DB
	writeDB     *sql.DB
	path        string
	synchronous string
}

// MaxBatchStatements is the maximum number of statements in one atomic batch.
const MaxBatchStatements = 1000

func dsn(path, synchronous string, readOnly bool) string {
	u := url.URL{Scheme: "file", Path: path}
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "foreign_keys(1)")
	q.Add("_pragma", "synchronous("+synchronous+")")
	q.Add("_pragma", "journal_mode(WAL)")
	if readOnly {
		// The read pool must never mutate, whatever SQL is sent to it.
		// (Statement validation in Query is the second line of defence.)
		q.Add("_pragma", "query_only(1)")
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// Open opens (creating if necessary) the database at path in WAL mode.
func Open(ctx context.Context, path, synchronous string) (*Store, error) {
	synchronous = strings.ToUpper(strings.TrimSpace(synchronous))
	if synchronous == "" {
		synchronous = "NORMAL"
	}
	switch synchronous {
	case "NORMAL", "FULL", "EXTRA":
	default:
		return nil, fmt.Errorf("synchronous must be NORMAL, FULL or EXTRA, got %q", synchronous)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if dir := filepath.Dir(abs); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	sweepStaleTemps(filepath.Dir(abs))
	readDB, err := sql.Open("sqlite", dsn(abs, synchronous, true))
	if err != nil {
		return nil, err
	}
	readDB.SetMaxOpenConns(8)
	writeDB, err := sql.Open("sqlite", dsn(abs, synchronous, false))
	if err != nil {
		readDB.Close()
		return nil, err
	}
	writeDB.SetMaxOpenConns(1)

	s := &Store{readDB: readDB, writeDB: writeDB, path: abs, synchronous: synchronous}
	if err := s.Ready(ctx); err != nil {
		s.Close()
		return nil, err
	}
	// journal_mode=WAL is persistent in the database header; confirm it stuck.
	var mode string
	if err := writeDB.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		s.Close()
		return nil, err
	}
	if !strings.EqualFold(mode, "wal") {
		s.Close()
		return nil, fmt.Errorf("expected WAL journal mode, got %q", mode)
	}
	return s, nil
}

// Path returns the absolute database path.
func (s *Store) Path() string { return s.path }

// Synchronous returns the configured synchronous mode.
func (s *Store) Synchronous() string { return s.synchronous }

// sweepStaleTemps removes backup/restore temp files left behind by a
// killed process. Only files older than 24h are touched, so a temp file
// belonging to a concurrently running backup is never deleted.
func sweepStaleTemps(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-24 * time.Hour)
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), ".liteserve-") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if info.ModTime().Before(cutoff) {
			os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

// Ready pings both pools.
func (s *Store) Ready(ctx context.Context) error {
	if err := s.readDB.PingContext(ctx); err != nil {
		return err
	}
	return s.writeDB.PingContext(ctx)
}

// ReadyRead pings only the read pool. Readiness probes use this so a long
// batch holding the single write connection does not fail readiness.
func (s *Store) ReadyRead(ctx context.Context) error {
	return s.readDB.PingContext(ctx)
}

// Close closes both pools.
func (s *Store) Close() error {
	errRead := s.readDB.Close()
	errWrite := s.writeDB.Close()
	if errRead != nil {
		return errRead
	}
	return errWrite
}

func normalizeValue(v any, blobColumn bool) any {
	switch t := v.(type) {
	case nil, int64, string, bool:
		return t
	case float64:
		// JSON cannot represent Inf/NaN; surface them as strings rather
		// than failing the whole response encoding.
		if math.IsInf(t, 1) {
			return "Inf"
		}
		if math.IsInf(t, -1) {
			return "-Inf"
		}
		if math.IsNaN(t) {
			return "NaN"
		}
		return t
	case []byte:
		cp := make([]byte, len(t))
		copy(cp, t)
		if blobColumn || !utf8.Valid(cp) {
			return Blob(cp)
		}
		return string(cp)
	case time.Time:
		return t.Format(time.RFC3339Nano)
	default:
		return fmt.Sprintf("%v", t)
	}
}

// Query runs a statement and returns at most maxRows rows and, when
// maxBytes > 0, at most maxBytes of JSON-encoded row data. Overflow of
// either limit sets Truncated instead of erroring.
//
// Read statements run on the read pool. A write statement with a RETURNING
// clause (INSERT/UPDATE/DELETE/REPLACE … RETURNING) is the one write the
// query path accepts: it runs on the write pool and returns the RETURNING
// rows. Every other write is rejected, as before.
func (s *Store) Query(ctx context.Context, query string, args []any, maxRows int, maxBytes int64) (*QueryResult, error) {
	rows, err := func() (*sql.Rows, error) {
		if verr := validateStatement(query, stmtRead); verr == nil {
			return s.readDB.QueryContext(ctx, query, args...)
		} else if isReturningWrite(query) {
			if werr := validateStatement(query, stmtWrite); werr != nil {
				return nil, werr
			}
			return s.writeDB.QueryContext(ctx, query, args...)
		} else {
			return nil, verr
		}
	}()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanQueryRows(rows, maxRows, maxBytes)
}

// scanQueryRows drains rows into a QueryResult, enforcing the row-count and
// encoded-size caps (overflow sets Truncated rather than erroring).
func scanQueryRows(rows *sql.Rows, maxRows int, maxBytes int64) (*QueryResult, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	colTypes := make([]string, len(cols))
	if cts, cerr := rows.ColumnTypes(); cerr == nil {
		for i, ct := range cts {
			if ct != nil {
				colTypes[i] = strings.ToUpper(ct.DatabaseTypeName())
			}
		}
	}
	result := &QueryResult{Columns: cols, ColumnTypes: colTypes, Rows: [][]any{}}
	var encodedBytes int64
	for rows.Next() {
		if len(result.Rows) >= maxRows {
			result.Truncated = true
			break
		}
		holders := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range holders {
			ptrs[i] = &holders[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		row := make([]any, len(cols))
		for i, h := range holders {
			row[i] = normalizeValue(h, strings.Contains(colTypes[i], "BLOB"))
		}
		if maxBytes > 0 {
			enc, _ := json.Marshal(row)
			if encodedBytes+int64(len(enc))+1 > maxBytes {
				result.Truncated = true
				break
			}
			encodedBytes += int64(len(enc)) + 1
		}
		result.Rows = append(result.Rows, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func execResult(res sql.Result) ExecResult {
	out := ExecResult{}
	if n, err := res.RowsAffected(); err == nil {
		out.RowsAffected = n
	}
	// LastInsertID is filled in separately (see insertIDAfter): the
	// driver's LastInsertId reports the connection's last rowid for ANY
	// statement, which is stale and misleading for UPDATE/DELETE/etc.
	return out
}

func lastInsertRowID(ctx context.Context, conn *sql.Conn) (int64, error) {
	var id int64
	err := conn.QueryRowContext(ctx, "SELECT last_insert_rowid()").Scan(&id)
	return id, err
}

// insertIDAfter reports the rowid inserted by a statement, or 0 when the
// statement did not insert. before is the connection rowid captured just
// before execution; it is used only as a fallback if the after-query fails.
func insertIDAfter(ctx context.Context, conn *sql.Conn, verb string, before int64, out ExecResult) ExecResult {
	if !isInsertVerb(verb) || out.RowsAffected <= 0 {
		out.LastInsertID = 0
		return out
	}
	if after, err := lastInsertRowID(ctx, conn); err == nil {
		out.LastInsertID = after
	} else {
		out.LastInsertID = before
	}
	return out
}

// Exec runs a single write statement on the single write connection (a
// dedicated conn is taken so last_insert_rowid is meaningful).
func (s *Store) Exec(ctx context.Context, query string, args []any) (ExecResult, error) {
	if err := validateStatement(query, stmtWrite); err != nil {
		return ExecResult{}, err
	}
	conn, err := s.writeDB.Conn(ctx)
	if err != nil {
		return ExecResult{}, err
	}
	defer conn.Close()

	verb := statementVerbOf(query)
	var before int64
	if isInsertVerb(verb) {
		before, _ = lastInsertRowID(ctx, conn)
	}
	res, err := conn.ExecContext(ctx, query, args...)
	if err != nil {
		return ExecResult{}, err
	}
	return insertIDAfter(ctx, conn, verb, before, execResult(res)), nil
}

// Batch runs statements atomically on the single write connection:
// either all of them commit or none do.
func (s *Store) Batch(ctx context.Context, stmts []Statement) ([]ExecResult, error) {
	if len(stmts) == 0 {
		return nil, errors.New("batch must contain at least one statement")
	}
	if len(stmts) > MaxBatchStatements {
		return nil, fmt.Errorf("batch must contain at most %d statements", MaxBatchStatements)
	}
	// Validate every statement before BEGIN so a rejected statement can
	// never escape the atomicity guarantee (e.g. a stray COMMIT).
	for i, st := range stmts {
		if err := validateStatement(st.SQL, stmtWrite); err != nil {
			return nil, &BatchError{Index: i, Err: err}
		}
	}
	conn, err := s.writeDB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()

	results := make([]ExecResult, 0, len(stmts))
	for i, st := range stmts {
		verb := statementVerbOf(st.SQL)
		var before int64
		if isInsertVerb(verb) {
			before, _ = lastInsertRowID(ctx, conn)
		}
		res, err := conn.ExecContext(ctx, st.SQL, st.Params...)
		if err != nil {
			return nil, &BatchError{Index: i, Err: err}
		}
		results = append(results, insertIDAfter(ctx, conn, verb, before, execResult(res)))
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return nil, err
	}
	committed = true
	return results, nil
}

// Snapshot writes a consistent copy of the database to dest (which must not
// already exist) using VACUUM INTO. It is safe to call on a live database.
func (s *Store) Snapshot(ctx context.Context, dest string) error {
	conn, err := s.writeDB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	quoted := "'" + strings.ReplaceAll(dest, "'", "''") + "'"
	_, err = conn.ExecContext(ctx, "VACUUM INTO "+quoted)
	return err
}

// IntegrityCheck opens the database at path read-only and runs
// PRAGMA integrity_check, returning an error unless it reports "ok".
func IntegrityCheck(path string) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	u := url.URL{Scheme: "file", Path: abs}
	q := url.Values{}
	q.Add("_pragma", "query_only(1)")
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return err
	}
	defer db.Close()
	var result string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("integrity_check failed: %s", result)
	}
	return nil
}
