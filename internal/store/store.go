// Package store wraps SQLite access behind separate read and write pools.
package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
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
	Columns   []string `json:"columns"`
	Rows      [][]any  `json:"rows"`
	Truncated bool     `json:"truncated"`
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

const maxBatchStatements = 1000

func dsn(path, synchronous string) string {
	u := url.URL{Scheme: "file", Path: path}
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "foreign_keys(1)")
	q.Add("_pragma", "synchronous("+synchronous+")")
	q.Add("_pragma", "journal_mode(WAL)")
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
	dsn := dsn(abs, synchronous)
	readDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	readDB.SetMaxOpenConns(8)
	writeDB, err := sql.Open("sqlite", dsn)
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

// Ready pings both pools.
func (s *Store) Ready(ctx context.Context) error {
	if err := s.readDB.PingContext(ctx); err != nil {
		return err
	}
	return s.writeDB.PingContext(ctx)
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
	case nil, int64, float64, string, bool:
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

// Query runs a read statement and returns at most maxRows rows.
func (s *Store) Query(ctx context.Context, query string, args []any, maxRows int) (*QueryResult, error) {
	if strings.TrimSpace(query) == "" {
		return nil, errors.New("sql must not be empty")
	}
	rows, err := s.readDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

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
	result := &QueryResult{Columns: cols, Rows: [][]any{}}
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
	if id, err := res.LastInsertId(); err == nil {
		out.LastInsertID = id
	}
	return out
}

// Exec runs a single write statement.
func (s *Store) Exec(ctx context.Context, query string, args []any) (ExecResult, error) {
	if strings.TrimSpace(query) == "" {
		return ExecResult{}, errors.New("sql must not be empty")
	}
	res, err := s.writeDB.ExecContext(ctx, query, args...)
	if err != nil {
		return ExecResult{}, err
	}
	return execResult(res), nil
}

// Batch runs statements atomically on the single write connection:
// either all of them commit or none do.
func (s *Store) Batch(ctx context.Context, stmts []Statement) ([]ExecResult, error) {
	if len(stmts) == 0 {
		return nil, errors.New("batch must contain at least one statement")
	}
	if len(stmts) > maxBatchStatements {
		return nil, fmt.Errorf("batch must contain at most %d statements", maxBatchStatements)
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
		res, err := conn.ExecContext(ctx, st.SQL, st.Params...)
		if err != nil {
			return nil, &BatchError{Index: i, Err: err}
		}
		results = append(results, execResult(res))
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
