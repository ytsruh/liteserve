package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ytsruh/liteserve/internal/store"
	lsdriver "github.com/ytsruh/liteserve/pkg"
)

// driverDBFor opens a *sql.DB against srv via the connector constructor.
func driverDBFor(t *testing.T, srv *httptest.Server) *sql.DB {
	t.Helper()
	db := sql.OpenDB(lsdriver.NewConnector(srv.URL, "test-token", nil))
	t.Cleanup(func() { db.Close() })
	return db
}

func driverSetup(t *testing.T) (*httptest.Server, *sql.DB) {
	t.Helper()
	srv, _ := setup(t)
	return srv, driverDBFor(t, srv)
}

// driverSetupMaxRows is setup with a small max-rows cap, for truncation.
func driverSetupMaxRows(t *testing.T, maxRows int) (*httptest.Server, *sql.DB) {
	t.Helper()
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "api.db"), "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cfg := Config{
		Token:            "test-token",
		MaxBodyBytes:     1 << 20,
		MaxResponseBytes: 1 << 20,
		QueryTimeout:     5 * time.Second,
		MaxRows:          maxRows,
		RateLimitPerSec:  0,
	}
	srv := httptest.NewServer(NewHandler(st, nil, cfg, nil))
	t.Cleanup(srv.Close)
	return srv, driverDBFor(t, srv)
}

func TestDriverBasicCRUD(t *testing.T) {
	_, db := driverSetup(t)
	ctx := context.Background()

	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT, data BLOB, score REAL)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	res, err := db.ExecContext(ctx, "INSERT INTO notes(body, data, score) VALUES(?, ?, ?)", "hi", []byte{0x01, 0x02}, 1.5)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if id, err := res.LastInsertId(); err != nil || id != 1 {
		t.Fatalf("LastInsertId = %d, %v, want 1", id, err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("RowsAffected = %d, %v, want 1", n, err)
	}

	// Named parameters via sql.Named.
	var body string
	var data []byte
	var score float64
	var misc any
	err = db.QueryRowContext(ctx,
		"SELECT body, data, score, NULL FROM notes WHERE body = :b",
		sql.Named("b", "hi")).Scan(&body, &data, &score, &misc)
	if err != nil {
		t.Fatalf("named query: %v", err)
	}
	if body != "hi" || !reflect.DeepEqual(data, []byte{0x01, 0x02}) || score != 1.5 || misc != nil {
		t.Fatalf("row = %q %v %v %v", body, data, score, misc)
	}

	// UPDATE reports RowsAffected and zeroes LastInsertId.
	res, err = db.ExecContext(ctx, "UPDATE notes SET score = score + 1 WHERE id = ?", 1)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("update RowsAffected = %d, want 1", n)
	}
	if id, _ := res.LastInsertId(); id != 0 {
		t.Fatalf("update LastInsertId = %d, want 0 (no insert)", id)
	}

	// ?NNN positional parameters.
	var n int
	if err := db.QueryRowContext(ctx, "SELECT ?2 || ?1", "b", "a").Scan(&n); err == nil {
		// 'ba' scanned into int must fail conversion, proving order a/b bound.
		t.Fatalf("expected conversion error scanning %q into int, got n=%d", "ba", n)
	}
	var s string
	if err := db.QueryRowContext(ctx, "SELECT ?2 || ?1", "b", "a").Scan(&s); err != nil || s != "ab" {
		t.Fatalf("?NNN query = %q, %v, want \"ab\"", s, err)
	}
}

func TestDriverDSNOpen(t *testing.T) {
	srv, _ := setup(t)
	host := strings.TrimPrefix(srv.URL, "http://")

	// liteserve:// scheme.
	db, err := sql.Open("liteserve", "liteserve://"+host+"?token=test-token")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.PingContext(context.Background()); err != nil {
		t.Fatalf("dsn ping: %v", err)
	}
	if _, err := db.ExecContext(context.Background(), "CREATE TABLE dsn_t(id INTEGER)"); err != nil {
		t.Fatalf("dsn exec: %v", err)
	}
	var one int
	if err := db.QueryRowContext(context.Background(), "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("dsn query = %d, %v", one, err)
	}

	// https:// scheme is accepted by the parser (Ping will fail to talk
	// TLS to the plain-HTTP test server, but not with a DSN error).
	db2, err := sql.Open("liteserve", "https://"+host+"?token=test-token")
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if err := db2.PingContext(context.Background()); err != nil && strings.Contains(err.Error(), "DSN") {
		t.Fatalf("https DSN rejected as DSN: %v", err)
	}
}

func TestDriverDSNBasePath(t *testing.T) {
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "api.db"), "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cfg := Config{
		Token: "test-token", MaxBodyBytes: 1 << 20, MaxResponseBytes: 1 << 20,
		QueryTimeout: 5 * time.Second, MaxRows: 100,
	}
	srv := httptest.NewServer(http.StripPrefix("/api", NewHandler(st, nil, cfg, nil)))
	t.Cleanup(srv.Close)
	host := strings.TrimPrefix(srv.URL, "http://")

	db, err := sql.Open("liteserve", "liteserve://"+host+"/api?token=test-token")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.PingContext(context.Background()); err != nil {
		t.Fatalf("prefixed dsn ping: %v", err)
	}
}

func TestDriverDSNErrors(t *testing.T) {
	srv, _ := setup(t)
	host := strings.TrimPrefix(srv.URL, "http://")
	const secret = "s3cr3t-token-value"
	cases := []struct {
		name string
		dsn  string
	}{
		{"missing token", "liteserve://" + host},
		{"empty token", "liteserve://" + host + "?token="},
		{"missing host", "liteserve://?token=" + secret},
		{"bad scheme", "bogus://" + host + "?token=" + secret},
		{"userinfo", "liteserve://user:" + secret + "@" + host + "?token=x"},
		{"unknown param", "liteserve://" + host + "?token=" + secret + "&bogus=1"},
		{"fragment", "liteserve://" + host + "?token=" + secret + "#frag"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := sql.Open("liteserve", tc.dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			err = db.PingContext(context.Background())
			if err == nil {
				t.Fatalf("expected DSN error for %q", tc.name)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("error leaks the token: %v", err)
			}
		})
	}
}

func TestDriverReturning(t *testing.T) {
	_, db := driverSetup(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE rt(id INTEGER PRIMARY KEY, body TEXT)"); err != nil {
		t.Fatal(err)
	}
	var id int64
	var body string
	err := db.QueryRowContext(ctx, "INSERT INTO rt(body) VALUES(?) RETURNING id, body", "one").Scan(&id, &body)
	if err != nil || id != 1 || body != "one" {
		t.Fatalf("insert returning = %d %q, %v", id, body, err)
	}
	err = db.QueryRowContext(ctx, "UPDATE rt SET body='two' RETURNING body").Scan(&body)
	if err != nil || body != "two" {
		t.Fatalf("update returning = %q, %v", body, err)
	}
	// Plain write via Query is still rejected by the server.
	_, err = db.QueryContext(ctx, "INSERT INTO rt(body) VALUES('x')")
	if err == nil {
		t.Fatal("plain INSERT via Query should error")
	}
	var le *lsdriver.Error
	if !errors.As(err, &le) || le.Code != "invalid_sql" || le.StatusCode != 400 {
		t.Fatalf("plain insert via query err = %+v, want 400 invalid_sql", err)
	}
}

func TestDriverTxCommitAtomicAndRollback(t *testing.T) {
	_, db := driverSetup(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE tx_t(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	// Atomicity: second statement violates the PK; commit fails with the
	// statement index and nothing persists.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO tx_t(id) VALUES(1)"); err != nil {
		t.Fatalf("tx exec 1: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO tx_t(id) VALUES(1)"); err != nil {
		t.Fatalf("tx exec 2 (buffered, must not error yet): %v", err)
	}
	err = tx.Commit()
	if err == nil {
		t.Fatal("expected commit failure")
	}
	var le *lsdriver.Error
	if !errors.As(err, &le) || le.StatementIndex == nil || *le.StatementIndex != 1 || le.Code != "constraint_violation" {
		t.Fatalf("commit err = %+v, want constraint_violation at index 1", err)
	}
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM tx_t").Scan(&n); err != nil || n != 0 {
		t.Fatalf("count after failed commit = %d, %v, want 0", n, err)
	}

	// Successful commit persists all buffered statements.
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{7, 8} {
		if _, err := tx.ExecContext(ctx, "INSERT INTO tx_t(id) VALUES(?)", id); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM tx_t").Scan(&n); err != nil || n != 2 {
		t.Fatalf("count after commit = %d, %v, want 2", n, err)
	}

	// Rollback discards without contacting the server.
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO tx_t(id) VALUES(9)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM tx_t").Scan(&n); err != nil || n != 2 {
		t.Fatalf("count after rollback = %d, %v, want 2", n, err)
	}
}

func TestDriverTxQueryErrorAndPlaceholderResult(t *testing.T) {
	_, db := driverSetup(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE tq(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := tx.ExecContext(ctx, "INSERT INTO tq(id) VALUES(1)")
	if err != nil {
		t.Fatalf("tx exec: %v", err)
	}
	if id, _ := res.LastInsertId(); id != 0 {
		t.Fatalf("tx Exec LastInsertId = %d, want placeholder 0", id)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("tx Exec RowsAffected = %d, want placeholder 0", n)
	}
	if _, err := tx.QueryContext(ctx, "SELECT id FROM tq"); err == nil || !strings.Contains(err.Error(), "not supported inside a transaction") {
		t.Fatalf("tx query err = %v, want explicit unsupported error", err)
	}
	var one int
	if err := tx.QueryRowContext(ctx, "SELECT 1").Scan(&one); err == nil {
		t.Fatal("tx QueryRow should error")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}

func TestDriverTxEmptyReadOnlyAndIsolation(t *testing.T) {
	_, db := driverSetup(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE tro(id INTEGER)"); err != nil {
		t.Fatal(err)
	}

	// Empty transaction commits cleanly (no HTTP call, no batch error).
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("empty commit: %v", err)
	}

	// Read-only transaction: queries pass through, writes error.
	rtx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var one int
	if err := rtx.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("read-only tx query = %d, %v", one, err)
	}
	if _, err := rtx.ExecContext(ctx, "INSERT INTO tro VALUES(1)"); err == nil {
		t.Fatal("write in read-only tx should error")
	}
	if err := rtx.Rollback(); err != nil {
		t.Fatal(err)
	}

	// Non-default isolation is rejected loudly.
	if _, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable}); err == nil {
		t.Fatal("Serializable tx should be rejected")
	} else if !strings.Contains(err.Error(), "isolation") {
		t.Fatalf("isolation err = %v", err)
	}
}

func TestDriverTxTooManyStatements(t *testing.T) {
	_, db := driverSetup(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE big(id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		if _, err := tx.ExecContext(ctx, "INSERT INTO big VALUES(?)", i); err != nil {
			t.Fatalf("tx exec %d: %v", i, err)
		}
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO big VALUES(1000)"); err == nil {
		t.Fatal("1001st buffered statement should error")
	} else if !strings.Contains(err.Error(), "1000") {
		t.Fatalf("overflow err = %v", err)
	}
	tx.Rollback()
}

func TestDriverPreparedStatements(t *testing.T) {
	_, db := driverSetup(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE ps(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	ins, err := db.PrepareContext(ctx, "INSERT INTO ps(v) VALUES(?)")
	if err != nil {
		t.Fatal(err)
	}
	defer ins.Close()
	for i, v := range []string{"a", "b"} {
		res, err := ins.ExecContext(ctx, v)
		if err != nil {
			t.Fatal(err)
		}
		if id, _ := res.LastInsertId(); id != int64(i+1) {
			t.Fatalf("prepared insert id = %d, want %d", id, i+1)
		}
	}
	sel, err := db.PrepareContext(ctx, "SELECT v FROM ps WHERE id = ?")
	if err != nil {
		t.Fatal(err)
	}
	defer sel.Close()
	var v string
	if err := sel.QueryRowContext(ctx, 2).Scan(&v); err != nil || v != "b" {
		t.Fatalf("prepared query = %q, %v", v, err)
	}

	// Prepared statements buffer inside a transaction too.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	tins, err := tx.PrepareContext(ctx, "INSERT INTO ps(v) VALUES(?)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tins.ExecContext(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	tins.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx prepared commit: %v", err)
	}
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM ps").Scan(&n); err != nil || n != 3 {
		t.Fatalf("count = %d, %v, want 3", n, err)
	}
}

func TestDriverErrors(t *testing.T) {
	srv, _ := setup(t)
	db := driverDBFor(t, srv)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE e(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO e VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	_, err := db.ExecContext(ctx, "INSERT INTO e VALUES(1)")
	var le *lsdriver.Error
	if !errors.As(err, &le) {
		t.Fatalf("constraint err type = %T (%v), want *driver.Error", err, err)
	}
	if le.Code != "constraint_violation" || le.SQLiteCode&0xff != 19 {
		t.Fatalf("constraint err = %+v, want constraint_violation/sqlite 19", le)
	}

	// Multiple statements in one Exec -> invalid_sql.
	if _, err := db.ExecContext(ctx, "INSERT INTO e VALUES(2); INSERT INTO e VALUES(3)"); err == nil {
		t.Fatal("multi-statement exec should error")
	} else if le = nil; !errors.As(err, &le) || le.Code != "invalid_sql" {
		t.Fatalf("multi-statement err = %+v, want invalid_sql", err)
	}

	// Bad SQL -> sql_error.
	if _, err := db.QueryContext(ctx, "SELECT * FROM no_such_table"); err == nil {
		t.Fatal("bad table query should error")
	} else if !errors.As(err, &le) || le.Code != "sql_error" {
		t.Fatalf("bad sql err = %+v, want sql_error", err)
	}

	// Wrong token -> Ping surfaces the 401 unauthorized *Error.
	bad := sql.OpenDB(lsdriver.NewConnector(srv.URL, "wrong-token", nil))
	defer bad.Close()
	err = bad.PingContext(ctx)
	if !errors.As(err, &le) || le.StatusCode != 401 || le.Code != "unauthorized" {
		t.Fatalf("bad-token ping err = %+v, want 401 unauthorized", err)
	}

	// Cancelled context surfaces ctx.Err().
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := db.QueryContext(cctx, "SELECT 1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled query err = %v, want context.Canceled", err)
	}
}

func TestDriverTruncatedResult(t *testing.T) {
	_, db := driverSetupMaxRows(t, 2)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE tr(id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := db.ExecContext(ctx, "INSERT INTO tr VALUES(?)", i); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.QueryContext(ctx, "SELECT id FROM tr ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
	}
	if count != 2 {
		t.Fatalf("delivered rows = %d, want maxRows=2", count)
	}
	if !errors.Is(rows.Err(), lsdriver.ErrTruncated) {
		t.Fatalf("rows.Err() = %v, want ErrTruncated", rows.Err())
	}
}

func TestDriverColumnTypes(t *testing.T) {
	_, db := driverSetup(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE ct2(id INTEGER PRIMARY KEY, body TEXT, data BLOB, val REAL)"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.QueryContext(ctx, "SELECT id, body, data, val, 1 + 1 FROM ct2")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cts, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	wantNames := []string{"INTEGER", "TEXT", "BLOB", "REAL", ""}
	wantTypes := []reflect.Type{
		reflect.TypeOf(int64(0)), reflect.TypeOf(""), reflect.TypeOf([]byte(nil)),
		reflect.TypeOf(float64(0)), reflect.TypeOf([]byte(nil)),
	}
	if len(cts) != len(wantNames) {
		t.Fatalf("got %d column types, want %d", len(cts), len(wantNames))
	}
	for i := range wantNames {
		if cts[i].DatabaseTypeName() != wantNames[i] {
			t.Fatalf("col %d type name = %q, want %q", i, cts[i].DatabaseTypeName(), wantNames[i])
		}
		if cts[i].ScanType() != wantTypes[i] {
			t.Fatalf("col %d scan type = %v, want %v", i, cts[i].ScanType(), wantTypes[i])
		}
	}
}

func TestDriverConcurrentUse(t *testing.T) {
	_, db := driverSetup(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE conc(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 8; i++ {
				id := g*100 + i
				if _, err := db.ExecContext(ctx, "INSERT INTO conc(id, v) VALUES(?, ?)", id, fmt.Sprint(id)); err != nil {
					errs <- err
					return
				}
				var v string
				if err := db.QueryRowContext(ctx, "SELECT v FROM conc WHERE id = ?", id).Scan(&v); err != nil {
					errs <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent use: %v", err)
	}
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM conc").Scan(&n); err != nil || n != 64 {
		t.Fatalf("count = %d, %v, want 64", n, err)
	}
}
