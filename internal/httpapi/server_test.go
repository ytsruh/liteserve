package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/ytsruh/liteserve/internal/store"
	"github.com/ytsruh/liteserve/pkg"
)

func setup(t *testing.T) (*httptest.Server, *liteserve.Client) {
	t.Helper()
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "api.db"), "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cfg := Config{
		Token:           "test-token",
		MaxBodyBytes:    1 << 20,
		QueryTimeout:    5 * time.Second,
		MaxRows:         100,
		RateLimitPerSec: 0,
	}
	srv := httptest.NewServer(NewHandler(st, nil, cfg, nil))
	t.Cleanup(srv.Close)
	return srv, liteserve.New(srv.URL, "test-token")
}

func TestClientRoundTrip(t *testing.T) {
	_, client := setup(t)
	ctx := context.Background()

	if err := client.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if _, err := client.Exec(ctx, "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT, data BLOB)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	er, err := client.Exec(ctx, "INSERT INTO notes(body, data) VALUES(?, ?)", "hi", []byte("blob"))
	if err != nil || er.LastInsertID != 1 {
		t.Fatalf("insert = %+v, %v", er, err)
	}
	q, err := client.Query(ctx, "SELECT body, data FROM notes")
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "hi" {
		t.Fatalf("query = %+v, %v", q, err)
	}
	if b, ok := q.Rows[0][1].([]byte); !ok || string(b) != "blob" {
		t.Fatalf("blob = %T %v", q.Rows[0][1], q.Rows[0][1])
	}
}

func TestUnauthorized(t *testing.T) {
	srv, _ := setup(t)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/query", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", resp.StatusCode)
	}
}

func TestBatchViaClientAndTx(t *testing.T) {
	_, client := setup(t)
	ctx := context.Background()
	if _, err := client.Exec(ctx, "CREATE TABLE t(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	// Atomic batch that fails rolls back.
	_, err := client.Batch(ctx, []liteserve.Statement{
		{SQL: "INSERT INTO t(id) VALUES(1)"},
		{SQL: "INSERT INTO t(id) VALUES(1)"},
	})
	if err == nil {
		t.Fatal("expected batch failure")
	}
	le, ok := err.(*liteserve.Error)
	if !ok || le.StatementIndex == nil || *le.StatementIndex != 1 || le.Code != "constraint_violation" {
		t.Fatalf("error = %+v", err)
	}
	q, _ := client.Query(ctx, "SELECT COUNT(*) FROM t")
	if q.Rows[0][0] != int64(0) {
		t.Fatalf("count = %v, want 0 after rollback", q.Rows[0][0])
	}
	// Transact helper commits buffered writes.
	if _, err := client.Transact(ctx, func(tx *liteserve.Tx) error {
		tx.Exec("INSERT INTO t(id) VALUES(7)")
		tx.Exec("INSERT INTO t(id) VALUES(8)")
		return nil
	}); err != nil {
		t.Fatalf("transact: %v", err)
	}
	q, _ = client.Query(ctx, "SELECT COUNT(*) FROM t")
	if q.Rows[0][0] != int64(2) {
		t.Fatalf("count = %v, want 2", q.Rows[0][0])
	}
}

func TestNamedParamsViaClient(t *testing.T) {
	_, client := setup(t)
	ctx := context.Background()
	if _, err := client.Exec(ctx, "CREATE TABLE np(id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Exec(ctx, "INSERT INTO np(name) VALUES(:n)", liteserve.Named{Name: "n", Value: "named-client"}); err != nil {
		t.Fatalf("named insert: %v", err)
	}
	q, err := client.Query(ctx, "SELECT name FROM np WHERE name = :n", liteserve.Named{Name: "n", Value: "named-client"})
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "named-client" {
		t.Fatalf("named query = %+v, %v", q, err)
	}
	// Mixing positional and named params is rejected client-side.
	if _, err := client.Query(ctx, "SELECT ? + :n", 1, liteserve.Named{Name: "n", Value: 2}); err == nil {
		t.Fatal("expected mixed-params error")
	}
}

func TestRateLimiter(t *testing.T) {
	rl := newRateLimiter(2) // burst capacity 2
	if !rl.allow() || !rl.allow() {
		t.Fatal("first two requests should be allowed")
	}
	if rl.allow() {
		t.Fatal("third request should be rate limited")
	}
}

func TestBackupDisabled(t *testing.T) {
	srv, _ := setup(t)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/admin/backup", nil)
	req.Header.Set("Authorization", "Bearer test-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
}
