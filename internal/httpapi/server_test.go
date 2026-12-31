package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	lsclient "github.com/ytsruh/liteserve/internal/client"
	"github.com/ytsruh/liteserve/internal/store"
)

func setup(t *testing.T) (*httptest.Server, *lsclient.Client) {
	t.Helper()
	return setupWithTimeout(t, 5*time.Second)
}

func setupWithTimeout(t *testing.T, queryTimeout time.Duration) (*httptest.Server, *lsclient.Client) {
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
		QueryTimeout:     queryTimeout,
		MaxRows:          100,
		RateLimitPerSec:  0,
	}
	srv := httptest.NewServer(NewHandler(st, nil, cfg, nil))
	t.Cleanup(srv.Close)
	return srv, lsclient.New(srv.URL, "test-token")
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
	_, err := client.Batch(ctx, []lsclient.Statement{
		{SQL: "INSERT INTO t(id) VALUES(1)"},
		{SQL: "INSERT INTO t(id) VALUES(1)"},
	})
	if err == nil {
		t.Fatal("expected batch failure")
	}
	le, ok := err.(*lsclient.Error)
	if !ok || le.StatementIndex == nil || *le.StatementIndex != 1 || le.Code != "constraint_violation" {
		t.Fatalf("error = %+v", err)
	}
	q, _ := client.Query(ctx, "SELECT COUNT(*) FROM t")
	if q.Rows[0][0] != int64(0) {
		t.Fatalf("count = %v, want 0 after rollback", q.Rows[0][0])
	}
	// Transact helper commits buffered writes.
	if _, err := client.Transact(ctx, func(tx *lsclient.Tx) error {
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

func TestBatchTooManyStatements(t *testing.T) {
	_, client := setup(t)
	stmts := make([]lsclient.Statement, store.MaxBatchStatements+1)
	for i := range stmts {
		stmts[i] = lsclient.Statement{SQL: "SELECT 1"}
	}
	_, err := client.Batch(context.Background(), stmts)
	le, ok := err.(*lsclient.Error)
	if !ok || le.StatusCode != http.StatusBadRequest || le.Code != "invalid_batch" {
		t.Fatalf("oversized batch error = %+v, want 400 invalid_batch", err)
	}
}

func TestNamedParamsViaClient(t *testing.T) {
	_, client := setup(t)
	ctx := context.Background()
	if _, err := client.Exec(ctx, "CREATE TABLE np(id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Exec(ctx, "INSERT INTO np(name) VALUES(:n)", lsclient.Named{Name: "n", Value: "named-client"}); err != nil {
		t.Fatalf("named insert: %v", err)
	}
	q, err := client.Query(ctx, "SELECT name FROM np WHERE name = :n", lsclient.Named{Name: "n", Value: "named-client"})
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "named-client" {
		t.Fatalf("named query = %+v, %v", q, err)
	}
	// Mixing positional and named params is rejected client-side.
	if _, err := client.Query(ctx, "SELECT ? + :n", 1, lsclient.Named{Name: "n", Value: 2}); err == nil {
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

func TestClassify(t *testing.T) {
	cases := []struct {
		err       error
		status    int
		code      string
		retryable bool
	}{
		{&store.ValidationError{Message: "bad"}, http.StatusBadRequest, "invalid_sql", false},
		{context.DeadlineExceeded, http.StatusGatewayTimeout, "timeout", true},
		{context.Canceled, http.StatusRequestTimeout, "request_cancelled", false},
	}
	for _, tc := range cases {
		status, code, retry := classify(tc.err)
		if status != tc.status || code != tc.code || retry != tc.retryable {
			t.Fatalf("classify(%v) = %d %q %v, want %d %q %v", tc.err, status, code, retry, tc.status, tc.code, tc.retryable)
		}
	}
}

func TestEmptySQLIs400(t *testing.T) {
	_, client := setup(t)
	_, err := client.Query(context.Background(), "")
	le, ok := err.(*lsclient.Error)
	if !ok || le.StatusCode != http.StatusBadRequest || le.Code != "invalid_sql" {
		t.Fatalf("err = %+v, want 400 invalid_sql", err)
	}
}

func TestQueryEndpointRejectsWrites(t *testing.T) {
	_, client := setup(t)
	ctx := context.Background()
	if _, err := client.Exec(ctx, "CREATE TABLE w(id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	_, err := client.Query(ctx, "INSERT INTO w VALUES(1)")
	le, ok := err.(*lsclient.Error)
	if !ok || le.StatusCode != http.StatusBadRequest || le.Code != "invalid_sql" {
		t.Fatalf("err = %+v, want 400 invalid_sql", err)
	}
	q, err := client.Query(ctx, "SELECT COUNT(*) FROM w")
	if err != nil || q.Rows[0][0] != int64(0) {
		t.Fatalf("write leaked through: %+v, %v", q, err)
	}
}

func TestQueryTimeoutIs504(t *testing.T) {
	_, client := setupWithTimeout(t, 100*time.Millisecond)
	slow := "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c WHERE n<100000000) SELECT COUNT(*) FROM c"
	_, err := client.Query(context.Background(), slow)
	le, ok := err.(*lsclient.Error)
	if !ok || le.StatusCode != http.StatusGatewayTimeout || le.Code != "timeout" || !le.Retryable {
		t.Fatalf("err = %+v, want 504 timeout retryable", err)
	}
}

func TestInfSurfacesAsString(t *testing.T) {
	_, client := setup(t)
	q, err := client.Query(context.Background(), "SELECT 9e999")
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Rows) != 1 || q.Rows[0][0] != "Inf" {
		t.Fatalf("row = %+v, want [[Inf]]", q.Rows)
	}
}

func TestClientAdminReadyStatus(t *testing.T) {
	_, client := setup(t)
	ctx := context.Background()
	if err := client.Ready(ctx); err != nil {
		t.Fatalf("ready: %v", err)
	}
	st, err := client.Status(ctx)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.Synchronous != "NORMAL" || st.Backup.Enabled {
		t.Fatalf("status = %+v", st)
	}
	if _, err := client.Backup(ctx); err == nil {
		t.Fatal("expected backup_disabled error with no manager")
	} else if le, ok := err.(*lsclient.Error); !ok || le.Code != "backup_disabled" {
		t.Fatalf("backup err = %+v, want backup_disabled", err)
	}
}

func TestResponseHardeningAndRequestIDCap(t *testing.T) {
	srv, _ := setup(t)
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/healthz", nil)
	req.Header.Set("X-Request-ID", string(make([]byte, 0)))
	longID := ""
	for len(longID) < 300 {
		longID += "abcdef0123456789"
	}
	req.Header.Set("X-Request-ID", longID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if id := resp.Header.Get("X-Request-ID"); len(id) > 128 || id == longID {
		t.Fatalf("oversized client request id not replaced: %q", id)
	}
}

type testErrorEnvelope struct {
	Error struct {
		Code           string `json:"code"`
		Retryable      bool   `json:"retryable"`
		StatementIndex *int   `json:"statement_index"`
	} `json:"error"`
}

func decodeEnvelope(t *testing.T, resp *http.Response) testErrorEnvelope {
	t.Helper()
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want JSON envelope (body %s)", ct, body)
	}
	var env testErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("body %q is not a JSON error envelope: %v", body, err)
	}
	return env
}

func TestNotFoundAndMethodNotAllowedEnvelope(t *testing.T) {
	srv, _ := setup(t)

	resp, err := http.Get(srv.URL + "/no-such-path")
	if err != nil {
		t.Fatal(err)
	}
	env := decodeEnvelope(t, resp)
	if resp.StatusCode != http.StatusNotFound || env.Error.Code != "not_found" {
		t.Fatalf("unknown path = %d %q, want 404 not_found", resp.StatusCode, env.Error.Code)
	}

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/query", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	env = decodeEnvelope(t, resp)
	if resp.StatusCode != http.StatusMethodNotAllowed || env.Error.Code != "method_not_allowed" {
		t.Fatalf("wrong method = %d %q, want 405 method_not_allowed", resp.StatusCode, env.Error.Code)
	}
	if allow := resp.Header.Get("Allow"); !strings.Contains(allow, "POST") {
		t.Fatalf("Allow = %q, want POST", allow)
	}

	// HEAD still works on GET routes (mux semantics preserved).
	resp, err = http.Head(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD /healthz = %d, want 200", resp.StatusCode)
	}
}

func TestBatchInvalidParamsHasStatementIndex(t *testing.T) {
	srv, _ := setup(t)
	body := `{"statements":[{"sql":"INSERT INTO t VALUES(1)"},{"sql":"INSERT INTO t VALUES(?)","params":[{"$blob":123}]}]}`
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/batch", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-token")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	env := decodeEnvelope(t, resp)
	if resp.StatusCode != http.StatusBadRequest || env.Error.Code != "invalid_params" {
		t.Fatalf("status/code = %d %q, want 400 invalid_params", resp.StatusCode, env.Error.Code)
	}
	if env.Error.StatementIndex == nil || *env.Error.StatementIndex != 1 {
		t.Fatalf("statement_index = %v, want 1", env.Error.StatementIndex)
	}
}

func TestRateLimitedEnvelopeIsRetryable(t *testing.T) {
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "rl.db"), "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cfg := Config{
		Token: "test-token", MaxBodyBytes: 1 << 20, MaxResponseBytes: 1 << 20,
		QueryTimeout: 5 * time.Second, MaxRows: 100, RateLimitPerSec: 1,
	}
	srv := httptest.NewServer(NewHandler(st, nil, cfg, nil))
	t.Cleanup(srv.Close)

	do := func() *http.Response {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/admin/status", nil)
		req.Header.Set("Authorization", "Bearer test-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := do() // consumes the single burst token
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first request = %d, want 200", resp.StatusCode)
	}
	resp = do()
	env := decodeEnvelope(t, resp)
	if resp.StatusCode != http.StatusTooManyRequests || env.Error.Code != "rate_limited" {
		t.Fatalf("second request = %d %q, want 429 rate_limited", resp.StatusCode, env.Error.Code)
	}
	if !env.Error.Retryable {
		t.Fatal("rate_limited envelope must set retryable:true")
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("rate_limited response must carry Retry-After")
	}
}

func TestClientHonorsRetryAfter(t *testing.T) {
	var mu sync.Mutex
	attempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()
		if n == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			io.WriteString(w, `{"error":{"code":"rate_limited","message":"slow down","retryable":true}}`)
			return
		}
		io.WriteString(w, `{"columns":["x"],"rows":[[1]],"truncated":false}`)
	}))
	defer srv.Close()

	client := lsclient.New(srv.URL, "tok")
	start := time.Now()
	res, err := client.Query(context.Background(), "SELECT 1")
	if err != nil {
		t.Fatalf("Query after Retry-After retry: %v", err)
	}
	if res.Rows[0][0] != int64(1) {
		t.Fatalf("rows = %v, want [[1]]", res.Rows)
	}
	if elapsed := time.Since(start); elapsed < 900*time.Millisecond {
		t.Fatalf("Query retried after %v, want >= ~1s (Retry-After honored)", elapsed)
	}
}

func TestQueryReturningWriteViaClient(t *testing.T) {
	_, client := setup(t)
	ctx := context.Background()
	if _, err := client.Exec(ctx, "CREATE TABLE rt(id INTEGER PRIMARY KEY, body TEXT)"); err != nil {
		t.Fatal(err)
	}
	// INSERT … RETURNING through the query path returns rows and writes.
	q, err := client.Query(ctx, "INSERT INTO rt(body) VALUES(?) RETURNING id, body", "hello")
	if err != nil {
		t.Fatalf("insert returning: %v", err)
	}
	if len(q.Rows) != 1 || q.Rows[0][0] != int64(1) || q.Rows[0][1] != "hello" {
		t.Fatalf("returning rows = %+v, want [[1 hello]]", q.Rows)
	}
	// UPDATE … RETURNING, and WITH … INSERT … RETURNING.
	q, err = client.Query(ctx, "UPDATE rt SET body = 'bye' WHERE id = 1 RETURNING body")
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "bye" {
		t.Fatalf("update returning = %+v, %v", q.Rows, err)
	}
	q, err = client.Query(ctx, "WITH x AS (SELECT 'w' AS b) INSERT INTO rt(body) SELECT b FROM x RETURNING id")
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != int64(2) {
		t.Fatalf("with-insert returning = %+v, %v", q.Rows, err)
	}
	// A RETURNING-shaped literal must not reroute a plain read.
	q, err = client.Query(ctx, "SELECT 'INSERT INTO rt RETURNING id' AS note")
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "INSERT INTO rt RETURNING id" {
		t.Fatalf("literal returning read = %+v, %v", q.Rows, err)
	}
	// Plain writes through the query path are still rejected.
	if _, err := client.Query(ctx, "INSERT INTO rt(body) VALUES('x')"); err == nil {
		t.Fatal("plain INSERT via Query should be rejected")
	} else if le, ok := err.(*lsclient.Error); !ok || le.Code != "invalid_sql" {
		t.Fatalf("plain insert via query err = %+v, want 400 invalid_sql", err)
	}
	// Multi-statement returning writes stay rejected (no smuggling).
	if _, err := client.Query(ctx, "INSERT INTO rt(body) VALUES('y') RETURNING id; DELETE FROM rt"); err == nil {
		t.Fatal("multi-statement via Query should be rejected")
	}
	q, err = client.Query(ctx, "SELECT COUNT(*) FROM rt")
	if err != nil || q.Rows[0][0] != int64(2) {
		t.Fatalf("count = %+v, %v, want 2 persisted rows", q.Rows, err)
	}
}

func TestQueryColumnTypesViaClient(t *testing.T) {
	_, client := setup(t)
	ctx := context.Background()
	if _, err := client.Exec(ctx, "CREATE TABLE ct(id INTEGER PRIMARY KEY, body TEXT, data BLOB, val REAL)"); err != nil {
		t.Fatal(err)
	}
	q, err := client.Query(ctx, "SELECT id, body, data, val, 1 + 1 FROM ct")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"INTEGER", "TEXT", "BLOB", "REAL", ""}
	if len(q.ColumnTypes) != len(want) {
		t.Fatalf("column_types = %v, want %v", q.ColumnTypes, want)
	}
	for i := range want {
		if q.ColumnTypes[i] != want[i] {
			t.Fatalf("column_types[%d] = %q, want %q (all: %v)", i, q.ColumnTypes[i], want[i], q.ColumnTypes)
		}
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
