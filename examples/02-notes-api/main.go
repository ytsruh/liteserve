// Command notes-api is a small but realistic HTTP service backed by
// LiteServe through the standard database/sql driver: a tasks API with
// JSON handlers, timeouts, structured error mapping, an atomic
// "complete task + write audit row" transaction, and graceful shutdown.
//
// Run it (with a liteserve server running, see examples/README.md):
//
//	go run ./examples/02-notes-api                      # serve mode (default)
//	go run ./examples/02-notes-api -mode=workload ...   # random read/write load
//
// Serve mode listens on -listen (default 127.0.0.1:8090):
//
//	POST   /tasks                 {"title":"…"}        -> 201 task
//	GET    /tasks                                        -> 200 [task, …]
//	GET    /tasks/{id}                                   -> 200 task | 404
//	PATCH  /tasks/{id}            {"done":true}          -> 200 task | 404
//	POST   /tasks/{id}/complete                          -> 200 task | 404 (tx + audit)
//	DELETE /tasks/{id}                                   -> 204 | 404
//	GET    /healthz                                      -> 200 {"status":"ok"}
//
// Workload mode hammers a running serve-mode instance with seeded random
// reads and writes from several goroutines and prints an ok/error summary.
// It is a smoke/load sanity tool, not a benchmark: no throughput claims.
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	lsdriver "github.com/ytsruh/liteserve/pkg"
)

// Task is the API representation of a row in the tasks table.
type Task struct {
	ID        int64  `json:"id"`
	Title     string `json:"title"`
	Done      bool   `json:"done"`
	CreatedAt string `json:"created_at"`
}

func boolToInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// pooledTransport clones the default transport with room for the given
// number of idle connections per host. The default keeps only 2, so
// under 16-way concurrency most connections would close after a single
// request — wasting ephemeral ports (this bit the e2e volume phase:
// "dial tcp: connect: can't assign requested address").
func pooledTransport(maxIdlePerHost int) *http.Transport {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = maxIdlePerHost
	tr.MaxIdleConns = maxIdlePerHost * 2
	return tr
}

func openDB(url, token string) *sql.DB {
	// NewConnector keeps the token out of any DSN string; pass a custom
	// *http.Client here for TLS/timeouts in a real deployment.
	hc := &http.Client{Transport: pooledTransport(32)}
	return sql.OpenDB(lsdriver.NewConnector(url, token, hc))
}

func main() {
	mode := flag.String("mode", "serve", "serve|workload")
	lsURL := flag.String("liteserve-url", envOr("LITESERVE_URL", "http://127.0.0.1:8080"),
		"LiteServe base URL (env LITESERVE_URL)")
	lsToken := flag.String("liteserve-token", envOr("LITESERVE_TOKEN", "change-me"),
		"LiteServe bearer token (env LITESERVE_TOKEN)")
	listen := flag.String("listen", "127.0.0.1:8090", "serve mode: listen address")
	apiURL := flag.String("api-url", envOr("NOTES_API_URL", "http://127.0.0.1:8090"),
		"workload mode: notes-api base URL (env NOTES_API_URL)")
	duration := flag.Duration("duration", 10*time.Second, "workload mode: run time")
	concurrency := flag.Int("concurrency", 8, "workload mode: goroutines")
	seed := flag.Uint64("seed", 1, "workload mode: RNG seed (deterministic per run)")
	flag.Parse()

	var err error
	switch *mode {
	case "serve":
		err = serve(*lsURL, *lsToken, *listen)
	case "workload":
		err = workload(*apiURL, *duration, *concurrency, *seed)
	default:
		err = fmt.Errorf("unknown -mode %q (want serve or workload)", *mode)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "notes-api:", err)
		os.Exit(1)
	}
}

// -- serve mode ---------------------------------------------------------------

type api struct {
	db *sql.DB
}

func serve(lsURL, lsToken, listen string) error {
	db := openDB(lsURL, lsToken)
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping liteserve at %s: %w", lsURL, err)
	}
	if err := initSchema(ctx, db); err != nil {
		return err
	}

	a := &api{db: db}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.handleHealth)
	mux.HandleFunc("POST /tasks", a.handleCreate)
	mux.HandleFunc("GET /tasks", a.handleList)
	mux.HandleFunc("GET /tasks/{id}", a.handleGet)
	mux.HandleFunc("PATCH /tasks/{id}", a.handlePatch)
	mux.HandleFunc("POST /tasks/{id}/complete", a.handleComplete)
	mux.HandleFunc("DELETE /tasks/{id}", a.handleDelete)

	srv := &http.Server{
		Addr:              listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}

	ctx2, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx2.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()

	fmt.Printf("notes-api listening on %s (liteserve: %s)\n", listen, lsURL)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func initSchema(ctx context.Context, db *sql.DB) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS tasks(
			id INTEGER PRIMARY KEY,
			title TEXT NOT NULL,
			done INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')))`,
		`CREATE TABLE IF NOT EXISTS task_audit(
			id INTEGER PRIMARY KEY,
			task_id INTEGER NOT NULL,
			action TEXT NOT NULL,
			at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')))`,
	}
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("init schema: %w", err)
		}
	}
	return nil
}

const taskCols = `id, title, done, created_at`

func scanTask(row interface{ Scan(...any) error }) (Task, error) {
	var t Task
	var done int64
	if err := row.Scan(&t.ID, &t.Title, &done, &t.CreatedAt); err != nil {
		return Task{}, err
	}
	t.Done = done != 0
	return t, nil
}

func (a *api) getTask(ctx context.Context, id int64) (Task, error) {
	return scanTask(a.db.QueryRowContext(ctx, `SELECT `+taskCols+` FROM tasks WHERE id = ?`, id))
}

func (a *api) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.db.PingContext(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *api) handleCreate(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Title string `json:"title"`
	}
	if !decodeJSON(w, r, &in) {
		return
	}
	title := strings.TrimSpace(in.Title)
	if title == "" || len(title) > 500 {
		writeError(w, http.StatusBadRequest, "title is required (max 500 chars)")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	// INSERT … RETURNING gives us the generated id in one round trip.
	t, err := scanTask(a.db.QueryRowContext(ctx,
		`INSERT INTO tasks(title) VALUES (?) RETURNING `+taskCols, title))
	if err != nil {
		a.dbError(w, err)
		return
	}
	w.Header().Set("Location", fmt.Sprintf("/tasks/%d", t.ID))
	writeJSON(w, http.StatusCreated, t)
}

func (a *api) handleList(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	rows, err := a.db.QueryContext(ctx, `SELECT `+taskCols+` FROM tasks ORDER BY id`)
	if err != nil {
		a.dbError(w, err)
		return
	}
	defer rows.Close()
	tasks := []Task{}
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			a.dbError(w, err)
			return
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		a.dbError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, tasks)
}

func (a *api) handleGet(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	t, err := a.getTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		a.dbError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (a *api) handlePatch(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	var in struct {
		Title *string `json:"title"`
		Done  *bool   `json:"done"`
	}
	if !decodeJSON(w, r, &in) {
		return
	}
	if in.Title == nil && in.Done == nil {
		writeError(w, http.StatusBadRequest, "nothing to update: send title and/or done")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	cur, err := a.getTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		a.dbError(w, err)
		return
	}
	if in.Title != nil {
		cur.Title = strings.TrimSpace(*in.Title)
		if cur.Title == "" {
			writeError(w, http.StatusBadRequest, "title must not be empty")
			return
		}
	}
	if in.Done != nil {
		cur.Done = *in.Done
	}
	t, err := scanTask(a.db.QueryRowContext(ctx,
		`UPDATE tasks SET title = ?, done = ? WHERE id = ? RETURNING `+taskCols,
		cur.Title, boolToInt(cur.Done), id))
	if errors.Is(err, sql.ErrNoRows) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		a.dbError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

// handleComplete marks a task done and writes an audit row atomically:
// both statements ride in one buffered transaction and commit together
// (or not at all). The read-back happens after commit — Query inside a
// writable transaction errors by design, since buffered writes are
// invisible until commit.
func (a *api) handleComplete(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if _, err := a.getTask(ctx, id); errors.Is(err, sql.ErrNoRows) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	} else if err != nil {
		a.dbError(w, err)
		return
	}
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		a.dbError(w, err)
		return
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET done = 1 WHERE id = ?`, id); err != nil {
		tx.Rollback()
		a.dbError(w, err)
		return
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO task_audit(task_id, action) VALUES (?, 'completed')`, id); err != nil {
		tx.Rollback()
		a.dbError(w, err)
		return
	}
	if err := tx.Commit(); err != nil {
		a.dbError(w, err)
		return
	}
	t, err := a.getTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		// Deleted concurrently between the pre-check and commit.
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		a.dbError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (a *api) handleDelete(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	res, err := a.db.ExecContext(ctx, `DELETE FROM tasks WHERE id = ?`, id)
	if err != nil {
		a.dbError(w, err)
		return
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// dbError maps driver errors onto HTTP. LiteServe errors are structured
// (*driver.Error via errors.As); retryable ones (busy/locked/timeout)
// become 503 so clients know to back off and retry.
func (a *api) dbError(w http.ResponseWriter, err error) {
	var le *lsdriver.Error
	if errors.As(err, &le) {
		fmt.Fprintf(os.Stderr, "liteserve error: code=%s sqlite=%d retryable=%v: %v\n",
			le.Code, le.SQLiteCode, le.Retryable, err)
		if le.Retryable {
			writeError(w, http.StatusServiceUnavailable, "database busy, please retry")
			return
		}
	}
	writeError(w, http.StatusInternalServerError, "internal error")
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	var id int64
	if _, err := fmt.Sscan(r.PathValue("id"), &id); err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid task id")
		return 0, false
	}
	return id, true
}

func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// -- workload mode ------------------------------------------------------------

type idSet struct {
	mu  sync.Mutex
	ids []int64
}

func (s *idSet) add(id int64) {
	s.mu.Lock()
	s.ids = append(s.ids, id)
	s.mu.Unlock()
}

func (s *idSet) replace(ids []int64) {
	s.mu.Lock()
	s.ids = ids
	s.mu.Unlock()
}

func (s *idSet) pick(rng *rand.Rand) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.ids) == 0 {
		return 0, false
	}
	return s.ids[rng.IntN(len(s.ids))], true
}

func (s *idSet) remove(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, v := range s.ids {
		if v == id {
			s.ids = append(s.ids[:i], s.ids[i+1:]...)
			return
		}
	}
}

type workloadClient struct {
	base string
	hc   *http.Client
	ids  idSet
	ops  atomic.Int64
	errs atomic.Int64
}

func (c *workloadClient) do(ctx context.Context, method, path string, body any, out any) (int, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rdr)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if out != nil && (resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated) {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return resp.StatusCode, err
		}
	} else {
		_, _ = io.Copy(io.Discard, resp.Body)
	}
	return resp.StatusCode, nil
}

func workload(apiURL string, duration time.Duration, concurrency int, seed uint64) error {
	c := &workloadClient{
		base: strings.TrimRight(apiURL, "/"),
		hc:   &http.Client{Timeout: 10 * time.Second, Transport: pooledTransport(concurrency)},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Populate known ids from the server (workload needs serve mode up).
	var initial []Task
	status, err := c.do(ctx, http.MethodGet, "/tasks", nil, &initial)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("workload needs notes-api serve mode running at %s (GET /tasks: status=%d, err=%v)",
			apiURL, status, err)
	}
	for _, t := range initial {
		c.ids.add(t.ID)
	}

	deadline := time.Now().Add(duration)
	var wg sync.WaitGroup
	for g := 0; g < concurrency; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(g+1)))
			for time.Now().Before(deadline) {
				rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
				c.oneOp(rctx, rng)
				rcancel()
			}
		}(g)
	}
	wg.Wait()

	fmt.Printf("workload done: ops=%d errors=%d (duration=%s concurrency=%d seed=%d)\n",
		c.ops.Load(), c.errs.Load(), duration, concurrency, seed)
	if n := c.errs.Load(); n > 0 {
		return fmt.Errorf("%d workload errors", n)
	}
	fmt.Printf("workload OK: %d ops, 0 errors\n", c.ops.Load())
	return nil
}

func (c *workloadClient) oneOp(ctx context.Context, rng *rand.Rand) {
	c.ops.Add(1)
	fail := func(status int, err error) {
		if n := c.errs.Add(1); n <= 5 {
			fmt.Fprintf(os.Stderr, "workload op error (status=%d): %v\n", status, err)
		}
	}

	switch op := rng.IntN(100); {
	case op < 35: // create
		var t Task
		status, err := c.do(ctx, http.MethodPost, "/tasks",
			map[string]string{"title": fmt.Sprintf("workload-%d", rng.IntN(1_000_000))}, &t)
		if err != nil || status != http.StatusCreated {
			fail(status, err)
			return
		}
		c.ids.add(t.ID)
	case op < 50: // list
		var tasks []Task
		status, err := c.do(ctx, http.MethodGet, "/tasks", nil, &tasks)
		if err != nil || status != http.StatusOK {
			fail(status, err)
			return
		}
		ids := make([]int64, 0, len(tasks))
		for _, t := range tasks {
			ids = append(ids, t.ID)
		}
		c.ids.replace(ids)
	case op < 75: // get one
		id, ok := c.ids.pick(rng)
		if !ok {
			return
		}
		var t Task
		status, err := c.do(ctx, http.MethodGet, fmt.Sprintf("/tasks/%d", id), nil, &t)
		// 404 is tolerated: a concurrent delete may have won the race.
		if err != nil || (status != http.StatusOK && status != http.StatusNotFound) {
			fail(status, err)
			return
		}
	case op < 90: // complete one (transaction + audit server-side)
		id, ok := c.ids.pick(rng)
		if !ok {
			return
		}
		var t Task
		status, err := c.do(ctx, http.MethodPost, fmt.Sprintf("/tasks/%d/complete", id), nil, &t)
		if err != nil || (status != http.StatusOK && status != http.StatusNotFound) {
			fail(status, err)
			return
		}
	default: // delete one
		id, ok := c.ids.pick(rng)
		if !ok {
			return
		}
		status, err := c.do(ctx, http.MethodDelete, fmt.Sprintf("/tasks/%d", id), nil, nil)
		if err != nil || (status != http.StatusNoContent && status != http.StatusNotFound) {
			fail(status, err)
			return
		}
		c.ids.remove(id)
	}
}
