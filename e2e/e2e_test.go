// Package e2e is an end-to-end smoke suite: it builds the real liteserve
// binary and the example programs, runs them as separate OS processes
// over real TCP, and checks clean shutdown and restart persistence.
//
// This is deliberately untagged so `go test ./...` (and CI) always run
// it. What it covers that the in-process unit suites cannot:
//
//   - the binary booting through real flags/env config (no S3 configured:
//     serve tolerates missing backups and runs with them disabled)
//   - the public driver used by a separately built program
//   - example 02's HTTP server layered on the driver
//   - SIGTERM graceful shutdown with exit code 0
//   - data surviving a full process restart on the same data file
//   - a bounded concurrent volume phase (example 02's workload mode and
//     a direct-driver hammer running simultaneously against the server)
//
// When the outer test binary is built with `-race` (`make test`), the
// subprocess binaries are built with the race detector too and their
// logs are scanned for DATA RACE warnings (which print to stderr but do
// not fail the process). Plain `go test ./...` / `make e2e` builds them
// normally — faster, no CGO.
//
// Backups are intentionally not exercised yet: a backup→wipe→restore
// round-trip through real binaries is future E2E work (see
// examples/README.md). No external services are used.
//
// Artifacts (DB, WAL sidecars, LiteServe daily logs, captured process
// logs) live in a per-test temp dir that is removed afterwards; set
// LITESERVE_E2E_KEEP=1 to keep them (paths are printed) for debugging.
package e2e_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	lsdriver "github.com/ytsruh/liteserve/pkg"
)

const testToken = "e2e-test-token"

var (
	liteBin  string
	basicBin string
	notesBin string
)

func TestMain(m *testing.M) {
	code, err := runMain(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e setup:", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func runMain(m *testing.M) (int, error) {
	// This file lives in <root>/e2e/, so the module root is its parent.
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return 1, fmt.Errorf("cannot locate source file")
	}
	root := filepath.Dir(filepath.Dir(file))

	dir, err := os.MkdirTemp("", "liteserve-e2e-bins-")
	if err != nil {
		return 1, err
	}
	if keepArtifacts() {
		fmt.Fprintf(os.Stderr, "e2e: keeping binaries at %s (LITESERVE_E2E_KEEP=1)\n", dir)
	} else {
		defer os.RemoveAll(dir)
	}

	build := func(pkg, out string) error {
		args := []string{"build"}
		if raceEnabled {
			// Mirror the outer -race build into the subprocesses so
			// server/example code is race-checked too. Race builds
			// require CGO; the outer -race build already required it.
			args = append(args, "-race")
		}
		args = append(args, "-o", out, pkg)
		cmd := exec.Command("go", args...)
		if raceEnabled {
			cmd.Env = append(os.Environ(), "CGO_ENABLED=1")
		}
		cmd.Dir = root
		var buf bytes.Buffer
		cmd.Stdout = &buf
		cmd.Stderr = &buf
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("build %s: %w\n%s", pkg, err, buf.String())
		}
		return nil
	}
	liteBin = filepath.Join(dir, "liteserve")
	basicBin = filepath.Join(dir, "basic")
	notesBin = filepath.Join(dir, "notes-api")
	for pkg, out := range map[string]string{
		"github.com/ytsruh/liteserve":                       liteBin,
		"github.com/ytsruh/liteserve/examples/01-basic":     basicBin,
		"github.com/ytsruh/liteserve/examples/02-notes-api": notesBin,
	} {
		if err := build(pkg, out); err != nil {
			return 1, err
		}
	}
	return m.Run(), nil
}

// keepArtifacts reports whether temp dirs (DB, logs, captured process
// logs, built binaries) should be preserved after the run for debugging.
func keepArtifacts() bool { return os.Getenv("LITESERVE_E2E_KEEP") == "1" }

// e2eTempDir is t.TempDir with retention: unless LITESERVE_E2E_KEEP=1,
// the directory is removed at test cleanup exactly like t.TempDir.
func e2eTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "liteserve-e2e-*")
	if err != nil {
		t.Fatal(err)
	}
	if keepArtifacts() {
		t.Logf("e2e artifacts kept at %s (DB, logs/ daily log, captured process logs)", dir)
		return dir
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// -- process management -------------------------------------------------------

type proc struct {
	cmd     *exec.Cmd
	done    chan struct{}
	waitErr error
	exited  atomic.Bool
	logPath string
	logFile *os.File
}

func (p *proc) logText() string {
	b, err := os.ReadFile(p.logPath)
	if err != nil {
		return fmt.Sprintf("<no log: %v>", err)
	}
	return string(b)
}

func (p *proc) dump() string {
	s := p.logText()
	if len(s) > 8192 {
		s = s[len(s)-8192:]
	}
	return s
}

// assertNoRace fails if out contains a race-detector warning. Subprocesses
// built with -race print "WARNING: DATA RACE" to stderr but keep running
// and exit 0, so without this scan a detected race would pass silently.
func assertNoRace(t *testing.T, what, out string) {
	t.Helper()
	if idx := strings.Index(out, "WARNING: DATA RACE"); idx >= 0 {
		end := idx + 4096
		if end > len(out) {
			end = len(out)
		}
		t.Fatalf("%s: race detector warning in output:\n%s", what, out[idx:end])
	}
}

func startProc(t *testing.T, name, bin string, args, env []string, dir string) *proc {
	t.Helper()
	logFile, err := os.CreateTemp(dir, name+"-*.log")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, args...)
	// Explicit, minimal environment: no inherited LITESERVE_*/STORAGE_*/
	// PORT/DATABASE_PATH can leak in, and cmd.Dir has no .env for the
	// server's automatic ./.env loading to pick up.
	cmd.Env = env
	cmd.Dir = dir
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		logFile.Close()
		t.Fatalf("start %s: %v", name, err)
	}
	p := &proc{cmd: cmd, done: make(chan struct{}), logPath: logFile.Name(), logFile: logFile}
	go func() {
		p.waitErr = cmd.Wait()
		p.exited.Store(true)
		close(p.done)
	}()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = cmd.Process.Kill()
			<-p.done
		}
		logFile.Close()
	})
	return p
}

// stop sends SIGTERM and requires a clean exit (code 0) within the bound.
func (p *proc) stop(t *testing.T, what string) {
	t.Helper()
	select {
	case <-p.done:
		// Already exited (e.g. crashed); fall through to the check.
	default:
		if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("signal %s: %v", what, err)
		}
	}
	select {
	case <-p.done:
	case <-time.After(15 * time.Second):
		t.Fatalf("%s did not exit within 15s of SIGTERM; logs:\n%s", what, p.dump())
	}
	if p.waitErr != nil {
		t.Fatalf("%s exited non-cleanly: %v; logs:\n%s", what, p.waitErr, p.dump())
	}
	assertNoRace(t, what, p.logText())
}

func waitReady(t *testing.T, p *proc, what, url string) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-p.done:
			t.Fatalf("%s exited before becoming ready (err=%v); logs:\n%s", what, p.waitErr, p.dump())
		default:
		}
		resp, err := client.Get(url)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s not ready at %s within 15s; logs:\n%s", what, url, p.dump())
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func childEnv(pairs ...string) []string {
	env := []string{}
	if path := os.Getenv("PATH"); path != "" {
		env = append(env, "PATH="+path)
	}
	return append(env, pairs...)
}

// -- liteserve server ---------------------------------------------------------

type liteServer struct {
	p    *proc
	url  string
	data string
}

func startLiteServe(t *testing.T, dataPath string) *liteServer {
	t.Helper()
	addr := freeAddr(t)
	url := "http://" + addr
	dir := filepath.Dir(dataPath)
	p := startProc(t, "liteserve", liteBin,
		[]string{"serve", "--addr", addr, "--data-path", dataPath},
		childEnv("LITESERVE_TOKEN="+testToken), // no S3 keys: backups disabled
		dir)
	waitReady(t, p, "liteserve", url+"/readyz")
	return &liteServer{p: p, url: url, data: dataPath}
}

func (s *liteServer) stop(t *testing.T) { s.p.stop(t, "liteserve") }

// -- HTTP helpers -------------------------------------------------------------

type taskJSON struct {
	ID        int64  `json:"id"`
	Title     string `json:"title"`
	Done      bool   `json:"done"`
	CreatedAt string `json:"created_at"`
}

// doJSONReq is doJSON without *testing.T: safe to call from goroutines
// (t.Fatal in a non-test goroutine Goexits it without running deferred
// sends, which deadlocks result-channel patterns — a real hang we hit
// here when dials failed under ephemeral-port exhaustion).
func doJSONReq(method, url string, body any) (int, []byte, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rdr = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, url, rdr)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("%s %s: %w", method, url, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, b, nil
}

func doJSON(t *testing.T, method, url string, body any) (int, []byte) {
	t.Helper()
	status, b, err := doJSONReq(method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	return status, b
}

// pooledClient returns an HTTP client whose transport keeps enough idle
// connections for the given concurrency. The default transport keeps
// only 2 idle conns/host, so under 16-way concurrency most connections
// close after one request — churning ephemeral ports into TIME_WAIT
// until dials fail with "can't assign requested address" (hit in
// practice on macOS during the volume phase).
func pooledClient(maxIdlePerHost int) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = maxIdlePerHost
	tr.MaxIdleConns = maxIdlePerHost * 2
	return &http.Client{Transport: tr}
}

func decodeTask(t *testing.T, b []byte) taskJSON {
	t.Helper()
	var task taskJSON
	if err := json.Unmarshal(b, &task); err != nil {
		t.Fatalf("decode task from %s: %v", b, err)
	}
	return task
}

// -- concurrent volume phase --------------------------------------------------

// The volume phase is bounded (~3s) so `go test ./...` and CI stay fast,
// but dense enough to surface concurrency bugs (busy handling, pool
// behaviour, lost/duplicated writes) early. Two drivers run at once,
// overlapping in the same window against the same server:
//
//   - example 02's workload mode (HTTP -> driver -> LiteServe), and
//   - hammerLiteServe below (driver -> LiteServe directly).
const (
	volumeDuration      = 3 * time.Second
	workloadConcurrency = 16
	hammerConcurrency   = 16
	minWorkloadOps      = 500
	minHammerOps        = 500
)

var workloadOKRe = regexp.MustCompile(`workload OK: (\d+) ops`)

// hammerLiteServe hammers the server directly through the public driver:
// each goroutine owns a partition of ids, runs a seeded mix of
// insert/select/update/delete plus periodic transaction batches, and
// tracks its exact expected survivors. Afterwards the test verifies, per
// owner, that the table holds precisely those rows with those values —
// any lost, duplicated or corrupted write fails the test.
func hammerLiteServe(t *testing.T, lsURL string) int64 {
	t.Helper()

	// One shared, generously pooled client for all goroutines (see
	// pooledClient): the default transport's 2 idle conns/host would
	// churn ephemeral ports under this concurrency.
	hc := pooledClient(hammerConcurrency + 8)
	setup := sql.OpenDB(lsdriver.NewConnector(lsURL, testToken, hc))
	defer setup.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, stmt := range []string{
		`DROP TABLE IF EXISTS hammer`,
		`CREATE TABLE hammer(id INTEGER PRIMARY KEY, owner INTEGER NOT NULL, val INTEGER NOT NULL)`,
	} {
		if _, err := setup.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("hammer schema %q: %v", stmt, err)
		}
	}

	type result struct {
		owner    int
		ops      int64
		expected map[int64]int64
		err      error
	}
	results := make(chan result, hammerConcurrency)
	deadline := time.Now().Add(volumeDuration)
	var wg sync.WaitGroup
	for g := 0; g < hammerConcurrency; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			db := sql.OpenDB(lsdriver.NewConnector(lsURL, testToken, hc))
			defer db.Close()
			rng := rand.New(rand.NewPCG(1, uint64(g+1)))
			base := int64(g+1) * 1_000_000
			expected := map[int64]int64{}
			var own []int64
			var next, ops int64

			run := func() error {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				kind := rng.IntN(100)
				if len(own) == 0 {
					kind = 0 // nothing to read/update/delete yet: insert
				}
				switch {
				case kind < 40: // insert
					id := base + next
					next++
					val := int64(rng.IntN(1_000_000))
					if _, err := db.ExecContext(ctx,
						`INSERT INTO hammer(id, owner, val) VALUES (?, ?, ?)`, id, g, val); err != nil {
						return fmt.Errorf("insert %d: %w", id, err)
					}
					expected[id] = val
					own = append(own, id)
				case kind < 60: // update one of mine
					id := own[rng.IntN(len(own))]
					val := int64(rng.IntN(1_000_000))
					res, err := db.ExecContext(ctx,
						`UPDATE hammer SET val = ? WHERE id = ?`, val, id)
					if err != nil {
						return fmt.Errorf("update %d: %w", id, err)
					}
					if n, err := res.RowsAffected(); err != nil || n != 1 {
						return fmt.Errorf("update %d rows=%d err=%v, want 1", id, n, err)
					}
					expected[id] = val
				case kind < 80: // select one of mine
					id := own[rng.IntN(len(own))]
					var got int64
					if err := db.QueryRowContext(ctx,
						`SELECT val FROM hammer WHERE id = ?`, id).Scan(&got); err != nil {
						return fmt.Errorf("select %d: %w", id, err)
					}
					if got != expected[id] {
						return fmt.Errorf("select %d = %d, want %d", id, got, expected[id])
					}
				case kind < 90: // delete one of mine
					idx := rng.IntN(len(own))
					id := own[idx]
					res, err := db.ExecContext(ctx, `DELETE FROM hammer WHERE id = ?`, id)
					if err != nil {
						return fmt.Errorf("delete %d: %w", id, err)
					}
					if n, err := res.RowsAffected(); err != nil || n != 1 {
						return fmt.Errorf("delete %d rows=%d err=%v, want 1", id, n, err)
					}
					delete(expected, id)
					own = append(own[:idx], own[idx+1:]...)
				default: // atomic batch of 3 inserts
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						return fmt.Errorf("begin tx: %w", err)
					}
					ids := make([]int64, 0, 3)
					vals := make([]int64, 0, 3)
					for k := 0; k < 3; k++ {
						id := base + next
						next++
						val := int64(rng.IntN(1_000_000))
						if _, err := tx.ExecContext(ctx,
							`INSERT INTO hammer(id, owner, val) VALUES (?, ?, ?)`, id, g, val); err != nil {
							tx.Rollback()
							return fmt.Errorf("tx insert %d: %w", id, err)
						}
						ids = append(ids, id)
						vals = append(vals, val)
					}
					if err := tx.Commit(); err != nil {
						return fmt.Errorf("tx commit: %w", err)
					}
					for i, id := range ids {
						expected[id] = vals[i]
						own = append(own, id)
					}
				}
				return nil
			}

			for time.Now().Before(deadline) {
				ops++
				if err := run(); err != nil {
					results <- result{owner: g, ops: ops, expected: expected,
						err: fmt.Errorf("hammer goroutine %d: %w", g, err)}
					return
				}
			}
			results <- result{owner: g, ops: ops, expected: expected}
		}(g)
	}
	wg.Wait()
	close(results)

	var totalOps int64
	byOwner := map[int]map[int64]int64{}
	for r := range results {
		totalOps += r.ops
		if r.err != nil {
			t.Fatalf("concurrent hammer: %v", r.err)
		}
		byOwner[r.owner] = r.expected
	}
	if totalOps < minHammerOps {
		t.Fatalf("hammer ops = %d, want >= %d (volume phase may not have run)", totalOps, minHammerOps)
	}

	verify := sql.OpenDB(lsdriver.NewConnector(lsURL, testToken, hc))
	defer verify.Close()
	vctx, vcancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer vcancel()
	wantTotal := 0
	for owner, expected := range byOwner {
		wantTotal += len(expected)
		rows, err := verify.QueryContext(vctx,
			`SELECT id, val FROM hammer WHERE owner = ? ORDER BY id`, owner)
		if err != nil {
			t.Fatalf("verify owner %d select: %v", owner, err)
		}
		got := map[int64]int64{}
		for rows.Next() {
			var id, val int64
			if err := rows.Scan(&id, &val); err != nil {
				rows.Close()
				t.Fatalf("verify owner %d scan: %v", owner, err)
			}
			got[id] = val
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("verify owner %d rows: %v", owner, err)
		}
		rows.Close()
		if len(got) != len(expected) {
			t.Fatalf("owner %d survivors = %d rows, want %d", owner, len(got), len(expected))
		}
		for id, want := range expected {
			if got[id] != want {
				t.Fatalf("owner %d id %d = %d (present=%v), want %d", owner, id, got[id],
					func() bool { _, ok := got[id]; return ok }(), want)
			}
		}
	}
	var total int
	if err := verify.QueryRowContext(vctx, `SELECT COUNT(*) FROM hammer`).Scan(&total); err != nil {
		t.Fatalf("verify count: %v", err)
	}
	if total != wantTotal {
		t.Fatalf("hammer total rows = %d, want %d", total, wantTotal)
	}
	t.Logf("hammer: %d ops in %s, %d surviving rows verified", totalOps, volumeDuration, total)
	return totalOps
}

// runVolumePhase runs example 02's workload mode and the direct hammer
// simultaneously (same ~duration window), then checks both completed
// with real volume and no race-detector warnings.
func runVolumePhase(t *testing.T, dir, notesURL, lsURL string) {
	t.Helper()

	wctx, wcancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer wcancel()
	type cmdResult struct {
		out []byte
		err error
	}
	workCh := make(chan cmdResult, 1)
	go func() {
		cmd := exec.CommandContext(wctx, notesBin,
			"-mode=workload",
			"-api-url", notesURL,
			fmt.Sprintf("-duration=%s", volumeDuration),
			fmt.Sprintf("-concurrency=%d", workloadConcurrency),
			"-seed=1")
		cmd.Dir = dir
		cmd.Env = childEnv(
			"LITESERVE_URL="+lsURL,
			"LITESERVE_TOKEN="+testToken,
		)
		out, err := cmd.CombinedOutput()
		workCh <- cmdResult{out: out, err: err}
	}()

	hammerOps := hammerLiteServe(t, lsURL) // blocks ~volumeDuration, overlapping workload

	res := <-workCh
	if res.err != nil {
		t.Fatalf("workload mode: %v\noutput:\n%s", res.err, res.out)
	}
	assertNoRace(t, "workload mode", string(res.out))
	m := workloadOKRe.FindSubmatch(res.out)
	if m == nil {
		t.Fatalf("workload output missing success marker:\n%s", res.out)
	}
	var workloadOps int
	if _, err := fmt.Sscanf(string(m[1]), "%d", &workloadOps); err != nil {
		t.Fatalf("parse workload ops from %q: %v", m[1], err)
	}
	if workloadOps < minWorkloadOps {
		t.Fatalf("workload ops = %d, want >= %d (volume phase may not have run)", workloadOps, minWorkloadOps)
	}
	if hammerOps < minHammerOps {
		t.Fatalf("hammer ops = %d, want >= %d", hammerOps, minHammerOps)
	}
	t.Logf("volume phase: workload %d ops + hammer %d ops concurrently over %s",
		workloadOps, hammerOps, volumeDuration)
}

// -- tests --------------------------------------------------------------------

func TestBasicExampleEndToEnd(t *testing.T) {
	dir := e2eTempDir(t)
	srv := startLiteServe(t, filepath.Join(dir, "data.db"))

	// Unauthenticated SQL must be rejected by the real server binary.
	status, _ := func() (int, []byte) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.url+"/v1/query",
			strings.NewReader(`{"sql":"SELECT 1","params":[]}`))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}()
	if status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated query status = %d, want 401; logs:\n%s", status, srv.p.dump())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, basicBin)
	cmd.Dir = dir
	cmd.Env = childEnv(
		"LITESERVE_URL="+srv.url,
		"LITESERVE_TOKEN="+testToken,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("basic example: %v\noutput:\n%s\nserver logs:\n%s", err, out, srv.p.dump())
	}
	assertNoRace(t, "basic example", string(out))
	if !strings.Contains(string(out), "basic OK: 2 notes remaining") {
		t.Fatalf("basic example output missing success marker:\n%s", out)
	}

	srv.stop(t)
}

func TestNotesAPIEndToEndAndPersistence(t *testing.T) {
	dir := e2eTempDir(t)
	dataPath := filepath.Join(dir, "data.db")

	startNotes := func(t *testing.T, lsURL string) (*proc, string) {
		addr := freeAddr(t)
		url := "http://" + addr
		p := startProc(t, "notes-api", notesBin,
			[]string{"-listen", addr},
			childEnv(
				"LITESERVE_URL="+lsURL,
				"LITESERVE_TOKEN="+testToken,
			),
			dir)
		waitReady(t, p, "notes-api", url+"/healthz")
		return p, url
	}

	srv := startLiteServe(t, dataPath)
	notes, notesURL := startNotes(t, srv.url)

	// Create via INSERT … RETURNING.
	status, body := doJSON(t, http.MethodPost, notesURL+"/tasks",
		map[string]string{"title": "write e2e test"})
	if status != http.StatusCreated {
		t.Fatalf("create status = %d, want 201; body=%s", status, body)
	}
	created := decodeTask(t, body)
	if created.ID == 0 || created.Title != "write e2e test" || created.Done {
		t.Fatalf("created task = %+v, want id>0, title set, done=false", created)
	}

	// Fetch it back.
	status, body = doJSON(t, http.MethodGet, fmt.Sprintf("%s/tasks/%d", notesURL, created.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("get status = %d, want 200; body=%s", status, body)
	}
	if got := decodeTask(t, body); got.Title != "write e2e test" {
		t.Fatalf("fetched title = %q, want %q", got.Title, "write e2e test")
	}

	// Complete it (server-side transaction + audit row).
	status, body = doJSON(t, http.MethodPost, fmt.Sprintf("%s/tasks/%d/complete", notesURL, created.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("complete status = %d, want 200; body=%s", status, body)
	}
	if got := decodeTask(t, body); !got.Done {
		t.Fatalf("after complete: done=false, want true (%+v)", got)
	}

	// Patch the title; done must stick.
	status, body = doJSON(t, http.MethodPatch, fmt.Sprintf("%s/tasks/%d", notesURL, created.ID),
		map[string]string{"title": "renamed task"})
	if status != http.StatusOK {
		t.Fatalf("patch status = %d, want 200; body=%s", status, body)
	}
	if got := decodeTask(t, body); got.Title != "renamed task" || !got.Done {
		t.Fatalf("after patch = %+v, want renamed + done=true", got)
	}

	// Concurrent reads through the full stack. Goroutines must use the
	// error-returning helper and always send on errCh (see doJSONReq).
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		go func() {
			status, b, err := doJSONReq(http.MethodGet, notesURL+"/tasks", nil)
			if err != nil {
				errCh <- err
				return
			}
			if status != http.StatusOK {
				errCh <- fmt.Errorf("list status = %d, want 200; body=%s", status, b)
				return
			}
			var tasks []taskJSON
			if err := json.Unmarshal(b, &tasks); err != nil {
				errCh <- err
				return
			}
			errCh <- nil
		}()
	}
	for g := 0; g < 8; g++ {
		if err := <-errCh; err != nil {
			t.Fatalf("concurrent list: %v", err)
		}
	}

	// Concurrent volume phase: workload mode (via the notes API) and a
	// direct-driver hammer against LiteServe, running simultaneously.
	// Note this may complete/delete the task created above — the
	// restart-persistence check below therefore uses its own task,
	// created after this phase.
	runVolumePhase(t, dir, notesURL, srv.url)

	// Delete path: create, delete (204), then 404.
	status, body = doJSON(t, http.MethodPost, notesURL+"/tasks",
		map[string]string{"title": "throwaway"})
	if status != http.StatusCreated {
		t.Fatalf("create throwaway status = %d; body=%s", status, body)
	}
	throwaway := decodeTask(t, body)
	status, _ = doJSON(t, http.MethodDelete, fmt.Sprintf("%s/tasks/%d", notesURL, throwaway.ID), nil)
	if status != http.StatusNoContent {
		t.Fatalf("delete status = %d, want 204", status)
	}
	status, _ = doJSON(t, http.MethodGet, fmt.Sprintf("%s/tasks/%d", notesURL, throwaway.ID), nil)
	if status != http.StatusNotFound {
		t.Fatalf("get deleted status = %d, want 404", status)
	}

	// Dedicated persistence task, created after the volume phase.
	status, body = doJSON(t, http.MethodPost, notesURL+"/tasks",
		map[string]string{"title": "survives restart"})
	if status != http.StatusCreated {
		t.Fatalf("create persistence task status = %d; body=%s", status, body)
	}
	persisted := decodeTask(t, body)

	// Clean shutdown of both processes …
	notes.stop(t, "notes-api")
	srv.stop(t)

	// … then restart both on the same data file: the task must survive.
	srv2 := startLiteServe(t, dataPath)
	notes2, notesURL2 := startNotes(t, srv2.url)
	status, body = doJSON(t, http.MethodGet, fmt.Sprintf("%s/tasks/%d", notesURL2, persisted.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("get after restart status = %d, want 200; body=%s; logs:\n%s", status, body, srv2.p.dump())
	}
	if got := decodeTask(t, body); got.Title != "survives restart" {
		t.Fatalf("after restart = %+v, want title %q (persistence)", got, "survives restart")
	}
	notes2.stop(t, "notes-api (restarted)")
	srv2.stop(t)
}
