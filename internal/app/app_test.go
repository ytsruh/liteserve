package app

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

func clearS3Env(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"LITESERVE_TOKEN", "LITESERVE_S3_BUCKET", "LITESERVE_S3_ENDPOINT",
		"LITESERVE_S3_ACCESS_KEY", "LITESERVE_S3_SECRET_ACCESS_KEY",
		"STORAGE_ACCESS_KEY", "STORAGE_SECRET_ACCESS_KEY", "PORT",
	} {
		t.Setenv(k, "")
	}
}

func TestHelpAndUnknownCommand(t *testing.T) {
	clearS3Env(t)
	var out, errb bytes.Buffer
	if code := Run([]string{"--help"}, &out, &errb); code != 0 {
		t.Fatalf("help exit = %d, want 0", code)
	}
	out.Reset()
	errb.Reset()
	if code := Run([]string{"frobnicate"}, &out, &errb); code != 2 {
		t.Fatalf("unknown command exit = %d, want 2", code)
	}
}

func TestPositionalArgsRejected(t *testing.T) {
	clearS3Env(t)
	for _, args := range [][]string{
		{"serve", "junk"},
		{"backup", "junk"},
		{"restore", "junk"},
		{"healthcheck", "junk"},
	} {
		var out, errb bytes.Buffer
		if code := Run(args, &out, &errb); code != 2 {
			t.Fatalf("%v: exit = %d, want 2 (stderr %q)", args, code, errb.String())
		}
		if !bytes.Contains(errb.Bytes(), []byte("unexpected argument")) {
			t.Fatalf("%v: stderr = %q, want unexpected-argument error", args, errb.String())
		}
	}
}

func TestSubcommandHelpExitsZero(t *testing.T) {
	clearS3Env(t)
	for _, args := range [][]string{{"serve", "-h"}, {"restore", "-h"}, {"backup", "--help"}} {
		var out, errb bytes.Buffer
		if code := Run(args, &out, &errb); code != 0 {
			t.Fatalf("%v: exit = %d, want 0", args, code)
		}
	}
}

func TestServeRequiresToken(t *testing.T) {
	clearS3Env(t)
	var out, errb bytes.Buffer
	if code := Run([]string{"serve"}, &out, &errb); code != 2 {
		t.Fatalf("serve without token exit = %d, want 2", code)
	}
}

func TestBackupRestoreRequireS3(t *testing.T) {
	clearS3Env(t)
	var out, errb bytes.Buffer
	if code := Run([]string{"backup"}, &out, &errb); code != 2 {
		t.Fatalf("backup without S3 exit = %d, want 2", code)
	}
	out.Reset()
	errb.Reset()
	if code := Run([]string{"restore", "--latest"}, &out, &errb); code != 2 {
		t.Fatalf("restore without S3 exit = %d, want 2", code)
	}
	errb.Reset()
	if code := Run([]string{"restore", "--latest", "--object", "backups/x.db.gz"}, &out, &errb); code != 2 {
		t.Fatalf("restore --latest --object exit = %d, want 2", code)
	}
	if !bytes.Contains(errb.Bytes(), []byte("mutually exclusive")) {
		t.Fatalf("restore --latest --object stderr = %q, want mutual-exclusion error", errb.String())
	}
}

func TestBackupRefusesMissingDatabase(t *testing.T) {
	clearS3Env(t)
	t.Setenv("LITESERVE_S3_BUCKET", "bkt")
	t.Setenv("LITESERVE_S3_ACCESS_KEY", "AKID")
	t.Setenv("LITESERVE_S3_SECRET_ACCESS_KEY", "shh")
	path := filepath.Join(t.TempDir(), "missing.db")
	var out, errb bytes.Buffer
	if code := Run([]string{"backup", "--data-path", path}, &out, &errb); code != 2 {
		t.Fatalf("backup on missing database exit = %d, want 2 (stderr %q)", code, errb.String())
	}
	if !bytes.Contains(errb.Bytes(), []byte("does not exist")) {
		t.Fatalf("stderr = %q, want explains refusal", errb.String())
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("backup must not create the database file (stat err = %v)", err)
	}
}

func TestHealthcheckAgainstServer(t *testing.T) {
	clearS3Env(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, `{"status":"ok"}`)
	}))
	defer srv.Close()
	var out, errb bytes.Buffer
	if code := Run([]string{"healthcheck", "--url", srv.URL + "/healthz"}, &out, &errb); code != 0 {
		t.Fatalf("healthcheck exit = %d (%s), want 0", code, errb.String())
	}
}

type putRecorder struct {
	mu sync.Mutex
	n  int
}

func (p *putRecorder) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			io.Copy(io.Discard, r.Body)
			p.mu.Lock()
			p.n++
			p.mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}
}

func (p *putRecorder) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.n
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

// TestBackupOnShutdown starts the real server against a fake S3, sends
// SIGTERM, and asserts the final snapshot was uploaded. The hourly timer
// is disabled so only the shutdown path can produce the object.
func TestBackupOnShutdown(t *testing.T) {
	clearS3Env(t)
	rec := &putRecorder{}
	fakeS3 := httptest.NewServer(rec.handler())
	defer fakeS3.Close()

	addr := freeAddr(t)
	args := []string{
		"serve",
		"--addr", addr,
		"--data-path", filepath.Join(t.TempDir(), "shutdown.db"),
		"--token", "test-token",
		"--backup-interval", "0",
		"--s3-bucket", "testbucket",
		"--s3-endpoint", fakeS3.URL,
		"--s3-access-key", "AKID",
		"--s3-secret-access-key", "secret",
		"--s3-force-path-style",
	}
	done := make(chan int, 1)
	go func() {
		var out, errb bytes.Buffer
		done <- Run(args, &out, &errb)
	}()

	// Wait until the server answers health checks (signal handler is
	// registered by then), then terminate it.
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := http.Get("http://" + addr + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("server did not become healthy")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit = %d, want 0", code)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not exit after SIGTERM")
	}
	if n := rec.count(); n != 1 {
		t.Fatalf("fake S3 PUTs = %d, want exactly 1 (backup on shutdown)", n)
	}
}

// TestServeStartsWithoutS3Credentials: a bucket configured without
// credentials must not stop the server — it starts, logs that backups are
// unavailable, and reports backups disabled.
func TestServeStartsWithoutS3Credentials(t *testing.T) {
	clearS3Env(t)
	addr := freeAddr(t)
	args := []string{
		"serve",
		"--addr", addr,
		"--data-path", filepath.Join(t.TempDir(), "nocreds.db"),
		"--token", "test-token",
		"--s3-bucket", "testbucket",
	}
	var out, errb bytes.Buffer
	done := make(chan int, 1)
	go func() { done <- Run(args, &out, &errb) }()

	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := http.Get("http://" + addr + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("server did not become healthy without S3 credentials")
		}
		time.Sleep(50 * time.Millisecond)
	}

	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/admin/backup", nil)
	req.Header.Set("Authorization", "Bearer test-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("POST /admin/backup = %d, want 503 (backups disabled)", resp.StatusCode)
	}

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit = %d, want 0 (stderr %q)", code, errb.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not exit after SIGTERM")
	}
	if !bytes.Contains(out.Bytes(), []byte("s3 backups not available")) {
		t.Fatalf("startup log should say backups are not available, got:\n%s", out.String())
	}
}

// startServeAsync runs serve in a goroutine and polls until healthy,
// returning the exit-code channel and the output buffers.
func startServeAsync(t *testing.T, args []string, addr string) (chan int, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	var out, errb bytes.Buffer
	done := make(chan int, 1)
	go func() { done <- Run(args, &out, &errb) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := http.Get("http://" + addr + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return done, &out, &errb
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("server did not become healthy")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func terminateServe(t *testing.T, done chan int) {
	t.Helper()
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit = %d, want 0", code)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not exit after SIGTERM")
	}
}

// TestServeWritesDailyLogFile: serve must mirror its JSON logs to
// <data dir>/logs/liteserve-<UTC date>.log beside the database.
func TestServeWritesDailyLogFile(t *testing.T) {
	clearS3Env(t)
	dir := t.TempDir()
	addr := freeAddr(t)
	done, out, _ := startServeAsync(t, []string{
		"serve",
		"--addr", addr,
		"--data-path", filepath.Join(dir, "data", "file.db"),
		"--token", "test-token",
	}, addr)
	terminateServe(t, done)

	logPath := filepath.Join(dir, "data", "logs",
		"liteserve-"+time.Now().UTC().Format("2006-01-02")+".log")
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("daily log file: %v", err)
	}
	for _, want := range []string{`"msg":"liteserve serving"`, `"msg":"http"`} {
		if !bytes.Contains(data, []byte(want)) {
			t.Fatalf("log file missing %s:\n%s", want, data)
		}
	}
	if !bytes.Contains(out.Bytes(), []byte("liteserve serving")) {
		t.Fatalf("stdout missing serving line:\n%s", out.String())
	}
}

// TestServeFailsWhenLogDirUnwritable: a regular file where the logs dir
// belongs is a config error (exit 2) before serving starts.
func TestServeFailsWhenLogDirUnwritable(t *testing.T) {
	clearS3Env(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "logs"), []byte("blocker"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	code := Run([]string{
		"serve",
		"--addr", freeAddr(t),
		"--data-path", filepath.Join(dir, "file.db"),
		"--token", "test-token",
	}, &out, &errb)
	if code != 2 {
		t.Fatalf("serve exit = %d, want 2 (stderr %q)", code, errb.String())
	}
	if !bytes.Contains(errb.Bytes(), []byte("logging:")) {
		t.Fatalf("stderr = %q, want logging: prefix", errb.String())
	}
}

// TestServeUploadsPendingLogsOnStartup: a closed-day log file left
// beside the database from a previous run is uploaded by the startup
// sweep and marked, without waiting for a rotation.
func TestServeUploadsPendingLogsOnStartup(t *testing.T) {
	clearS3Env(t)
	rec := &putRecorder{}
	fakeS3 := httptest.NewServer(rec.handler())
	defer fakeS3.Close()

	dir := t.TempDir()
	logDir := filepath.Join(dir, "logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	yesterday := time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")
	oldLog := filepath.Join(logDir, "liteserve-"+yesterday+".log")
	if err := os.WriteFile(oldLog, []byte("{\"msg\":\"old\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	addr := freeAddr(t)
	done, _, _ := startServeAsync(t, []string{
		"serve",
		"--addr", addr,
		"--data-path", filepath.Join(dir, "file.db"),
		"--token", "test-token",
		"--backup-interval", "0",
		"--s3-bucket", "testbucket",
		"--s3-endpoint", fakeS3.URL,
		"--s3-access-key", "AKID",
		"--s3-secret-access-key", "secret",
		"--s3-force-path-style",
	}, addr)

	// The sweep is asynchronous; wait for the upload marker.
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(oldLog + ".uploaded"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("pending log was not uploaded and marked at startup")
		}
		time.Sleep(50 * time.Millisecond)
	}
	terminateServe(t, done)
	// One log PUT at startup sweep + one DB backup PUT on shutdown.
	if n := rec.count(); n != 2 {
		t.Fatalf("fake S3 PUTs = %d, want 2 (log sweep + shutdown backup)", n)
	}
}

func seedLogFile(t *testing.T, dir, day string, uploaded bool) string {
	t.Helper()
	p := filepath.Join(dir, "liteserve-"+day+".log")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("{\"msg\":\"seed\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if uploaded {
		if err := os.WriteFile(p+".uploaded", nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return p
}

func waitForFileGone(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("old log file %s was not pruned", path)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestServePrunesOldLogs: with the default 30-day retention, files older
// than the window are deleted at startup (after the upload sweep), while
// recent files are kept.
func TestServePrunesOldLogs(t *testing.T) {
	clearS3Env(t)
	rec := &putRecorder{}
	fakeS3 := httptest.NewServer(rec.handler())
	defer fakeS3.Close()

	dir := t.TempDir()
	day := func(daysAgo int) string {
		return time.Now().UTC().AddDate(0, 0, -daysAgo).Format("2006-01-02")
	}
	oldUploaded := seedLogFile(t, filepath.Join(dir, "logs"), day(40), true)
	oldUnuploaded := seedLogFile(t, filepath.Join(dir, "logs"), day(35), false)
	recent := seedLogFile(t, filepath.Join(dir, "logs"), day(2), false)

	addr := freeAddr(t)
	done, out, _ := startServeAsync(t, []string{
		"serve",
		"--addr", addr,
		"--data-path", filepath.Join(dir, "file.db"),
		"--token", "test-token",
		"--backup-interval", "0",
		"--s3-bucket", "testbucket",
		"--s3-endpoint", fakeS3.URL,
		"--s3-access-key", "AKID",
		"--s3-secret-access-key", "secret",
		"--s3-force-path-style",
	}, addr)
	waitForFileGone(t, oldUploaded)
	waitForFileGone(t, oldUnuploaded)
	if _, err := os.Stat(recent); err != nil {
		t.Fatalf("recent log file must be kept: %v", err)
	}
	terminateServe(t, done)
	if !bytes.Contains(out.Bytes(), []byte("pruned old log files")) {
		t.Fatalf("stdout missing prune log:\n%s", out.String())
	}
	// Sweep uploads the two pending files (35d unuploaded + 2d), then the
	// shutdown DB backup: 3 PUTs total.
	if n := rec.count(); n != 3 {
		t.Fatalf("fake S3 PUTs = %d, want 3 (2 log sweep + shutdown backup)", n)
	}
}

// TestServePrunesOldLogsWithoutS3: retention pruning also runs when S3
// is disabled (no uploads happen), deleting never-uploaded old files.
func TestServePrunesOldLogsWithoutS3(t *testing.T) {
	clearS3Env(t)
	dir := t.TempDir()
	day := func(daysAgo int) string {
		return time.Now().UTC().AddDate(0, 0, -daysAgo).Format("2006-01-02")
	}
	old := seedLogFile(t, filepath.Join(dir, "logs"), day(45), false)
	recent := seedLogFile(t, filepath.Join(dir, "logs"), day(3), false)

	addr := freeAddr(t)
	done, out, _ := startServeAsync(t, []string{
		"serve",
		"--addr", addr,
		"--data-path", filepath.Join(dir, "file.db"),
		"--token", "test-token",
		"--log-retention-days", "30",
	}, addr)
	waitForFileGone(t, old)
	if _, err := os.Stat(recent); err != nil {
		t.Fatalf("recent log file must be kept: %v", err)
	}
	terminateServe(t, done)
	if !bytes.Contains(out.Bytes(), []byte("never uploaded")) {
		t.Fatalf("stdout should warn about pruning never-uploaded logs:\n%s", out.String())
	}
}
