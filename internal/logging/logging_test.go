package logging

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func TestRotatorRollsOverAtMidnight(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 2, 23, 59, 0, 0, time.UTC)}
	var rotatedMu sync.Mutex
	var rotated []string
	r, err := NewRotator(dir, clock.now, func(closedPath string) {
		rotatedMu.Lock()
		rotated = append(rotated, closedPath)
		rotatedMu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Write([]byte("day-one\n")); err != nil {
		t.Fatal(err)
	}
	clock.set(time.Date(2026, 1, 3, 0, 1, 0, 0, time.UTC))
	if _, err := r.Write([]byte("day-two\n")); err != nil {
		t.Fatal(err)
	}
	// Same-day writes keep appending to the new file.
	if _, err := r.Write([]byte("day-two-more\n")); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	// Idempotent close.
	if err := r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := r.Write([]byte("late\n")); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("write after close err = %v, want os.ErrClosed", err)
	}

	day1, err := os.ReadFile(filepath.Join(dir, "liteserve-2026-01-02.log"))
	if err != nil {
		t.Fatal(err)
	}
	if string(day1) != "day-one\n" {
		t.Fatalf("day1 file = %q, want %q", day1, "day-one\n")
	}
	day2, err := os.ReadFile(filepath.Join(dir, "liteserve-2026-01-03.log"))
	if err != nil {
		t.Fatal(err)
	}
	if string(day2) != "day-two\nday-two-more\n" {
		t.Fatalf("day2 file = %q", day2)
	}
	rotatedMu.Lock()
	defer rotatedMu.Unlock()
	if len(rotated) != 1 || rotated[0] != filepath.Join(dir, "liteserve-2026-01-02.log") {
		t.Fatalf("onRotate called with %v, want the closed day-one file", rotated)
	}
}

func TestRotatorConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	r, err := NewRotator(dir, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	log := New(io.Discard, r)
	const goroutines, per = 8, 50
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				log.Info("x")
			}
		}()
	}
	wg.Wait()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	today := time.Now().UTC().Format(DayLayout)
	data, err := os.ReadFile(filepath.Join(dir, FileName(today)))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Count(strings.TrimRight(string(data), "\n"), "\n") + 1
	if lines != goroutines*per {
		t.Fatalf("log lines = %d, want %d", lines, goroutines*per)
	}
}

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, errors.New("boom") }

func TestFanoutWritesBothSinks(t *testing.T) {
	var stdout, file bytes.Buffer
	New(&stdout, &file).Info("hello", "k", "v")
	if !strings.Contains(stdout.String(), `"msg":"hello"`) {
		t.Fatalf("stdout = %q", stdout.String())
	}
	if stdout.String() != file.String() {
		t.Fatalf("sinks differ:\nstdout %q\nfile   %q", stdout.String(), file.String())
	}
}

func TestFanoutFileErrorDoesNotBlockStdout(t *testing.T) {
	var stdout bytes.Buffer
	// Failing file sink first in the fan-out order must not lose stdout.
	New(&stdout, errWriter{}).Info("hello")
	if !strings.Contains(stdout.String(), `"msg":"hello"`) {
		t.Fatalf("stdout = %q, want the record despite file failure", stdout.String())
	}
}

func TestDirFor(t *testing.T) {
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]string{
		"liteserve.db":                    filepath.Join(cwd, "logs"),
		"data/liteserve.db":               filepath.Join(cwd, "data", "logs"),
		"/var/lib/liteserve/liteserve.db": "/var/lib/liteserve/logs",
	}
	for dataPath, want := range cases {
		if got := DirFor(dataPath); got != want {
			t.Fatalf("DirFor(%q) = %q, want %q", dataPath, got, want)
		}
	}
}

func TestPendingLogs(t *testing.T) {
	dir := t.TempDir()
	write := func(name string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("x\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	yesterday := write("liteserve-2026-01-02.log")
	write("liteserve-2026-01-03.log") // today: still open, excluded
	write("liteserve-2026-01-01.log") // uploaded already
	if err := MarkUploaded(filepath.Join(dir, "liteserve-2026-01-01.log")); err != nil {
		t.Fatal(err)
	}
	write("liteserve-2999-01-01.log") // future
	write("notes.txt")
	write(".liteserve-log-123.log.gz")

	pending, err := PendingLogs(dir, time.Date(2026, 1, 3, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0] != yesterday {
		t.Fatalf("pending = %v, want [%s]", pending, yesterday)
	}
}

func TestPrune(t *testing.T) {
	dir := t.TempDir()
	write := func(name string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("x\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	now := time.Date(2026, 1, 31, 12, 0, 0, 0, time.UTC)
	// Retention 30 incl. today: keep >= 2026-01-02.
	keptBoundary := write("liteserve-2026-01-02.log")
	keptToday := write("liteserve-2026-01-31.log")
	keptFuture := write("liteserve-2026-02-15.log")
	keptOther := write("notes.txt")
	goneUploaded := write("liteserve-2026-01-01.log")
	if err := MarkUploaded(goneUploaded); err != nil {
		t.Fatal(err)
	}
	goneUnuploaded := write("liteserve-2025-12-20.log")

	deleted, unuploaded, err := Prune(dir, now, 30)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 2 || unuploaded != 1 {
		t.Fatalf("deleted=%d unuploaded=%d, want 2/1", deleted, unuploaded)
	}
	for _, gone := range []string{goneUploaded, goneUploaded + ".uploaded", goneUnuploaded} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("%s should be deleted (stat err=%v)", gone, err)
		}
	}
	for _, kept := range []string{keptBoundary, keptToday, keptFuture, keptOther} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("%s should be kept: %v", kept, err)
		}
	}
}

func TestPruneRetentionOneAndZero(t *testing.T) {
	dir := t.TempDir()
	write := func(name string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("x\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	now := time.Date(2026, 1, 31, 12, 0, 0, 0, time.UTC)
	today := write("liteserve-2026-01-31.log")
	yesterday := write("liteserve-2026-01-30.log")

	// 0 disables pruning entirely.
	if d, u, err := Prune(dir, now, 0); err != nil || d != 0 || u != 0 {
		t.Fatalf("retention 0: deleted=%d unuploaded=%d err=%v, want no-op", d, u, err)
	}
	// 1 keeps only today.
	if d, u, err := Prune(dir, now, 1); err != nil || d != 1 || u != 1 {
		t.Fatalf("retention 1: deleted=%d unuploaded=%d err=%v, want 1/1", d, u, err)
	}
	if _, err := os.Stat(yesterday); !os.IsNotExist(err) {
		t.Fatal("yesterday should be pruned at retention 1")
	}
	if _, err := os.Stat(today); err != nil {
		t.Fatalf("today must be kept: %v", err)
	}
}

func TestNewRotatorFailsOnUnwritableDir(t *testing.T) {
	// A regular file where the log dir should be makes MkdirAll fail.
	blocker := filepath.Join(t.TempDir(), "logs")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewRotator(blocker, nil, nil); err == nil {
		t.Fatal("expected construction to fail when log dir cannot be created")
	}
}
