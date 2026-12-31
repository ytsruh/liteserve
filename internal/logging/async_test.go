package logging

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// blockingWriter blocks each Write until released. entered is signalled
// (at most once per block) when a Write starts.
type blockingWriter struct {
	entered  chan struct{}
	released chan struct{}
	once     sync.Once
	mu       sync.Mutex
	buf      bytes.Buffer
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{entered: make(chan struct{}, 1), released: make(chan struct{})}
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	select {
	case w.entered <- struct{}{}:
	default:
	}
	<-w.released
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *blockingWriter) release() { w.once.Do(func() { close(w.released) }) }

func (w *blockingWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// syncBuffer is a goroutine-safe bytes.Buffer for observing a worker
// while it is still running.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func newTestRotator(t *testing.T) (*Rotator, string) {
	t.Helper()
	dir := t.TempDir()
	r, err := NewRotator(dir, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return r, dir
}

func readTodayLog(t *testing.T, dir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, FileName(time.Now().UTC().Format(DayLayout))))
	if err != nil {
		return ""
	}
	return string(data)
}

// A blocked stdout sink must not block producers or the file worker.
func TestAsyncBlockedStdoutDoesNotStallProducersOrFile(t *testing.T) {
	rotator, dir := newTestRotator(t)
	out := newBlockingWriter()
	async := newAsync(out, rotator, 16, 16, 5*time.Second)
	defer func() {
		out.release()
		_ = async.Close()
	}()
	log := async.Logger()

	log.Info("first")
	select {
	case <-out.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("stdout worker never entered blocked write")
	}

	start := time.Now()
	log.Info("bulk-info")
	log.Warn("urgent-warn")
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("producer blocked for %v despite async queues", elapsed)
	}

	// File worker is independent: both records land while stdout is stuck.
	waitFor(t, "file to receive records while stdout blocked", func() bool {
		s := readTodayLog(t, dir)
		return strings.Contains(s, "bulk-info") && strings.Contains(s, "urgent-warn")
	})

	out.release()
	if err := async.Close(); err != nil {
		t.Fatal(err)
	}
	s := out.String()
	// Priority: urgent-warn (hi) is written before bulk-info (lo).
	urgent, bulk := strings.Index(s, "urgent-warn"), strings.Index(s, "bulk-info")
	if urgent < 0 || bulk < 0 || urgent > bulk {
		t.Fatalf("expected urgent before bulk in stdout:\n%s", s)
	}
}

// With tiny queues and a blocked stdout worker, bulk records drop (and
// are counted) while the queue drains after release.
func TestAsyncDropsBulkWhenQueueFull(t *testing.T) {
	rotator, _ := newTestRotator(t)
	out := newBlockingWriter()
	async := newAsync(out, rotator, 1, 1, 5*time.Second)
	defer func() {
		out.release()
		_ = async.Close()
	}()
	log := async.Logger()

	log.Info("blocker")
	select {
	case <-out.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("stdout worker never entered blocked write")
	}
	for i := 0; i < 20; i++ {
		log.Info("overflow")
	}
	if got := async.Stats().StdoutDroppedInfo; got == 0 {
		t.Fatal("expected bulk drops to be counted while stdout blocked")
	}

	out.release()
	if err := async.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "blocker") {
		t.Fatalf("stdout missing blocker record:\n%s", out.String())
	}
	if st := async.Stats(); st.StdoutDroppedInfo == 0 {
		t.Fatalf("stats after close = %+v, want drops recorded", st)
	}
}

// Close drains every queued record to both sinks, and logging after
// Close is a safe no-op.
func TestAsyncCloseDrains(t *testing.T) {
	rotator, dir := newTestRotator(t)
	var stdout bytes.Buffer
	async := newAsync(&stdout, rotator, 4096, 512, 10*time.Second)
	log := async.Logger()
	for i := 0; i < 100; i++ {
		log.Info("drain-me")
	}
	log.With("component", "test").Info("with-attrs")
	if err := async.Close(); err != nil {
		t.Fatal(err)
	}
	// Writes after Close must not panic.
	log.Info("too-late")
	log.Warn("too-late-warn")

	file := readTodayLog(t, dir)
	if n := strings.Count(file, "drain-me"); n != 100 {
		t.Fatalf("file drain-me records = %d, want 100", n)
	}
	if n := strings.Count(stdout.String(), "drain-me"); n != 100 {
		t.Fatalf("stdout drain-me records = %d, want 100\n%s", n, stdout.String())
	}
	for _, want := range []string{`"component":"test"`, "with-attrs"} {
		if !strings.Contains(file, want) || !strings.Contains(stdout.String(), want) {
			t.Fatalf("missing %q (file has=%v stdout has=%v)", want,
				strings.Contains(file, want), strings.Contains(stdout.String(), want))
		}
	}
	if strings.Contains(file, "too-late") {
		t.Fatalf("record logged after Close reached file:\n%s", file)
	}
}

// A permanently failing file sink is counted and reported to stdout,
// while stdout logging continues.
func TestAsyncFileWriteFailureReportedToStdout(t *testing.T) {
	dir := t.TempDir()
	rotator, err := NewRotator(dir, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Close the rotator under the async logger: every file write fails.
	if err := rotator.Close(); err != nil {
		t.Fatal(err)
	}
	var stdout syncBuffer
	async := newAsync(&stdout, rotator, 64, 64, 5*time.Second)
	log := async.Logger()
	log.Info("will-fail-file")
	log.Info("second")
	// Wait for the warning before Close: once Close starts, synthetic
	// cross-sink reports are (correctly) suppressed.
	waitFor(t, "file-failure warning on stdout", func() bool {
		return strings.Contains(stdout.String(), "log file write failed")
	})
	if err := async.Close(); err != nil {
		t.Fatal(err)
	}
	if st := async.Stats(); st.FileWriteErrors == 0 {
		t.Fatalf("stats = %+v, want file write errors counted", st)
	}
	s := stdout.String()
	if !strings.Contains(s, "will-fail-file") || !strings.Contains(s, "second") {
		t.Fatalf("stdout should still receive records:\n%s", s)
	}
	if !strings.Contains(s, "log file write failed") {
		t.Fatalf("stdout missing file-failure warning:\n%s", s)
	}
}

func TestWriteDayRoutesToRecordDay(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)}
	var rotated []string
	var mu sync.Mutex
	r, err := NewRotator(dir, clock.now, func(closedPath string) {
		mu.Lock()
		rotated = append(rotated, filepath.Base(closedPath))
		mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	// Backlog drain: day5 record processed, then an older day2 record.
	if _, err := r.WriteDay("2026-01-05", []byte("day5\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.WriteDay("2026-01-02", []byte("day2-late\n")); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	day5, err := os.ReadFile(filepath.Join(dir, "liteserve-2026-01-05.log"))
	if err != nil {
		t.Fatal(err)
	}
	day2, err := os.ReadFile(filepath.Join(dir, "liteserve-2026-01-02.log"))
	if err != nil {
		t.Fatal(err)
	}
	if string(day5) != "day5\n" || string(day2) != "day2-late\n" {
		t.Fatalf("day5=%q day2=%q", day5, day2)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(rotated) != 2 || rotated[0] != "liteserve-2026-01-02.log" || rotated[1] != "liteserve-2026-01-05.log" {
		t.Fatalf("rotated = %v", rotated)
	}
}

// After a failed rollover open, the rotator must retry opening instead
// of dereferencing a nil file when the old day is written again.
func TestWriteDayRetriesOpenAfterFailure(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)}
	r, err := NewRotator(dir, clock.now, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Write([]byte("before\n")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	if _, err := r.WriteDay("2026-01-03", []byte("blocked\n")); err == nil {
		t.Fatal("expected open failure with read-only log dir")
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := r.WriteDay("2026-01-02", []byte("after\n")); err != nil {
		t.Fatalf("retry write to old day: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "liteserve-2026-01-02.log"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "before\nafter\n" {
		t.Fatalf("day file = %q", data)
	}
}
