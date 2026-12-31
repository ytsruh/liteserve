// Package logging provides the server's global logger: JSON slog records
// fanned out to stdout and to a daily-rotating log file (UTC calendar day),
// so platform log collectors keep working unchanged while a durable local
// copy accumulates beside the database for later S3 upload.
package logging

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const dayLayout = "2006-01-02"

// DayLayout is the filename date layout for daily log files.
const DayLayout = dayLayout

// DirFor returns the log directory for a database path:
// <dir(data-path)>/logs, so the DB, its WAL sidecars, snapshots' temp
// files and the logs all live together (e.g. data/liteserve.db-wal and
// data/logs/liteserve-YYYY-MM-DD.log).
func DirFor(dataPath string) string {
	if abs, err := filepath.Abs(dataPath); err == nil {
		dataPath = abs
	}
	return filepath.Join(filepath.Dir(dataPath), "logs")
}

// FileName returns the log filename for a day stamp (DayLayout).
func FileName(day string) string { return "liteserve-" + day + ".log" }

// MarkerPath is the sidecar written beside a log file after it has been
// successfully uploaded to S3.
func MarkerPath(logPath string) string { return logPath + ".uploaded" }

// MarkUploaded records that logPath has been uploaded.
func MarkUploaded(logPath string) error {
	return os.WriteFile(MarkerPath(logPath), nil, 0o600)
}

// ParseDay extracts the UTC day encoded in a log filename.
func ParseDay(logPath string) (time.Time, bool) {
	base := filepath.Base(logPath)
	if len(base) < len("liteserve-.log") {
		return time.Time{}, false
	}
	day := base[len("liteserve-") : len(base)-len(".log")]
	t, err := time.Parse(dayLayout, day)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// PendingLogs lists closed-day log files in dir (dated before today, UTC)
// that have no upload marker, oldest first.
func PendingLogs(dir string, now time.Time) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	today := now.UTC().Truncate(24 * time.Hour)
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		p := filepath.Join(dir, e.Name())
		day, ok := ParseDay(p)
		if !ok || !day.Before(today) {
			continue
		}
		if _, err := os.Stat(MarkerPath(p)); err == nil {
			continue
		}
		out = append(out, p)
	}
	sort.Strings(out)
	return out, nil
}

// Prune deletes log files (and their upload markers) whose filename day
// is older than the retention window: the last retentionDays days
// including today are kept. retentionDays <= 0 disables pruning.
// Deletion does not depend on upload state — a file that was never
// uploaded to S3 is deleted too, and counted in deletedUnuploaded so
// the caller can warn about the loss. today's file is never deleted
// (retentionDays >= 1 keeps at least today).
func Prune(dir string, now time.Time, retentionDays int) (deleted, deletedUnuploaded int, err error) {
	if retentionDays <= 0 {
		return 0, 0, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0, err
	}
	n := now.UTC()
	today := time.Date(n.Year(), n.Month(), n.Day(), 0, 0, 0, 0, time.UTC)
	cutoff := today.AddDate(0, 0, -(retentionDays - 1))
	var firstErr error
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		p := filepath.Join(dir, e.Name())
		day, ok := ParseDay(p)
		if !ok || !day.Before(cutoff) {
			continue
		}
		_, statErr := os.Stat(MarkerPath(p))
		if rerr := os.Remove(p); rerr != nil {
			if firstErr == nil {
				firstErr = rerr
			}
			continue
		}
		if rerr := os.Remove(MarkerPath(p)); rerr != nil && !os.IsNotExist(rerr) && firstErr == nil {
			firstErr = rerr
		}
		deleted++
		if statErr != nil {
			deletedUnuploaded++
		}
	}
	return deleted, deletedUnuploaded, firstErr
}

// Rotator is a concurrency-safe writer that appends to one file per UTC
// day, rolling over lazily on the first write of a new day. Writes are
// unbuffered: a crash loses at most the in-flight record. onRotate, if
// set, is called with the just-closed file's path after the lock is
// released (it must not block; the caller queues uploads from it).
type Rotator struct {
	dir      string
	now      func() time.Time
	onRotate func(closedPath string)

	mu     sync.Mutex
	file   *os.File
	day    string
	closed bool
}

// NewRotator creates dir (0755) and opens today's file (0600), so an
// unwritable log directory fails at construction. now may be nil
// (time.Now).
func NewRotator(dir string, now func() time.Time, onRotate func(closedPath string)) (*Rotator, error) {
	if now == nil {
		now = time.Now
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create log dir: %w", err)
	}
	r := &Rotator{dir: dir, now: now, onRotate: onRotate}
	if err := r.openLocked(now().UTC().Format(dayLayout)); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Rotator) openLocked(day string) error {
	f, err := os.OpenFile(filepath.Join(r.dir, FileName(day)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("open log file: %w", err)
	}
	r.file = f
	r.day = day
	return nil
}

// Write appends p to today's (UTC) file, rolling over first if the day
// has changed.
func (r *Rotator) Write(p []byte) (int, error) {
	return r.WriteDay(r.now().UTC().Format(dayLayout), p)
}

// WriteDay appends p to the file for the given day stamp (DayLayout),
// rolling over if needed. The async logger uses it so records queued
// before midnight still land in their own day's file when a backlog
// drains after midnight. Day stamps may arrive out of order under
// clock skew; the target day's file is simply appended to.
func (r *Rotator) WriteDay(day string, p []byte) (int, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, os.ErrClosed
	}
	var rotated string
	if r.file == nil || day != r.day {
		if r.file != nil {
			rotated = filepath.Join(r.dir, FileName(r.day))
			_ = r.file.Sync()
			_ = r.file.Close()
			r.file = nil
		}
		if err := r.openLocked(day); err != nil {
			r.mu.Unlock()
			r.notify(rotated)
			return 0, err
		}
	}
	n, err := r.file.Write(p)
	r.mu.Unlock()
	r.notify(rotated)
	return n, err
}

func (r *Rotator) notify(closedPath string) {
	if closedPath != "" && r.onRotate != nil {
		r.onRotate(closedPath)
	}
}

// Close syncs and closes the current file. It is idempotent.
func (r *Rotator) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	if r.file == nil {
		return nil
	}
	syncErr := r.file.Sync()
	closeErr := r.file.Close()
	r.file = nil
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// New returns the global server logger: identical JSON records (Info and
// above) go to stdout (platform collector) and to fileW (the Rotator).
// A failing sink never suppresses the other.
func New(stdout io.Writer, fileW io.Writer) *slog.Logger {
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	return slog.New(&fanoutHandler{handlers: []slog.Handler{
		slog.NewJSONHandler(stdout, opts),
		slog.NewJSONHandler(fileW, opts),
	}})
}

type fanoutHandler struct {
	handlers []slog.Handler
}

func (h *fanoutHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelInfo
}

func (h *fanoutHandler) Handle(ctx context.Context, record slog.Record) error {
	var first error
	for _, child := range h.handlers {
		if err := child.Handle(ctx, record); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (h *fanoutHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	hs := make([]slog.Handler, len(h.handlers))
	for i, child := range h.handlers {
		hs[i] = child.WithAttrs(attrs)
	}
	return &fanoutHandler{handlers: hs}
}

func (h *fanoutHandler) WithGroup(name string) slog.Handler {
	hs := make([]slog.Handler, len(h.handlers))
	for i, child := range h.handlers {
		hs[i] = child.WithGroup(name)
	}
	return &fanoutHandler{handlers: hs}
}
