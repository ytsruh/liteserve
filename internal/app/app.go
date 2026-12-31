// Package app implements the liteserve command-line interface: subcommand
// dispatch (serve, backup, restore, healthcheck) and process lifecycle.
package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ytsruh/liteserve/internal/backup"
	"github.com/ytsruh/liteserve/internal/config"
	"github.com/ytsruh/liteserve/internal/httpapi"
	"github.com/ytsruh/liteserve/internal/logging"
	"github.com/ytsruh/liteserve/internal/store"
)

const usage = `liteserve — single-node SQLite server (HTTP, WAL, S3 backups)

Usage:
  liteserve serve      start the HTTP server (default)
  liteserve backup     take one S3 backup now
  liteserve restore    restore a backup from S3 (--latest or --object KEY)
  liteserve healthcheck  check GET /healthz on the running server

Configuration comes from LITESERVE_* environment variables and may be
overridden with flags. Run any subcommand with -h for its flags.

WARNING: the server speaks plain HTTP only (no TLS). Run it behind a
TLS-terminating platform/proxy (e.g. Railway) or on a private network.
`

// Run executes the CLI and returns a process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	cmd := "serve"
	rest := args
	if len(args) > 0 {
		switch args[0] {
		case "serve", "backup", "restore", "healthcheck":
			cmd = args[0]
			rest = args[1:]
		case "-h", "--help", "help":
			fmt.Fprint(stdout, usage)
			return 0
		default:
			if !strings.HasPrefix(args[0], "-") {
				fmt.Fprintf(stderr, "unknown command %q\n\n%s", args[0], usage)
				return 2
			}
		}
	}
	switch cmd {
	case "backup":
		return runBackup(rest, stdout, stderr)
	case "restore":
		return runRestore(rest, stdout, stderr)
	case "healthcheck":
		return runHealthcheck(rest, stdout, stderr)
	default:
		return runServe(rest, stdout, stderr)
	}
}

func loadConfig(fs *flag.FlagSet) (*config.Config, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}
	cfg.RegisterFlags(fs)
	return cfg, nil
}

// parseCmdFlags parses flags and rejects leftover positional arguments
// (which flag.Parse would otherwise silently ignore). ok=false means the
// caller should return the given exit code (-h prints help and exits 0).
func parseCmdFlags(fs *flag.FlagSet, args []string, stderr io.Writer) (code int, ok bool) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, false
		}
		return 2, false
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "%s: unexpected argument %q\n", fs.Name(), fs.Arg(0))
		return 2, false
	}
	return 0, true
}

// uploadLogFile uploads one closed daily log file and marks it uploaded.
// Failures are logged and swallowed: log backup must never affect serving
// or process exit. Unmarked files are retried by the next startup sweep.
func uploadLogFile(client *backup.Client, logPath string, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	key, err := backup.UploadLogFile(ctx, client, logPath)
	if err != nil {
		log.Warn("log upload failed", "path", logPath, "error", err)
		return
	}
	if err := logging.MarkUploaded(logPath); err != nil {
		log.Warn("mark log file uploaded", "path", logPath, "error", err)
		return
	}
	log.Info("log upload complete", "object", key)
}

// pruneLogs deletes local log files past the retention window (see
// logging.Prune). Deletions of never-uploaded files are warned about:
// with retention deleting regardless of upload state, that is the only
// notice that those days exist only in the stdout stream.
func pruneLogs(logDir string, retentionDays int, log *slog.Logger) {
	deleted, unuploaded, err := logging.Prune(logDir, time.Now(), retentionDays)
	if deleted > 0 {
		log.Info("pruned old log files", "deleted", deleted, "deleted_unuploaded", unuploaded)
	}
	if unuploaded > 0 {
		log.Warn("pruned log files that were never uploaded to s3", "deleted_unuploaded", unuploaded)
	}
	if err != nil {
		log.Warn("prune old log files", "error", err)
	}
}

// runLogMaintenance drains rotated (closed) log files: upload first (if
// an S3 client is configured), then prune past-retention files. Running
// prune only after the upload attempt avoids deleting a just-rotated
// file out from under its upload. It runs whether or not S3 is enabled
// so retention pruning happens daily even with backups disabled.
func runLogMaintenance(ctx context.Context, rotated <-chan string, client *backup.Client, logDir string, retentionDays int, log *slog.Logger) {
	for {
		select {
		case <-ctx.Done():
			return
		case logPath := <-rotated:
			if client != nil {
				uploadLogFile(client, logPath, log)
			}
			pruneLogs(logDir, retentionDays, log)
		}
	}
}

// sweepPendingLogs uploads closed-day log files left unmarked by a
// previous process (down at rotation, killed mid-upload, S3 previously
// disabled), then prunes past-retention files. It runs in its own
// goroutine so startup is not blocked on potentially large files.
func sweepPendingLogs(logDir string, client *backup.Client, retentionDays int, log *slog.Logger) {
	pending, err := logging.PendingLogs(logDir, time.Now())
	if err != nil {
		log.Warn("log upload sweep", "error", err)
	} else {
		for _, logPath := range pending {
			uploadLogFile(client, logPath, log)
		}
	}
	pruneLogs(logDir, retentionDays, log)
}

func newS3Client(cfg *config.Config) (*backup.Client, error) {
	if cfg.S3Bucket == "" {
		return nil, nil
	}
	return backup.NewClient(backup.ClientConfig{
		Bucket:          cfg.S3Bucket,
		Region:          cfg.S3Region,
		Endpoint:        cfg.S3Endpoint,
		AccessKey:       cfg.S3AccessKey,
		SecretAccessKey: cfg.S3SecretAccessKey,
		ForcePathStyle:  cfg.S3ForcePathStyle,
	})
}

func runServe(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg, err := loadConfig(fs)
	if err != nil {
		fmt.Fprintln(stderr, "config:", err)
		return 2
	}
	if code, ok := parseCmdFlags(fs, args, stderr); !ok {
		return code
	}
	if err := cfg.Validate(true, false); err != nil {
		fmt.Fprintln(stderr, "config:", err)
		return 2
	}
	// Global logger for the server process: JSON to stdout and to a daily
	// log file beside the database (<data dir>/logs/). File logging is
	// always on for serve; an unwritable log dir is a fatal config error
	// (before the database is touched). Closed days are queued for S3
	// upload; the queue is dropped-if-full because the startup sweep
	// recovers any missed file on the next run.
	logDir := logging.DirFor(cfg.DataPath)
	rotated := make(chan string, 16)
	rotator, err := logging.NewRotator(logDir, time.Now, func(closedPath string) {
		select {
		case rotated <- closedPath:
		default:
		}
	})
	if err != nil {
		fmt.Fprintln(stderr, "logging:", err)
		return 2
	}
	// Async fan-out: producers enqueue, per-sink workers write. Close
	// drains both queues (bounded) and closes the rotator; registered
	// early so it runs last, after the final-backup log lines.
	asyncLog := logging.NewAsync(stdout, rotator)
	defer asyncLog.Close()
	log := asyncLog.Logger()

	// First signal cancels ctx (graceful drain + shutdown backup). A
	// second signal exits immediately instead of being ignored while a
	// long final backup runs.
	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer func() {
		signal.Stop(sigCh)
		cancel()
	}()
	go func() {
		<-sigCh
		cancel()
		<-sigCh
		// Bypass the async logger queue: by design we may exit before a
		// queued record drains, and this line must not be lost to that.
		fmt.Fprintln(stderr, "second termination signal received; exiting immediately")
		os.Exit(1)
	}()

	st, err := store.Open(ctx, cfg.DataPath, cfg.Synchronous)
	if err != nil {
		log.Error("open database", "error", err)
		return 1
	}
	defer st.Close()

	s3Client, err := newS3Client(cfg)
	var mgr *backup.Manager
	switch {
	case err != nil:
		// Partial or invalid S3 configuration must not take the server
		// down: serve without backups (/admin/status reports disabled).
		log.Warn("s3 backups not available; continuing without backups", "error", err)
	case s3Client == nil:
		log.Info("s3 backups not available (no bucket configured); continuing without backups")
	default:
		mgr = backup.NewManager(st, s3Client, cfg.S3Prefix, cfg.DataPath)
	}

	handler := httpapi.NewHandler(st, mgr, httpapi.Config{
		Token:            cfg.Token,
		MaxBodyBytes:     cfg.MaxBodyBytes,
		MaxResponseBytes: cfg.MaxResponseBytes,
		QueryTimeout:     cfg.QueryTimeout,
		MaxRows:          cfg.MaxRows,
		RateLimitPerSec:  cfg.RateLimitPerSec,
	}, log)

	// Upload closed daily log files to S3 and prune past-retention files
	// (rotation queue plus a startup sweep for days missed while down) —
	// independent of the database backup single-flight slot. The
	// maintenance goroutine always runs so pruning happens even when S3
	// (and therefore uploads) is disabled.
	go runLogMaintenance(ctx, rotated, s3Client, logDir, cfg.LogRetentionDays, log)
	if mgr != nil {
		go sweepPendingLogs(logDir, s3Client, cfg.LogRetentionDays, log)
	} else {
		go pruneLogs(logDir, cfg.LogRetentionDays, log)
	}
	if mgr != nil {
		// Populate /admin/status from any pre-existing backup, then run
		// the scheduled loop (which backs up immediately at startup so a
		// crash inside the first interval still leaves a snapshot).
		go func() { _ = mgr.SeedStatusFromLatest(ctx) }()
		if cfg.BackupInterval > 0 {
			go runBackupLoop(ctx, mgr, cfg.BackupInterval, log)
		}
	}

	addr := cfg.ResolvedAddr()
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       cfg.QueryTimeout + 30*time.Second,
		// Sized for SQL operations; /admin/backup extends its own
		// response deadline (see httpapi.handleBackup).
		WriteTimeout:   cfg.QueryTimeout + time.Minute,
		IdleTimeout:    2 * time.Minute,
		MaxHeaderBytes: 1 << 20,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Warn("http shutdown did not complete cleanly", "error", err)
		}
	}()

	log.Info("liteserve serving", "addr", addr, "data_path", cfg.DataPath, "synchronous", cfg.Synchronous, "s3_enabled", mgr != nil, "log_dir", logDir, "log_retention_days", cfg.LogRetentionDays)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Error("serve", "error", err)
		return 1
	}
	// Final snapshot on shutdown (fresh context: ctx is cancelled). If a
	// scheduled backup is still running, wait for it rather than losing
	// this snapshot to ErrInProgress. A failure here is a real data-loss
	// risk window, so it is reported via a non-zero exit code.
	if mgr != nil {
		bctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		key, err := backupOnShutdown(bctx, mgr)
		cancel()
		if err != nil {
			log.Error("backup on shutdown", "error", err)
			return 1
		}
		log.Info("backup on shutdown complete", "object", key)
	}
	return 0
}

// backupOnShutdown retries while another backup holds the single-flight
// slot, until ctx expires.
func backupOnShutdown(ctx context.Context, mgr *backup.Manager) (string, error) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		key, err := mgr.Backup(ctx)
		if !errors.Is(err, backup.ErrInProgress) {
			return key, err
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}

func runBackupLoop(ctx context.Context, mgr *backup.Manager, interval time.Duration, log *slog.Logger) {
	attempt := func() {
		if ctx.Err() != nil {
			return
		}
		key, err := mgr.Backup(ctx)
		switch {
		case errors.Is(err, backup.ErrInProgress):
			log.Info("scheduled backup skipped; another backup is in progress")
		case err != nil:
			log.Error("scheduled backup", "error", err)
		default:
			log.Info("scheduled backup complete", "object", key)
		}
	}
	// Back up at startup too, so the first snapshot does not wait a full
	// interval (a crash before then would leave nothing to restore).
	attempt()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			attempt()
		}
	}
}

func runBackup(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg, err := loadConfig(fs)
	if err != nil {
		fmt.Fprintln(stderr, "config:", err)
		return 2
	}
	if code, ok := parseCmdFlags(fs, args, stderr); !ok {
		return code
	}
	if err := cfg.Validate(false, true); err != nil {
		fmt.Fprintln(stderr, "config:", err)
		return 2
	}
	if cfg.S3Bucket == "" {
		fmt.Fprintln(stderr, "s3 is not configured: set LITESERVE_S3_BUCKET and credentials")
		return 2
	}
	// store.Open creates the database if missing; for a one-off backup
	// that would silently upload an empty snapshot as "latest". Refuse
	// unless the file already exists (serve creates it).
	if _, err := os.Stat(cfg.DataPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(stderr, "backup: database %s does not exist; refusing to create and back up an empty database (start the server first, or check --data-path)\n", cfg.DataPath)
			return 2
		}
		fmt.Fprintf(stderr, "backup: cannot stat database: %v\n", err)
		return 1
	}
	ctx := context.Background()
	st, err := store.Open(ctx, cfg.DataPath, cfg.Synchronous)
	if err != nil {
		fmt.Fprintln(stderr, "open database:", err)
		return 1
	}
	defer st.Close()
	client, err := newS3Client(cfg)
	if err != nil {
		fmt.Fprintln(stderr, "s3 client:", err)
		return 1
	}
	mgr := backup.NewManager(st, client, cfg.S3Prefix, cfg.DataPath)
	key, err := mgr.Backup(ctx)
	if err != nil {
		fmt.Fprintln(stderr, "backup:", err)
		return 1
	}
	fmt.Fprintf(stdout, "backup complete: %s\n", key)
	return 0
}

func runRestore(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg, err := loadConfig(fs)
	if err != nil {
		fmt.Fprintln(stderr, "config:", err)
		return 2
	}
	object := fs.String("object", "", "specific S3 object key to restore (default: latest backup)")
	latest := fs.Bool("latest", false, "restore the latest backup (default when --object is omitted)")
	force := fs.Bool("force", false, "overwrite an existing database (server must be stopped)")
	if code, ok := parseCmdFlags(fs, args, stderr); !ok {
		return code
	}
	if *latest && *object != "" {
		fmt.Fprintln(stderr, "restore: --latest and --object are mutually exclusive")
		return 2
	}
	if err := cfg.Validate(false, true); err != nil {
		fmt.Fprintln(stderr, "config:", err)
		return 2
	}
	if cfg.S3Bucket == "" {
		fmt.Fprintln(stderr, "s3 is not configured: set LITESERVE_S3_BUCKET and credentials")
		return 2
	}
	client, err := newS3Client(cfg)
	if err != nil {
		fmt.Fprintln(stderr, "s3 client:", err)
		return 1
	}
	// No store needed for restore; pass nil store (only used by Backup).
	mgr := backup.NewManager(nil, client, cfg.S3Prefix, cfg.DataPath)
	key, err := mgr.Restore(context.Background(), *object, *force)
	if err != nil {
		fmt.Fprintln(stderr, "restore:", err)
		return 1
	}
	fmt.Fprintf(stdout, "restored %s -> %s\n", key, cfg.DataPath)
	return 0
}

func runHealthcheck(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg, err := loadConfig(fs)
	if err != nil {
		fmt.Fprintln(stderr, "config:", err)
		return 2
	}
	urlFlag := fs.String("url", "", "health URL (default: http://127.0.0.1:<port>/healthz)")
	if code, ok := parseCmdFlags(fs, args, stderr); !ok {
		return code
	}
	target := *urlFlag
	if target == "" {
		addr := cfg.ResolvedAddr()
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			fmt.Fprintln(stderr, "healthcheck: bad addr:", err)
			return 2
		}
		if host == "" || host == "0.0.0.0" || host == "::" {
			host = "127.0.0.1"
		}
		target = "http://" + net.JoinHostPort(host, port) + "/healthz"
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(target)
	if err != nil {
		fmt.Fprintln(stderr, "healthcheck:", err)
		return 1
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(stderr, "healthcheck: unexpected status %d\n", resp.StatusCode)
		return 1
	}
	fmt.Fprintln(stdout, "ok")
	return 0
}
