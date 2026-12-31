// Package app implements the liteserve command-line interface: subcommand
// dispatch (serve, backup, restore, healthcheck) and process lifecycle.
package app

import (
	"context"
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

func newLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, nil))
}

func newS3Client(cfg *config.Config) (*backup.Client, error) {
	if cfg.S3Bucket == "" {
		return nil, nil
	}
	return backup.NewClient(backup.ClientConfig{
		Bucket:          cfg.S3Bucket,
		Region:          cfg.S3Region,
		Endpoint:        cfg.S3Endpoint,
		AccessKeyID:     cfg.S3AccessKeyID,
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
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := cfg.Validate(true); err != nil {
		fmt.Fprintln(stderr, "config:", err)
		return 2
	}
	log := newLogger()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(ctx, cfg.DataPath, cfg.Synchronous)
	if err != nil {
		log.Error("open database", "error", err)
		return 1
	}
	defer st.Close()

	s3Client, err := newS3Client(cfg)
	if err != nil {
		log.Error("s3 client", "error", err)
		return 1
	}
	var mgr *backup.Manager
	if s3Client != nil {
		mgr = backup.NewManager(st, s3Client, cfg.S3Prefix, cfg.DataPath)
	}

	handler := httpapi.NewHandler(st, mgr, httpapi.Config{
		Token:           cfg.Token,
		MaxBodyBytes:    cfg.MaxBodyBytes,
		QueryTimeout:    cfg.QueryTimeout,
		MaxRows:         cfg.MaxRows,
		RateLimitPerSec: cfg.RateLimitPerSec,
	}, log)

	if mgr != nil && cfg.BackupInterval > 0 {
		go runBackupLoop(ctx, mgr, cfg.BackupInterval, log)
	}

	addr := cfg.ResolvedAddr()
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()

	log.Info("liteserve serving", "addr", addr, "data_path", cfg.DataPath, "synchronous", cfg.Synchronous, "s3_enabled", mgr != nil)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Error("serve", "error", err)
		return 1
	}
	// Best-effort final snapshot on shutdown (fresh context: ctx is cancelled).
	if mgr != nil {
		bctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		key, err := mgr.Backup(bctx)
		cancel()
		if err != nil {
			log.Error("backup on shutdown", "error", err)
		} else {
			log.Info("backup on shutdown complete", "object", key)
		}
	}
	return 0
}

func runBackupLoop(ctx context.Context, mgr *backup.Manager, interval time.Duration, log *slog.Logger) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			key, err := mgr.Backup(ctx)
			if err != nil {
				log.Error("scheduled backup", "error", err)
			} else {
				log.Info("scheduled backup complete", "object", key)
			}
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
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := cfg.Validate(false); err != nil {
		fmt.Fprintln(stderr, "config:", err)
		return 2
	}
	if cfg.S3Bucket == "" {
		fmt.Fprintln(stderr, "s3 is not configured: set LITESERVE_S3_BUCKET and credentials")
		return 2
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
	force := fs.Bool("force", false, "overwrite an existing database (server must be stopped)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := cfg.Validate(false); err != nil {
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
	if err := fs.Parse(args); err != nil {
		return 2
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
