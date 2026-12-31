package config

import (
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration. Values come from the environment
// and may be overridden by command-line flags.
type Config struct {
	Addr              string
	DataPath          string
	Token             string
	Synchronous       string
	MaxBodyBytes      int64
	MaxResponseBytes  int64
	QueryTimeout      time.Duration
	MaxRows           int
	RateLimitPerSec   float64
	BackupInterval    time.Duration
	LogRetentionDays  int
	S3Bucket          string
	S3Prefix          string
	S3Endpoint        string
	S3Region          string
	S3AccessKey       string
	S3SecretAccessKey string
	S3ForcePathStyle  bool
}

func envOr(names ...string) string {
	for _, n := range names {
		if v := strings.TrimSpace(os.Getenv(n)); v != "" {
			return v
		}
	}
	return ""
}

func envDuration(name string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return d, nil
}

func envInt64(name string, def int64) (int64, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return n, nil
}

func envFloat(name string, def float64) (float64, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return f, nil
}

// Load builds a Config from environment variables. A ./.env file (if
// present) is loaded first, filling only variables not already set in
// the real environment.
func Load() (*Config, error) {
	if err := loadDotEnv(".env"); err != nil {
		return nil, err
	}
	c := &Config{
		Addr:        envOr("LITESERVE_ADDR"),
		DataPath:    "liteserve.db",
		Token:       envOr("LITESERVE_TOKEN"),
		Synchronous: "NORMAL",
		S3Prefix:    "backups",
		S3Region:    "us-east-1",
	}
	if v := envOr("LITESERVE_DATA_PATH", "DATABASE_PATH"); v != "" {
		c.DataPath = v
	}
	if v := envOr("LITESERVE_SYNCHRONOUS"); v != "" {
		c.Synchronous = v
	}
	var err error
	if c.MaxBodyBytes, err = envInt64("LITESERVE_MAX_BODY_BYTES", 1<<20); err != nil {
		return nil, err
	}
	if c.MaxResponseBytes, err = envInt64("LITESERVE_MAX_RESPONSE_BYTES", 16<<20); err != nil {
		return nil, err
	}
	if c.QueryTimeout, err = envDuration("LITESERVE_QUERY_TIMEOUT", 30*time.Second); err != nil {
		return nil, err
	}
	maxRows, err := envInt64("LITESERVE_MAX_ROWS", 10000)
	if err != nil {
		return nil, err
	}
	c.MaxRows = int(maxRows)
	if c.RateLimitPerSec, err = envFloat("LITESERVE_RATE_LIMIT_PER_SEC", 0); err != nil {
		return nil, err
	}
	if c.BackupInterval, err = envDuration("LITESERVE_BACKUP_INTERVAL", time.Hour); err != nil {
		return nil, err
	}
	retention, err := envInt64("LITESERVE_LOG_RETENTION_DAYS", 30)
	if err != nil {
		return nil, err
	}
	c.LogRetentionDays = int(retention)
	c.S3Bucket = envOr("LITESERVE_S3_BUCKET")
	if v := envOr("LITESERVE_S3_PREFIX"); v != "" {
		c.S3Prefix = v
	}
	c.S3Endpoint = envOr("LITESERVE_S3_ENDPOINT")
	if v := envOr("LITESERVE_S3_REGION"); v != "" {
		c.S3Region = v
	}
	c.S3AccessKey = envOr("LITESERVE_S3_ACCESS_KEY", "STORAGE_ACCESS_KEY")
	c.S3SecretAccessKey = envOr("LITESERVE_S3_SECRET_ACCESS_KEY", "STORAGE_SECRET_ACCESS_KEY")
	if v := os.Getenv("LITESERVE_S3_FORCE_PATH_STYLE"); v != "" {
		b, perr := strconv.ParseBool(v)
		if perr != nil {
			return nil, fmt.Errorf("LITESERVE_S3_FORCE_PATH_STYLE: %w", perr)
		}
		c.S3ForcePathStyle = b
	}
	return c, nil
}

// RegisterFlags registers flags bound to the config, using current values
// (from the environment) as defaults. Credential flags are registered with
// an empty default so flag help never prints live secrets; the environment
// value is restored immediately after registration, and an explicit flag
// still overrides it. Prefer env vars for secrets (flags are visible in
// the process list).
func (c *Config) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.Addr, "addr", c.Addr, "listen address (default: $PORT or :8080)")
	fs.StringVar(&c.DataPath, "data-path", c.DataPath, "path to the SQLite database file")
	token := c.Token
	fs.StringVar(&c.Token, "token", "", "bearer token required by clients (prefer LITESERVE_TOKEN env)")
	c.Token = token
	fs.StringVar(&c.Synchronous, "synchronous", c.Synchronous, "SQLite synchronous mode: NORMAL, FULL or EXTRA")
	fs.Int64Var(&c.MaxBodyBytes, "max-body-bytes", c.MaxBodyBytes, "maximum request body size in bytes")
	fs.Int64Var(&c.MaxResponseBytes, "max-response-bytes", c.MaxResponseBytes, "maximum JSON-encoded rows returned by a single query in bytes")
	fs.DurationVar(&c.QueryTimeout, "query-timeout", c.QueryTimeout, "maximum duration of a single SQL operation")
	fs.IntVar(&c.MaxRows, "max-rows", c.MaxRows, "maximum rows returned by a single query")
	fs.Float64Var(&c.RateLimitPerSec, "rate-limit-per-sec", c.RateLimitPerSec, "global request rate limit (0 disables)")
	fs.DurationVar(&c.BackupInterval, "backup-interval", c.BackupInterval, "S3 backup interval (0 disables scheduled backups)")
	fs.IntVar(&c.LogRetentionDays, "log-retention-days", c.LogRetentionDays, "local log files to keep, in days incl. today (0 keeps forever; older files are deleted regardless of S3 upload state)")
	fs.StringVar(&c.S3Bucket, "s3-bucket", c.S3Bucket, "S3 bucket for backups")
	fs.StringVar(&c.S3Prefix, "s3-prefix", c.S3Prefix, "S3 key prefix for backups")
	fs.StringVar(&c.S3Endpoint, "s3-endpoint", c.S3Endpoint, "custom S3 endpoint URL (e.g. MinIO)")
	fs.StringVar(&c.S3Region, "s3-region", c.S3Region, "S3 region for SigV4 signing")
	accessKey := c.S3AccessKey
	fs.StringVar(&c.S3AccessKey, "s3-access-key", "", "S3 access key (prefer env)")
	c.S3AccessKey = accessKey
	secretAccessKey := c.S3SecretAccessKey
	fs.StringVar(&c.S3SecretAccessKey, "s3-secret-access-key", "", "S3 secret access key (prefer env)")
	c.S3SecretAccessKey = secretAccessKey
	fs.BoolVar(&c.S3ForcePathStyle, "s3-force-path-style", c.S3ForcePathStyle, "use path-style S3 URLs (bucket in path)")
}

// ResolvedAddr returns the listen address: explicit addr, else $PORT, else :8080.
func (c *Config) ResolvedAddr() string {
	if c.Addr != "" {
		return c.Addr
	}
	if p := strings.TrimSpace(os.Getenv("PORT")); p != "" {
		if strings.Contains(p, ":") {
			return p
		}
		return ":" + p
	}
	return ":8080"
}

// S3Configured reports whether any S3 settings are present.
func (c *Config) S3Configured() bool {
	return c.S3Bucket != "" || c.S3Endpoint != "" || envOr("LITESERVE_S3_BUCKET") != ""
}

// Validate checks the config. If requireToken is true a token must be set.
// If requireS3 is true, a partially configured S3 (bucket without
// credentials) is an error; serve passes false and instead runs without
// backups when S3 is missing or incomplete.
func (c *Config) Validate(requireToken, requireS3 bool) error {
	c.Synchronous = strings.ToUpper(strings.TrimSpace(c.Synchronous))
	switch c.Synchronous {
	case "NORMAL", "FULL", "EXTRA":
	default:
		return fmt.Errorf("synchronous must be NORMAL, FULL or EXTRA, got %q", c.Synchronous)
	}
	if c.DataPath == "" {
		return errors.New("data path must not be empty")
	}
	if requireToken && c.Token == "" {
		return errors.New("token is required: set LITESERVE_TOKEN or pass --token")
	}
	if c.MaxBodyBytes <= 0 {
		return errors.New("max-body-bytes must be greater than zero")
	}
	if c.MaxResponseBytes <= 0 {
		return errors.New("max-response-bytes must be greater than zero")
	}
	if c.RateLimitPerSec < 0 || math.IsNaN(c.RateLimitPerSec) || math.IsInf(c.RateLimitPerSec, 0) {
		return errors.New("rate-limit-per-sec must be a finite number >= 0")
	}
	if c.QueryTimeout <= 0 {
		return errors.New("query-timeout must be greater than zero")
	}
	if c.MaxRows <= 0 {
		return errors.New("max-rows must be greater than zero")
	}
	if c.BackupInterval < 0 {
		return errors.New("backup-interval must not be negative")
	}
	if c.LogRetentionDays < 0 {
		return errors.New("log-retention-days must be >= 0")
	}
	if c.S3Region == "" {
		c.S3Region = "us-east-1"
	}
	if c.S3Prefix == "" {
		c.S3Prefix = "backups"
	}
	if requireS3 && c.S3Configured() {
		if c.S3Bucket == "" {
			return errors.New("s3 bucket is required when S3 is configured")
		}
		if c.S3AccessKey == "" || c.S3SecretAccessKey == "" {
			return errors.New("S3 access key and secret are required (LITESERVE_S3_ACCESS_KEY / LITESERVE_S3_SECRET_ACCESS_KEY)")
		}
	}
	return nil
}
