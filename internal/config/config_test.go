package config

import (
	"bytes"
	"flag"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"LITESERVE_ADDR", "PORT", "LITESERVE_DATA_PATH", "DATABASE_PATH",
		"LITESERVE_TOKEN", "LITESERVE_SYNCHRONOUS", "LITESERVE_MAX_BODY_BYTES", "LITESERVE_MAX_RESPONSE_BYTES",
		"LITESERVE_QUERY_TIMEOUT", "LITESERVE_MAX_ROWS", "LITESERVE_RATE_LIMIT_PER_SEC",
		"LITESERVE_BACKUP_INTERVAL", "LITESERVE_LOG_RETENTION_DAYS",
		"LITESERVE_S3_BUCKET", "LITESERVE_S3_PREFIX",
		"LITESERVE_S3_ENDPOINT", "LITESERVE_S3_REGION", "LITESERVE_S3_ACCESS_KEY",
		"LITESERVE_S3_SECRET_ACCESS_KEY",
		"STORAGE_ACCESS_KEY", "STORAGE_SECRET_ACCESS_KEY",
		"LITESERVE_S3_FORCE_PATH_STYLE",
	} {
		t.Setenv(k, "")
	}
}

func TestLoadDefaults(t *testing.T) {
	clearEnv(t)
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.Synchronous != "NORMAL" || c.DataPath != "liteserve.db" {
		t.Fatalf("defaults = %+v", c)
	}
	if c.MaxBodyBytes != 1<<20 || c.MaxResponseBytes != 16<<20 || c.QueryTimeout != 30*time.Second || c.MaxRows != 10000 {
		t.Fatalf("limits = body %d timeout %v rows %d", c.MaxBodyBytes, c.QueryTimeout, c.MaxRows)
	}
	if c.BackupInterval != time.Hour || c.S3Prefix != "backups" || c.S3Region != "us-east-1" {
		t.Fatalf("backup defaults = interval %v prefix %q region %q", c.BackupInterval, c.S3Prefix, c.S3Region)
	}
	if c.LogRetentionDays != 30 {
		t.Fatalf("log retention default = %d days, want 30", c.LogRetentionDays)
	}
	if err := c.Validate(true, true); err == nil {
		t.Fatal("expected token-required validation error")
	}
	c.Token = "tok"
	if err := c.Validate(true, true); err != nil {
		t.Fatalf("validate with token: %v", err)
	}
	if c.S3Configured() {
		t.Fatal("S3 should not be configured by default")
	}
	if got := c.ResolvedAddr(); got != ":8080" {
		t.Fatalf("ResolvedAddr = %q, want :8080", got)
	}
}

func TestLoadFromEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("LITESERVE_TOKEN", "sekret")
	t.Setenv("LITESERVE_SYNCHRONOUS", "full")
	t.Setenv("LITESERVE_MAX_ROWS", "5")
	t.Setenv("LITESERVE_S3_BUCKET", "bkt")
	t.Setenv("LITESERVE_S3_ACCESS_KEY", "AKID")
	t.Setenv("LITESERVE_S3_SECRET_ACCESS_KEY", "shh")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxRows != 5 || c.S3Bucket != "bkt" || !c.S3Configured() {
		t.Fatalf("loaded = %+v", c)
	}
	if err := c.Validate(true, true); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if c.Synchronous != "FULL" {
		t.Fatalf("synchronous = %q, want FULL (normalized)", c.Synchronous)
	}
}

func TestLoadStorageFallbacks(t *testing.T) {
	clearEnv(t)
	t.Setenv("STORAGE_ACCESS_KEY", "storage-akid")
	t.Setenv("STORAGE_SECRET_ACCESS_KEY", "storage-secret")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.S3AccessKey != "storage-akid" || c.S3SecretAccessKey != "storage-secret" {
		t.Fatalf("fallbacks = %q/%q, want STORAGE_* values", c.S3AccessKey, c.S3SecretAccessKey)
	}
	t.Setenv("LITESERVE_S3_ACCESS_KEY", "ls-akid")
	t.Setenv("LITESERVE_S3_SECRET_ACCESS_KEY", "ls-secret")
	c, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.S3AccessKey != "ls-akid" || c.S3SecretAccessKey != "ls-secret" {
		t.Fatalf("primary env = %q/%q, want LITESERVE_* to win", c.S3AccessKey, c.S3SecretAccessKey)
	}
}

// unsetEnv removes key from the environment for the duration of the test
// (t.Setenv can only set, and loadDotEnv must see the key as truly absent).
func unsetEnv(t *testing.T, key string) {
	t.Helper()
	prev, had := os.LookupEnv(key)
	os.Unsetenv(key)
	t.Cleanup(func() {
		if had {
			os.Setenv(key, prev)
		} else {
			os.Unsetenv(key)
		}
	})
}

func TestParseEnvFile(t *testing.T) {
	content := "# comment\n" +
		"\n" +
		"LITESERVE_TOKEN=abc=def=ghi\n" +
		"export LITESERVE_DATA_PATH=./x.db\n" +
		"QUOTED=\"a b # not a comment\"\n" +
		"SINGLE='literal \\n not an escape'\n" +
		"EMPTY=\n" +
		"INLINE=value # trailing comment\n" +
		"HASHY=value#kept\n" +
		"SPACED =  spaced value  \n" +
		"CRLF=windows\r\n"
	pairs, err := parseEnvFile(strings.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	want := []envPair{
		{"LITESERVE_TOKEN", "abc=def=ghi"},
		{"LITESERVE_DATA_PATH", "./x.db"},
		{"QUOTED", "a b # not a comment"},
		{"SINGLE", `literal \n not an escape`},
		{"EMPTY", ""},
		{"INLINE", "value"},
		{"HASHY", "value#kept"},
		{"SPACED", "spaced value"},
		{"CRLF", "windows"},
	}
	if len(pairs) != len(want) {
		t.Fatalf("pairs = %v, want %v", pairs, want)
	}
	for i := range want {
		if pairs[i] != want[i] {
			t.Fatalf("pair %d = %+v, want %+v (all: %v)", i, pairs[i], want[i], pairs)
		}
	}
}

func TestParseEnvFileErrors(t *testing.T) {
	for _, content := range []string{
		"NOEQUALS\n",
		"1BAD=x\n",
		"BAD-KEY=x\n",
		"=novalue\n",
		"KEY='unterminated\n",
		"KEY=\"unterminated\n",
	} {
		if _, err := parseEnvFile(strings.NewReader(content)); err == nil {
			t.Fatalf("parseEnvFile(%q): expected error", content)
		}
	}
}

func writeDotEnv(t *testing.T, dir, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLoadReadsDotEnv(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	unsetEnv(t, "LITESERVE_TOKEN")
	unsetEnv(t, "LITESERVE_SYNCHRONOUS")
	writeDotEnv(t, dir, "LITESERVE_TOKEN=from-file\nLITESERVE_SYNCHRONOUS=FULL\n")

	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.Token != "from-file" {
		t.Fatalf("Token = %q, want value from .env", c.Token)
	}
	if c.Synchronous != "FULL" {
		t.Fatalf("Synchronous = %q, want FULL from .env", c.Synchronous)
	}
}

func TestLoadDotEnvRealEnvWins(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("LITESERVE_TOKEN", "from-real-env")
	unsetEnv(t, "LITESERVE_MAX_ROWS")
	writeDotEnv(t, dir, "LITESERVE_TOKEN=from-file\nLITESERVE_MAX_ROWS=7\n")

	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.Token != "from-real-env" {
		t.Fatalf("Token = %q, want real environment to win over .env", c.Token)
	}
	if c.MaxRows != 7 {
		t.Fatalf("MaxRows = %d, want 7 filled from .env", c.MaxRows)
	}
}

func TestLoadDotEnvMalformedFails(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	writeDotEnv(t, dir, "THIS LINE IS MALFORMED\n")
	if _, err := Load(); err == nil {
		t.Fatal("Load with malformed .env: expected error")
	}
}

func TestValidateServeToleratesIncompleteS3(t *testing.T) {
	clearEnv(t)
	// Bucket set but no credentials: strict validation (backup/restore
	// commands) rejects it, serve validation tolerates it and runs
	// without backups.
	c := &Config{
		DataPath: "x.db", Token: "t", Synchronous: "NORMAL",
		MaxBodyBytes: 1, MaxResponseBytes: 1, QueryTimeout: time.Second, MaxRows: 1,
		S3Bucket: "b", S3Region: "us-east-1", S3Prefix: "backups",
	}
	if err := c.Validate(true, false); err != nil {
		t.Fatalf("serve validation should tolerate incomplete S3: %v", err)
	}
	if err := c.Validate(true, true); err == nil {
		t.Fatal("strict validation should reject bucket without credentials")
	}
}

func TestResolvedAddrPrecedence(t *testing.T) {
	clearEnv(t)
	t.Setenv("PORT", "9999")
	c, _ := Load()
	if got := c.ResolvedAddr(); got != ":9999" {
		t.Fatalf("PORT addr = %q, want :9999", got)
	}
	c.Addr = "127.0.0.1:1234"
	if got := c.ResolvedAddr(); got != "127.0.0.1:1234" {
		t.Fatalf("explicit addr = %q, want flag to win", got)
	}
}

func TestValidateRejectsBadValues(t *testing.T) {
	clearEnv(t)
	base := &Config{DataPath: "x.db", Token: "t", Synchronous: "NORMAL", MaxBodyBytes: 1, MaxResponseBytes: 1, QueryTimeout: time.Second, MaxRows: 1, S3Region: "us-east-1", S3Prefix: "backups"}
	cases := []struct {
		name   string
		mutate func(c *Config)
	}{
		{"synchronous OFF", func(c *Config) { c.Synchronous = "OFF" }},
		{"synchronous bogus", func(c *Config) { c.Synchronous = "SOMETIMES" }},
		{"empty data path", func(c *Config) { c.DataPath = "" }},
		{"zero body", func(c *Config) { c.MaxBodyBytes = 0 }},
		{"zero timeout", func(c *Config) { c.QueryTimeout = 0 }},
		{"zero rows", func(c *Config) { c.MaxRows = 0 }},
		{"zero response bytes", func(c *Config) { c.MaxResponseBytes = 0 }},
		{"negative rate limit", func(c *Config) { c.RateLimitPerSec = -1 }},
		{"NaN rate limit", func(c *Config) { c.RateLimitPerSec = math.NaN() }},
		{"negative interval", func(c *Config) { c.BackupInterval = -time.Second }},
		{"negative log retention", func(c *Config) { c.LogRetentionDays = -1 }},
		{"s3 bucket without keys", func(c *Config) { c.S3Bucket = "b" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := *base
			tc.mutate(&c)
			if err := c.Validate(true, true); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestFlagHelpDoesNotLeakSecrets(t *testing.T) {
	clearEnv(t)
	c := &Config{Token: "super-secret-token", S3AccessKey: "AKIAEXAMPLE", S3SecretAccessKey: "super-secret-s3", S3Region: "us-east-1"}
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	var buf bytes.Buffer
	fs.SetOutput(&buf)
	c.RegisterFlags(fs)
	fs.PrintDefaults()
	out := buf.String()
	for _, secret := range []string{"super-secret-token", "AKIAEXAMPLE", "super-secret-s3"} {
		if strings.Contains(out, secret) {
			t.Fatalf("flag help leaks %q:\n%s", secret, out)
		}
	}
	// Env-seeded values survive registration when flags are not passed...
	if c.Token != "super-secret-token" || c.S3SecretAccessKey != "super-secret-s3" {
		t.Fatalf("env values lost after RegisterFlags: %+v", c)
	}
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	if c.Token != "super-secret-token" {
		t.Fatalf("token after parse = %q", c.Token)
	}
	// ...and explicit flags still win.
	fs2 := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs2.SetOutput(&buf)
	c.RegisterFlags(fs2)
	if err := fs2.Parse([]string{"--token", "flag-token"}); err != nil {
		t.Fatal(err)
	}
	if c.Token != "flag-token" {
		t.Fatalf("token after flag parse = %q, want flag-token", c.Token)
	}
}

func TestLogRetentionEnvAndFlag(t *testing.T) {
	clearEnv(t)
	t.Setenv("LITESERVE_LOG_RETENTION_DAYS", "7")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.LogRetentionDays != 7 {
		t.Fatalf("env retention = %d, want 7", c.LogRetentionDays)
	}
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(&bytes.Buffer{})
	c.RegisterFlags(fs)
	if err := fs.Parse([]string{"--log-retention-days", "0"}); err != nil {
		t.Fatal(err)
	}
	if c.LogRetentionDays != 0 {
		t.Fatalf("flag retention = %d, want 0 (disabled)", c.LogRetentionDays)
	}
	c.Token = "tok"
	if err := c.Validate(true, false); err != nil {
		t.Fatalf("retention 0 must validate (pruning disabled): %v", err)
	}
}
