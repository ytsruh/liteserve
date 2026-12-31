package config

import (
	"testing"
	"time"
)

func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"LITESERVE_ADDR", "PORT", "LITESERVE_DATA_PATH", "DATABASE_PATH",
		"LITESERVE_TOKEN", "LITESERVE_SYNCHRONOUS", "LITESERVE_MAX_BODY_BYTES",
		"LITESERVE_QUERY_TIMEOUT", "LITESERVE_MAX_ROWS", "LITESERVE_RATE_LIMIT_PER_SEC",
		"LITESERVE_BACKUP_INTERVAL", "LITESERVE_S3_BUCKET", "LITESERVE_S3_PREFIX",
		"LITESERVE_S3_ENDPOINT", "LITESERVE_S3_REGION", "LITESERVE_S3_ACCESS_KEY_ID",
		"LITESERVE_S3_SECRET_ACCESS_KEY", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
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
	if c.MaxBodyBytes != 1<<20 || c.QueryTimeout != 30*time.Second || c.MaxRows != 10000 {
		t.Fatalf("limits = body %d timeout %v rows %d", c.MaxBodyBytes, c.QueryTimeout, c.MaxRows)
	}
	if c.BackupInterval != time.Hour || c.S3Prefix != "backups" || c.S3Region != "us-east-1" {
		t.Fatalf("backup defaults = interval %v prefix %q region %q", c.BackupInterval, c.S3Prefix, c.S3Region)
	}
	if err := c.Validate(true); err == nil {
		t.Fatal("expected token-required validation error")
	}
	c.Token = "tok"
	if err := c.Validate(true); err != nil {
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
	t.Setenv("LITESERVE_S3_ACCESS_KEY_ID", "AKID")
	t.Setenv("LITESERVE_S3_SECRET_ACCESS_KEY", "shh")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxRows != 5 || c.S3Bucket != "bkt" || !c.S3Configured() {
		t.Fatalf("loaded = %+v", c)
	}
	if err := c.Validate(true); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if c.Synchronous != "FULL" {
		t.Fatalf("synchronous = %q, want FULL (normalized)", c.Synchronous)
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
	base := &Config{DataPath: "x.db", Token: "t", Synchronous: "NORMAL", MaxBodyBytes: 1, QueryTimeout: time.Second, MaxRows: 1, S3Region: "us-east-1", S3Prefix: "backups"}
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
		{"negative interval", func(c *Config) { c.BackupInterval = -time.Second }},
		{"s3 bucket without keys", func(c *Config) { c.S3Bucket = "b" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := *base
			tc.mutate(&c)
			if err := c.Validate(true); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}
