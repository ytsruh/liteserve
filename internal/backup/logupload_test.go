package backup

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestUploadLogFile(t *testing.T) {
	fake := &fakeS3{objects: map[string]fakeObject{}}
	s3srv := httptest.NewServer(fake)
	defer s3srv.Close()
	client, err := NewClient(ClientConfig{
		Bucket: "testbucket", Region: "us-east-1", Endpoint: s3srv.URL,
		AccessKey: "AKIDEXAMPLE", SecretAccessKey: "secretsecret", ForcePathStyle: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	content := []byte("{\"msg\":\"one\"}\n{\"msg\":\"two\"}\n")
	logPath := filepath.Join(dir, "liteserve-2026-01-02.log")
	if err := os.WriteFile(logPath, content, 0o600); err != nil {
		t.Fatal(err)
	}

	key, err := UploadLogFile(context.Background(), client, logPath)
	if err != nil {
		t.Fatalf("UploadLogFile: %v", err)
	}
	wantKey := "logs/2026/01/02/liteserve-2026-01-02.log.gz"
	if key != wantKey {
		t.Fatalf("key = %q, want %q", key, wantKey)
	}

	fake.mu.Lock()
	obj, ok := fake.objects[key]
	fake.mu.Unlock()
	if !ok {
		t.Fatalf("fake S3 has no object %q (keys: %v)", key, fake.objects)
	}
	rawHash := sha256.Sum256(content)
	if obj.meta["sha256"] != hex.EncodeToString(rawHash[:]) {
		t.Fatalf("sha256 meta = %q, want raw-content hash %q", obj.meta["sha256"], hex.EncodeToString(rawHash[:]))
	}
	gr, err := gzip.NewReader(bytes.NewReader(obj.body))
	if err != nil {
		t.Fatalf("uploaded object is not gzip: %v", err)
	}
	got, err := io.ReadAll(gr)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("gunzipped object = %q, want %q", got, content)
	}

	// The temp gz file must be cleaned up.
	temps, _ := filepath.Glob(filepath.Join(dir, ".liteserve-log-*"))
	if len(temps) != 0 {
		t.Fatalf("leftover temp files: %v", temps)
	}
	// Nothing may land under the backup prefix (restore scans it).
	for k := range fake.objects {
		if filepath.Dir(k) != "" && k[:7] == "backups" {
			t.Fatalf("log object under backup prefix: %q", k)
		}
	}
}

func TestUploadLogFileRejectsBadName(t *testing.T) {
	fake := &fakeS3{objects: map[string]fakeObject{}}
	s3srv := httptest.NewServer(fake)
	defer s3srv.Close()
	client, err := NewClient(ClientConfig{
		Bucket: "testbucket", Region: "us-east-1", Endpoint: s3srv.URL,
		AccessKey: "AKIDEXAMPLE", SecretAccessKey: "secretsecret", ForcePathStyle: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := UploadLogFile(context.Background(), client, "/tmp/whatever.log"); err == nil {
		t.Fatal("expected error for filename without a day stamp")
	}
	if _, err := UploadLogFile(context.Background(), nil, "/tmp/liteserve-2026-01-02.log"); err == nil {
		t.Fatal("expected error with nil client")
	}
}
