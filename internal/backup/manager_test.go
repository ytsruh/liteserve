package backup

import (
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ytsruh/liteserve/internal/store"
)

type fakeObject struct {
	body []byte
	meta map[string]string
	mod  time.Time
}

type fakeS3 struct {
	mu      sync.Mutex
	objects map[string]fakeObject
	sawAuth bool
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256") {
		f.sawAuth = true
	}
	const bucketPrefix = "/testbucket"
	key := strings.TrimPrefix(r.URL.Path, bucketPrefix)
	key = strings.TrimPrefix(key, "/")

	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		prefix := r.URL.Query().Get("prefix")
		keys := make([]string, 0, len(f.objects))
		for k := range f.objects {
			if strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		type contents struct {
			Key          string    `xml:"Key"`
			Size         int64     `xml:"Size"`
			LastModified time.Time `xml:"LastModified"`
		}
		list := struct {
			XMLName     xml.Name   `xml:"ListBucketResult"`
			Contents    []contents `xml:"Contents"`
			IsTruncated bool       `xml:"IsTruncated"`
		}{IsTruncated: false}
		for _, k := range keys {
			o := f.objects[k]
			list.Contents = append(list.Contents, contents{Key: k, Size: int64(len(o.body)), LastModified: o.mod})
		}
		w.Header().Set("Content-Type", "application/xml")
		xml.NewEncoder(w).Encode(list)
		return
	}

	switch r.Method {
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		meta := map[string]string{}
		for k, vs := range r.Header {
			lk := strings.ToLower(k)
			if strings.HasPrefix(lk, "x-amz-meta-") {
				meta[strings.TrimPrefix(lk, "x-amz-meta-")] = strings.Join(vs, ",")
			}
		}
		f.objects[key] = fakeObject{body: body, meta: meta, mod: time.Now().UTC()}
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		o, ok := f.objects[key]
		if !ok {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>not found</Message></Error>`)
			return
		}
		for k, v := range o.meta {
			w.Header().Set("X-Amz-Meta-"+k, v)
		}
		w.Write(o.body)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestBackupAndRestoreRoundTrip(t *testing.T) {
	fake := &fakeS3{objects: map[string]fakeObject{}}
	s3srv := httptest.NewServer(fake)
	defer s3srv.Close()

	client, err := NewClient(ClientConfig{
		Bucket: "testbucket", Region: "eu-west-1", Endpoint: s3srv.URL,
		AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "secretsecret", ForcePathStyle: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "data.db")
	ctx := context.Background()
	st, err := store.Open(ctx, dbPath, "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, "CREATE TABLE keep(v TEXT)", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, "INSERT INTO keep VALUES('precious')", nil); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(st, client, "backups", dbPath)
	key, err := mgr.Backup(ctx)
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	if !strings.HasPrefix(key, "backups/") || !strings.HasSuffix(key, ".db.gz") {
		t.Fatalf("unexpected key %q", key)
	}
	if !fake.sawAuth {
		t.Fatal("fake S3 never saw a SigV4 Authorization header")
	}
	fake.mu.Lock()
	n := len(fake.objects)
	fake.mu.Unlock()
	if n != 1 {
		t.Fatalf("fake s3 objects = %d, want 1", n)
	}

	// Restore must refuse to clobber the live DB without force.
	if _, err := mgr.Restore(ctx, "", false); err == nil {
		t.Fatal("expected restore refusal with existing DB")
	}
	st.Close()
	for _, suf := range []string{"", "-wal", "-shm"} {
		os.Remove(dbPath + suf)
	}

	restorer := NewManager(nil, client, "backups", dbPath)
	gotKey, err := restorer.Restore(ctx, "", false)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if gotKey != key {
		t.Fatalf("restored key %q, want %q", gotKey, key)
	}
	st2, err := store.Open(ctx, dbPath, "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	q, err := st2.Query(ctx, "SELECT v FROM keep", nil, 10, 0)
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "precious" {
		t.Fatalf("restored rows = %+v, %v", q, err)
	}
}

func setupFakeBackup(t *testing.T) (*fakeS3, *Client, string) {
	t.Helper()
	fake := &fakeS3{objects: map[string]fakeObject{}}
	s3srv := httptest.NewServer(fake)
	t.Cleanup(s3srv.Close)
	client, err := NewClient(ClientConfig{
		Bucket: "testbucket", Region: "eu-west-1", Endpoint: s3srv.URL,
		AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "secretsecret", ForcePathStyle: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "src.db")
	st, err := store.Open(ctx, dbPath, "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.Exec(ctx, "CREATE TABLE keep(v TEXT)", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, "INSERT INTO keep VALUES('precious')", nil); err != nil {
		t.Fatal(err)
	}
	key, err := NewManager(st, client, "backups", dbPath).Backup(ctx)
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	return fake, client, key
}

func TestSeedStatusFromLatest(t *testing.T) {
	_, client, key := setupFakeBackup(t)
	mgr := NewManager(nil, client, "backups", filepath.Join(t.TempDir(), "x.db"))
	if err := mgr.SeedStatusFromLatest(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := mgr.Status()
	if st.LastBackupObject != key || st.LastBackupAt == nil {
		t.Fatalf("seeded status = %+v, want object %q with timestamp", st, key)
	}
}

func TestRestoreChecksumMismatch(t *testing.T) {
	fake, client, key := setupFakeBackup(t)
	fake.mu.Lock()
	obj := fake.objects[key]
	obj.meta = map[string]string{"sha256": strings.Repeat("0", 64)}
	fake.objects[key] = obj
	fake.mu.Unlock()

	mgr := NewManager(nil, client, "backups", filepath.Join(t.TempDir(), "dst.db"))
	_, err := mgr.Restore(context.Background(), key, false)
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("err = %v, want checksum mismatch", err)
	}
}

func TestFailedRestorePreservesOldSidecars(t *testing.T) {
	_, client, _ := setupFakeBackup(t)
	dir := t.TempDir()
	target := filepath.Join(dir, "target.db")
	// Target is a directory, so the final rename must fail; a pre-existing
	// -wal beside it must survive the attempt untouched.
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	walPath := target + "-wal"
	if err := os.WriteFile(walPath, []byte("wal-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(nil, client, "backups", target)
	if _, err := mgr.Restore(context.Background(), "", true); err == nil {
		t.Fatal("expected rename onto directory to fail")
	}
	got, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("old -wal lost after failed restore: %v", err)
	}
	if string(got) != "wal-bytes" {
		t.Fatalf("-wal content = %q, want wal-bytes", got)
	}
	if _, err := os.Stat(walPath + ".liteserve-old"); !os.IsNotExist(err) {
		t.Fatalf("staged sidecar leaked, stat err = %v", err)
	}
}
