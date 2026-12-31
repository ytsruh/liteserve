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
	q, err := st2.Query(ctx, "SELECT v FROM keep", nil, 10)
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "precious" {
		t.Fatalf("restored rows = %+v, %v", q, err)
	}
}
