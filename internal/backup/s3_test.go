package backup

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestSignMatchesAWSTestVector checks the signer against an independently
// computed SigV4 signature for: GET https://examplebucket.s3.amazonaws.com/?list-type=2
// with AccessKey AKIAIOSFODNN7EXAMPLE, date 20130524T000000Z. The canonical
// request is:
//
//	GET
//	/
//	list-type=2
//	host:examplebucket.s3.amazonaws.com
//	x-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
//	x-amz-date:20130524T000000Z
//
//	host;x-amz-content-sha256;x-amz-date
//	e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
func TestSignMatchesAWSTestVector(t *testing.T) {
	c, err := NewClient(ClientConfig{
		Bucket: "examplebucket", Region: "us-east-1",
		AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/?list-type=2", nil)
	if err != nil {
		t.Fatal(err)
	}
	when := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	c.signAt(req, sha256HexEmpty(), when)
	want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=3d371860215cc7d881000c7103f84848949bfc6ff0ea1d5fdcaa7fc240d325e4"
	if got := req.Header.Get("Authorization"); got != want {
		t.Fatalf("Authorization:\n got %s\nwant %s", got, want)
	}
}

func TestNewClientRejectsBadEndpoint(t *testing.T) {
	for _, endpoint := range []string{"http://", "://nohost", "ftp://example.com", "http://exa mple.com"} {
		_, err := NewClient(ClientConfig{
			Bucket: "b", AccessKeyID: "a", SecretAccessKey: "s", Endpoint: endpoint,
		})
		if err == nil {
			t.Fatalf("endpoint %q: expected error", endpoint)
		}
	}
	for _, endpoint := range []string{"", "example.com", "https://example.com", "http://minio:9000/path"} {
		if _, err := NewClient(ClientConfig{
			Bucket: "b", AccessKeyID: "a", SecretAccessKey: "s", Endpoint: endpoint,
		}); err != nil {
			t.Fatalf("endpoint %q: unexpected error %v", endpoint, err)
		}
	}
}

func TestSessionTokenIsSentAndSigned(t *testing.T) {
	var mu sync.Mutex
	var token, auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		token = r.Header.Get("X-Amz-Security-Token")
		auth = r.Header.Get("Authorization")
		mu.Unlock()
		io.WriteString(w, "data")
	}))
	defer srv.Close()

	c, err := NewClient(ClientConfig{
		Bucket: "bkt", Region: "us-east-1", Endpoint: srv.URL,
		AccessKeyID: "AKID", SecretAccessKey: "secret", SessionToken: "session-token-123",
		ForcePathStyle: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	obj, err := c.GetObject(context.Background(), "k")
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	io.Copy(io.Discard, obj.Body)
	obj.Body.Close()

	mu.Lock()
	defer mu.Unlock()
	if token != "session-token-123" {
		t.Fatalf("X-Amz-Security-Token = %q, want session-token-123", token)
	}
	if !strings.Contains(auth, "x-amz-security-token") {
		t.Fatalf("Authorization %q does not include x-amz-security-token in SignedHeaders", auth)
	}
}

func TestPutObjectRetriesTransientFailures(t *testing.T) {
	var mu sync.Mutex
	attempts := 0
	var lastBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		attempts++
		n := attempts
		lastBody = string(body)
		mu.Unlock()
		if n < 3 {
			w.WriteHeader(http.StatusBadGateway)
			io.WriteString(w, `<?xml version="1.0"?><Error><Code>BadGateway</Code><Message>try again</Message></Error>`)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := NewClient(ClientConfig{
		Bucket: "bkt", Region: "us-east-1", Endpoint: srv.URL,
		AccessKeyID: "AKID", SecretAccessKey: "secret", ForcePathStyle: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	err = c.PutObject(context.Background(), "k", strings.NewReader("hello-retry"), 11, sha256HexEmpty(), "application/gzip", nil)
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
	if lastBody != "hello-retry" {
		t.Fatalf("final attempt body = %q, want rewound hello-retry", lastBody)
	}
}
