// Package backup implements S3-compatible snapshot storage using only the
// standard library: SigV4-signed HTTP requests against an S3-compatible API.
package backup

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// ClientConfig configures the S3 client.
type ClientConfig struct {
	Bucket          string
	Region          string
	Endpoint        string // e.g. https://s3.example.com or https://minio:9000
	AccessKeyID     string
	SecretAccessKey string
	// SessionToken, when set, is sent as X-Amz-Security-Token and signed
	// (temporary credentials from STS/IAM roles, as in the AWS SDKs).
	SessionToken   string
	ForcePathStyle bool // http://endpoint/bucket/key instead of bucket.endpoint/key
}

// ObjectInfo describes one stored object.
type ObjectInfo struct {
	Key          string
	Size         int64
	LastModified time.Time
}

// Object is a downloaded object.
type Object struct {
	Body          io.ReadCloser
	ContentLength int64
	Metadata      map[string]string
}

// Client is a minimal SigV4-signed S3 client.
type Client struct {
	cfg  ClientConfig
	http *http.Client
}

// NewClient validates cfg and returns a client.
func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("s3 bucket is required")
	}
	if cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, fmt.Errorf("s3 access key and secret are required")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.Endpoint != "" && !strings.Contains(cfg.Endpoint, "://") {
		cfg.Endpoint = "https://" + cfg.Endpoint
	}
	if cfg.Endpoint != "" {
		u, err := url.Parse(cfg.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("invalid s3 endpoint %q", cfg.Endpoint)
		}
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.ResponseHeaderTimeout = 30 * time.Second
	return &Client{cfg: cfg, http: &http.Client{Transport: tr}}, nil
}

// Enabled is implicit: a constructed client is usable.
func (c *Client) objectURL(key string, query url.Values) (*url.URL, error) {
	base := c.cfg.Endpoint
	if base == "" {
		base = "https://s3." + c.cfg.Region + ".amazonaws.com"
	}
	u, err := url.Parse(base)
	if err != nil {
		return nil, err
	}
	prefix := strings.TrimSuffix(u.Path, "/")
	escapedKey := escapeKey(key)
	if c.cfg.ForcePathStyle {
		u.Path = prefix + "/" + c.cfg.Bucket + "/" + key
		// Re-escape each segment so the URL is well formed.
		u.RawPath = prefix + "/" + escapeSegment(c.cfg.Bucket) + "/" + escapedKey
	} else {
		u.Host = c.cfg.Bucket + "." + u.Host
		u.Path = prefix + "/" + key
		u.RawPath = prefix + "/" + escapedKey
	}
	if query != nil {
		u.RawQuery = query.Encode()
	}
	return u, nil
}

func escapeSegment(s string) string {
	return strings.ReplaceAll(url.PathEscape(s), "%2F", "/")
}

func escapeKey(key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = escapeSegment(p)
	}
	return strings.Join(parts, "/")
}

func hmacSHA256(key, data []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(data)
	return h.Sum(nil)
}

func (c *Client) sign(req *http.Request, payloadHash string) {
	c.signAt(req, payloadHash, time.Now().UTC())
}

// signRequest sets the session-token header (if configured) and then
// signs, so the token is part of the signed headers. Must be called
// after all other headers are set (signing runs per attempt).
func (c *Client) signRequest(req *http.Request, payloadHash string) {
	if c.cfg.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", c.cfg.SessionToken)
	}
	c.sign(req, payloadHash)
}

func (c *Client) signAt(req *http.Request, payloadHash string, now time.Time) {
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	// Collect signed headers: host plus every header currently set.
	headerKeys := []string{"host"}
	names := make([]string, 0, len(req.Header))
	for k := range req.Header {
		names = append(names, strings.ToLower(k))
	}
	sort.Strings(names)
	var canonHeaders strings.Builder
	canonHeaders.WriteString("host:" + strings.TrimSpace(req.URL.Host) + "\n")
	for _, n := range names {
		if n == "authorization" {
			continue
		}
		vals := req.Header.Values(n)
		canonHeaders.WriteString(n + ":" + strings.TrimSpace(strings.Join(vals, ",")) + "\n")
		headerKeys = append(headerKeys, n)
	}
	signedHeaders := strings.Join(headerKeys, ";")

	canonURI := req.URL.EscapedPath()
	if canonURI == "" {
		canonURI = "/"
	}
	canonQuery := canonicalQuery(req.URL.Query())

	canonReq := strings.Join([]string{
		req.Method,
		canonURI,
		canonQuery,
		canonHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	scope := dateStamp + "/" + c.cfg.Region + "/s3/aws4_request"
	canonHash := sha256.Sum256([]byte(canonReq))
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(canonHash[:])

	kDate := hmacSHA256([]byte("AWS4"+c.cfg.SecretAccessKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(c.cfg.Region))
	kService := hmacSHA256(kRegion, []byte("s3"))
	kSigning := hmacSHA256(kService, []byte("aws4_request"))
	signature := hex.EncodeToString(hmacSHA256(kSigning, []byte(stringToSign)))

	auth := "AWS4-HMAC-SHA256 Credential=" + c.cfg.AccessKeyID + "/" + scope +
		", SignedHeaders=" + signedHeaders + ", Signature=" + signature
	req.Header.Set("Authorization", auth)
}

func canonicalQuery(q url.Values) string {
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		for _, v := range q[k] {
			parts = append(parts, escapeRFC3986(k)+"="+escapeRFC3986(v))
		}
	}
	return strings.Join(parts, "&")
}

func escapeRFC3986(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-' || c == '_' || c == '.' || c == '~':
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func sha256HexEmpty() string {
	h := sha256.Sum256(nil)
	return hex.EncodeToString(h[:])
}

type s3ErrorXML struct {
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

type httpStatusError struct {
	status int
	code   string
	msg    string
}

func (e *httpStatusError) Error() string {
	if e.code != "" {
		return fmt.Sprintf("s3: %s: %s (HTTP %d)", e.code, e.msg, e.status)
	}
	return fmt.Sprintf("s3: unexpected HTTP %d: %s", e.status, e.msg)
}

func (c *Client) doOnce(req *http.Request) (*http.Response, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var xe s3ErrorXML
	if err := xml.Unmarshal(body, &xe); err == nil && xe.Code != "" {
		return nil, &httpStatusError{status: resp.StatusCode, code: xe.Code, msg: xe.Message}
	}
	return nil, &httpStatusError{status: resp.StatusCode, msg: strings.TrimSpace(string(body))}
}

const maxAttempts = 3

func isTransient(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var he *httpStatusError
	if errors.As(err, &he) {
		return he.status == http.StatusTooManyRequests || he.status >= 500
	}
	// Anything else reaching here is a transport-level failure.
	return true
}

// doWithRetry runs makeReq (which must build and sign a fresh request each
// time) up to maxAttempts times on transient failures. When retryableBody
// is false only one attempt is made (the request body cannot be replayed).
func (c *Client) doWithRetry(ctx context.Context, retryableBody bool, makeReq func() (*http.Request, error)) (*http.Response, error) {
	attempts := 1
	if retryableBody {
		attempts = maxAttempts
	}
	delay := 250 * time.Millisecond
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
			delay *= 2
		}
		req, err := makeReq()
		if err != nil {
			return nil, err
		}
		resp, err := c.doOnce(req)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if attempt == attempts-1 || !isTransient(err) {
			return nil, err
		}
	}
	return nil, lastErr
}

// PutObject uploads size bytes with the given lowercase-hex payload SHA-256.
// If body is an io.Seeker it is rewound and the PUT retried on transient
// failures; otherwise a single attempt is made.
func (c *Client) PutObject(ctx context.Context, key string, body io.Reader, size int64, payloadSHA256, contentType string, metadata map[string]string) error {
	u, err := c.objectURL(key, nil)
	if err != nil {
		return err
	}
	keys := make([]string, 0, len(metadata))
	for k := range metadata {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	seeker, isSeeker := body.(io.Seeker)
	var start int64
	if isSeeker {
		if pos, err := seeker.Seek(0, io.SeekCurrent); err == nil {
			start = pos
		} else {
			isSeeker = false
		}
	}
	makeReq := func() (*http.Request, error) {
		if isSeeker {
			if _, err := seeker.Seek(start, io.SeekStart); err != nil {
				return nil, err
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, u.String(), body)
		if err != nil {
			return nil, err
		}
		req.ContentLength = size
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		for _, k := range keys {
			req.Header.Set("X-Amz-Meta-"+k, metadata[k])
		}
		c.signRequest(req, payloadSHA256)
		return req, nil
	}
	resp, err := c.doWithRetry(ctx, isSeeker, makeReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return nil
}

// GetObject downloads an object.
func (c *Client) GetObject(ctx context.Context, key string) (*Object, error) {
	u, err := c.objectURL(key, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.doWithRetry(ctx, true, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, err
		}
		c.signRequest(req, sha256HexEmpty())
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	meta := map[string]string{}
	for k, vs := range resp.Header {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-amz-meta-") {
			meta[strings.TrimPrefix(lk, "x-amz-meta-")] = strings.Join(vs, ",")
		}
	}
	return &Object{Body: resp.Body, ContentLength: resp.ContentLength, Metadata: meta}, nil
}

type listResponseXML struct {
	Contents []struct {
		Key          string    `xml:"Key"`
		Size         int64     `xml:"Size"`
		LastModified time.Time `xml:"LastModified"`
	} `xml:"Contents"`
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
}

// listPage fetches one page of a ListObjectsV2 listing.
func (c *Client) listPage(ctx context.Context, prefix, token string) (objs []ObjectInfo, truncated bool, next string, err error) {
	q := url.Values{}
	q.Set("list-type", "2")
	q.Set("max-keys", "1000")
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if token != "" {
		q.Set("continuation-token", token)
	}
	u, err := c.objectURL("", q)
	if err != nil {
		return nil, false, "", err
	}
	resp, err := c.doWithRetry(ctx, true, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, err
		}
		c.signRequest(req, sha256HexEmpty())
		return req, nil
	})
	if err != nil {
		return nil, false, "", err
	}
	defer resp.Body.Close()
	var lr listResponseXML
	if derr := xml.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&lr); derr != nil {
		return nil, false, "", derr
	}
	for _, o := range lr.Contents {
		objs = append(objs, ObjectInfo{Key: o.Key, Size: o.Size, LastModified: o.LastModified})
	}
	return objs, lr.IsTruncated, lr.NextContinuationToken, nil
}

// ListObjects returns all objects under prefix (following pagination).
func (c *Client) ListObjects(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	token := ""
	for {
		objs, truncated, next, err := c.listPage(ctx, prefix, token)
		if err != nil {
			return nil, err
		}
		out = append(out, objs...)
		if !truncated {
			return out, nil
		}
		if next == "" {
			return nil, fmt.Errorf("s3 list truncated without continuation token")
		}
		token = next
	}
}

// Latest returns the most recently modified object under prefix, streaming
// one listing page at a time so memory stays bounded no matter how many
// backups the bucket holds.
func (c *Client) Latest(ctx context.Context, prefix string) (ObjectInfo, error) {
	var best ObjectInfo
	found := false
	token := ""
	for {
		objs, truncated, next, err := c.listPage(ctx, prefix, token)
		if err != nil {
			return ObjectInfo{}, err
		}
		for _, o := range objs {
			if !found || o.LastModified.After(best.LastModified) || (o.LastModified.Equal(best.LastModified) && o.Key > best.Key) {
				best = o
				found = true
			}
		}
		if !truncated {
			break
		}
		if next == "" {
			return ObjectInfo{}, fmt.Errorf("s3 list truncated without continuation token")
		}
		token = next
	}
	if !found {
		return ObjectInfo{}, fmt.Errorf("no objects found under prefix %q", prefix)
	}
	return best, nil
}
