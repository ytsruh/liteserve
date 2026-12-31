// Package backup implements S3-compatible snapshot storage using only the
// standard library: SigV4-signed HTTP requests against an S3-compatible API.
package backup

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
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
	ForcePathStyle  bool // http://endpoint/bucket/key instead of bucket.endpoint/key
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
	return &Client{cfg: cfg, http: &http.Client{}}, nil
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

func (c *Client) do(req *http.Request) (*http.Response, error) {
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
		return nil, fmt.Errorf("s3: %s: %s (HTTP %d)", xe.Code, xe.Message, resp.StatusCode)
	}
	return nil, fmt.Errorf("s3: unexpected HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
}

// PutObject uploads size bytes with the given lowercase-hex payload SHA-256.
func (c *Client) PutObject(ctx context.Context, key string, body io.Reader, size int64, payloadSHA256, contentType string, metadata map[string]string) error {
	u, err := c.objectURL(key, nil)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u.String(), body)
	if err != nil {
		return err
	}
	req.ContentLength = size
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	keys := make([]string, 0, len(metadata))
	for k := range metadata {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		req.Header.Set("X-Amz-Meta-"+k, metadata[k])
	}
	c.sign(req, payloadSHA256)
	resp, err := c.do(req)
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	c.sign(req, sha256HexEmpty())
	resp, err := c.do(req)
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

// ListObjects returns all objects under prefix (following pagination).
func (c *Client) ListObjects(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	token := ""
	for {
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
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, err
		}
		c.sign(req, sha256HexEmpty())
		resp, err := c.do(req)
		if err != nil {
			return nil, err
		}
		var lr listResponseXML
		derr := xml.NewDecoder(resp.Body).Decode(&lr)
		resp.Body.Close()
		if derr != nil {
			return nil, derr
		}
		for _, o := range lr.Contents {
			out = append(out, ObjectInfo{Key: o.Key, Size: o.Size, LastModified: o.LastModified})
		}
		if !lr.IsTruncated {
			return out, nil
		}
		token = lr.NextContinuationToken
		if token == "" {
			return out, nil
		}
	}
}

// Latest returns the most recently modified object under prefix.
func (c *Client) Latest(ctx context.Context, prefix string) (ObjectInfo, error) {
	objs, err := c.ListObjects(ctx, prefix)
	if err != nil {
		return ObjectInfo{}, err
	}
	if len(objs) == 0 {
		return ObjectInfo{}, fmt.Errorf("no objects found under prefix %q", prefix)
	}
	best := objs[0]
	for _, o := range objs[1:] {
		if o.LastModified.After(best.LastModified) || (o.LastModified.Equal(best.LastModified) && o.Key > best.Key) {
			best = o
		}
	}
	return best, nil
}
