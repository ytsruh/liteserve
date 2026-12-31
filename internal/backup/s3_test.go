package backup

import (
	"net/http"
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
