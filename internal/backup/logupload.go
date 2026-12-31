package backup

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// LogPrefix is the S3 prefix for uploaded log files. It is deliberately
// separate from the backup prefix: restore/latest scan the backup prefix,
// and a log must never be mistaken for a database snapshot there.
const LogPrefix = "logs"

// gzipToTemp gzips srcPath into a temp file in dir (matching pattern),
// returning its path and the lowercase-hex SHA-256 of the raw and gzipped
// bytes. The caller owns gzPath and must remove it.
func gzipToTemp(srcPath, dir, pattern string) (gzPath, rawSHA, gzSHA string, err error) {
	gzFile, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return "", "", "", err
	}
	gzPath = gzFile.Name()
	rawHash := sha256.New()
	cgzHash := sha256.New()
	snap, err := os.Open(srcPath)
	if err != nil {
		gzFile.Close()
		return "", "", "", err
	}
	gw := gzip.NewWriter(io.MultiWriter(gzFile, cgzHash))
	_, copyErr := io.Copy(gw, io.TeeReader(snap, rawHash))
	snap.Close()
	gwErr := gw.Close()
	if copyErr != nil {
		gzFile.Close()
		return "", "", "", copyErr
	}
	if gwErr != nil {
		gzFile.Close()
		return "", "", "", gwErr
	}
	if err := gzFile.Close(); err != nil {
		return "", "", "", err
	}
	return gzPath, hex.EncodeToString(rawHash.Sum(nil)), hex.EncodeToString(cgzHash.Sum(nil)), nil
}

// UploadLogFile gzips the closed daily log file at logPath (named
// liteserve-YYYY-MM-DD.log) and uploads it to
// logs/YYYY/MM/DD/liteserve-YYYY-MM-DD.log.gz, with the raw file's
// SHA-256 as x-amz-meta-sha256 (same convention as database backups).
// It returns the object key. Only call this for closed files: uploading
// a still-open file would capture a torn, partial day.
func UploadLogFile(ctx context.Context, client *Client, logPath string) (string, error) {
	if client == nil {
		return "", fmt.Errorf("s3 log upload requires an s3 client")
	}
	base := filepath.Base(logPath)
	dayStr := strings.TrimSuffix(strings.TrimPrefix(base, "liteserve-"), ".log")
	day, err := time.Parse("2006-01-02", dayStr)
	if err != nil {
		return "", fmt.Errorf("log filename %q does not encode a day: %w", base, err)
	}
	dir := filepath.Dir(logPath)
	gzPath, rawSHA, gzSHA, err := gzipToTemp(logPath, dir, ".liteserve-log-*.log.gz")
	if err != nil {
		return "", err
	}
	defer os.Remove(gzPath)

	info, err := os.Stat(gzPath)
	if err != nil {
		return "", err
	}
	key := path.Join(LogPrefix, day.Format("2006/01/02"), base+".gz")
	f, err := os.Open(gzPath)
	if err != nil {
		return "", err
	}
	defer f.Close()
	if err := client.PutObject(ctx, key, f, info.Size(), gzSHA, "application/gzip", map[string]string{
		"sha256": rawSHA,
	}); err != nil {
		return "", fmt.Errorf("upload log: %w", err)
	}
	return key, nil
}
