package backup

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/ytsruh/liteserve/internal/store"
)

// ErrInProgress is returned when a backup is already running.
var ErrInProgress = errors.New("backup already in progress")

// ErrTargetExists is returned by Restore when the target DB exists and
// force was not given.
var ErrTargetExists = errors.New("target database already exists (pass --force to overwrite)")

// Status summarises backup state for the admin status endpoint.
type Status struct {
	Enabled          bool       `json:"enabled"`
	LastBackupAt     *time.Time `json:"last_backup_at,omitempty"`
	LastBackupObject string     `json:"last_backup_object,omitempty"`
	LastBackupError  string     `json:"last_backup_error,omitempty"`
}

// Manager performs snapshots and restores for one database.
type Manager struct {
	st       *store.Store
	client   *Client
	prefix   string
	dataPath string
	sem      chan struct{}
	mu       sync.Mutex
	status   Status
}

// NewManager builds a Manager. client may be nil (backups disabled).
func NewManager(st *store.Store, client *Client, prefix, dataPath string) *Manager {
	if prefix == "" {
		prefix = "backups"
	}
	prefix = strings.Trim(prefix, "/")
	m := &Manager{st: st, client: client, prefix: prefix, dataPath: dataPath, sem: make(chan struct{}, 1)}
	m.status.Enabled = client != nil
	return m
}

// Enabled reports whether S3 backups are configured.
func (m *Manager) Enabled() bool { return m.client != nil }

// Status returns a copy of the current status.
func (m *Manager) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status
}

// SeedStatusFromLatest populates last-backup fields from the newest object
// already in the bucket, so /admin/status is meaningful after a restart
// before this process has taken a backup. It never overwrites a status
// recorded by an actual backup in this process.
func (m *Manager) SeedStatusFromLatest(ctx context.Context) error {
	if m.client == nil {
		return errors.New("s3 backups are not configured")
	}
	latest, err := m.client.Latest(ctx, m.prefix+"/")
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.status.LastBackupAt == nil && m.status.LastBackupObject == "" {
		at := latest.LastModified
		m.status.LastBackupAt = &at
		m.status.LastBackupObject = latest.Key
	}
	return nil
}

func (m *Manager) setStatus(err error, key string, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		m.status.LastBackupError = err.Error()
		return
	}
	m.status.LastBackupAt = &at
	m.status.LastBackupObject = key
	m.status.LastBackupError = ""
}

// Backup takes a snapshot of the live database and uploads it to S3.
// It returns the object key. Only one backup runs at a time.
func (m *Manager) Backup(ctx context.Context) (string, error) {
	if m.client == nil {
		return "", errors.New("s3 backups are not configured")
	}
	if m.st == nil {
		return "", errors.New("backup requires a database store")
	}
	select {
	case m.sem <- struct{}{}:
	default:
		return "", ErrInProgress
	}
	defer func() { <-m.sem }()

	key, err := m.doBackup(ctx)
	if err != nil {
		m.setStatus(err, "", time.Now())
	} else {
		m.setStatus(nil, key, time.Now())
	}
	return key, err
}

func (m *Manager) doBackup(ctx context.Context) (string, error) {
	dir := filepath.Dir(m.dataPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	snapFile, err := os.CreateTemp(dir, ".liteserve-snapshot-*.db")
	if err != nil {
		return "", err
	}
	snapPath := snapFile.Name()
	snapFile.Close()
	os.Remove(snapPath) // VACUUM INTO requires a non-existent target.
	defer os.Remove(snapPath)
	if err := m.st.Snapshot(ctx, snapPath); err != nil {
		return "", fmt.Errorf("snapshot: %w", err)
	}
	// Verify before uploading so a corrupt snapshot is caught now, not
	// discovered during a disaster restore.
	if err := store.IntegrityCheck(snapPath); err != nil {
		return "", fmt.Errorf("snapshot integrity: %w", err)
	}

	gzFile, err := os.CreateTemp(dir, ".liteserve-backup-*.db.gz")
	if err != nil {
		return "", err
	}
	gzPath := gzFile.Name()
	defer os.Remove(gzPath)

	rawHash := sha256.New()
	cgzHash := sha256.New()
	snap, err := os.Open(snapPath)
	if err != nil {
		gzFile.Close()
		return "", err
	}
	gw := gzip.NewWriter(io.MultiWriter(gzFile, cgzHash))
	_, copyErr := io.Copy(gw, io.TeeReader(snap, rawHash))
	snap.Close()
	gwErr := gw.Close()
	if copyErr != nil {
		gzFile.Close()
		return "", copyErr
	}
	if gwErr != nil {
		gzFile.Close()
		return "", gwErr
	}
	if err := gzFile.Close(); err != nil {
		return "", err
	}

	info, err := os.Stat(gzPath)
	if err != nil {
		return "", err
	}
	now := time.Now().UTC()
	key := path.Join(m.prefix, now.Format("2006/01/02/150405")+"-"+fmt.Sprint(now.UnixNano())+".db.gz")

	f, err := os.Open(gzPath)
	if err != nil {
		return "", err
	}
	defer f.Close()
	err = m.client.PutObject(ctx, key, f, info.Size(), hex.EncodeToString(cgzHash.Sum(nil)), "application/gzip", map[string]string{
		"sha256": hex.EncodeToString(rawHash.Sum(nil)),
	})
	if err != nil {
		return "", fmt.Errorf("upload: %w", err)
	}
	return key, nil
}

// Restore downloads a snapshot and installs it as the database at dataPath.
// The server must be stopped. If objectKey is empty the latest backup is used.
// An existing database is only replaced when force is true.
func (m *Manager) Restore(ctx context.Context, objectKey string, force bool) (string, error) {
	if m.client == nil {
		return "", errors.New("s3 backups are not configured")
	}
	target := m.dataPath
	for _, p := range []string{target, target + "-wal", target + "-shm", target + "-journal"} {
		if _, err := os.Stat(p); err == nil && !force {
			return "", ErrTargetExists
		}
	}
	key := objectKey
	if key == "" {
		latest, err := m.client.Latest(ctx, m.prefix+"/")
		if err != nil {
			return "", err
		}
		key = latest.Key
	}
	obj, err := m.client.GetObject(ctx, key)
	if err != nil {
		return "", err
	}
	defer obj.Body.Close()

	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	tmpFile, err := os.CreateTemp(dir, ".liteserve-restore-*.db")
	if err != nil {
		return "", err
	}
	tmpPath := tmpFile.Name()
	defer os.Remove(tmpPath)

	gr, err := gzip.NewReader(obj.Body)
	if err != nil {
		tmpFile.Close()
		return "", fmt.Errorf("decompress: %w", err)
	}
	h := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(tmpFile, h), gr)
	gr.Close()
	if copyErr == nil {
		copyErr = tmpFile.Sync()
	}
	tmpFile.Close()
	if copyErr != nil {
		return "", copyErr
	}
	if want := obj.Metadata["sha256"]; want != "" {
		if got := hex.EncodeToString(h.Sum(nil)); !strings.EqualFold(got, want) {
			return "", fmt.Errorf("checksum mismatch: got %s want %s", got, want)
		}
	}
	if err := store.IntegrityCheck(tmpPath); err != nil {
		return "", err
	}
	// Stage the old sidecars aside (rather than deleting them) so a
	// failed rename leaves the previous database + WAL fully intact.
	// Only after the new database is in place are they removed; if that
	// removal fails the staged names are not ones SQLite will ever open,
	// so they are harmless leftovers.
	type stagedFile struct{ from, to string }
	var staged []stagedFile
	rollback := func() {
		for _, sf := range staged {
			os.Rename(sf.to, sf.from)
		}
	}
	for _, suf := range []string{"-wal", "-shm", "-journal"} {
		from := target + suf
		to := from + ".liteserve-old"
		if _, err := os.Stat(from); err != nil {
			continue
		}
		if err := os.Rename(from, to); err != nil {
			rollback()
			return "", fmt.Errorf("stage existing sidecar %s: %w", suf, err)
		}
		staged = append(staged, stagedFile{from: from, to: to})
	}
	if err := os.Rename(tmpPath, target); err != nil {
		rollback()
		return "", err
	}
	for _, sf := range staged {
		os.Remove(sf.to)
	}
	syncDir(dir)
	return key, nil
}

func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	d.Sync()
	d.Close()
}
