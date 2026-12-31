// Package httpapi exposes the SQLite store over HTTP/JSON.
package httpapi

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ytsruh/liteserve/internal/backup"
	"github.com/ytsruh/liteserve/internal/store"
)

// Config configures the HTTP API.
type Config struct {
	Token            string
	MaxBodyBytes     int64
	MaxResponseBytes int64
	QueryTimeout     time.Duration
	MaxRows          int
	RateLimitPerSec  float64
}

type server struct {
	st      *store.Store
	mgr     *backup.Manager
	cfg     Config
	log     *slog.Logger
	limiter *rateLimiter
}

// NewHandler builds the HTTP handler (without starting a listener).
func NewHandler(st *store.Store, mgr *backup.Manager, cfg Config, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	if cfg.MaxResponseBytes <= 0 {
		cfg.MaxResponseBytes = 16 << 20
	}
	s := &server{st: st, mgr: mgr, cfg: cfg, log: log}
	if cfg.RateLimitPerSec > 0 {
		s.limiter = newRateLimiter(cfg.RateLimitPerSec)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	mux.HandleFunc("POST /v1/query", s.auth(s.handleQuery))
	mux.HandleFunc("POST /v1/execute", s.auth(s.handleExecute))
	mux.HandleFunc("POST /v1/batch", s.auth(s.handleBatch))
	mux.HandleFunc("POST /admin/backup", s.auth(s.handleBackup))
	mux.HandleFunc("GET /admin/status", s.auth(s.handleStatus))
	return s.requestID(s.accessLog(s.routeGuard(mux)))
}

// routeMethods lists the method(s) each route accepts, for JSON-envelope
// 404/405 responses (the mux's own defaults are plain text).
var routeMethods = map[string][]string{
	"/healthz":      {"GET"},
	"/readyz":       {"GET"},
	"/v1/query":     {"POST"},
	"/v1/execute":   {"POST"},
	"/v1/batch":     {"POST"},
	"/admin/backup": {"POST"},
	"/admin/status": {"GET"},
}

// routeGuard short-circuits unknown paths and wrong methods with the same
// JSON error envelope as every other failure, instead of the mux's
// plain-text 404/405 defaults.
func (s *server) routeGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods, known := routeMethods[r.URL.Path]
		if !known {
			writeError(w, r, http.StatusNotFound, "not_found", "not found", nil)
			return
		}
		for _, m := range methods {
			// The mux serves HEAD on GET patterns; pass those through.
			if r.Method == m || (m == http.MethodGet && r.Method == http.MethodHead) {
				next.ServeHTTP(w, r)
				return
			}
		}
		allow := append([]string{}, methods...)
		for _, m := range methods {
			if m == http.MethodGet {
				allow = append(allow, http.MethodHead)
			}
		}
		w.Header().Set("Allow", strings.Join(allow, ", "))
		writeError(w, r, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed", nil)
	})
}

// -- middleware -------------------------------------------------------------

type ctxKey int

const requestIDKey ctxKey = iota

func validRequestID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 33 || id[i] > 126 {
			return false
		}
	}
	return true
}

func (s *server) requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if !validRequestID(id) {
			var b [16]byte
			if _, err := rand.Read(b[:]); err == nil {
				id = hex.EncodeToString(b[:])
			}
		}
		w.Header().Set("X-Request-ID", id)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		ctx := context.WithValue(r.Context(), requestIDKey, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

// Unwrap lets http.NewResponseController reach the underlying connection
// (needed to extend write deadlines for long-running handlers).
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (s *server) accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.log.Info("http",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(),
			"request_id", r.Context().Value(requestIDKey),
		)
	})
}

func (s *server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if tok == "" || subtle.ConstantTimeCompare([]byte(tok), []byte(s.cfg.Token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "missing or invalid token", nil)
			return
		}
		if s.limiter != nil && !s.limiter.allow() {
			retryAfter := 1
			if s.cfg.RateLimitPerSec > 0 {
				retryAfter = int(1/s.cfg.RateLimitPerSec + 0.999)
				if retryAfter < 1 {
					retryAfter = 1
				}
			}
			w.Header().Set("Retry-After", fmt.Sprintf("%d", retryAfter))
			writeError(w, r, http.StatusTooManyRequests, "rate_limited", "too many requests", nil)
			return
		}
		next(w, r)
	}
}

// -- helpers ----------------------------------------------------------------

type rateLimiter struct {
	mu     sync.Mutex
	rate   float64 // tokens per second
	tokens float64
	last   time.Time
}

func newRateLimiter(rate float64) *rateLimiter {
	return &rateLimiter{rate: rate, tokens: rate, last: time.Now()}
}

func (l *rateLimiter) allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.tokens += now.Sub(l.last).Seconds() * l.rate
	if l.tokens > l.rate {
		l.tokens = l.rate
	}
	l.last = now
	if l.tokens >= 1 {
		l.tokens--
		return true
	}
	return false
}

type errorBody struct {
	Code           string `json:"code"`
	Message        string `json:"message"`
	SQLiteCode     int    `json:"sqlite_code,omitempty"`
	Retryable      bool   `json:"retryable,omitempty"`
	StatementIndex *int   `json:"statement_index,omitempty"`
}

type errorEnvelope struct {
	Error errorBody `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	// Encode before writing headers so an encoding failure can never
	// produce a 200 with an empty/truncated body.
	data, err := json.Marshal(v)
	if err != nil {
		status = http.StatusInternalServerError
		data, _ = json.Marshal(errorEnvelope{Error: errorBody{Code: "internal_error", Message: "failed to encode response"}})
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(append(data, '\n'))
}

// classify maps an error to an HTTP status, a stable code, and retryability.
func classify(err error) (status int, code string, retryable bool) {
	var ve *store.ValidationError
	if errors.As(err, &ve) {
		return http.StatusBadRequest, "invalid_sql", false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout, "timeout", true
	}
	if errors.Is(err, context.Canceled) {
		return http.StatusRequestTimeout, "request_cancelled", false
	}
	sc := store.ErrorCode(err)
	primary := sc & 0xff
	switch primary {
	case 5, 6: // SQLITE_BUSY, SQLITE_LOCKED
		return http.StatusServiceUnavailable, "locked", true
	case 9: // SQLITE_INTERRUPT
		return http.StatusServiceUnavailable, "interrupted", true
	case 19: // SQLITE_CONSTRAINT
		return http.StatusConflict, "constraint_violation", false
	case 8: // SQLITE_READONLY
		return http.StatusForbidden, "read_only", false
	case 1: // SQLITE_ERROR (syntax, no such table, ...)
		return http.StatusBadRequest, "sql_error", false
	case 11, 26: // SQLITE_CORRUPT, SQLITE_NOTADB
		return http.StatusInternalServerError, "database_corrupt", false
	case 13: // SQLITE_FULL
		return http.StatusInsufficientStorage, "disk_full", false
	case 14: // SQLITE_CANTOPEN
		return http.StatusServiceUnavailable, "database_unavailable", true
	case 0:
		return http.StatusInternalServerError, "internal_error", false
	default:
		return http.StatusInternalServerError, "sql_error", false
	}
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, message string, err error) {
	body := errorBody{Code: code, Message: message}
	if err != nil {
		var be *store.BatchError
		if errors.As(err, &be) {
			body.Message = be.Err.Error()
			idx := be.Index
			body.StatementIndex = &idx
		} else {
			body.Message = err.Error()
		}
		if sc := store.ErrorCode(err); sc != 0 {
			body.SQLiteCode = sc
		}
	}
	if code == "locked" || code == "rate_limited" {
		body.Retryable = true
	}
	writeJSON(w, status, errorEnvelope{Error: body})
}

func writeErr(w http.ResponseWriter, r *http.Request, err error) {
	status, code, retry := classify(err)
	body := errorBody{Code: code, Message: err.Error(), Retryable: retry}
	if sc := store.ErrorCode(err); sc != 0 {
		body.SQLiteCode = sc
	}
	var be *store.BatchError
	if errors.As(err, &be) {
		idx := be.Index
		body.StatementIndex = &idx
	}
	writeJSON(w, status, errorEnvelope{Error: body})
}

func (s *server) decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeError(w, r, http.StatusRequestEntityTooLarge, "body_too_large", "request body too large", nil)
		} else {
			writeError(w, r, http.StatusBadRequest, "invalid_json", "invalid request body: "+err.Error(), nil)
		}
		return false
	}
	// Reject trailing data.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		writeError(w, r, http.StatusBadRequest, "invalid_json", "unexpected trailing data in request body", nil)
		return false
	}
	return true
}

func (s *server) opCtx(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), s.cfg.QueryTimeout)
}

// -- parameter conversion ---------------------------------------------------

type statementRequest struct {
	SQL    string          `json:"sql"`
	Params json.RawMessage `json:"params"`
}

func convertValue(v any) (any, error) {
	switch t := v.(type) {
	case nil, string, bool:
		return t, nil
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i, nil
		}
		f, err := t.Float64()
		if err != nil {
			return nil, fmt.Errorf("invalid number %q", t.String())
		}
		return f, nil
	case map[string]any:
		if len(t) == 1 {
			if raw, ok := t["$blob"]; ok {
				s, ok := raw.(string)
				if !ok {
					return nil, fmt.Errorf("$blob value must be a base64 string")
				}
				b, err := base64.StdEncoding.DecodeString(s)
				if err != nil {
					return nil, fmt.Errorf("invalid $blob base64: %w", err)
				}
				return b, nil
			}
		}
		return nil, fmt.Errorf("object parameter values are not supported (except $blob)")
	case []any:
		return nil, fmt.Errorf("array parameter values are not supported")
	default:
		return nil, fmt.Errorf("unsupported parameter type %T", v)
	}
}

func decodeRaw(raw json.RawMessage) (any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

// convertParams turns the JSON params value into database/sql arguments:
// an array gives positional args; an object gives sql.Named args.
func convertParams(raw json.RawMessage) ([]any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	v, err := decodeRaw(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	switch t := v.(type) {
	case nil:
		return nil, nil
	case []any:
		out := make([]any, 0, len(t))
		for _, el := range t {
			cv, err := convertValue(el)
			if err != nil {
				return nil, err
			}
			out = append(out, cv)
		}
		return out, nil
	case map[string]any:
		out := make([]any, 0, len(t))
		for k, el := range t {
			cv, err := convertValue(el)
			if err != nil {
				return nil, err
			}
			name := strings.TrimLeft(k, ":@$") // driver matches bare names
			out = append(out, sql.Named(name, cv))
		}
		return out, nil
	default:
		return nil, fmt.Errorf("params must be an array or an object")
	}
}

func (sr statementRequest) toStore() (store.Statement, error) {
	args, err := convertParams(sr.Params)
	if err != nil {
		return store.Statement{}, err
	}
	return store.Statement{SQL: sr.SQL, Params: args}, nil
}

// -- handlers ---------------------------------------------------------------

func (s *server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *server) handleReady(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := s.st.ReadyRead(ctx); err != nil {
		writeError(w, r, http.StatusServiceUnavailable, "not_ready", "database not ready", nil)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

type queryResponse struct {
	Columns     []string `json:"columns"`
	ColumnTypes []string `json:"column_types,omitempty"`
	Rows        [][]any  `json:"rows"`
	Truncated   bool     `json:"truncated"`
}

func (s *server) handleQuery(w http.ResponseWriter, r *http.Request) {
	var req statementRequest
	if !s.decode(w, r, &req) {
		return
	}
	st, err := req.toStore()
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_params", err.Error(), nil)
		return
	}
	ctx, cancel := s.opCtx(r)
	defer cancel()
	res, err := s.st.Query(ctx, st.SQL, st.Params, s.cfg.MaxRows, s.cfg.MaxResponseBytes)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, queryResponse{Columns: res.Columns, ColumnTypes: res.ColumnTypes, Rows: res.Rows, Truncated: res.Truncated})
}

func (s *server) handleExecute(w http.ResponseWriter, r *http.Request) {
	var req statementRequest
	if !s.decode(w, r, &req) {
		return
	}
	st, err := req.toStore()
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_params", err.Error(), nil)
		return
	}
	ctx, cancel := s.opCtx(r)
	defer cancel()
	res, err := s.st.Exec(ctx, st.SQL, st.Params)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

type batchRequest struct {
	Statements []statementRequest `json:"statements"`
}

type batchResponse struct {
	Results []store.ExecResult `json:"results"`
}

func (s *server) handleBatch(w http.ResponseWriter, r *http.Request) {
	var req batchRequest
	if !s.decode(w, r, &req) {
		return
	}
	if len(req.Statements) == 0 {
		writeError(w, r, http.StatusBadRequest, "invalid_batch", "batch must contain at least one statement", nil)
		return
	}
	if len(req.Statements) > store.MaxBatchStatements {
		writeError(w, r, http.StatusBadRequest, "invalid_batch", fmt.Sprintf("batch must contain at most %d statements", store.MaxBatchStatements), nil)
		return
	}
	stmts := make([]store.Statement, 0, len(req.Statements))
	for i, sr := range req.Statements {
		st, err := sr.toStore()
		if err != nil {
			writeError(w, r, http.StatusBadRequest, "invalid_params", err.Error(), &store.BatchError{Index: i, Err: err})
			return
		}
		stmts = append(stmts, st)
	}
	ctx, cancel := s.opCtx(r)
	defer cancel()
	results, err := s.st.Batch(ctx, stmts)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, batchResponse{Results: results})
}

func (s *server) handleBackup(w http.ResponseWriter, r *http.Request) {
	if s.mgr == nil || !s.mgr.Enabled() {
		writeError(w, r, http.StatusServiceUnavailable, "backup_disabled", "s3 backups are not configured", nil)
		return
	}
	timeout := s.cfg.QueryTimeout
	if timeout < 5*time.Minute {
		timeout = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	// The server-level WriteTimeout is sized for SQL operations; a backup
	// may legitimately run for minutes, so extend the deadline for this
	// response (best effort: unsupported on some ResponseWriters).
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(timeout + time.Minute))
	key, err := s.mgr.Backup(ctx)
	if err != nil {
		if errors.Is(err, backup.ErrInProgress) {
			writeError(w, r, http.StatusConflict, "backup_in_progress", err.Error(), nil)
			return
		}
		writeError(w, r, http.StatusInternalServerError, "backup_failed", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"object": key})
}

type statusResponse struct {
	Database     string        `json:"database"`
	Synchronous  string        `json:"synchronous"`
	BackupStatus backup.Status `json:"backup"`
}

func (s *server) handleStatus(w http.ResponseWriter, r *http.Request) {
	bs := backup.Status{}
	if s.mgr != nil {
		bs = s.mgr.Status()
	}
	writeJSON(w, http.StatusOK, statusResponse{
		Database:     s.st.Path(),
		Synchronous:  s.st.Synchronous(),
		BackupStatus: bs,
	})
}
