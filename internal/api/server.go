package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/db"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/prometheus/client_golang/prometheus"
)

type queryResult struct {
	Status int
	Body   any
}

type apiError struct {
	Status int
	Detail string
	Err    error
}

type queryHandler func(context.Context, pgx.Tx, *http.Request) (queryResult, *apiError)

// Server is the read-only API and its process-wide event-stream listener.
type Server struct {
	pool    *pgxpool.Pool
	clock   core.Clock
	config  Config
	metrics *metrics
	mux     *http.ServeMux
	stream  *streamHub
}

// New constructs an API server. Call Close when the process stops.
func New(pool *pgxpool.Pool, clock core.Clock, config Config, registerer prometheus.Registerer) (*Server, error) {
	if pool == nil {
		return nil, fmt.Errorf("api: database pool is required")
	}
	if clock == nil {
		return nil, fmt.Errorf("api: clock is required")
	}
	config, err := configWithDefaults(config)
	if err != nil {
		return nil, err
	}
	apiMetrics, err := newMetrics(registerer)
	if err != nil {
		return nil, err
	}
	server := &Server{pool: pool, clock: clock, config: config, metrics: apiMetrics, mux: http.NewServeMux()}
	server.stream = newStreamHub(pool, clock, config, apiMetrics)
	server.routes()
	server.stream.start()
	return server, nil
}

// Handler returns the handler for every operation in the OpenAPI document
// except /metrics, whose wiring is owned by the process.
func (s *Server) Handler() http.Handler { return s.mux }

// ServeHTTP lets Server itself be mounted as an http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

// Close stops the process-wide notification listener and releases streams.
func (s *Server) Close() { s.stream.close() }

func (s *Server) routes() {
	s.query("/api/v1/meta", s.getMeta)
	s.query("/api/v1/chains", s.listChains)
	s.query("/api/v1/chains/{chainSelector}", s.getChain)
	s.query("/api/v1/providers", s.listProviders)
	s.query("/api/v1/sync", s.listSyncStreams)
	s.query("/api/v1/reorgs", s.listReorgs)
	s.query("/api/v1/reconciliations", s.listReconciliations)
	s.query("/api/v1/incidents", s.listIncidents)
	s.query("/api/v1/incidents/{incidentId}", s.getIncident)
	s.query("/api/v1/messages", s.listMessages)
	s.query("/api/v1/messages/{messageId}", s.getMessage)
	s.query("/api/v1/lanes", s.listLanes)
	s.query("/api/v1/stats/overview", s.getStatsOverview)
	s.query("/api/v1/stats/latency", s.getStatsLatency)
	s.query("/api/v1/alerts/rules", s.listAlertRules)
	s.mux.Handle("/api/v1/stream", s.getOnly("/api/v1/stream", true, http.HandlerFunc(s.serveStream)))
	s.mux.Handle("/api/v1/", s.measured("/api/v1/*", false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := prepareResponse(w)
		writeProblem(w, r, requestID, http.StatusNotFound, "no API operation matches this path")
	})))
	s.mux.Handle("/api/v1", s.measured("/api/v1/*", false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := prepareResponse(w)
		writeProblem(w, r, requestID, http.StatusNotFound, "no API operation matches this path")
	})))
	s.mux.Handle("GET /healthz", s.measured("/healthz", false, HealthHandler()))
	s.mux.Handle("GET /readyz", s.measured("/readyz", false,
		ReadinessHandler(s.pool, expectedSchemaVersion(db.Migrations), s.config.QueryTimeout)))
}

func (s *Server) query(route string, handler queryHandler) {
	s.mux.Handle(route, s.getOnly(route, false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.serveQuery(w, r, handler)
	})))
}

func (s *Server) getOnly(route string, stream bool, next http.Handler) http.Handler {
	return s.measured(route, stream, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			next.ServeHTTP(w, r)
		case http.MethodHead:
			next.ServeHTTP(&headResponseWriter{ResponseWriter: w}, r)
		default:
			requestID := prepareResponse(w)
			w.Header().Set("Allow", http.MethodGet+", "+http.MethodHead)
			writeProblem(w, r, requestID, http.StatusMethodNotAllowed, "this operation only supports GET and HEAD")
		}
	}))
}

type headResponseWriter struct {
	http.ResponseWriter
}

func (*headResponseWriter) Write(body []byte) (int, error) { return len(body), nil }

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) Flush() {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(body)
}

func (s *Server) measured(route string, stream bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := s.clock.Now()
		wrapped := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(wrapped, r)
		status := wrapped.status
		if status == 0 {
			status = http.StatusOK
		}
		s.metrics.requests.WithLabelValues(route, strconv.Itoa(status)).Inc()
		if !stream {
			s.metrics.duration.WithLabelValues(route).Observe(s.clock.Now().Sub(started).Seconds())
		}
	})
}

func (s *Server) serveQuery(w http.ResponseWriter, r *http.Request, handler queryHandler) {
	requestID := prepareResponse(w)
	ctx, cancel := context.WithTimeout(r.Context(), s.config.QueryTimeout)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		writeProblem(w, r, requestID, http.StatusInternalServerError, "the request could not be completed")
		return
	}
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		if recovered := recover(); recovered != nil {
			slog.Error("HTTP API handler panicked", "request_id", requestID, "panic", recovered)
			writeProblem(w, r, requestID, http.StatusInternalServerError, "the request could not be completed")
		}
	}()
	timeoutMillis := max(int64(1), s.config.QueryTimeout.Milliseconds())
	if _, err := tx.Exec(ctx, `SELECT set_config('statement_timeout', $1, true)`,
		strconv.FormatInt(timeoutMillis, 10)+"ms"); err != nil {
		writeProblem(w, r, requestID, http.StatusInternalServerError, "the request could not be completed")
		return
	}
	result, apiErr := handler(ctx, tx, r)
	if apiErr != nil {
		writeProblem(w, r, requestID, apiErr.Status, apiErr.Detail)
		return
	}
	if err := tx.Commit(ctx); err != nil {
		writeProblem(w, r, requestID, http.StatusInternalServerError, "the request could not be completed")
		return
	}
	writeJSON(w, result.Status, result.Body)
}

func expectedSchemaVersion(migrations fs.FS) int {
	paths, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return 0
	}
	maximum := 0
	for _, path := range paths {
		name := filepath.Base(path)
		prefix, _, ok := strings.Cut(name, "_")
		if !ok {
			continue
		}
		version, parseErr := strconv.Atoi(prefix)
		if parseErr == nil && version > maximum {
			maximum = version
		}
	}
	return maximum
}

func badRequest(err error) *apiError {
	return &apiError{Status: http.StatusBadRequest, Detail: err.Error(), Err: err}
}

func notFound(detail string) *apiError {
	return &apiError{Status: http.StatusNotFound, Detail: detail}
}

func internalError(err error) *apiError {
	return &apiError{Status: http.StatusInternalServerError, Detail: "the request could not be completed", Err: err}
}

var requestSequence atomic.Uint64

func prepareResponse(w http.ResponseWriter) string {
	requestID := newRequestID()
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Request-Id", requestID)
	return requestID
}

func newRequestID() string {
	var bytes [12]byte
	if _, err := rand.Read(bytes[:]); err == nil {
		return "req-" + hex.EncodeToString(bytes[:])
	}
	return "req-fallback-" + strconv.FormatUint(requestSequence.Add(1), 10)
}

// HealthHandler returns the process liveness handler. It is independent of
// the API role and can be mounted by every role.
func HealthHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		prepareResponse(w)
		writeJSON(w, http.StatusOK, object{"status": "ok"})
	})
}

// ReadinessHandler returns a database and schema readiness handler. It is
// independent of the API role and can be mounted by every role.
func ReadinessHandler(pool *pgxpool.Pool, schemaVersion int, timeout time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prepareResponse(w)
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		checks := []object{{"name": "database", "ok": false}, {"name": "schema", "ok": false}}
		status := http.StatusServiceUnavailable
		if pool == nil {
			checks[0]["detail"] = "database is not configured"
			writeJSON(w, status, object{"status": "not_ready", "checks": checks})
			return
		}
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		if err != nil {
			checks[0]["detail"] = "database did not answer"
			writeJSON(w, status, object{"status": "not_ready", "checks": checks})
			return
		}
		checks[0]["ok"] = true
		var version int
		err = tx.QueryRow(ctx, `SELECT COALESCE(max(version), 0) FROM schema_migrations`).Scan(&version)
		rollbackErr := tx.Rollback(context.WithoutCancel(ctx))
		if err == nil && rollbackErr == nil && version == schemaVersion {
			checks[1]["ok"] = true
			checks[1]["detail"] = fmt.Sprintf("version %d", version)
			status = http.StatusOK
			writeJSON(w, status, object{"status": "ready", "checks": checks})
			return
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			checks[1]["detail"] = "schema version could not be read"
		} else {
			checks[1]["detail"] = fmt.Sprintf("the database schema is at version %d; this binary expects version %d", version, schemaVersion)
		}
		writeJSON(w, status, object{"status": "not_ready", "checks": checks})
	})
}

func optionalTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return timestamp(value)
}
