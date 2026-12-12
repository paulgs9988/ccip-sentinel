package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/db"
)

func TestOpenAPIResponseSchemas(t *testing.T) {
	pool, _, server, clock := newMessageTestServer(t)
	seedConformanceRows(t, pool, clock.Now())
	address := append(make([]byte, 19), byte(0xaa))
	seedMessage(t, pool, 1, clock.Now().Add(-2*time.Hour), address,
		append(make([]byte, 12), address...))
	loader := openapi3.NewLoader()
	document, err := loader.LoadFromFile("../../api/openapi.yaml")
	if err != nil {
		t.Fatalf("load OpenAPI: %v", err)
	}
	if err := document.Validate(context.Background()); err != nil {
		t.Fatalf("validate OpenAPI: %v", err)
	}
	tests := []struct {
		name   string
		path   string
		status int
		schema string
	}{
		{"meta", "/api/v1/meta", 200, "Meta"},
		{"chains", "/api/v1/chains", 200, "ChainList"},
		{"chain", "/api/v1/chains/5009297550715157269", 200, "Chain"},
		{"providers", "/api/v1/providers", 200, "ProviderList"},
		{"sync", "/api/v1/sync", 200, "SyncStreamList"},
		{"reorgs", "/api/v1/reorgs", 200, "ReorgPage"},
		{"reconciliations", "/api/v1/reconciliations", 200, "ReconciliationPage"},
		{"incidents", "/api/v1/incidents", 200, "IncidentPage"},
		{"incident not found", "/api/v1/incidents/999", 404, "Problem"},
		{"messages", "/api/v1/messages", 200, "MessagePage"},
		{"message", "/api/v1/messages/" + testMessageHex(), 200, "MessageDetail"},
		{"lanes", "/api/v1/lanes", 200, "LanePage"},
		{"overview", "/api/v1/stats/overview", 200, "Overview"},
		{"latency", "/api/v1/stats/latency", 200, "LatencyStats"},
		{"alerts", "/api/v1/alerts/rules", 200, "AlertRuleList"},
		{"health", "/healthz", 200, "Liveness"},
		{"ready", "/readyz", 200, "Readiness"},
		{"bad request", "/api/v1/messages?unknown=x", 400, "Problem"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response := getResponse(t, server.Client(), server.URL+test.path)
			defer func() { _ = response.Body.Close() }()
			body, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatalf("read response: %v", err)
			}
			if response.StatusCode != test.status {
				t.Fatalf("status = %d, want %d, body %s", response.StatusCode, test.status, body)
			}
			if response.Header.Get("Cache-Control") != "no-store" || response.Header.Get("X-Request-Id") == "" {
				t.Fatalf("required headers absent: %v", response.Header)
			}
			var value any
			if err := json.Unmarshal(body, &value); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			schema := document.Components.Schemas[test.schema]
			if schema == nil {
				t.Fatalf("schema %s is absent", test.schema)
			}
			if err := schema.Value.VisitJSON(value); err != nil {
				t.Fatalf("response violates %s: %v\nbody: %s", test.schema, err, body)
			}
		})
	}
}

func seedConformanceRows(t *testing.T, pool *pgxpool.Pool, now time.Time) {
	t.Helper()
	ctx := context.Background()
	hash := fixedBytes(180)
	statements := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO provider_status (
chain_id, name, host, state, circuit, latency_p50_ms, latency_p95_ms, success_rate,
requests_per_minute, rate_limited, consecutive_failures, head_number, head_lag_blocks,
supports_finalized, last_success_at, window_seconds, reporter, updated_at
) VALUES (1, 'primary', 'https://rpc.example', 'healthy', 'closed', 10, 20, 1,
30, 0, 0, 100, 0, true, $1, 300, 'test', $1)`, []any{now}},
		{`INSERT INTO reorgs (
chain_id, detected_at, ancestor_number, ancestor_hash, old_tip_number, old_tip_hash,
new_head_number, new_head_hash, depth, blocks_orphaned, logs_orphaned, beyond_finality
) VALUES (1, $1, 90, $2, 100, $2, 101, $2, 10, 10, 3, false)`, []any{now, hash}},
		{`INSERT INTO reconciliation_runs (
chain_id, from_block, to_block, checked_at, outcome, logs_stored, logs_refetched, missing, extra
) VALUES (1, 1, 10, $1, 'match', 2, 2, 0, 0)`, []any{now}},
		{`INSERT INTO incidents (
kind, dedup_key, severity, status, title, summary, provenance, data_source, chain_id,
evidence, opened_at, updated_at
) VALUES ('head_stalled', 'conformance', 'warning', 'open', 'Head stalled', 'No new head',
'observed', 'live', 1, '[{"label":"chain","value":"source"}]', $1, $1)`, []any{now}},
	}
	for _, statement := range statements {
		if _, err := pool.Exec(ctx, statement.query, statement.args...); err != nil {
			t.Fatalf("seed conformance row: %v", err)
		}
	}
}

func TestNoUndocumentedSuccessStatus(t *testing.T) {
	_, _, server, _ := newMessageTestServer(t)
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, server.URL+"/api/v1/messages", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		t.Fatalf("undocumented method returned success %d", response.StatusCode)
	}
}

func TestEveryAPIOperationRejectsUnknownParameter(t *testing.T) {
	_, _, server, _ := newMessageTestServer(t)
	paths := []string{
		"/api/v1/meta", "/api/v1/chains", "/api/v1/chains/" + testSourceSelector.String(),
		"/api/v1/providers", "/api/v1/sync", "/api/v1/reorgs", "/api/v1/reconciliations",
		"/api/v1/incidents", "/api/v1/incidents/1", "/api/v1/messages",
		"/api/v1/messages/" + testMessageHex(), "/api/v1/lanes", "/api/v1/stats/overview",
		"/api/v1/stats/latency", "/api/v1/alerts/rules", "/api/v1/stream",
	}
	for _, path := range paths {
		response := getResponse(t, server.Client(), server.URL+path+"?unknown=value")
		body, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if response.StatusCode != http.StatusBadRequest ||
			response.Header.Get("Content-Type") != "application/problem+json" {
			t.Fatalf("GET %s = %d %q body %s", path, response.StatusCode,
				response.Header.Get("Content-Type"), body)
		}
		var problem any
		if err := json.Unmarshal(body, &problem); err != nil {
			t.Fatalf("decode %s problem: %v", path, err)
		}
	}
}

func TestReadinessUnavailableResponse(t *testing.T) {
	pool, _, _, _ := newMessageTestServer(t)
	request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz?ignored=true", nil)
	recorder := httptest.NewRecorder()
	ReadinessHandler(pool, expectedSchemaVersion(db.Migrations)+1, time.Second).ServeHTTP(recorder, request)
	response := recorder.Result()
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusServiceUnavailable ||
		response.Header.Get("Cache-Control") != "no-store" || response.Header.Get("X-Request-Id") == "" {
		t.Fatalf("unavailable readiness = %d %v", response.StatusCode, response.Header)
	}
	var body map[string]any
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode unavailable readiness: %v", err)
	}
	if body["status"] != "not_ready" {
		t.Fatalf("unavailable readiness body = %#v", body)
	}
}

func TestEveryQueryOperationDefaultErrorResponse(t *testing.T) {
	pool, apiServer, server, _ := newMessageTestServer(t)
	apiServer.Close()
	pool.Close()
	paths := []string{
		"/api/v1/meta", "/api/v1/chains", "/api/v1/chains/" + testSourceSelector.String(),
		"/api/v1/providers", "/api/v1/sync", "/api/v1/reorgs", "/api/v1/reconciliations",
		"/api/v1/incidents", "/api/v1/incidents/1", "/api/v1/messages",
		"/api/v1/messages/" + testMessageHex(), "/api/v1/lanes", "/api/v1/stats/overview",
		"/api/v1/stats/latency", "/api/v1/alerts/rules",
	}
	for _, path := range paths {
		response := getResponse(t, server.Client(), server.URL+path)
		body, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if response.StatusCode != http.StatusInternalServerError ||
			response.Header.Get("Content-Type") != "application/problem+json" {
			t.Fatalf("GET %s = %d %q body %s", path, response.StatusCode,
				response.Header.Get("Content-Type"), body)
		}
	}
}
