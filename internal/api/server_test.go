package api

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	testSourceSelector = core.ChainSelector(5009297550715157269)
	testDestSelector   = core.ChainSelector(4949039107694359620)
)

func TestEveryOperationSmoke(t *testing.T) {
	pool := testkit.NewDB(t)
	now := time.Date(2026, 12, 11, 10, 45, 0, 0, time.UTC)
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 1, Selector: testSourceSelector,
		Name: "source", DisplayName: "Source", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 42161, Selector: testDestSelector,
		Name: "dest", DisplayName: "Dest", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	seedAPIState(t, pool, now)
	clock := testkit.NewClock(now)
	config := DefaultConfig()
	config.Meta = MetaConfig{Version: "test", Commit: "abc", BuiltAt: now.Add(-time.Hour), StartedAt: now}
	config.Policies = map[core.ChainID]PolicyConfig{
		1:     {Source: "preset", ExpectedFinalitySeconds: 900},
		42161: {Source: "preset", ExpectedFinalitySeconds: 900},
	}
	server, err := New(pool, clock, config, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	t.Cleanup(server.Close)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)

	paths := []string{
		"/api/v1/meta", "/api/v1/chains", "/api/v1/chains/5009297550715157269",
		"/api/v1/providers", "/api/v1/sync", "/api/v1/reorgs", "/api/v1/reconciliations",
		"/api/v1/incidents", "/api/v1/messages", "/api/v1/lanes", "/api/v1/stats/overview",
		"/api/v1/stats/latency", "/api/v1/alerts/rules", "/healthz", "/readyz",
	}
	client := httpServer.Client()
	for _, path := range paths {
		t.Run(strings.ReplaceAll(path, "/", "_"), func(t *testing.T) {
			response := getResponse(t, client, httpServer.URL+path)
			defer func() { _ = response.Body.Close() }()
			body, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			if response.StatusCode != http.StatusOK {
				t.Fatalf("GET %s = %d, body %s", path, response.StatusCode, body)
			}
			if response.Header.Get("Cache-Control") != "no-store" || response.Header.Get("X-Request-Id") == "" {
				t.Fatalf("GET %s headers = %v", path, response.Header)
			}
		})
	}

	for _, path := range []string{"/api/v1/chains/1", "/api/v1/incidents/1",
		"/api/v1/messages/0x" + strings.Repeat("00", 32)} {
		response := getResponse(t, client, httpServer.URL+path)
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s = %d, body %s", path, response.StatusCode, body)
		}
	}

	response := getResponse(t, streamHTTPClient(t), httpServer.URL+"/api/v1/stream?topics=messages")
	reader := bufio.NewReader(response.Body)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read stream: %v", err)
	}
	_ = response.Body.Close()
	if line != "event: resync\n" {
		t.Fatalf("first stream line = %q", line)
	}
}

func seedAPIState(t *testing.T, pool *pgxpool.Pool, now time.Time) {
	t.Helper()
	ctx := context.Background()
	hash := make([]byte, 32)
	hash[31] = 1
	for _, chainID := range []int64{1, 42161} {
		addressLast := byte(1)
		if chainID == 42161 {
			addressLast = 177
		}
		_, err := pool.Exec(ctx, `INSERT INTO chain_state (
chain_id, status, head_number, head_hash, head_time, head_observed_at,
safe_number, safe_hash, finalized_number, finalized_hash, finalized_time,
finalized_observed_at, updated_at
) VALUES ($1, 'live', 100, $2, $3, $4, 95, $2, 90, $2, $3, $4, $4)`,
			chainID, hash, now, now)
		if err != nil {
			t.Fatalf("insert chain state: %v", err)
		}
		_, err = pool.Exec(ctx, `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
to_block, next_block, status, created_at, updated_at
) VALUES ($1, 'live', 'live', $2, '{"addresses":[],"topic0":[]}', 1, $3,
NULL, 101, 'active', $4, $4)`, chainID, hash, now.Add(-24*time.Hour), now)
		if err != nil {
			t.Fatalf("insert cursor: %v", err)
		}
		_, err = pool.Exec(ctx, `INSERT INTO contracts (
chain_id, address, role, supported, type_and_version,
ramps_read_block_number, ramps_read_block_time, ramps_read_at,
origin, first_seen_at, last_seen_at
) VALUES ($1, $2, 'router', true, 'Router 1.2.0', 100, $3, $4,
'configured', $4, $4)`, chainID, append(make([]byte, 19), addressLast), now, now)
		if err != nil {
			t.Fatalf("insert router: %v", err)
		}
	}
	_, err := pool.Exec(ctx, `INSERT INTO lanes (source_selector, dest_selector, created_at)
VALUES ($1::numeric, $2::numeric, $3)`, testSourceSelector.String(), testDestSelector.String(), now)
	if err != nil {
		t.Fatalf("insert lane: %v", err)
	}
}
