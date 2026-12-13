package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	plannerMessageCount   = 200_000
	plannerExecutionCount = 40_000
	plannerRootCount      = 50_000
)

type planCase struct {
	name    string
	query   string
	args    []any
	indexes []string
}

func TestPlanLargeAPITables(t *testing.T) {
	if value, present := os.LookupEnv("SENTINEL_TEST_PLANS"); !present || value != "1" {
		t.Skip("set SENTINEL_TEST_PLANS=1 to build the large planner fixture")
	}
	pool, databaseURL := testkit.NewDBURL(t)
	now := time.Date(2026, 12, 11, 10, 45, 0, 0, time.UTC)
	seedPlanFixture(t, pool, now)

	states := []string{"sent", "source_finalized", "committed", "failed", "executed"}
	cases := make([]planCase, 0, 20)
	for _, sort := range []struct {
		name, column, direction, operator, index string
	}{
		{"sentAt_desc", "m.ordering_time", "DESC", "<", "messages_order"},
		{"sentAt_asc", "m.ordering_time", "ASC", ">", "messages_order"},
		{"updatedAt_desc", "m.updated_at", "DESC", "<", "messages_updated"},
	} {
		base := messageListBase + ` AND m.state = ANY($1::text[])`
		query, args := buildMessagePageQuery(base, []any{states}, sort.column, sort.direction,
			sort.operator, nil, nil, 51)
		cases = append(cases, planCase{"messages_" + sort.name, query, args, []string{sort.index}})
	}
	hash := fixedBytes(100)
	for _, lookup := range []struct {
		name      string
		includeID bool
	}{
		{"txHash", false}, {"q_hash", true},
	} {
		base := `WITH ` + messageHashLookupCTE("plan_ids", 1, lookup.includeID) + "\n" +
			messageListBase + ` AND m.message_id IN (SELECT message_id FROM plan_ids)`
		query, args := buildMessagePageQuery(base, []any{hash}, "m.ordering_time", "DESC", "<", nil, nil, 51)
		cases = append(cases, planCase{"messages_" + lookup.name, query, args,
			[]string{"message_sends_tx", "message_executions_tx", "commit_roots_tx", "messages_sequence"}})
	}
	pair := lanePair{Source: "1001", Dest: "2001"}
	start, end := now.Add(-48*time.Hour), now.Add(time.Hour)
	view := core.DestinationView{Indexed: true, Status: core.ChainLive, SeenUntil: now,
		SeenAt: now, LiveFrom: start, CoverageFrom: start}
	flagQuery, flagArgs := buildLaneFlagCandidateQuery(pair, view,
		core.LaneThresholds{DelayedAfter: 15 * time.Minute, StalledAfter: 2 * time.Hour},
		7*24*time.Hour, time.Time{}, nil, 10_000)
	cases = append(cases, planCase{"flag_candidates", flagQuery, flagArgs, []string{"messages_ready_pending"}})
	countsQuery, countsArgs := buildLaneStoredCountsQuery(pair, start, end)
	cases = append(cases, planCase{"lane_counts", countsQuery, countsArgs, []string{"messages_lane_order"}})
	laneLatencyQuery, laneLatencyArgs := buildLaneLatencyQuery(pair, start, end)
	cases = append(cases, planCase{"lane_latency", laneLatencyQuery, laneLatencyArgs, []string{"messages_executed"}})

	sequence := int64(101)
	commitQuery, commitArgs := buildCommitEventsQuery(messageRecord{SourceSelector: "1002",
		DestSelector: "2002", SequenceNumber: &sequence}, DefaultConfig().CommitRootLimit)
	cases = append(cases, planCase{"commit_history", commitQuery, commitArgs,
		[]string{"commit_roots_cover", "commit_roots_orphaned_cover"}})
	cases = append(cases, planCase{"lane_versions", laneVersionsQuery, []any{pair.Source, pair.Dest},
		[]string{"lane_contracts_remote", "contracts_pkey"}})
	cases = append(cases, planCase{"overview_state_counts", overviewStateCountsQuery,
		[]any{messageStates}, []string{"messages_state_order"}})
	cases = append(cases,
		planCase{"message_send_history", sendEventsQuery, []any{hash}, []string{"message_sends_message"}},
		planCase{"message_execution_history", executionEventsQuery, []any{hash}, []string{"message_executions_message"}},
	)

	source, dest := core.ChainSelector(1001), core.ChainSelector(2001)
	for _, stage := range latencyStages {
		query, unwitnessed, args := buildLatencyQueries(&source, &dest, stage, start, end)
		expected := map[string]string{
			"end_to_end": "messages_executed", "source_finality": "messages_ready_seen",
			"commit": "messages_committed", "execution_after_ready": "messages_executed",
		}[stage]
		cases = append(cases, planCase{"latency_" + stage, query, args, []string{expected}})
		if unwitnessed != "" {
			unwitnessedIndex := "messages_ready_seen"
			if stage == "execution_after_ready" {
				unwitnessedIndex = "messages_executed"
			}
			cases = append(cases, planCase{"latency_" + stage + "_unwitnessed", unwitnessed, args,
				[]string{unwitnessedIndex}})
		}
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			plan, textPlan := explainJSON(t, pool, test.query, test.args...)
			assertNoSequentialLargeTable(t, plan)
			assertNoUnboundedLargeSort(t, plan)
			indexes := collectPlanIndexes(plan)
			for _, name := range test.indexes {
				if !slices.Contains(indexes, name) {
					t.Fatalf("plan does not use %s; indexes=%v\n%s", name, indexes, textPlan)
				}
			}
			t.Logf("fixture: %d messages, %d sends, %d executions, %d commit roots after ANALYZE\n%s",
				plannerMessageCount, plannerMessageCount, plannerExecutionCount, plannerRootCount, textPlan)
		})
	}
	t.Run("handler_queries", func(t *testing.T) {
		assertHandlerQueriesPlanned(t, pool, databaseURL, now)
	})
}

type tracedQuery struct {
	SQL  string
	Args []any
}

type queryPlanTracer struct {
	mu      sync.Mutex
	queries []tracedQuery
	errors  []error
}

func (t *queryPlanTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn,
	data pgx.TraceQueryStartData,
) context.Context {
	t.mu.Lock()
	t.queries = append(t.queries, tracedQuery{SQL: data.SQL, Args: append([]any(nil), data.Args...)})
	t.mu.Unlock()
	return ctx
}

func (t *queryPlanTracer) TraceQueryEnd(_ context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.Err == nil {
		return
	}
	t.mu.Lock()
	t.errors = append(t.errors, data.Err)
	t.mu.Unlock()
}

func (t *queryPlanTracer) snapshot() []tracedQuery {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]tracedQuery(nil), t.queries...)
}

func (t *queryPlanTracer) queryErrors() []error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]error(nil), t.errors...)
}

func assertHandlerQueriesPlanned(t *testing.T, explainPool *pgxpool.Pool, databaseURL string, now time.Time) {
	t.Helper()
	tracer := &queryPlanTracer{}
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatalf("parse traced pool config: %v", err)
	}
	config.ConnConfig.Tracer = tracer
	config.MaxConns = 10
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatalf("open traced pool: %v", err)
	}
	defer pool.Close()
	apiConfig := DefaultConfig()
	apiConfig.QueryTimeout = 30 * time.Second
	apiConfig.Policies = map[core.ChainID]PolicyConfig{
		1:     {Source: "preset", ExpectedFinalitySeconds: 900},
		42161: {Source: "preset", ExpectedFinalitySeconds: 900},
	}
	server, err := New(pool, testkit.NewClock(now), apiConfig, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("new traced server: %v", err)
	}
	defer server.Close()
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	paths := []string{
		"/api/v1/meta", "/api/v1/chains", "/api/v1/chains/1001", "/api/v1/providers",
		"/api/v1/sync", "/api/v1/reorgs?limit=1", "/api/v1/reconciliations?limit=1",
		"/api/v1/incidents?limit=1", "/api/v1/messages?limit=1&sort=sentAt_desc",
		"/api/v1/messages?limit=1&sort=sentAt_asc&sourceSelector=1001&destSelector=2001",
		"/api/v1/messages?limit=1&sort=updatedAt_desc",
		"/api/v1/messages/" + fmt.Sprintf("0x%064x", plannerMessageCount), "/api/v1/lanes?limit=1",
		"/api/v1/stats/overview", "/api/v1/alerts/rules",
	}
	for _, stage := range latencyStages {
		paths = append(paths, "/api/v1/stats/latency?sourceSelector=1001&destSelector=2001&stage="+stage)
	}
	for _, path := range paths {
		request, requestErr := http.NewRequestWithContext(context.Background(), http.MethodGet,
			httpServer.URL+path, nil)
		if requestErr != nil {
			t.Fatalf("build GET %s: %v", path, requestErr)
		}
		response, requestErr := httpServer.Client().Do(request)
		if requestErr != nil {
			t.Fatalf("GET %s: %v", path, requestErr)
		}
		_, readErr := io.Copy(io.Discard, response.Body)
		closeErr := response.Body.Close()
		if readErr != nil || closeErr != nil || response.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, read=%v close=%v query errors=%v", path, response.StatusCode,
				readErr, closeErr, tracer.queryErrors())
		}
	}
	protectedPlans := 0
	for _, query := range tracer.snapshot() {
		if !referencesLargeLifecycleTable(query.SQL) {
			continue
		}
		plan, _ := explainJSON(t, explainPool, query.SQL, query.Args...)
		assertNoSequentialLargeTable(t, plan)
		assertNoUnboundedLargeSort(t, plan)
		protectedPlans++
	}
	if protectedPlans < 15 {
		t.Fatalf("planned only %d handler queries over large lifecycle tables", protectedPlans)
	}
}

func referencesLargeLifecycleTable(query string) bool {
	for _, table := range []string{"messages", "message_sends", "message_executions", "commit_roots"} {
		if strings.Contains(query, table) {
			return true
		}
	}
	return false
}

func seedPlanFixture(t *testing.T, pool *pgxpool.Pool, now time.Time) {
	t.Helper()
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 1, Selector: 1001,
		Name: "source", DisplayName: "Source", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 42161, Selector: 2001,
		Name: "dest", DisplayName: "Dest", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	mustExecPlan(t, pool, `INSERT INTO lanes (source_selector, dest_selector, created_at)
SELECT 1001 + lane, 2001 + lane, $1 FROM generate_series(0, 99) lane`, now)
	mustExecPlan(t, pool, `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, sequence_number, sender, receiver,
send_chain_id, send_block_number, send_block_hash, send_log_index, send_tx_hash, sent_at,
onramp, finality_mode, finality_depth, source_final, source_ready, source_ready_head_time,
source_ready_observed_at, source_ready_witnessed,
exec_chain_id, exec_block_number, exec_block_hash, exec_log_index, exec_tx_hash,
exec_time, exec_success, exec_final, offramp, attempts, failed_attempts,
first_attempt_at, last_attempt_at, ordering_time, created_at, updated_at
)
SELECT message_id,
       CASE WHEN number % 5 = 0 THEN 'executed' ELSE 'source_finalized' END,
	       CASE WHEN number % 2 = 1 THEN '1.6' ELSE '2.0' END,
	       1001 + number % 100, 2001 + number % 100, number,
       decode(repeat('00', 19) || '01', 'hex'), decode(repeat('00', 19) || '02', 'hex'),
       1, number, message_id, 0, message_id, sent_at,
       decode(repeat('00', 19) || '03', 'hex'), 'finalized', 0, true, true,
       sent_at + interval '10 seconds', sent_at + interval '10 seconds', number % 2 = 0,
       CASE WHEN number % 5 = 0 THEN 42161 END,
       CASE WHEN number % 5 = 0 THEN number END,
       CASE WHEN number % 5 = 0 THEN message_id END,
       CASE WHEN number % 5 = 0 THEN 0 END,
       CASE WHEN number % 5 = 0 THEN message_id END,
       CASE WHEN number % 5 = 0 THEN sent_at + interval '100 seconds' END,
       CASE WHEN number % 5 = 0 THEN true END,
       number % 5 = 0,
       CASE WHEN number % 5 = 0 THEN decode(repeat('00', 19) || '04', 'hex') END,
       CASE WHEN number % 5 = 0 THEN 1 ELSE 0 END, 0,
       CASE WHEN number % 5 = 0 THEN sent_at + interval '100 seconds' END,
       CASE WHEN number % 5 = 0 THEN sent_at + interval '100 seconds' END,
       sent_at, sent_at, sent_at + interval '100 seconds'
FROM (
 SELECT number, decode(lpad(to_hex(number), 64, '0'), 'hex') AS message_id,
        $1::timestamptz - (200001 - number) * interval '1 second' AS sent_at
 FROM generate_series(1, $2) number
) generated`, now, plannerMessageCount)
	mustExecPlan(t, pool, `INSERT INTO message_sends (
chain_id, block_hash, log_index, block_number, block_time, tx_hash, onramp, version,
message_id, source_selector, dest_selector, body_decoded, sequence_number, sender,
receiver, fee_token, fee_amount, finality_mode, finality_depth, finality_raw,
token_transfers, payload_length, canonical, final, ready, ready_by, ready_block_number,
ready_head_time, ready_observed_at, ready_witnessed, observed_at, observed_source
)
SELECT 1, message_id, 0, sequence_number, sent_at, send_tx_hash, onramp, version,
message_id, source_selector, dest_selector, true, sequence_number, sender, receiver,
decode(repeat('00',19)||'05','hex'), 0, finality_mode, 0, decode('00000000','hex'),
'[]', 0, true, true, true, 'finalized', sequence_number, source_ready_head_time,
source_ready_observed_at, source_ready_witnessed, updated_at, 'live'
FROM messages`)
	mustExecPlan(t, pool, `INSERT INTO message_executions (
chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp, version,
message_id, source_selector, dest_selector, sequence_number, success, return_data,
canonical, final, observed_at, observed_source
)
SELECT exec_chain_id, exec_block_hash, exec_log_index, exec_block_number, exec_time,
exec_tx_hash, offramp, version, message_id, source_selector, dest_selector,
sequence_number, true, ''::bytea, true, true, updated_at, 'live'
FROM messages WHERE state = 'executed'`)
	mustExecPlan(t, pool, `INSERT INTO commit_roots (
chain_id, block_hash, log_index, root_index, block_number, block_time, tx_hash,
offramp, dest_selector, source_selector, onramp, min_seq_nr, max_seq_nr,
merkle_root, blessed, canonical, orphaned_at, final, observed_at, observed_source
)
SELECT 42161, root_hash, 0, 0, number, $1::timestamptz - number * interval '1 second', root_hash,
decode(repeat('00',19)||'04','hex'), 2001 + number % 100, 1001 + number % 100,
decode(repeat('00',19)||'03','hex'), number, number, root_hash, true,
number % 2 = 0, CASE WHEN number % 2 = 1 THEN $1 END, number % 2 = 0, $1, 'live'
FROM (
 SELECT number, decode(lpad(to_hex(1000000 + number), 64, '0'), 'hex') AS root_hash
 FROM generate_series(1, $2) number
) generated`, now, plannerRootCount)
	mustExecPlan(t, pool, `INSERT INTO contracts (
chain_id, address, role, family, supported, type_and_version, origin, first_seen_at, last_seen_at
) SELECT CASE WHEN number % 2 = 0 THEN 1 ELSE 42161 END,
decode(lpad(to_hex(2000000 + number), 40, '0'), 'hex'),
CASE WHEN number % 2 = 0 THEN 'onramp' ELSE 'offramp' END,
CASE WHEN number % 3 = 0 THEN '1.6' ELSE '2.0' END, true,
CASE WHEN number % 2 = 0 THEN 'OnRamp 2.0.0' ELSE 'OffRamp 2.0.0' END,
'configured', $1, $1 FROM generate_series(1, 20000) number`, now)
	mustExecPlan(t, pool, `INSERT INTO lane_contracts (
chain_id, role, remote_selector, address, active, confirmed, watched, first_seen_at, last_seen_at
) SELECT CASE WHEN number % 2 = 0 THEN 1 ELSE 42161 END,
CASE WHEN number % 2 = 0 THEN 'onramp' ELSE 'offramp' END,
CASE WHEN number % 2 = 0 THEN 2001 + number % 100 ELSE 1001 + number % 100 END,
decode(lpad(to_hex(2000000 + number), 40, '0'), 'hex'), true, true, false, $1, $1
FROM generate_series(1, 20000) number`, now)
	mustExecPlan(t, pool, `ANALYZE messages, message_sends, message_executions, commit_roots,
lanes, contracts, lane_contracts`)
	mustExecPlan(t, pool, `VACUUM (ANALYZE) messages, message_sends, message_executions, commit_roots`)
}

func mustExecPlan(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("build plan fixture: %v", err)
	}
}

func explainJSON(t *testing.T, pool *pgxpool.Pool, query string, args ...any) (map[string]any, string) {
	t.Helper()
	var body []byte
	if err := pool.QueryRow(context.Background(), `EXPLAIN (FORMAT JSON) `+query, args...).Scan(&body); err != nil {
		t.Fatalf("explain query: %v\n%s", err, query)
	}
	var plans []map[string]any
	if err := json.Unmarshal(body, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("decode plan: %v (%s)", err, body)
	}
	root, ok := plans[0]["Plan"].(map[string]any)
	if !ok {
		t.Fatalf("plan has no root: %s", body)
	}
	return root, renderPlan(root, 0)
}

func assertNoSequentialLargeTable(t *testing.T, plan map[string]any) {
	t.Helper()
	protected := map[string]bool{
		"messages": true, "message_sends": true, "message_executions": true, "commit_roots": true,
	}
	walkPlan(plan, func(node map[string]any) {
		if node["Node Type"] == "Seq Scan" && protected[fmt.Sprint(node["Relation Name"])] {
			t.Fatalf("sequential scan of %s\n%s", node["Relation Name"], renderPlan(plan, 0))
		}
	})
}

func assertNoUnboundedLargeSort(t *testing.T, plan map[string]any) {
	t.Helper()
	walkPlan(plan, func(node map[string]any) {
		if node["Node Type"] != "Sort" {
			return
		}
		if rows, ok := node["Plan Rows"].(float64); ok && rows <= maximumPageLimit {
			return
		}
		children, _ := node["Plans"].([]any)
		for _, raw := range children {
			child, ok := raw.(map[string]any)
			if ok && readsUnboundedLargeTable(child, false) {
				t.Fatalf("unbounded sort over a large lifecycle table\n%s", renderPlan(plan, 0))
			}
		}
	})
}

func readsUnboundedLargeTable(node map[string]any, bounded bool) bool {
	if node["Node Type"] == "Limit" {
		bounded = true
	}
	protected := map[string]bool{
		"messages": true, "message_sends": true, "message_executions": true, "commit_roots": true,
	}
	if protected[fmt.Sprint(node["Relation Name"])] && !bounded {
		return true
	}
	children, _ := node["Plans"].([]any)
	for _, raw := range children {
		child, ok := raw.(map[string]any)
		if ok && readsUnboundedLargeTable(child, bounded) {
			return true
		}
	}
	return false
}

func collectPlanIndexes(plan map[string]any) []string {
	result := make([]string, 0)
	walkPlan(plan, func(node map[string]any) {
		if name, ok := node["Index Name"].(string); ok && !slices.Contains(result, name) {
			result = append(result, name)
		}
	})
	slices.Sort(result)
	return result
}

func walkPlan(node map[string]any, visit func(map[string]any)) {
	visit(node)
	children, _ := node["Plans"].([]any)
	for _, raw := range children {
		if child, ok := raw.(map[string]any); ok {
			walkPlan(child, visit)
		}
	}
}

func renderPlan(node map[string]any, depth int) string {
	line := strings.Repeat("  ", depth) + fmt.Sprint(node["Node Type"])
	if relation := fmt.Sprint(node["Relation Name"]); relation != "<nil>" {
		line += " on " + relation
	}
	if index := fmt.Sprint(node["Index Name"]); index != "<nil>" {
		line += " using " + index
	}
	children, _ := node["Plans"].([]any)
	for _, raw := range children {
		if child, ok := raw.(map[string]any); ok {
			line += "\n" + renderPlan(child, depth+1)
		}
	}
	return line
}
