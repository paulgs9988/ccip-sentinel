package api

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestExplainLargeTables(t *testing.T) {
	if value, present := os.LookupEnv("SENTINEL_API_EXPLAIN"); !present || value != "1" {
		t.Skip("set SENTINEL_API_EXPLAIN=1 to build the large planner fixture")
	}
	pool := testkit.NewDB(t)
	now := time.Date(2026, 12, 11, 10, 45, 0, 0, time.UTC)
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 1, Selector: testSourceSelector,
		Name: "source", DisplayName: "Source", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 42161, Selector: testDestSelector,
		Name: "dest", DisplayName: "Dest", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	ctx := context.Background()
	_, err := pool.Exec(ctx, `INSERT INTO lanes (source_selector, dest_selector, created_at)
SELECT 1000 + lane, 2000 + lane, $1 FROM generate_series(1, 100) lane`, now)
	if err != nil {
		t.Fatalf("insert planner lanes: %v", err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO messages (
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
       '2.0', 1001 + number % 100, 2001 + number % 100, number,
       decode(repeat('00', 19) || '01', 'hex'), decode(repeat('00', 19) || '02', 'hex'),
       1, number, message_id, 0, message_id, sent_at,
       decode(repeat('00', 19) || '03', 'hex'), 'finalized', 0, true, true,
       sent_at + interval '10 seconds', sent_at + interval '10 seconds', true,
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
 FROM generate_series(1, 200000) number
) generated`, now)
	if err != nil {
		t.Fatalf("insert planner messages: %v", err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE messages`); err != nil {
		t.Fatalf("analyze messages: %v", err)
	}
	var count int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM messages`).Scan(&count); err != nil || count < 200_000 {
		t.Fatalf("planner fixture count = %d, err %v", count, err)
	}
	t.Logf("planner fixture: %d messages after ANALYZE", count)

	states := []string{"sent", "source_finalized", "committed", "failed", "executed"}
	for _, plan := range []struct {
		name  string
		query string
		args  []any
	}{
		{"messages_sentAt_desc", messageSelect + ` WHERE m.state = ANY($1::text[])
ORDER BY m.ordering_time DESC, m.message_id DESC LIMIT 51`, []any{states}},
		{"messages_sentAt_asc", messageSelect + ` WHERE m.state = ANY($1::text[])
ORDER BY m.ordering_time ASC, m.message_id ASC LIMIT 51`, []any{states}},
		{"messages_updatedAt_desc", messageSelect + ` WHERE m.state = ANY($1::text[])
ORDER BY m.updated_at DESC, m.message_id DESC LIMIT 51`, []any{states}},
		{"lane_statistics", `SELECT count(*)::bigint,
percentile_disc(0.5) WITHIN GROUP (ORDER BY GREATEST(floor(extract(epoch FROM (exec_time - sent_at))), 0)::bigint),
percentile_disc(0.95) WITHIN GROUP (ORDER BY GREATEST(floor(extract(epoch FROM (exec_time - sent_at))), 0)::bigint)
FROM messages WHERE source_selector = $1::numeric AND dest_selector = $2::numeric
AND state = 'executed' AND sent_at IS NOT NULL AND exec_time >= $3 AND exec_time < $4`,
			[]any{"1001", "2001", now.Add(-7 * 24 * time.Hour), now.Add(time.Hour)}},
		{"flag_candidates", messageSelect + ` WHERE m.source_selector = $1::numeric
AND m.dest_selector = $2::numeric AND m.state IN ('sent','source_finalized','committed','failed')
ORDER BY m.ordering_time, m.message_id LIMIT 10001`, []any{"1002", "2002"}},
	} {
		t.Logf("EXPLAIN %s\n%s", plan.name, explainPlan(t, pool, plan.query, plan.args...))
	}
}

func explainPlan(t *testing.T, pool *pgxpool.Pool, query string, args ...any) string {
	t.Helper()
	rows, err := pool.Query(context.Background(), `EXPLAIN (COSTS OFF) `+query, args...)
	if err != nil {
		t.Fatalf("explain query: %v", err)
	}
	defer rows.Close()
	lines := make([]string, 0)
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan explain: %v", err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read explain: %v", err)
	}
	if len(lines) == 0 {
		t.Fatal("EXPLAIN returned no plan")
	}
	return strings.Join(lines, "\n")
}
