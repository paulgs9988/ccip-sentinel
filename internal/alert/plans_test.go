//go:build queryplans

package alert

import (
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestCandidateQueryPlans is an opt-in acceptance check because it builds a
// large planner fixture. Run with: go test -tags queryplans -run
// TestCandidateQueryPlans -v ./internal/alert.
func TestCandidateQueryPlans(t *testing.T) {
	f := newRuleFixture(t)
	mustExec(t, f.pool, `
INSERT INTO messages (
 message_id, state, version, source_selector, dest_selector, sequence_number,
 send_chain_id, send_block_hash, sent_at, source_ready, source_ready_head_time,
 source_ready_observed_at, exec_chain_id, exec_block_hash, exec_time, exec_success,
 ordering_time, created_at, updated_at
)
SELECT decode(lpad(to_hex(gs), 64, '0'), 'hex'),
       CASE WHEN gs % 2 = 0 THEN 'source_finalized' ELSE 'failed' END,
       CASE WHEN gs % 2 = 0 THEN '2.0' ELSE '1.6' END,
       $1::numeric, $2::numeric, gs,
       CASE WHEN gs % 2 = 0 THEN 1 END,
       CASE WHEN gs % 2 = 0 THEN decode(lpad(to_hex(gs + 100000), 64, '0'), 'hex') END,
       CASE WHEN gs % 2 = 0 THEN $3::timestamptz - make_interval(secs => 20000) END,
       gs % 2 = 0,
       CASE WHEN gs % 2 = 0 THEN $3::timestamptz - make_interval(secs => 3600 + (gs % 10000)) END,
       CASE WHEN gs % 2 = 0 THEN $4::timestamptz - make_interval(secs => 3600 + (gs % 10000)) END,
       CASE WHEN gs % 2 = 1 THEN 2 END,
       CASE WHEN gs % 2 = 1 THEN decode(lpad(to_hex(gs + 200000), 64, '0'), 'hex') END,
       CASE WHEN gs % 2 = 1 THEN $3::timestamptz - make_interval(secs => 600 + (gs % 10000)) END,
       CASE WHEN gs % 2 = 1 THEN false END,
       $3::timestamptz - make_interval(secs => 20000 + (gs % 10000)), $4, $4
FROM generate_series(1, 100000) AS gs`,
		testSource.String(), testDest.String(), f.seen, f.at)
	mustExec(t, f.pool, `
INSERT INTO commit_roots (
 chain_id, block_hash, log_index, root_index, block_number, block_time, tx_hash,
 offramp, dest_selector, source_selector, onramp, min_seq_nr, max_seq_nr,
 merkle_root, blessed, canonical, final, observed_at, observed_source
)
SELECT 2, decode(lpad(to_hex(gs + 300000), 64, '0'), 'hex'), gs, 0, gs,
       $1::timestamptz - make_interval(secs => 3600 + (gs % 100000)),
       decode(lpad(to_hex(gs + 400000), 64, '0'), 'hex'), $2,
       $3::numeric, $4::numeric, $5, gs, gs,
       decode(lpad(to_hex(gs + 500000), 64, '0'), 'hex'), true, true, true, $6, 'live'
FROM generate_series(1, 100000) AS gs`,
		f.seen, testAddress(1).Bytes(), testDest.String(), testSource.String(),
		testAddress(3).Bytes(), f.at)
	mustExec(t, f.pool, `ANALYZE messages`)
	mustExec(t, f.pool, `ANALYZE commit_roots`)

	plans := []struct {
		name  string
		index string
		query string
		args  []any
	}{
		{
			name: "messages_delayed", index: "messages_ready_pending",
			query: `EXPLAIN (COSTS OFF)
SELECT message_id, version, state, reorged, send_chain_id IS NOT NULL, sent_at,
       source_ready, source_ready_head_time, source_ready_observed_at,
       source_ready_witnessed, committed_at
FROM messages
WHERE source_selector = $1::numeric AND dest_selector = $2::numeric
  AND source_ready AND state IN ('source_finalized', 'committed', 'failed')
  AND source_ready_head_time <= $3
  AND source_ready_observed_at <= $4
  AND sent_at >= $5
  AND source_ready_head_time >= $6
ORDER BY source_ready_head_time, message_id
LIMIT $7`,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.DelayedAfter),
				f.at.Add(-f.cfg.DelayedAfter), f.seen.Add(-10 * time.Hour),
				f.seen.Add(-f.cfg.DelayedLookback), f.cfg.ScanLimit},
		},
		{
			name: "executions_failed", index: "messages_failed",
			query: `EXPLAIN (COSTS OFF)
SELECT message_id, exec_time
FROM messages
WHERE source_selector = $1::numeric AND dest_selector = $2::numeric
  AND state = 'failed'
  AND exec_time <= $3
  AND exec_time > $4
  AND (version = '1.6' OR send_chain_id IS NOT NULL)
  AND exec_time >= $5
ORDER BY exec_time, message_id
LIMIT $6`,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.FailedAfter),
				f.seen.Add(-10 * time.Hour), f.seen.Add(-f.cfg.FailedLookback), f.cfg.ScanLimit},
		},
		{
			name: "commit_unexecuted", index: "commit_roots_time",
			query: `EXPLAIN (COSTS OFF)
SELECT chain_id, block_hash, log_index, root_index, block_time, offramp,
       min_seq_nr, max_seq_nr, merkle_root
FROM commit_roots
WHERE chain_id = $1 AND source_selector = $2::numeric AND canonical
  AND block_time > $3
  AND block_time <= $4
  AND block_time >= $5
ORDER BY block_time, block_hash, log_index, root_index
LIMIT $6`,
			args: []any{2, testSource.String(), f.seen.Add(-10 * time.Hour),
				f.seen.Add(-f.cfg.CommitExecutionBudget), f.seen.Add(-f.cfg.CommitLookback), f.cfg.ScanLimit},
		},
	}
	for _, plan := range plans {
		t.Run(plan.name, func(t *testing.T) {
			text := explainPlan(t, f.pool, plan.query, plan.args...)
			t.Logf("%s candidate plan after 100,000 messages and ANALYZE:\n%s", plan.name, text)
			if !strings.Contains(text, plan.index) {
				t.Fatalf("plan does not use %s:\n%s", plan.index, text)
			}
		})
	}
}

func explainPlan(t *testing.T, pool *pgxpool.Pool, query string, args ...any) string {
	t.Helper()
	rows, err := pool.Query(t.Context(), query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(lines, "\n")
}
