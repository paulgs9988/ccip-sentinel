//go:build queryplans

package alert

import (
	"encoding/json"
	"strconv"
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
	mustExec(t, f.pool, `UPDATE messages SET source_selector = $1::numeric + (sequence_number % 4)`, testSource.String())
	mustExec(t, f.pool, `
INSERT INTO lanes (source_selector, dest_selector, created_at)
SELECT $1::numeric + gs, $2::numeric, $3 FROM generate_series(1, 3) gs
ON CONFLICT DO NOTHING`, testSource.String(), testDest.String(), f.at)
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
	mustExec(t, f.pool, `UPDATE commit_roots SET source_selector = $1::numeric + (min_seq_nr % 4)`, testSource.String())
	mustExec(t, f.pool, `
INSERT INTO message_executions (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp,
 version, message_id, source_selector, dest_selector, sequence_number,
 success, return_data, canonical, final, observed_at, observed_source
)
SELECT 2, decode(lpad(to_hex(gs + 600000), 64, '0'), 'hex'), 0, gs, $1,
       decode(lpad(to_hex(gs + 700000), 64, '0'), 'hex'), $2, '1.6',
       decode(lpad(to_hex(gs + 800000), 64, '0'), 'hex'),
       $3::numeric + (gs % 4), $4::numeric, gs, false, ''::bytea,
       true, true, $1, 'live'
FROM generate_series(1, 100000) gs`, f.seen, testAddress(1).Bytes(), testSource.String(), testDest.String())
	mustExec(t, f.pool, `
INSERT INTO raw_logs (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, tx_index,
 address, topic0, topics, data, canonical, source, ingested_at
)
SELECT 2, decode(lpad(to_hex(gs + 900000), 64, '0'), 'hex'), 0, gs, $1,
       decode(lpad(to_hex(gs + 1000000), 64, '0'), 'hex'), 0, $2,
       CASE WHEN gs % 100 = 0 THEN $3::bytea ELSE $4::bytea END,
       ARRAY[CASE WHEN gs % 100 = 0 THEN $3::bytea ELSE $4::bytea END]::bytea[],
       ''::bytea, true, 'live', $1
FROM generate_series(1, 20000) gs`, f.seen, testAddress(1).Bytes(), executionTopic20.Bytes(), testHash(9999).Bytes())
	mustExec(t, f.pool, `
INSERT INTO decode_failures (
 chain_id, block_hash, log_index, block_number, address, topic0, reason, detail,
 decoder_version, first_failed_at, last_failed_at
)
SELECT 2, decode(lpad(to_hex(gs + 900000), 64, '0'), 'hex'), 0, gs, $1,
       CASE WHEN gs % 100 = 0 THEN $2::bytea ELSE $3::bytea END,
       'layout', 'plan fixture', 1, $4, $4
FROM generate_series(1, 20000) gs`, testAddress(1).Bytes(), executionTopic20.Bytes(), testHash(9999).Bytes(), f.at)
	mustExec(t, f.pool, `ANALYZE messages`)
	mustExec(t, f.pool, `ANALYZE commit_roots`)
	mustExec(t, f.pool, `ANALYZE message_executions`)
	mustExec(t, f.pool, `ANALYZE decode_failures`)

	plans := []struct {
		name  string
		index string
		query string
		args  []any
	}{
		{
			name: "messages_delayed", index: "messages_ready_pending",
			query: "EXPLAIN (COSTS OFF) " + delayedCandidatesQuery,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.DelayedAfter),
				f.at.Add(-f.cfg.DelayedAfter), f.seen.Add(-10 * time.Hour),
				f.seen.Add(-f.cfg.DelayedLookback), f.cfg.ScanLimit},
		},
		{
			name: "executions_failed", index: "messages_failed",
			query: "EXPLAIN (COSTS OFF) " + failedCandidatesQuery,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.FailedAfter),
				f.seen.Add(-10 * time.Hour), f.seen.Add(-f.cfg.FailedLookback), f.cfg.ScanLimit},
		},
		{
			name: "commit_unexecuted", index: "commit_roots_time",
			query: "EXPLAIN (COSTS OFF) " + commitCandidatesQuery,
			args: []any{2, testSource.String(), f.seen.Add(-10 * time.Hour),
				f.seen.Add(-f.cfg.CommitExecutionBudget), f.seen.Add(-f.cfg.CommitLookback), f.cfg.ScanLimit},
		},
		{
			name: "messages_delayed_expiry", index: "messages_ready_pending",
			query: "EXPLAIN (COSTS OFF) " + delayedExpiredCandidatesQuery,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.DelayedAfter),
				f.at.Add(-f.cfg.DelayedAfter), f.seen.Add(-10 * time.Hour), 1},
		},
		{
			name: "executions_failed_expiry", index: "messages_failed",
			query: "EXPLAIN (COSTS OFF) " + failedExpiredCandidatesQuery,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.FailedAfter),
				f.seen.Add(-10 * time.Hour), 1},
		},
	}
	refs, err := json.Marshal([]map[string]any{{
		"block_hash": testHash(300004).Hex()[2:], "log_index": 4, "root_index": 0,
	}})
	if err != nil {
		t.Fatal(err)
	}
	rootArgs, err := json.Marshal([]map[string]any{{
		"ordinal": 0, "offramp": testAddress(1).Hex()[2:], "min_seq": 4, "max_seq": 4099,
	}})
	if err != nil {
		t.Fatal(err)
	}
	plans = append(plans,
		struct {
			name  string
			index string
			query string
			args  []any
		}{"commit_unexecuted_expiry", "commit_roots_pkey", "EXPLAIN (COSTS OFF) " + commitExpiredRootsQuery,
			[]any{refs, 2, testSource.String()}},
		struct {
			name  string
			index string
			query string
			args  []any
		}{"commit_missing_sequences", "message_executions_sequence", "EXPLAIN (COSTS OFF) " + missingSequencesQuery,
			[]any{rootArgs, 2, testSource.String()}},
		struct {
			name  string
			index string
			query string
			args  []any
		}{"destination_decode_failure", "", "EXPLAIN (COSTS OFF) " + destinationCompletenessWithLiveQuery,
			[]any{2, testSource.String(), `{"addresses":[]}`, executionTopic20.Bytes(), executionTopic16.Bytes()}},
	)
	for _, plan := range plans {
		t.Run(plan.name, func(t *testing.T) {
			text := explainPlan(t, f.pool, plan.query, plan.args...)
			t.Logf("%s candidate plan after 100,000 messages and ANALYZE:\n%s", plan.name, text)
			if plan.index != "" && !strings.Contains(text, plan.index) {
				t.Fatalf("plan does not use %s:\n%s", plan.index, text)
			}
		})
	}

	// This is the worst alerting shape: ScanLimit roots, every root spanning
	// 4,096 wholly missing sequence numbers. The batched query does not expand
	// those 40,960,000 absent numbers; it makes indexed range probes per root.
	rootBatch := make([]map[string]any, f.cfg.ScanLimit)
	for i := range rootBatch {
		minimum := int64(1_000_000_000 + i*4096)
		rootBatch[i] = map[string]any{
			"ordinal": i, "offramp": testAddress(1).Hex()[2:],
			"min_seq": minimum, "max_seq": minimum + 4095,
		}
	}
	batchJSON, err := json.Marshal(rootBatch)
	if err != nil {
		t.Fatal(err)
	}
	text := explainPlan(t, f.pool, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) "+missingSequencesQuery,
		batchJSON, 2, testSource.String())
	t.Logf("missing-sequence batch plan for %d roots x 4,096 sequences:\n%s", f.cfg.ScanLimit, text)
	const prefix = "Execution Time: "
	position := strings.LastIndex(text, prefix)
	if position < 0 {
		t.Fatalf("execution time missing from plan:\n%s", text)
	}
	fields := strings.Fields(text[position+len(prefix):])
	milliseconds, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Fatalf("parse execution time %q: %v", fields[0], err)
	}
	if milliseconds >= 10_000 {
		t.Fatalf("missing-sequence batch took %.3f ms, must stay below statement timeout", milliseconds)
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
