package alert

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestProductionQueryPlans(t *testing.T) {
	f := newRuleFixture(t)
	insertMessage(t, f.pool, messageSeed{id: 3000, version: "2.0", state: "source_finalized",
		sentAt: f.seen.Add(-3 * time.Hour), readyHead: f.seen.Add(-2 * time.Hour), readyAt: f.at.Add(-2 * time.Hour)})
	insertMessage(t, f.pool, messageSeed{id: 3001, version: "1.6", state: "failed",
		execAt: f.seen.Add(-time.Hour)})
	insertRoot(t, f.pool, 3002, f.seen.Add(-2*time.Hour), 1, 2)
	insertExecution(t, f.pool, 3002, executionSeed{sequence: 1})
	addExecutionDecodeFailure(t, f)
	for _, table := range []string{"messages", "commit_roots", "message_executions", "decode_failures"} {
		mustExec(t, f.pool, "ANALYZE "+table) // #nosec G202 -- table names are fixed above.
	}

	tx, err := f.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	// These correctness fixtures are intentionally small. Disabling sequential
	// scans inside this transaction makes the assertion deterministic and proves
	// that each production predicate and ordering can be served by its index.
	if _, err := tx.Exec(t.Context(), `SET LOCAL enable_seqscan = off`); err != nil {
		t.Fatal(err)
	}

	rootArgs, err := json.Marshal([]map[string]any{{
		"ordinal": 0, "offramp": testAddress(1).Hex()[2:], "min_seq": 1, "max_seq": 2,
	}})
	if err != nil {
		t.Fatal(err)
	}
	plans := []struct {
		name  string
		index string
		query string
		args  []any
	}{
		{
			name: "messages_delayed_candidate", index: "messages_ready_pending", query: delayedCandidatesQuery,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.DelayedAfter),
				f.at.Add(-f.cfg.DelayedAfter), f.seen.Add(-10 * time.Hour),
				f.seen.Add(-f.cfg.DelayedLookback), f.cfg.ScanLimit},
		},
		{
			name: "executions_failed_candidate", index: "messages_failed", query: failedCandidatesQuery,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.FailedAfter),
				f.seen.Add(-10 * time.Hour), f.seen.Add(-f.cfg.FailedLookback), f.cfg.ScanLimit},
		},
		{
			name: "commit_unexecuted_candidate", index: "commit_roots_lane_time", query: commitCandidatesQuery,
			args: []any{2, testSource.String(), f.seen.Add(-10 * time.Hour),
				f.seen.Add(-f.cfg.CommitExecutionBudget), f.seen.Add(-f.cfg.CommitLookback), f.cfg.ScanLimit},
		},
		{
			name: "messages_delayed_expiry", index: "messages_ready_pending", query: delayedExpiredCandidatesQuery,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.DelayedAfter),
				f.at.Add(-f.cfg.DelayedAfter), f.seen.Add(-10 * time.Hour), 1},
		},
		{
			name: "executions_failed_expiry", index: "messages_failed", query: failedExpiredCandidatesQuery,
			args: []any{testSource.String(), testDest.String(), f.seen.Add(-f.cfg.FailedAfter),
				f.seen.Add(-10 * time.Hour), 1},
		},
		{
			name: "commit_unexecuted_expiry", index: "commit_roots_lane_time", query: commitExpiredRootsQuery,
			args: []any{2, testSource.String(), f.seen.Add(-7 * 24 * time.Hour),
				f.seen.Add(-f.cfg.CommitLookback), f.cfg.ScanLimit},
		},
		{
			name: "commit_missing_sequences", index: "message_executions_sequence", query: missingSequencesQuery,
			args: []any{rootArgs, 2, testSource.String()},
		},
		{
			name: "destination_decode_failure_with_live", index: "decode_failures_event", query: destinationCompletenessWithLiveQuery,
			args: []any{2, testSource.String(), `{"addresses":[]}`, executionTopic20.Bytes(), executionTopic16.Bytes()},
		},
		{
			name: "destination_decode_failure_without_live", index: "decode_failures_event", query: destinationCompletenessWithoutLiveQuery,
			args: []any{2, testSource.String(), executionTopic20.Bytes(), executionTopic16.Bytes()},
		},
	}
	for _, plan := range plans {
		t.Run(plan.name, func(t *testing.T) {
			text := explainPlan(t, tx, "EXPLAIN (COSTS OFF) "+plan.query, plan.args...)
			t.Logf("%s production plan:\n%s", plan.name, text)
			if !strings.Contains(text, plan.index) {
				t.Fatalf("plan does not use %s:\n%s", plan.index, text)
			}
		})
	}
}

func TestPlanCommitSpanWorstShape(t *testing.T) {
	if os.Getenv("SENTINEL_TEST_PLANS") != "1" {
		t.Skip("set SENTINEL_TEST_PLANS=1 to build the large plan fixture")
	}
	f := newRuleFixture(t)
	rootCount := int(CommitSpanLimit / 4096)
	insertMaxSpanRoots(t, f, rootCount)
	mustExec(t, f.pool, `
INSERT INTO message_executions (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp,
 version, message_id, source_selector, dest_selector, sequence_number,
 success, return_data, canonical, final, observed_at, observed_source
)
SELECT 2, decode(lpad(to_hex(3000000 + sequence), 64, '0'), 'hex'), 0,
       sequence, $1, decode(lpad(to_hex(5000000 + sequence), 64, '0'), 'hex'),
       $2, '1.6', decode(lpad(to_hex(7000000 + sequence), 64, '0'), 'hex'),
       $3::numeric, $4::numeric, sequence, false, ''::bytea, true, true, $1, 'live'
FROM generate_series(1, $5::bigint) sequence`,
		f.seen, testAddress(1).Bytes(), testSource.String(), testDest.String(), CommitSpanLimit)
	mustExec(t, f.pool, `ANALYZE message_executions`)

	rootArgs := make([]map[string]any, rootCount)
	for i := range rootArgs {
		minimum := uint64(i*4096 + 1)
		rootArgs[i] = map[string]any{
			"ordinal": i, "offramp": testAddress(1).Hex()[2:],
			"min_seq": minimum, "max_seq": minimum + 4095,
		}
	}
	encoded, err := json.Marshal(rootArgs)
	if err != nil {
		t.Fatal(err)
	}
	text := explainPlan(t, f.pool, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) "+missingSequencesQuery,
		encoded, 2, testSource.String())
	t.Logf("fully executed commit span plan for %d roots and %d sequence numbers:\n%s",
		rootCount, CommitSpanLimit, text)
	milliseconds := planExecutionMilliseconds(t, text)
	if milliseconds >= 10_000 {
		t.Fatalf("fully executed commit span took %.3f ms, must stay below statement timeout", milliseconds)
	}
}

type planQueryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func explainPlan(t *testing.T, queryer planQueryer, query string, args ...any) string {
	t.Helper()
	rows, err := queryer.Query(t.Context(), query, args...)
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

func planExecutionMilliseconds(t *testing.T, plan string) float64 {
	t.Helper()
	const prefix = "Execution Time: "
	position := strings.LastIndex(plan, prefix)
	if position < 0 {
		t.Fatalf("execution time missing from plan:\n%s", plan)
	}
	fields := strings.Fields(plan[position+len(prefix):])
	milliseconds, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Fatalf("parse execution time %q: %v", fields[0], err)
	}
	return milliseconds
}
