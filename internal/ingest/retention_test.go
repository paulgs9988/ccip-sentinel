package ingest

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestPruneReconciliationRunsDeletesOnlyOldMatchesInOrder(t *testing.T) {
	h := newEngineHarness(t)
	base := h.clock.Now()
	type run struct {
		outcome string
		at      time.Time
	}
	runs := []run{
		{outcome: "match", at: base.Add(time.Minute)},
		{outcome: "match", at: base.Add(2 * time.Minute)},
		{outcome: "match", at: base.Add(3 * time.Minute)},
		{outcome: "match", at: base.Add(4 * time.Minute)},
		{outcome: "repaired", at: base.Add(time.Minute)},
		{outcome: "inconclusive", at: base.Add(time.Minute)},
	}
	for index, run := range runs {
		missing, extra := 0, 0
		if run.outcome != "match" {
			missing, extra = 1, 1
		}
		if _, err := h.pool.Exec(context.Background(), `INSERT INTO reconciliation_runs (
chain_id, from_block, to_block, checked_at, outcome,
logs_stored, logs_refetched, missing, extra
) VALUES ($1, $2, $2, $3, $4, 1, 1, $5, $6)`,
			testChainID, index+1, run.at, run.outcome, missing, extra); err != nil {
			t.Fatal(err)
		}
	}

	cutoff := base.Add(4 * time.Minute)
	tx, err := h.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := PruneReconciliationRuns(context.Background(), tx, base.Add(10*time.Minute), cutoff, 2)
	if err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatal(err)
	}
	if deleted != 2 {
		_ = tx.Rollback(context.Background())
		t.Fatalf("first prune deleted %d, want 2", deleted)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	var oldMatches int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs
WHERE outcome = 'match' AND checked_at < $1`, cutoff).Scan(&oldMatches); err != nil {
		t.Fatal(err)
	}
	if oldMatches != 1 {
		t.Fatalf("old matches after bounded prune = %d, want 1", oldMatches)
	}

	tx, err = h.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	deleted, err = PruneReconciliationRuns(context.Background(), tx, base.Add(10*time.Minute), cutoff, 100)
	if err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatal(err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Fatalf("second prune deleted %d, want 1", deleted)
	}
	var repaired, inconclusive, boundary int
	if err := h.pool.QueryRow(context.Background(), `SELECT
count(*) FILTER (WHERE outcome = 'repaired'),
count(*) FILTER (WHERE outcome = 'inconclusive'),
count(*) FILTER (WHERE outcome = 'match' AND checked_at = $1)
FROM reconciliation_runs`, cutoff).Scan(&repaired, &inconclusive, &boundary); err != nil {
		t.Fatal(err)
	}
	if repaired != 1 || inconclusive != 1 || boundary != 1 {
		t.Fatalf("kept repaired/inconclusive/boundary = %d/%d/%d, want 1/1/1",
			repaired, inconclusive, boundary)
	}
}

func TestPlanPruneReconciliationRunsUsesMatchedAgeIndex(t *testing.T) {
	if os.Getenv("SENTINEL_TEST_PLANS") != "1" {
		t.Skip("set SENTINEL_TEST_PLANS=1 to run query-plan tests")
	}
	h := newEngineHarness(t)
	base := h.clock.Now().Add(-24 * time.Hour)
	if _, err := h.pool.Exec(context.Background(), `INSERT INTO reconciliation_runs (
chain_id, from_block, to_block, checked_at, outcome,
logs_stored, logs_refetched, missing, extra
)
SELECT $1, g, g, $2::timestamptz + g * interval '1 microsecond',
       CASE WHEN g <= 5000 THEN 'match' ELSE 'repaired' END,
       1, 1, CASE WHEN g <= 5000 THEN 0 ELSE 1 END, 0
FROM generate_series(1, 200000) AS g`, testChainID, base); err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(context.Background(), `ANALYZE reconciliation_runs`); err != nil {
		t.Fatal(err)
	}
	var plan string
	if err := h.pool.QueryRow(context.Background(),
		"EXPLAIN (FORMAT JSON) "+pruneReconciliationRunsSQL,
		base.Add(48*time.Hour), 100,
	).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "reconciliation_runs_match_age") {
		t.Fatalf("matched-run prune plan did not use reconciliation_runs_match_age: %s", plan)
	}
}

func TestPlanPruneOrphanedLogsUsesOrphanedAgeIndex(t *testing.T) {
	if os.Getenv("SENTINEL_TEST_PLANS") != "1" {
		t.Skip("set SENTINEL_TEST_PLANS=1 to run query-plan tests")
	}
	h := newEngineHarness(t)
	base := h.clock.Now().Add(-24 * time.Hour)
	if _, err := h.pool.Exec(context.Background(), `INSERT INTO raw_logs (
chain_id, block_hash, log_index, block_number, block_time,
tx_hash, tx_index, address, topics, data, canonical, source, ingested_at, orphaned_at
)
SELECT $1,
       decode(lpad(to_hex(g), 64, '0'), 'hex'), 0, g, $2::timestamptz,
       decode(lpad(to_hex(g), 64, '0'), 'hex'), 0,
       decode(repeat('11', 20), 'hex'), ARRAY[decode(repeat('22', 32), 'hex')], ''::bytea,
       g <= 495000, 'live', $2::timestamptz,
       CASE WHEN g > 495000 THEN $2::timestamptz + (g - 495000) * interval '1 microsecond' END
FROM generate_series(1, 500000) AS g`, testChainID, base); err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(context.Background(), `ANALYZE raw_logs`); err != nil {
		t.Fatal(err)
	}
	var plan string
	if err := h.pool.QueryRow(context.Background(),
		"EXPLAIN (FORMAT JSON) "+pruneOrphanedLogsSQL,
		base.Add(48*time.Hour), 100,
	).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "raw_logs_orphaned_age") {
		t.Fatalf("orphan-log prune plan did not use raw_logs_orphaned_age: %s", plan)
	}
}

func TestPruneOrphanedLogsHonorsCanonicalCutoffLimitAndOrder(t *testing.T) {
	h := newEngineHarness(t)
	base := h.clock.Now()
	logs := make([]core.Log, 5)
	for index := range logs {
		_, blockLogs := h.chain.MineBlock(testkit.LogSpec{
			Address: testAddress,
			Topics:  []core.Hash{testTopic},
			Data:    []byte{byte(index)}, // #nosec G115 -- five deterministic fixtures.
		})
		logs[index] = blockLogs[0]
	}
	engine := h.newEngine(t, databaseSink{}, nil)
	tx, err := h.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.insertRawLogs(context.Background(), tx, logs, base); err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatal(err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	orphanedAt := []time.Time{
		base.Add(time.Minute),
		base.Add(2 * time.Minute),
		base.Add(3 * time.Minute),
		base.Add(4 * time.Minute),
	}
	for index, at := range orphanedAt {
		log := logs[index]
		if _, err := h.pool.Exec(context.Background(), `UPDATE raw_logs
SET canonical = FALSE, orphaned_at = $4
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
			testChainID, log.BlockHash.Bytes(), log.LogIndex, at); err != nil {
			t.Fatal(err)
		}
	}
	cutoff := base.Add(4 * time.Minute)
	tx, err = h.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := PruneOrphanedLogs(context.Background(), tx, base.Add(10*time.Minute), cutoff, 2)
	if err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatal(err)
	}
	if deleted != 2 {
		_ = tx.Rollback(context.Background())
		t.Fatalf("first prune deleted %d, want 2", deleted)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	var eligible, canonical, boundary int
	if err := h.pool.QueryRow(context.Background(), `SELECT
count(*) FILTER (WHERE NOT canonical AND orphaned_at < $1),
count(*) FILTER (WHERE canonical),
count(*) FILTER (WHERE NOT canonical AND orphaned_at = $1)
FROM raw_logs`, cutoff).Scan(&eligible, &canonical, &boundary); err != nil {
		t.Fatal(err)
	}
	if eligible != 1 || canonical != 1 || boundary != 1 {
		t.Fatalf("after bounded prune eligible/canonical/boundary = %d/%d/%d, want 1/1/1",
			eligible, canonical, boundary)
	}

	tx, err = h.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	deleted, err = PruneOrphanedLogs(context.Background(), tx, base.Add(10*time.Minute), cutoff, 100)
	if err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatal(err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Fatalf("second prune deleted %d, want 1", deleted)
	}
	var canonicalExists, boundaryExists bool
	if err := h.pool.QueryRow(context.Background(), `SELECT EXISTS (
SELECT 1 FROM raw_logs WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3
)`, testChainID, logs[4].BlockHash.Bytes(), logs[4].LogIndex).Scan(&canonicalExists); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT EXISTS (
SELECT 1 FROM raw_logs WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3
)`, testChainID, logs[3].BlockHash.Bytes(), logs[3].LogIndex).Scan(&boundaryExists); err != nil {
		t.Fatal(err)
	}
	if !canonicalExists || !boundaryExists {
		t.Fatalf("kept canonical/boundary = %v/%v, want true/true", canonicalExists, boundaryExists)
	}
}
