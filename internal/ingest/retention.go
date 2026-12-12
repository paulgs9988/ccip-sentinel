package ingest

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

var (
	_ core.PruneFunc = PruneReconciliationRuns
	_ core.PruneFunc = PruneOrphanedLogs
)

const pruneReconciliationRunsSQL = `WITH candidates AS MATERIALIZED (
    SELECT id
    FROM reconciliation_runs
    WHERE outcome = 'match' AND checked_at < $1
    ORDER BY checked_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
DELETE FROM reconciliation_runs AS runs
USING candidates
WHERE runs.id = candidates.id`

const pruneOrphanedLogsSQL = `WITH candidates AS MATERIALIZED (
    SELECT chain_id, block_hash, log_index
    FROM raw_logs
    WHERE NOT canonical AND orphaned_at < $1
    ORDER BY orphaned_at, chain_id, block_number, log_index, block_hash
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
DELETE FROM raw_logs AS logs
USING candidates
WHERE logs.chain_id = candidates.chain_id
  AND logs.block_hash = candidates.block_hash
  AND logs.log_index = candidates.log_index`

// PruneReconciliationRuns removes a bounded, oldest-first batch of matched
// reconciliation records in the caller's transaction.
func PruneReconciliationRuns(
	ctx context.Context,
	tx pgx.Tx,
	_ time.Time,
	cutoff time.Time,
	limit int,
) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	command, err := tx.Exec(ctx, pruneReconciliationRunsSQL, cutoff, limit)
	if err != nil {
		return 0, store.Classify(err)
	}
	return int(command.RowsAffected()), nil
}

// PruneOrphanedLogs removes a bounded, oldest-first batch of non-canonical
// raw logs in the caller's transaction.
func PruneOrphanedLogs(
	ctx context.Context,
	tx pgx.Tx,
	_ time.Time,
	cutoff time.Time,
	limit int,
) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	command, err := tx.Exec(ctx, pruneOrphanedLogsSQL, cutoff, limit)
	if err != nil {
		return 0, store.Classify(err)
	}
	return int(command.RowsAffected()), nil
}
