package lifecycle

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// PruneOrphaned deletes at most limit orphaned event rows before cutoff and
// refolds summaries affected by send or execution removal.
func (p *Projector) PruneOrphaned(
	ctx context.Context, tx pgx.Tx, now, cutoff time.Time, limit int,
) (int, error) {
	if now.IsZero() {
		return 0, fmt.Errorf("lifecycle: orphan prune time is required")
	}
	if cutoff.IsZero() {
		return 0, fmt.Errorf("lifecycle: orphan cutoff is required")
	}
	if cutoff.After(now) {
		return 0, fmt.Errorf("lifecycle: orphan cutoff must not be after prune time")
	}
	if limit <= 0 {
		return 0, fmt.Errorf("lifecycle: orphan prune limit must be positive")
	}

	rows, err := tx.Query(ctx, `
WITH candidates AS MATERIALIZED (
    SELECT * FROM (
      SELECT 'send'::text AS kind, ctid AS tid, chain_id, block_number, log_index, block_hash, 0 AS root_index
    FROM message_sends
    WHERE NOT canonical AND orphaned_at < $1
      UNION ALL
      SELECT 'execution'::text AS kind, ctid AS tid, chain_id, block_number, log_index, block_hash, 0 AS root_index
    FROM message_executions
    WHERE NOT canonical AND orphaned_at < $1
      UNION ALL
      SELECT 'root'::text AS kind, ctid AS tid, chain_id, block_number, log_index, block_hash, root_index
    FROM commit_roots
    WHERE NOT canonical AND orphaned_at < $1
    ) all_candidates
    ORDER BY chain_id, block_number, log_index, block_hash, root_index, kind
    LIMIT $2
), locked_sends AS MATERIALIZED (
    SELECT s.ctid AS tid FROM message_sends s
    JOIN candidates c ON c.kind = 'send' AND c.tid = s.ctid
    FOR UPDATE OF s SKIP LOCKED
), locked_executions AS MATERIALIZED (
    SELECT e.ctid AS tid FROM message_executions e
    JOIN candidates c ON c.kind = 'execution' AND c.tid = e.ctid
    FOR UPDATE OF e SKIP LOCKED
), locked_roots AS MATERIALIZED (
    SELECT r.ctid AS tid FROM commit_roots r
    JOIN candidates c ON c.kind = 'root' AND c.tid = r.ctid
    FOR UPDATE OF r SKIP LOCKED
), deleted_sends AS (
    DELETE FROM message_sends s USING locked_sends c
    WHERE s.ctid = c.tid
    RETURNING s.message_id
), deleted_executions AS (
    DELETE FROM message_executions e USING locked_executions c
    WHERE e.ctid = c.tid
    RETURNING e.message_id
), deleted_roots AS (
    DELETE FROM commit_roots r USING locked_roots c
    WHERE r.ctid = c.tid
    RETURNING 1
)
SELECT 'message', message_id FROM deleted_sends
UNION ALL SELECT 'message', message_id FROM deleted_executions
UNION ALL SELECT 'root', NULL::bytea FROM deleted_roots`, cutoff, limit)
	if err != nil {
		return 0, classify(err)
	}
	work := newProjectionWork(now)
	deleted := 0
	for rows.Next() {
		var kind string
		var idBytes []byte
		if err := rows.Scan(&kind, &idBytes); err != nil {
			rows.Close()
			return 0, classify(err)
		}
		deleted++
		if kind == "message" {
			id, err := hashFromDB(idBytes)
			if err != nil {
				rows.Close()
				return 0, err
			}
			work.addMessage(id)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, classify(err)
	}
	rows.Close()
	if len(work.messageIDs) == 0 {
		return deleted, nil
	}
	if err := p.refoldAfterPrune(ctx, tx, work); err != nil {
		return 0, err
	}
	return deleted, nil
}

func (p *Projector) refoldAfterPrune(ctx context.Context, tx pgx.Tx, work *projectionWork) error {
	ids := sortedMessageIDs(work.messageIDs)
	if err := insertPlaceholders(ctx, tx, ids, work.at); err != nil {
		return err
	}
	previous, err := lockSummaries(ctx, tx, ids)
	if err != nil {
		return err
	}
	rowsByID, err := loadRows(ctx, tx, ids)
	if err != nil {
		return err
	}
	summaries := make([]Summary, 0, len(ids))
	deletedIDs := make([]core.Hash, 0)
	for _, id := range ids {
		summary, ok := Fold(rowsByID[id])
		if !ok {
			deletedIDs = append(deletedIDs, id)
			continue
		}
		summaries = append(summaries, summary)
	}
	var changed []changedSummary
	if len(summaries) > 0 {
		changed, err = writeSummaries(ctx, tx, summaries, previous, work.at)
		if err != nil {
			return err
		}
	}
	deleted := make(map[core.Hash]previousSummary, len(deletedIDs))
	for _, id := range deletedIDs {
		deleted[id] = previous[id]
	}
	if len(deletedIDs) > 0 {
		payload, err := marshalIDs(deletedIDs)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `
WITH ids AS (
    SELECT decode(substring(value FROM 3), 'hex') AS message_id
    FROM jsonb_array_elements_text($1::jsonb)
)
DELETE FROM messages m USING ids WHERE m.message_id = ids.message_id`, payload); err != nil {
			return classify(err)
		}
	}
	return announce(ctx, tx, changed, deleted)
}
