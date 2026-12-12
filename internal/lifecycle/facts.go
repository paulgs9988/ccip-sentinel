package lifecycle

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func (p *Projector) revert(ctx context.Context, tx pgx.Tx, change core.Change, work *projectionWork) error {
	if len(change.Reverted) == 0 {
		return nil
	}
	blocks := make([]map[string]any, 0, len(change.Reverted))
	for _, block := range change.Reverted {
		blocks = append(blocks, map[string]any{"block_hash": bytea(block.Hash[:])})
	}
	payload, err := marshalRows(blocks)
	if err != nil {
		return err
	}
	if err := p.revertSends(ctx, tx, change.ChainID, payload, change.At, work); err != nil {
		return err
	}
	if err := p.revertExecutions(ctx, tx, change.ChainID, payload, change.At, work); err != nil {
		return err
	}
	if err := p.revertRoots(ctx, tx, change.ChainID, payload, change.At, work); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
DELETE FROM decode_failures d
USING jsonb_to_recordset($2::jsonb) AS x(block_hash bytea)
WHERE d.chain_id = $1 AND d.block_hash = x.block_hash`, change.ChainID, payload)
	if err != nil {
		return classify(err)
	}
	work.quarantineChanged = work.quarantineChanged || tag.RowsAffected() > 0
	return nil
}

func (p *Projector) revertSends(
	ctx context.Context, tx pgx.Tx, chain core.ChainID, blocks []byte, at time.Time, work *projectionWork,
) error {
	rows, err := tx.Query(ctx, `
WITH targets AS MATERIALIZED (
    SELECT s.ctid
    FROM message_sends s
    JOIN jsonb_to_recordset($2::jsonb) AS x(block_hash bytea) ON x.block_hash = s.block_hash
    WHERE s.chain_id = $1 AND s.canonical
    ORDER BY s.block_number, s.log_index, s.block_hash
    FOR UPDATE
), changed AS (
    UPDATE message_sends s
    SET canonical = FALSE, orphaned_at = $3, final = FALSE, ready = FALSE,
        ready_by = NULL, ready_block_number = NULL, ready_head_time = NULL,
        ready_observed_at = NULL, ready_witnessed = FALSE
    FROM targets t WHERE s.ctid = t.ctid
    RETURNING s.message_id, s.source_selector::text, s.dest_selector::text, s.version
)
SELECT * FROM changed`, chain, blocks, at)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := scanTouchedMessage(rows, work); err != nil {
			return err
		}
	}
	return classify(rows.Err())
}

func (p *Projector) revertExecutions(
	ctx context.Context, tx pgx.Tx, chain core.ChainID, blocks []byte, at time.Time, work *projectionWork,
) error {
	rows, err := tx.Query(ctx, `
WITH targets AS MATERIALIZED (
    SELECT e.ctid
    FROM message_executions e
    JOIN jsonb_to_recordset($2::jsonb) AS x(block_hash bytea) ON x.block_hash = e.block_hash
    WHERE e.chain_id = $1 AND e.canonical
    ORDER BY e.block_number, e.log_index, e.block_hash
    FOR UPDATE
), changed AS (
    UPDATE message_executions e
    SET canonical = FALSE, orphaned_at = $3, final = FALSE
    FROM targets t WHERE e.ctid = t.ctid
    RETURNING e.message_id, e.source_selector::text, e.dest_selector::text, e.version
)
SELECT * FROM changed`, chain, blocks, at)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := scanTouchedMessage(rows, work); err != nil {
			return err
		}
	}
	return classify(rows.Err())
}

func (p *Projector) revertRoots(
	ctx context.Context, tx pgx.Tx, chain core.ChainID, blocks []byte, at time.Time, work *projectionWork,
) error {
	rows, err := tx.Query(ctx, `
WITH targets AS MATERIALIZED (
    SELECT r.ctid
    FROM commit_roots r
    JOIN jsonb_to_recordset($2::jsonb) AS x(block_hash bytea) ON x.block_hash = r.block_hash
    WHERE r.chain_id = $1 AND r.canonical
    ORDER BY r.block_number, r.log_index, r.block_hash, r.root_index
    FOR UPDATE
), changed AS (
    UPDATE commit_roots r
    SET canonical = FALSE, orphaned_at = $3, final = FALSE
    FROM targets t WHERE r.ctid = t.ctid
    RETURNING r.source_selector::text, r.dest_selector::text, r.onramp, r.offramp,
              r.min_seq_nr, r.max_seq_nr
)
SELECT * FROM changed`, chain, blocks, at)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := scanTouchedRoot(rows, work); err != nil {
			return err
		}
	}
	return classify(rows.Err())
}

func (p *Projector) applyBatchFinality(
	ctx context.Context, tx pgx.Tx, batch core.LogBatch, at time.Time, work *projectionWork,
) error {
	logs := make([]map[string]any, 0, len(batch.Logs))
	for _, log := range batch.Logs {
		logs = append(logs, map[string]any{"block_hash": bytea(log.BlockHash[:]), "log_index": log.LogIndex})
	}
	if len(logs) == 0 {
		return nil
	}
	payload, err := marshalRows(logs)
	if err != nil {
		return err
	}
	finalized, err := uint64ToInt64(batch.FinalizedNumber, "batch finalized block")
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `
WITH targets AS MATERIALIZED (
    SELECT s.ctid
    FROM message_sends s
    JOIN jsonb_to_recordset($2::jsonb) AS x(block_hash bytea, log_index integer)
      ON x.block_hash = s.block_hash AND x.log_index = s.log_index
    WHERE s.chain_id = $1 AND s.canonical AND s.block_number <= $3
      AND (NOT s.final OR NOT s.ready)
    ORDER BY s.block_number, s.log_index, s.block_hash
    FOR UPDATE
), changed AS (
    UPDATE message_sends s
    SET final = TRUE,
        ready = TRUE,
        ready_by = CASE WHEN s.ready THEN s.ready_by ELSE 'finalized' END,
        ready_block_number = CASE WHEN s.ready THEN s.ready_block_number ELSE $3 END,
        ready_head_time = CASE WHEN s.ready THEN s.ready_head_time ELSE $4 END,
        ready_observed_at = CASE WHEN s.ready THEN s.ready_observed_at ELSE $5 END,
        ready_witnessed = CASE WHEN s.ready THEN s.ready_witnessed ELSE FALSE END
    FROM targets t WHERE s.ctid = t.ctid
    RETURNING s.message_id, s.source_selector::text, s.dest_selector::text, s.version
)
SELECT * FROM changed`, batch.ChainID, payload, finalized, batch.HeadTime, at)
	if err != nil {
		return classify(err)
	}
	for rows.Next() {
		if err := scanTouchedMessage(rows, work); err != nil {
			rows.Close()
			return err
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return classify(err)
	}
	rows.Close()
	if err := p.batchFinalizeExecutions(ctx, tx, batch.ChainID, payload, finalized, work); err != nil {
		return err
	}
	return p.batchFinalizeRoots(ctx, tx, batch.ChainID, payload, finalized, work)
}

func (p *Projector) batchFinalizeExecutions(
	ctx context.Context, tx pgx.Tx, chain core.ChainID, logs []byte, finalized int64, work *projectionWork,
) error {
	rows, err := tx.Query(ctx, `
WITH targets AS MATERIALIZED (
    SELECT e.ctid
    FROM message_executions e
    JOIN jsonb_to_recordset($2::jsonb) AS x(block_hash bytea, log_index integer)
      ON x.block_hash = e.block_hash AND x.log_index = e.log_index
    WHERE e.chain_id = $1 AND e.canonical AND NOT e.final AND e.block_number <= $3
    ORDER BY e.block_number, e.log_index, e.block_hash
    FOR UPDATE
), changed AS (
    UPDATE message_executions e SET final = TRUE FROM targets t WHERE e.ctid = t.ctid
    RETURNING e.message_id, e.source_selector::text, e.dest_selector::text, e.version
)
SELECT * FROM changed`, chain, logs, finalized)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := scanTouchedMessage(rows, work); err != nil {
			return err
		}
	}
	return classify(rows.Err())
}

func (p *Projector) batchFinalizeRoots(
	ctx context.Context, tx pgx.Tx, chain core.ChainID, logs []byte, finalized int64, work *projectionWork,
) error {
	rows, err := tx.Query(ctx, `
WITH targets AS MATERIALIZED (
    SELECT r.ctid
    FROM commit_roots r
    JOIN jsonb_to_recordset($2::jsonb) AS x(block_hash bytea, log_index integer)
      ON x.block_hash = r.block_hash AND x.log_index = r.log_index
    WHERE r.chain_id = $1 AND r.canonical AND NOT r.final AND r.block_number <= $3
    ORDER BY r.block_number, r.log_index, r.block_hash, r.root_index
    FOR UPDATE
), changed AS (
    UPDATE commit_roots r SET final = TRUE FROM targets t WHERE r.ctid = t.ctid
    RETURNING r.source_selector::text, r.dest_selector::text, r.onramp, r.offramp,
              r.min_seq_nr, r.max_seq_nr
)
SELECT * FROM changed`, chain, logs, finalized)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := scanTouchedRoot(rows, work); err != nil {
			return err
		}
	}
	return classify(rows.Err())
}

func (p *Projector) advance(
	ctx context.Context, tx pgx.Tx, advance core.ChainAdvance, at time.Time, work *projectionWork,
) error {
	if err := p.advanceSends(ctx, tx, advance, at, work); err != nil {
		return err
	}
	if err := p.advanceExecutions(ctx, tx, advance, work); err != nil {
		return err
	}
	return p.advanceRoots(ctx, tx, advance, work)
}

func (p *Projector) advanceSends(
	ctx context.Context, tx pgx.Tx, advance core.ChainAdvance, at time.Time, work *projectionWork,
) error {
	finalized, err := uint64ToInt64(advance.Finalized.Number, "finalized block")
	if err != nil {
		return err
	}
	head, err := uint64ToInt64(advance.Head.Number, "head block")
	if err != nil {
		return err
	}
	var safe any
	if advance.Safe != nil {
		value, err := uint64ToInt64(advance.Safe.Number, "safe block")
		if err != nil {
			return err
		}
		safe = value
	}
	previousHead, err := uint64ToInt64(advance.PreviousHead.Number, "previous head block")
	if err != nil {
		return err
	}
	previousFinalized, err := uint64ToInt64(advance.PreviousFinalized.Number, "previous finalized block")
	if err != nil {
		return err
	}
	var previousSafe any
	if advance.PreviousSafe != nil {
		value, err := uint64ToInt64(advance.PreviousSafe.Number, "previous safe block")
		if err != nil {
			return err
		}
		previousSafe = value
	}
	hasPrevious := !advance.PreviousObservedAt.IsZero()
	gapOK := hasPrevious && !advance.ObservedAt.Before(advance.PreviousObservedAt) &&
		advance.ObservedAt.Sub(advance.PreviousObservedAt) <= p.cfg.MaxObservationGap

	rows, err := tx.Query(ctx, `
WITH candidates AS MATERIALIZED (
    SELECT s.ctid,
           s.block_number <= $2 AS final_now,
           EXISTS (
               SELECT 1 FROM message_sends old
               WHERE old.chain_id = s.chain_id AND old.dest_selector = s.dest_selector
                 AND old.sequence_number = s.sequence_number AND NOT old.canonical
           ) AS sequence_reorged
    FROM message_sends s
    WHERE s.chain_id = $1 AND s.canonical
      AND (
        (NOT s.final AND s.block_number <= $2)
        OR
        (NOT s.ready AND (
          s.block_number <= $2
          OR (NOT EXISTS (
              SELECT 1 FROM message_sends old
              WHERE old.chain_id = s.chain_id AND old.dest_selector = s.dest_selector
                AND old.sequence_number = s.sequence_number AND NOT old.canonical
          ) AND (
            (s.finality_mode = 'safe' AND $4::bigint IS NOT NULL AND s.block_number <= $4)
            OR (s.finality_mode = 'depth' AND $3 - s.block_number >= s.finality_depth)
          ))
        ))
      )
    ORDER BY s.block_number, s.log_index, s.block_hash
    LIMIT $7
    FOR UPDATE
), changed AS (
    UPDATE message_sends s
    SET final = s.final OR c.final_now,
        ready = s.ready OR c.final_now OR (
          NOT c.sequence_reorged AND (
            (s.finality_mode = 'safe' AND $4::bigint IS NOT NULL AND s.block_number <= $4)
            OR (s.finality_mode = 'depth' AND $3 - s.block_number >= s.finality_depth)
          )
        ),
        ready_by = CASE WHEN s.ready THEN s.ready_by
          WHEN NOT c.sequence_reorged AND s.finality_mode = 'safe'
               AND $4::bigint IS NOT NULL AND s.block_number <= $4 THEN 'safe'
          WHEN NOT c.sequence_reorged AND s.finality_mode = 'depth'
               AND $3 - s.block_number >= s.finality_depth THEN 'depth'
          ELSE 'finalized' END,
        ready_block_number = CASE WHEN s.ready THEN s.ready_block_number
          WHEN NOT c.sequence_reorged AND s.finality_mode = 'safe'
               AND $4::bigint IS NOT NULL AND s.block_number <= $4 THEN $4
          WHEN NOT c.sequence_reorged AND s.finality_mode = 'depth'
               AND $3 - s.block_number >= s.finality_depth THEN $3
          ELSE $2 END,
        ready_head_time = CASE WHEN s.ready THEN s.ready_head_time ELSE $6 END,
        ready_observed_at = CASE WHEN s.ready THEN s.ready_observed_at ELSE $5 END,
        ready_witnessed = CASE WHEN s.ready THEN s.ready_witnessed ELSE
          $11 AND $12 AND (
            s.block_number > $8
            OR CASE
              WHEN c.sequence_reorged OR s.finality_mode = 'finalized'
                THEN $10 < s.block_number
              WHEN s.finality_mode = 'safe'
                THEN $9::bigint IS NOT NULL AND $9 < s.block_number AND $10 < s.block_number
              WHEN s.finality_mode = 'depth'
                THEN $10 < s.block_number AND ($8 < s.block_number OR $8 - s.block_number < s.finality_depth)
              ELSE FALSE
            END
          ) END
    FROM candidates c WHERE s.ctid = c.ctid
    RETURNING s.message_id, s.source_selector::text, s.dest_selector::text, s.version
)
SELECT * FROM changed`, advance.ChainID, finalized, head, safe, at, advance.HeadTime, p.cfg.AdvanceBatch,
		previousHead, previousSafe, previousFinalized, hasPrevious, gapOK)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := scanTouchedMessage(rows, work); err != nil {
			return err
		}
	}
	return classify(rows.Err())
}

func (p *Projector) advanceExecutions(
	ctx context.Context, tx pgx.Tx, advance core.ChainAdvance, work *projectionWork,
) error {
	finalized, err := uint64ToInt64(advance.Finalized.Number, "finalized block")
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `
WITH targets AS MATERIALIZED (
    SELECT e.ctid FROM message_executions e
    WHERE e.chain_id = $1 AND e.canonical AND NOT e.final AND e.block_number <= $2
    ORDER BY e.block_number, e.log_index, e.block_hash
    LIMIT $3 FOR UPDATE
), changed AS (
    UPDATE message_executions e SET final = TRUE FROM targets t WHERE e.ctid = t.ctid
    RETURNING e.message_id, e.source_selector::text, e.dest_selector::text, e.version
)
SELECT * FROM changed`, advance.ChainID, finalized, p.cfg.AdvanceBatch)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := scanTouchedMessage(rows, work); err != nil {
			return err
		}
	}
	return classify(rows.Err())
}

func (p *Projector) advanceRoots(
	ctx context.Context, tx pgx.Tx, advance core.ChainAdvance, work *projectionWork,
) error {
	finalized, err := uint64ToInt64(advance.Finalized.Number, "finalized block")
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `
WITH targets AS MATERIALIZED (
    SELECT r.ctid FROM commit_roots r
    WHERE r.chain_id = $1 AND r.canonical AND NOT r.final AND r.block_number <= $2
    ORDER BY r.block_number, r.log_index, r.block_hash, r.root_index
    LIMIT $3 FOR UPDATE
), changed AS (
    UPDATE commit_roots r SET final = TRUE FROM targets t WHERE r.ctid = t.ctid
    RETURNING r.source_selector::text, r.dest_selector::text, r.onramp, r.offramp,
              r.min_seq_nr, r.max_seq_nr
)
SELECT * FROM changed`, advance.ChainID, finalized, p.cfg.AdvanceBatch)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := scanTouchedRoot(rows, work); err != nil {
			return err
		}
	}
	return classify(rows.Err())
}

type rowScanner interface{ Scan(...any) error }

func scanTouchedMessage(scanner rowScanner, work *projectionWork) error {
	var idBytes []byte
	var sourceText, destText string
	var version core.MessageVersion
	if err := scanner.Scan(&idBytes, &sourceText, &destText, &version); err != nil {
		return classify(err)
	}
	id, err := hashFromDB(idBytes)
	if err != nil {
		return err
	}
	source, err := selectorFromDB(sourceText)
	if err != nil {
		return err
	}
	dest, err := selectorFromDB(destText)
	if err != nil {
		return err
	}
	work.addMessage(id)
	work.addLane(source, dest, version == core.Version16)
	return nil
}

func scanTouchedRoot(scanner rowScanner, work *projectionWork) error {
	var sourceText, destText string
	var onRamp, offRampBytes []byte
	var minValue, maxValue int64
	if err := scanner.Scan(&sourceText, &destText, &onRamp, &offRampBytes, &minValue, &maxValue); err != nil {
		return classify(err)
	}
	source, err := selectorFromDB(sourceText)
	if err != nil {
		return err
	}
	dest, err := selectorFromDB(destText)
	if err != nil {
		return err
	}
	offRamp, err := addressFromDB(offRampBytes)
	if err != nil {
		return err
	}
	min, err := int64ToUint64(minValue, "root minimum sequence")
	if err != nil {
		return err
	}
	max, err := int64ToUint64(maxValue, "root maximum sequence")
	if err != nil {
		return err
	}
	work.addRoot(rootTouch{source: source, dest: dest, onRamp: onRamp, offRamp: offRamp, min: min, max: max})
	return nil
}
