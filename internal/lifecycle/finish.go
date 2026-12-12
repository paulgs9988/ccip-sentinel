package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type previousSummary struct {
	state       *core.MessageState
	execSuccess *bool
	sourceReady bool
}

type changedSummary struct {
	id      core.Hash
	summary Summary
	old     previousSummary
}

func (p *Projector) finish(ctx context.Context, tx pgx.Tx, chain Chain, work *projectionWork) error {
	if len(work.lanes) > 0 {
		if err := insertLanes(ctx, tx, work); err != nil {
			return err
		}
	}
	if len(work.lockLanes) > 0 {
		if err := lockLanes(ctx, tx, work); err != nil {
			return err
		}
	}
	if len(work.roots) > 0 {
		if err := collectRootMessages(ctx, tx, work); err != nil {
			return err
		}
	}
	if len(work.messageIDs) == 0 {
		return nil
	}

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
	for _, id := range ids {
		summary, ok := Fold(rowsByID[id])
		if !ok {
			return fmt.Errorf("lifecycle: collected message %s has no event rows", id)
		}
		if summary.MessageID != id {
			return fmt.Errorf("lifecycle: fold for %s returned message %s", id, summary.MessageID)
		}
		summaries = append(summaries, summary)
	}
	changed, err := writeSummaries(ctx, tx, summaries, previous, work.at)
	if err != nil {
		return err
	}
	if len(changed) == 0 {
		return nil
	}
	p.metrics.summaries.WithLabelValues(chain.Name).Add(float64(len(changed)))
	p.observeTransitions(chain, work, changed)
	return announce(ctx, tx, changed)
}

func insertLanes(ctx context.Context, tx pgx.Tx, work *projectionWork) error {
	lanes := sortedLanes(work.lanes)
	rows := make([]map[string]any, 0, len(lanes))
	for _, pair := range lanes {
		rows = append(rows, map[string]any{"source_selector": decimal(pair.source),
			"dest_selector": decimal(pair.dest), "created_at": work.at})
	}
	payload, err := marshalRows(rows)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
INSERT INTO lanes
SELECT * FROM jsonb_populate_recordset(NULL::lanes, $1::jsonb)
ORDER BY source_selector, dest_selector
ON CONFLICT DO NOTHING`, payload)
	return classify(err)
}

func lockLanes(ctx context.Context, tx pgx.Tx, work *projectionWork) error {
	lanes := sortedLanes(work.lockLanes)
	rows := make([]map[string]any, 0, len(lanes))
	for _, pair := range lanes {
		rows = append(rows, map[string]any{"source_selector": decimal(pair.source),
			"dest_selector": decimal(pair.dest)})
	}
	payload, err := marshalRows(rows)
	if err != nil {
		return err
	}
	locked, err := tx.Query(ctx, `
SELECT l.source_selector
FROM lanes l
JOIN jsonb_to_recordset($1::jsonb) AS x(source_selector numeric, dest_selector numeric)
  USING (source_selector, dest_selector)
ORDER BY l.source_selector, l.dest_selector
FOR UPDATE OF l`, payload)
	if err != nil {
		return classify(err)
	}
	defer locked.Close()
	for locked.Next() {
		var ignored string
		if err := locked.Scan(&ignored); err != nil {
			return classify(err)
		}
	}
	return classify(locked.Err())
}

func collectRootMessages(ctx context.Context, tx pgx.Tx, work *projectionWork) error {
	rows := make([]map[string]any, 0, len(work.roots))
	for _, root := range work.roots {
		rows = append(rows, map[string]any{
			"source_selector": decimal(root.source), "dest_selector": decimal(root.dest),
			"onramp": bytea(root.onRamp), "offramp": bytea(root.offRamp[:]),
			"min_seq_nr": root.min, "max_seq_nr": root.max,
		})
	}
	payload, err := marshalRows(rows)
	if err != nil {
		return err
	}
	dbRows, err := tx.Query(ctx, `
WITH roots AS (
    SELECT * FROM jsonb_to_recordset($1::jsonb) AS x(
        source_selector numeric, dest_selector numeric, onramp bytea, offramp bytea,
        min_seq_nr bigint, max_seq_nr bigint
    )
), candidates AS (
    SELECT DISTINCT s.message_id
    FROM roots r
    JOIN message_sends s
      ON s.canonical AND s.version = '1.6'
     AND s.source_selector = r.source_selector AND s.dest_selector = r.dest_selector
     AND s.sequence_number BETWEEN r.min_seq_nr AND r.max_seq_nr
     AND substring(r.onramp FROM octet_length(r.onramp) - 19 FOR 20) = s.onramp
     AND octet_length(r.onramp) IN (20, 32)
     AND (octet_length(r.onramp) = 20 OR substring(r.onramp FROM 1 FOR 12) = decode(repeat('00', 12), 'hex'))
    WHERE NOT EXISTS (
        SELECT 1 FROM message_executions e
        WHERE e.message_id = s.message_id AND e.canonical AND e.version = '1.6'
          AND e.source_selector = s.source_selector AND e.dest_selector = s.dest_selector
    ) OR EXISTS (
        SELECT 1 FROM message_executions e
        WHERE e.message_id = s.message_id AND e.canonical AND e.version = '1.6'
          AND e.source_selector = s.source_selector AND e.dest_selector = s.dest_selector
          AND e.offramp = r.offramp
    )
    UNION
    SELECT DISTINCT e.message_id
    FROM roots r
    JOIN message_executions e
      ON e.canonical AND e.version = '1.6'
     AND e.source_selector = r.source_selector AND e.dest_selector = r.dest_selector
     AND e.sequence_number BETWEEN r.min_seq_nr AND r.max_seq_nr
     AND e.offramp = r.offramp
    WHERE NOT EXISTS (
        SELECT 1 FROM message_sends s
        WHERE s.message_id = e.message_id AND s.canonical AND s.version = '1.6'
          AND s.source_selector = e.source_selector AND s.dest_selector = e.dest_selector
    ) OR EXISTS (
        SELECT 1 FROM message_sends s
        WHERE s.message_id = e.message_id AND s.canonical AND s.version = '1.6'
          AND s.source_selector = e.source_selector AND s.dest_selector = e.dest_selector
          AND substring(r.onramp FROM octet_length(r.onramp) - 19 FOR 20) = s.onramp
          AND octet_length(r.onramp) IN (20, 32)
          AND (octet_length(r.onramp) = 20 OR substring(r.onramp FROM 1 FOR 12) = decode(repeat('00', 12), 'hex'))
    )
)
SELECT message_id FROM candidates ORDER BY message_id`, payload)
	if err != nil {
		return classify(err)
	}
	defer dbRows.Close()
	for dbRows.Next() {
		var value []byte
		if err := dbRows.Scan(&value); err != nil {
			return classify(err)
		}
		id, err := hashFromDB(value)
		if err != nil {
			return err
		}
		work.addMessage(id)
	}
	return classify(dbRows.Err())
}

func insertPlaceholders(ctx context.Context, tx pgx.Tx, ids []core.Hash, at time.Time) error {
	payload, err := marshalIDs(ids)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
INSERT INTO messages (message_id, state, created_at, updated_at)
SELECT decode(substring(value FROM 3), 'hex'), NULL, $2, $2
FROM jsonb_array_elements_text($1::jsonb)
ORDER BY 1
ON CONFLICT DO NOTHING`, payload, at)
	return classify(err)
}

func lockSummaries(ctx context.Context, tx pgx.Tx, ids []core.Hash) (map[core.Hash]previousSummary, error) {
	payload, err := marshalIDs(ids)
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `
WITH ids AS (
    SELECT decode(substring(value FROM 3), 'hex') AS message_id
    FROM jsonb_array_elements_text($1::jsonb)
)
SELECT m.message_id, m.state, m.exec_success, m.source_ready
FROM messages m JOIN ids USING (message_id)
ORDER BY m.message_id
FOR UPDATE OF m`, payload)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	result := make(map[core.Hash]previousSummary, len(ids))
	for rows.Next() {
		var idBytes []byte
		var state *core.MessageState
		var execSuccess *bool
		var ready bool
		if err := rows.Scan(&idBytes, &state, &execSuccess, &ready); err != nil {
			return nil, classify(err)
		}
		id, err := hashFromDB(idBytes)
		if err != nil {
			return nil, err
		}
		result[id] = previousSummary{state: state, execSuccess: execSuccess, sourceReady: ready}
	}
	return result, classify(rows.Err())
}

func loadRows(ctx context.Context, tx pgx.Tx, ids []core.Hash) (map[core.Hash]Rows, error) {
	result := make(map[core.Hash]Rows, len(ids))
	for _, id := range ids {
		result[id] = Rows{}
	}
	payload, err := marshalIDs(ids)
	if err != nil {
		return nil, err
	}
	if err := loadSendRows(ctx, tx, payload, result); err != nil {
		return nil, err
	}
	if err := loadExecutionRows(ctx, tx, payload, result); err != nil {
		return nil, err
	}
	if err := loadRootRows(ctx, tx, payload, result); err != nil {
		return nil, err
	}
	return result, nil
}

func loadSendRows(ctx context.Context, tx pgx.Tx, ids []byte, result map[core.Hash]Rows) error {
	rows, err := tx.Query(ctx, `
WITH ids AS (SELECT decode(substring(value FROM 3), 'hex') AS message_id FROM jsonb_array_elements_text($1::jsonb))
SELECT s.chain_id, s.block_hash, s.log_index, s.block_number, s.block_time, s.tx_hash,
       s.onramp, s.version, s.message_id, s.source_selector::text, s.dest_selector::text,
       s.sequence_number, s.sender, s.receiver, s.finality_mode, s.finality_depth,
       s.canonical, s.orphaned_at, s.final, s.ready, s.ready_by,
       s.ready_block_number, s.ready_head_time, s.ready_observed_at, s.ready_witnessed
FROM message_sends s JOIN ids USING (message_id)
ORDER BY s.message_id, s.chain_id, s.block_number, s.log_index, s.block_hash`, ids)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		var row SendRow
		var chainID, blockNumber int64
		var logIndex int32
		var blockHash, txHash, onRamp, idBytes, sender []byte
		var sourceText, destText string
		var sequence *int64
		var orphanedAt *time.Time
		var readyBy *core.RequestedFinalityMode
		var readyBlock *int64
		var readyHead, readyObserved *time.Time
		if err := rows.Scan(&chainID, &blockHash, &logIndex, &blockNumber, &row.BlockTime, &txHash,
			&onRamp, &row.Version, &idBytes, &sourceText, &destText, &sequence, &sender, &row.Receiver,
			&row.FinalityMode, &row.FinalityDepth, &row.Canonical, &orphanedAt, &row.Final, &row.Ready,
			&readyBy, &readyBlock, &readyHead, &readyObserved, &row.ReadyWitnessed); err != nil {
			return classify(err)
		}
		if err := finishSendScan(&row, chainID, blockNumber, logIndex, blockHash, txHash, onRamp, idBytes,
			sender, sourceText, destText, sequence, orphanedAt, readyBy, readyBlock); err != nil {
			return err
		}
		if readyHead != nil {
			row.ReadyHeadTime = *readyHead
		}
		if readyObserved != nil {
			row.ReadyObservedAt = *readyObserved
		}
		group := result[row.MessageID]
		group.Sends = append(group.Sends, row)
		result[row.MessageID] = group
	}
	return classify(rows.Err())
}

func finishSendScan(row *SendRow, chainID, blockNumber int64, logIndex int32,
	blockHash, txHash, onRamp, idBytes, sender []byte, sourceText, destText string,
	sequence *int64, orphanedAt *time.Time, readyBy *core.RequestedFinalityMode, readyBlock *int64,
) error {
	chain, err := int64ToUint64(chainID, "send chain id")
	if err != nil {
		return err
	}
	block, err := int64ToUint64(blockNumber, "send block number")
	if err != nil {
		return err
	}
	index, err := int32ToUint32(logIndex, "send log index")
	if err != nil {
		return err
	}
	row.ChainID, row.BlockNumber, row.LogIndex = core.ChainID(chain), block, index
	if row.BlockHash, err = hashFromDB(blockHash); err != nil {
		return err
	}
	if row.TxHash, err = hashFromDB(txHash); err != nil {
		return err
	}
	if row.OnRamp, err = addressFromDB(onRamp); err != nil {
		return err
	}
	if row.MessageID, err = hashFromDB(idBytes); err != nil {
		return err
	}
	if row.Sender, err = addressFromDB(sender); err != nil {
		return err
	}
	if row.SourceSelector, err = selectorFromDB(sourceText); err != nil {
		return err
	}
	if row.DestSelector, err = selectorFromDB(destText); err != nil {
		return err
	}
	if sequence != nil {
		value, err := int64ToUint64(*sequence, "send sequence")
		if err != nil {
			return err
		}
		row.SequenceNumber = &value
	}
	if orphanedAt != nil {
		row.OrphanedAt = *orphanedAt
	}
	if readyBy != nil {
		row.ReadyBy = *readyBy
	}
	if readyBlock != nil {
		value, err := int64ToUint64(*readyBlock, "send ready block")
		if err != nil {
			return err
		}
		row.ReadyBlockNumber = value
	}
	return nil
}

func loadExecutionRows(ctx context.Context, tx pgx.Tx, ids []byte, result map[core.Hash]Rows) error {
	rows, err := tx.Query(ctx, `
WITH ids AS (SELECT decode(substring(value FROM 3), 'hex') AS message_id FROM jsonb_array_elements_text($1::jsonb))
SELECT e.chain_id, e.block_hash, e.log_index, e.block_number, e.block_time, e.tx_hash,
       e.offramp, e.version, e.message_id, e.source_selector::text, e.dest_selector::text,
       e.sequence_number, e.success, e.canonical, e.orphaned_at, e.final
FROM message_executions e JOIN ids USING (message_id)
ORDER BY e.message_id, e.chain_id, e.block_number, e.log_index, e.block_hash`, ids)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		var row ExecutionRow
		var chainID, blockNumber, sequence int64
		var logIndex int32
		var blockHash, txHash, offRamp, idBytes []byte
		var sourceText, destText string
		var orphanedAt *time.Time
		if err := rows.Scan(&chainID, &blockHash, &logIndex, &blockNumber, &row.BlockTime, &txHash,
			&offRamp, &row.Version, &idBytes, &sourceText, &destText, &sequence, &row.Success,
			&row.Canonical, &orphanedAt, &row.Final); err != nil {
			return classify(err)
		}
		chain, err := int64ToUint64(chainID, "execution chain id")
		if err != nil {
			return err
		}
		block, err := int64ToUint64(blockNumber, "execution block number")
		if err != nil {
			return err
		}
		seq, err := int64ToUint64(sequence, "execution sequence")
		if err != nil {
			return err
		}
		index, err := int32ToUint32(logIndex, "execution log index")
		if err != nil {
			return err
		}
		row.ChainID, row.BlockNumber, row.LogIndex, row.SequenceNumber = core.ChainID(chain), block, index, seq
		if row.BlockHash, err = hashFromDB(blockHash); err != nil {
			return err
		}
		if row.TxHash, err = hashFromDB(txHash); err != nil {
			return err
		}
		if row.OffRamp, err = addressFromDB(offRamp); err != nil {
			return err
		}
		if row.MessageID, err = hashFromDB(idBytes); err != nil {
			return err
		}
		if row.SourceSelector, err = selectorFromDB(sourceText); err != nil {
			return err
		}
		if row.DestSelector, err = selectorFromDB(destText); err != nil {
			return err
		}
		if orphanedAt != nil {
			row.OrphanedAt = *orphanedAt
		}
		group := result[row.MessageID]
		group.Executions = append(group.Executions, row)
		result[row.MessageID] = group
	}
	return classify(rows.Err())
}

func loadRootRows(ctx context.Context, tx pgx.Tx, ids []byte, result map[core.Hash]Rows) error {
	rows, err := tx.Query(ctx, `
WITH ids AS (SELECT decode(substring(value FROM 3), 'hex') AS message_id FROM jsonb_array_elements_text($1::jsonb)),
send_base AS (
    SELECT DISTINCT ON (s.message_id) s.message_id, s.source_selector, s.dest_selector,
           s.sequence_number, s.onramp, s.version
    FROM message_sends s JOIN ids USING (message_id)
    WHERE s.canonical
    ORDER BY s.message_id, s.chain_id, s.block_number, s.log_index, s.block_hash
), exec_base AS (
    SELECT DISTINCT ON (e.message_id) e.message_id, e.source_selector, e.dest_selector,
           e.sequence_number, e.version
    FROM message_executions e JOIN ids USING (message_id)
    WHERE e.canonical
    ORDER BY e.message_id, e.chain_id, e.block_number, e.log_index, e.block_hash
), base AS (
    SELECT ids.message_id,
           COALESCE(s.source_selector, e.source_selector) AS source_selector,
           COALESCE(s.dest_selector, e.dest_selector) AS dest_selector,
           COALESCE(s.sequence_number, e.sequence_number) AS sequence_number,
           COALESCE(s.version, e.version) AS version,
           s.onramp
    FROM ids LEFT JOIN send_base s USING (message_id) LEFT JOIN exec_base e USING (message_id)
)
SELECT b.message_id, r.chain_id, r.block_hash, r.log_index, r.root_index,
       r.block_number, r.block_time, r.tx_hash, r.offramp, r.dest_selector::text,
       r.source_selector::text, r.onramp, r.min_seq_nr, r.max_seq_nr, r.final
FROM base b
JOIN commit_roots r
  ON r.canonical AND b.version = '1.6'
 AND r.source_selector = b.source_selector AND r.dest_selector = b.dest_selector
 AND b.sequence_number BETWEEN r.min_seq_nr AND r.max_seq_nr
 AND (b.onramp IS NULL OR (
      substring(r.onramp FROM octet_length(r.onramp) - 19 FOR 20) = b.onramp AND octet_length(r.onramp) IN (20, 32)
      AND (octet_length(r.onramp) = 20 OR substring(r.onramp FROM 1 FOR 12) = decode(repeat('00', 12), 'hex'))
 ))
 AND (
    NOT EXISTS (
        SELECT 1 FROM message_executions x
        WHERE x.message_id = b.message_id AND x.canonical AND x.version = b.version
          AND x.source_selector = b.source_selector AND x.dest_selector = b.dest_selector
    )
    OR EXISTS (
        SELECT 1 FROM message_executions x
        WHERE x.message_id = b.message_id AND x.canonical AND x.version = b.version
          AND x.source_selector = b.source_selector AND x.dest_selector = b.dest_selector
          AND x.offramp = r.offramp
    )
 )
ORDER BY b.message_id, r.chain_id, r.block_number, r.log_index, r.block_hash, r.root_index`, ids)
	if err != nil {
		return classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		var idBytes []byte
		var row RootRow
		var chainID, blockNumber, minValue, maxValue int64
		var logIndex, rootIndex int32
		var blockHash, txHash, offRamp []byte
		var sourceText, destText string
		if err := rows.Scan(&idBytes, &chainID, &blockHash, &logIndex, &rootIndex,
			&blockNumber, &row.BlockTime, &txHash, &offRamp, &destText, &sourceText,
			&row.OnRamp, &minValue, &maxValue, &row.Final); err != nil {
			return classify(err)
		}
		id, err := hashFromDB(idBytes)
		if err != nil {
			return err
		}
		chain, err := int64ToUint64(chainID, "root chain id")
		if err != nil {
			return err
		}
		block, err := int64ToUint64(blockNumber, "root block number")
		if err != nil {
			return err
		}
		row.ChainID, row.BlockNumber = core.ChainID(chain), block
		log, err := int32ToUint32(logIndex, "root log index")
		if err != nil {
			return err
		}
		root, err := int32ToUint32(rootIndex, "root index")
		if err != nil {
			return err
		}
		row.LogIndex, row.RootIndex, row.Canonical = log, root, true
		if row.BlockHash, err = hashFromDB(blockHash); err != nil {
			return err
		}
		if row.TxHash, err = hashFromDB(txHash); err != nil {
			return err
		}
		if row.OffRamp, err = addressFromDB(offRamp); err != nil {
			return err
		}
		if row.SourceSelector, err = selectorFromDB(sourceText); err != nil {
			return err
		}
		if row.DestSelector, err = selectorFromDB(destText); err != nil {
			return err
		}
		if row.MinSequence, err = int64ToUint64(minValue, "root minimum sequence"); err != nil {
			return err
		}
		if row.MaxSequence, err = int64ToUint64(maxValue, "root maximum sequence"); err != nil {
			return err
		}
		group := result[id]
		group.Roots = append(group.Roots, row)
		result[id] = group
	}
	return classify(rows.Err())
}

func writeSummaries(
	ctx context.Context, tx pgx.Tx, summaries []Summary, previous map[core.Hash]previousSummary, at time.Time,
) ([]changedSummary, error) {
	rows := make([]map[string]any, 0, len(summaries))
	byID := make(map[core.Hash]Summary, len(summaries))
	for _, summary := range summaries {
		rows = append(rows, summaryRecord(summary, at))
		byID[summary.MessageID] = summary
	}
	payload, err := marshalRows(rows)
	if err != nil {
		return nil, err
	}
	dbRows, err := tx.Query(ctx, `
WITH incoming AS MATERIALIZED (
    SELECT * FROM jsonb_populate_recordset(NULL::messages, $1::jsonb)
), changed AS (
    UPDATE messages m
    SET state = n.state, version = n.version,
        source_selector = n.source_selector, dest_selector = n.dest_selector,
        sequence_number = n.sequence_number, sender = n.sender, receiver = n.receiver,
        send_chain_id = n.send_chain_id, send_block_number = n.send_block_number,
        send_block_hash = n.send_block_hash, send_log_index = n.send_log_index,
        send_tx_hash = n.send_tx_hash, sent_at = n.sent_at, onramp = n.onramp,
        finality_mode = n.finality_mode, finality_depth = n.finality_depth,
        source_final = n.source_final, source_ready = n.source_ready,
        source_ready_head_time = n.source_ready_head_time,
        source_ready_observed_at = n.source_ready_observed_at,
        source_ready_witnessed = n.source_ready_witnessed,
        commit_chain_id = n.commit_chain_id, commit_block_number = n.commit_block_number,
        commit_block_hash = n.commit_block_hash, commit_log_index = n.commit_log_index,
        commit_root_index = n.commit_root_index, commit_tx_hash = n.commit_tx_hash,
        committed_at = n.committed_at, commit_final = n.commit_final,
        exec_chain_id = n.exec_chain_id, exec_block_number = n.exec_block_number,
        exec_block_hash = n.exec_block_hash, exec_log_index = n.exec_log_index,
        exec_tx_hash = n.exec_tx_hash, exec_time = n.exec_time,
        exec_success = n.exec_success, exec_final = n.exec_final, offramp = n.offramp,
        attempts = n.attempts, failed_attempts = n.failed_attempts,
        first_attempt_at = n.first_attempt_at, last_attempt_at = n.last_attempt_at,
        reorged = n.reorged, anomalies = n.anomalies,
        ordering_time = n.ordering_time, updated_at = n.updated_at
    FROM incoming n
    WHERE m.message_id = n.message_id
      AND ROW(
        m.state, m.version, m.source_selector, m.dest_selector, m.sequence_number, m.sender, m.receiver,
        m.send_chain_id, m.send_block_number, m.send_block_hash, m.send_log_index, m.send_tx_hash,
        m.sent_at, m.onramp, m.finality_mode, m.finality_depth, m.source_final, m.source_ready,
        m.source_ready_head_time, m.source_ready_observed_at, m.source_ready_witnessed,
        m.commit_chain_id, m.commit_block_number, m.commit_block_hash, m.commit_log_index,
        m.commit_root_index, m.commit_tx_hash, m.committed_at, m.commit_final,
        m.exec_chain_id, m.exec_block_number, m.exec_block_hash, m.exec_log_index, m.exec_tx_hash,
        m.exec_time, m.exec_success, m.exec_final, m.offramp, m.attempts, m.failed_attempts,
        m.first_attempt_at, m.last_attempt_at, m.reorged, m.anomalies, m.ordering_time
      ) IS DISTINCT FROM ROW(
        n.state, n.version, n.source_selector, n.dest_selector, n.sequence_number, n.sender, n.receiver,
        n.send_chain_id, n.send_block_number, n.send_block_hash, n.send_log_index, n.send_tx_hash,
        n.sent_at, n.onramp, n.finality_mode, n.finality_depth, n.source_final, n.source_ready,
        n.source_ready_head_time, n.source_ready_observed_at, n.source_ready_witnessed,
        n.commit_chain_id, n.commit_block_number, n.commit_block_hash, n.commit_log_index,
        n.commit_root_index, n.commit_tx_hash, n.committed_at, n.commit_final,
        n.exec_chain_id, n.exec_block_number, n.exec_block_hash, n.exec_log_index, n.exec_tx_hash,
        n.exec_time, n.exec_success, n.exec_final, n.offramp, n.attempts, n.failed_attempts,
        n.first_attempt_at, n.last_attempt_at, n.reorged, n.anomalies, n.ordering_time
      )
    RETURNING m.message_id
)
SELECT message_id FROM changed ORDER BY message_id`, payload)
	if err != nil {
		return nil, classify(err)
	}
	defer dbRows.Close()
	changed := make([]changedSummary, 0)
	for dbRows.Next() {
		var value []byte
		if err := dbRows.Scan(&value); err != nil {
			return nil, classify(err)
		}
		id, err := hashFromDB(value)
		if err != nil {
			return nil, err
		}
		changed = append(changed, changedSummary{id: id, summary: byID[id], old: previous[id]})
	}
	return changed, classify(dbRows.Err())
}

func summaryRecord(summary Summary, at time.Time) map[string]any {
	record := map[string]any{
		"message_id": bytea(summary.MessageID[:]), "state": summary.State, "version": summary.Version,
		"source_selector": decimal(summary.SourceSelector), "dest_selector": decimal(summary.DestSelector),
		"sequence_number": nullableUint64(summary.SequenceNumber), "sender": nullableAddress(summary.Sender),
		"receiver":      nullableBytea(summary.Receiver),
		"send_chain_id": nullableChain(summary.SendChainID), "send_block_number": nullableBlock(summary.SendChainID, summary.SendBlockNumber),
		"send_block_hash": nullableHash(summary.SendChainID, summary.SendBlockHash), "send_log_index": nullableIndex(summary.SendChainID, summary.SendLogIndex),
		"send_tx_hash": nullableHash(summary.SendChainID, summary.SendTxHash), "sent_at": nullableEventTime(summary.SendChainID, summary.SentAt),
		"onramp": nullableEventAddress(summary.SendChainID, summary.OnRamp), "finality_mode": nullableFinality(summary.SendChainID, summary.FinalityMode),
		"finality_depth": nullableDepth(summary.SendChainID, summary.FinalityDepth), "source_final": summary.SourceFinal,
		"source_ready": summary.SourceReady, "source_ready_head_time": nullableTimeValue(summary.SourceReadyHeadTime),
		"source_ready_observed_at": nullableTimeValue(summary.SourceReadyObservedAt), "source_ready_witnessed": summary.SourceReadyWitnessed,
		"commit_chain_id": nullableChain(summary.CommitChainID), "commit_block_number": nullableBlock(summary.CommitChainID, summary.CommitBlockNumber),
		"commit_block_hash": nullableHash(summary.CommitChainID, summary.CommitBlockHash), "commit_log_index": nullableIndex(summary.CommitChainID, summary.CommitLogIndex),
		"commit_root_index": nullableIndex(summary.CommitChainID, summary.CommitRootIndex), "commit_tx_hash": nullableHash(summary.CommitChainID, summary.CommitTxHash),
		"committed_at": nullableEventTime(summary.CommitChainID, summary.CommittedAt), "commit_final": summary.CommitFinal,
		"exec_chain_id": nullableChain(summary.ExecChainID), "exec_block_number": nullableBlock(summary.ExecChainID, summary.ExecBlockNumber),
		"exec_block_hash": nullableHash(summary.ExecChainID, summary.ExecBlockHash), "exec_log_index": nullableIndex(summary.ExecChainID, summary.ExecLogIndex),
		"exec_tx_hash": nullableHash(summary.ExecChainID, summary.ExecTxHash), "exec_time": nullableEventTime(summary.ExecChainID, summary.ExecTime),
		"exec_success": summary.ExecSuccess, "exec_final": summary.ExecFinal, "offramp": nullableEventAddress(summary.ExecChainID, summary.OffRamp),
		"attempts": summary.Attempts, "failed_attempts": summary.FailedAttempts,
		"first_attempt_at": nullableTimeValue(summary.FirstAttemptAt), "last_attempt_at": nullableTimeValue(summary.LastAttemptAt),
		"reorged": summary.Reorged, "anomalies": anomalyStrings(summary.Anomalies),
		"ordering_time": summary.OrderingTime, "created_at": at, "updated_at": at,
	}
	return record
}

func nullableUint64(value *uint64) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableAddress(value *core.Address) any {
	if value == nil {
		return nil
	}
	return bytea(value[:])
}

func nullableChain(value core.ChainID) any {
	if value == 0 {
		return nil
	}
	return value
}

func nullableBlock(chain core.ChainID, value uint64) any {
	if chain == 0 {
		return nil
	}
	return value
}

func nullableIndex(chain core.ChainID, value uint32) any {
	if chain == 0 {
		return nil
	}
	return value
}

func nullableHash(chain core.ChainID, value core.Hash) any {
	if chain == 0 {
		return nil
	}
	return bytea(value[:])
}

func nullableEventTime(chain core.ChainID, value time.Time) any {
	if chain == 0 {
		return nil
	}
	return value
}

func nullableEventAddress(chain core.ChainID, value core.Address) any {
	if chain == 0 {
		return nil
	}
	return bytea(value[:])
}

func nullableFinality(chain core.ChainID, value core.RequestedFinalityMode) any {
	if chain == 0 {
		return nil
	}
	return value
}

func nullableDepth(chain core.ChainID, value uint16) any {
	if chain == 0 {
		return nil
	}
	return value
}

func nullableTimeValue(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value
}

func anomalyStrings(values []core.Anomaly) []string {
	out := make([]string, len(values))
	for i, value := range values {
		out[i] = string(value)
	}
	return out
}

func (p *Projector) observeTransitions(chain Chain, work *projectionWork, changed []changedSummary) {
	for _, item := range changed {
		summary := item.summary
		wasExecuted := item.old.state != nil && *item.old.state == core.StateExecuted
		if summary.State == core.StateExecuted && !wasExecuted {
			if item.old.execSuccess == nil || !*item.old.execSuccess {
				if !summary.SourceReady {
					p.metrics.executedBeforeReady.WithLabelValues(p.selectorLabel(summary.SourceSelector), p.selectorLabel(summary.DestSelector)).Inc()
				}
			}
			if work.live && summary.SendChainID != 0 && !summary.ExecTime.Before(summary.SentAt) {
				p.metrics.executionLatency.WithLabelValues(p.selectorLabel(summary.SourceSelector),
					p.selectorLabel(summary.DestSelector), string(summary.Version)).Observe(summary.ExecTime.Sub(summary.SentAt).Seconds())
			}
		}
		if !item.old.sourceReady && summary.SourceReady && summary.SourceReadyWitnessed &&
			!summary.SourceReadyHeadTime.Before(summary.SentAt) {
			p.metrics.finalityLatency.WithLabelValues(chain.Name).Observe(summary.SourceReadyHeadTime.Sub(summary.SentAt).Seconds())
		}
	}
}

func (p *Projector) selectorLabel(selector core.ChainSelector) string {
	for _, chain := range p.chains {
		if chain.Selector == selector {
			return chain.Name
		}
	}
	return selector.String()
}

func announce(ctx context.Context, tx pgx.Tx, changed []changedSummary) error {
	byLane := make(map[lane][]core.Hash)
	for _, item := range changed {
		pair := lane{source: item.summary.SourceSelector, dest: item.summary.DestSelector}
		byLane[pair] = append(byLane[pair], item.id)
	}
	for _, pair := range sortedLaneIDs(byLane) {
		ids := byLane[pair]
		slices.SortFunc(ids, func(a, b core.Hash) int { return bytes.Compare(a[:], b[:]) })
		listed := ids
		if len(listed) > core.HintMaxMessageIDs {
			listed = listed[:core.HintMaxMessageIDs]
		}
		hexIDs := make([]string, len(listed))
		for i, id := range listed {
			hexIDs[i] = id.Hex()
		}
		payload, err := json.Marshal(core.Hint{Topic: core.HintMessages, Source: pair.source.String(),
			Dest: pair.dest.String(), Count: len(ids), IDs: hexIDs})
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, core.NotifyChannel, string(payload)); err != nil {
			return classify(err)
		}
	}
	return nil
}

func sortedLanes(values map[lane]struct{}) []lane {
	out := make([]lane, 0, len(values))
	for pair := range values {
		out = append(out, pair)
	}
	slices.SortFunc(out, compareLane)
	return out
}

func sortedLaneIDs(values map[lane][]core.Hash) []lane {
	out := make([]lane, 0, len(values))
	for pair := range values {
		out = append(out, pair)
	}
	slices.SortFunc(out, compareLane)
	return out
}

func compareLane(a, b lane) int {
	if cmp := intCompare(a.source, b.source); cmp != 0 {
		return cmp
	}
	return intCompare(a.dest, b.dest)
}

func sortedMessageIDs(values map[core.Hash]struct{}) []core.Hash {
	out := make([]core.Hash, 0, len(values))
	for id := range values {
		out = append(out, id)
	}
	slices.SortFunc(out, func(a, b core.Hash) int { return bytes.Compare(a[:], b[:]) })
	return out
}

func marshalIDs(ids []core.Hash) ([]byte, error) {
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = id.Hex()
	}
	return json.Marshal(values)
}
