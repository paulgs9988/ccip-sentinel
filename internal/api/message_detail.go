package api

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func (s *Server) loadMessageEvents(ctx context.Context, tx pgx.Tx, message messageRecord,
	chains map[string]chainRecord,
) ([]object, []object, any, error) {
	events := make([]object, 0)
	timeline := make([]object, 0)
	var sendDetails any
	sendEvents, sendTimeline, details, err := loadSendEvents(ctx, tx, message, chains)
	if err != nil {
		return nil, nil, nil, err
	}
	events = append(events, sendEvents...)
	timeline = append(timeline, sendTimeline...)
	sendDetails = details
	if completeSourceReadinessInput(message) {
		ready, err := sourceReadiness(message, chains)
		if err != nil {
			return nil, nil, nil, err
		}
		status := "pending"
		var at any
		detail := "The source-side finality condition has not been reached at a recorded position."
		if message.SourceReady {
			status = "done"
			at = nullableTimestamp(message.ReadyHeadTime)
			if message.ReadyWitnessed {
				detail = "The finality the message asked for was reached on the source chain. The service saw it happen between two recorded positions."
			} else {
				detail = "The finality the message asked for had been reached when the service recorded it; the recorded time is an upper bound."
			}
		}
		timeline = append(timeline, timelineEntry("source_finality", status, core.Inferred,
			nil, nil, at, nil, ready, nil, nil, nil, detail))
	}
	commitEvents, commitTimeline, err := loadCommitEvents(ctx, tx, message, s.config.CommitRootLimit)
	if err != nil {
		return nil, nil, nil, err
	}
	events = append(events, commitEvents...)
	if message.Version == core.Version16 {
		timeline = append(timeline, commitTimeline...)
	} else {
		timeline = append(timeline, timelineEntry("verification", "not_observable", nil,
			nil, nil, nil, nil, nil, nil, nil, nil,
			"CCIP 2.0 verifies messages off-chain; nothing is recorded on either chain before execution."))
	}
	executionEvents, executionTimeline, err := loadExecutionEvents(ctx, tx, message)
	if err != nil {
		return nil, nil, nil, err
	}
	events = append(events, executionEvents...)
	timeline = append(timeline, executionTimeline...)
	return events, timeline, sendDetails, nil
}

const sendEventsQuery = `SELECT ms.chain_id, ms.block_number, ms.block_hash, ms.log_index,
ms.tx_hash, ms.onramp, ms.version, ms.source_selector::text, ms.dest_selector::text,
ms.body_decoded, ms.sequence_number, ms.sender, ms.receiver, ms.fee_token,
ms.fee_amount::text, ms.finality_mode, ms.finality_depth, ms.finality_raw,
ms.token_transfers, ms.payload_length, ms.canonical, ms.final, ms.ready,
ms.ready_by, ms.ready_block_number, ms.ready_head_time, ms.ready_observed_at,
ms.ready_witnessed, ms.block_time
FROM message_sends ms WHERE ms.message_id = $1
ORDER BY ms.chain_id, ms.block_number, ms.log_index, ms.block_hash`

func loadSendEvents(ctx context.Context, tx pgx.Tx, message messageRecord,
	chains map[string]chainRecord,
) ([]object, []object, any, error) {
	rows, err := tx.Query(ctx, sendEventsQuery, message.MessageID)
	if err != nil {
		return nil, nil, nil, err
	}
	defer rows.Close()
	events := make([]object, 0)
	timeline := make([]object, 0)
	var selected any
	for rows.Next() {
		var (
			chainID, blockNumber, logIndex, finalityDepth int64
			blockHash, txHash, onRamp, sender, receiver   []byte
			feeToken, finalityRaw                         []byte
			version                                       core.MessageVersion
			source, dest, feeAmount, finalityMode         string
			bodyDecoded, canonical, final, ready          bool
			sequence, payloadLength, readyBlock           *int64
			readyBy                                       *string
			tokenJSON                                     []byte
			readyHead, readyObserved                      *time.Time
			witnessed                                     bool
			blockTime                                     time.Time
		)
		if err := rows.Scan(&chainID, &blockNumber, &blockHash, &logIndex, &txHash,
			&onRamp, &version, &source, &dest, &bodyDecoded, &sequence, &sender, &receiver,
			&feeToken, &feeAmount, &finalityMode, &finalityDepth, &finalityRaw, &tokenJSON,
			&payloadLength, &canonical, &final, &ready, &readyBy, &readyBlock, &readyHead,
			&readyObserved, &witnessed, &blockTime); err != nil {
			return nil, nil, nil, err
		}
		event := eventRow(source, blockNumber, blockHash, logIndex, nil, txHash, onRamp,
			"CCIPMessageSent", version, canonical, final)
		events = append(events, event)
		ref := evidenceReference(source, blockNumber, blockHash, logIndex, txHash)
		timeline = append(timeline, timelineEntry("send", "done", core.Observed, canonical, final,
			timestamp(blockTime), ref, nil, nil, nil, nil, "CCIPMessageSent on the source OnRamp."))
		if completeSendPointer(message) && chainID == *message.SendChainID &&
			bytesEqual(blockHash, message.SendBlockHash) && logIndex == *message.SendLogIndex {
			transfers, err := tokenTransfers(tokenJSON)
			if err != nil {
				return nil, nil, nil, err
			}
			requested := object{"mode": finalityMode, "depth": nil, "raw": nil}
			if finalityDepth > 0 {
				requested["depth"] = finalityDepth
			}
			if finalityRaw != nil {
				requested["raw"] = hexBytes(finalityRaw)
			}
			selected = object{"onRamp": hexBytes(onRamp), "bodyDecoded": bodyDecoded,
				"feeToken": hexBytes(feeToken), "feeAmount": feeAmount,
				"tokenTransfers": transfers, "payloadLength": payloadLength,
				"requestedFinality": requested}
		}
		_ = chains
		_ = dest
		_ = ready
		_ = readyBy
		_ = readyBlock
		_ = readyHead
		_ = readyObserved
		_ = witnessed
		_ = sequence
		_ = sender
		_ = receiver
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, err
	}
	return events, timeline, selected, nil
}

func tokenTransfers(body []byte) ([]object, error) {
	var raw []map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("decode token transfers: %w", err)
	}
	result := make([]object, 0, len(raw))
	for _, transfer := range raw {
		item := object{"sourcePool": nil, "sourceToken": nil, "destToken": nil,
			"receiver": nil, "amount": nil, "requestedAmount": nil}
		for key, value := range transfer {
			item[key] = value
		}
		result = append(result, item)
	}
	return result, nil
}

func loadCommitEvents(ctx context.Context, tx pgx.Tx, message messageRecord, limit int) ([]object, []object, error) {
	if message.Version != core.Version16 || message.SequenceNumber == nil {
		return []object{}, []object{}, nil
	}
	query, args := buildCommitEventsQuery(message, limit)
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	events := make([]object, 0)
	timeline := make([]object, 0)
	for rows.Next() {
		var (
			chainID, blockNumber, logIndex, rootIndex, minSeq, maxSeq int64
			blockHash, txHash, offRamp, onRamp, merkleRoot            []byte
			source, dest                                              string
			blessed, canonical, final                                 bool
			blockTime                                                 time.Time
		)
		if err := rows.Scan(&chainID, &blockNumber, &blockHash, &logIndex, &rootIndex,
			&txHash, &offRamp, &source, &dest, &onRamp, &minSeq, &maxSeq, &merkleRoot,
			&blessed, &canonical, &final, &blockTime); err != nil {
			return nil, nil, err
		}
		events = append(events, eventRow(dest, blockNumber, blockHash, logIndex, &rootIndex,
			txHash, offRamp, "CommitReportAccepted", core.Version16, canonical, final))
		commit := object{"offRamp": hexBytes(offRamp), "sourceSelector": source,
			"onRamp": hexBytes(onRamp), "minSeqNr": minSeq, "maxSeqNr": maxSeq,
			"merkleRoot": hexBytes(merkleRoot), "blessed": blessed, "rootIndex": rootIndex}
		timeline = append(timeline, timelineEntry("commit", "done", core.Observed, canonical, final,
			timestamp(blockTime), evidenceReference(dest, blockNumber, blockHash, logIndex, txHash),
			nil, commit, nil, nil,
			"CommitReportAccepted with a Merkle root whose range covers the message's sequence number."))
		_ = chainID
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return events, timeline, nil
}

func buildCommitEventsQuery(message messageRecord, limit int) (string, []any) {
	query := `WITH roots AS (
 SELECT * FROM (
  SELECT cr.chain_id, cr.block_number, cr.block_hash, cr.log_index,
cr.root_index, cr.tx_hash, cr.offramp, cr.source_selector, cr.dest_selector,
cr.onramp, cr.min_seq_nr, cr.max_seq_nr, cr.merkle_root, cr.blessed,
cr.canonical, cr.final, cr.block_time
  FROM commit_roots cr
  WHERE cr.source_selector = $1::numeric AND cr.dest_selector = $2::numeric
    AND cr.max_seq_nr >= $3 AND cr.canonical
  ORDER BY cr.block_number DESC, cr.log_index DESC, cr.block_hash DESC, cr.root_index DESC LIMIT $4
 ) canonical_roots
 UNION ALL
 SELECT * FROM (
  SELECT cr.chain_id, cr.block_number, cr.block_hash, cr.log_index,
cr.root_index, cr.tx_hash, cr.offramp, cr.source_selector, cr.dest_selector,
cr.onramp, cr.min_seq_nr, cr.max_seq_nr, cr.merkle_root, cr.blessed,
cr.canonical, cr.final, cr.block_time
  FROM commit_roots cr
  WHERE cr.source_selector = $1::numeric AND cr.dest_selector = $2::numeric
    AND cr.max_seq_nr >= $3 AND NOT cr.canonical
  ORDER BY cr.block_number DESC, cr.log_index DESC, cr.block_hash DESC, cr.root_index DESC LIMIT $4
 ) orphaned_roots
)
SELECT cr.chain_id, cr.block_number, cr.block_hash, cr.log_index,
cr.root_index, cr.tx_hash, cr.offramp, cr.source_selector::text, cr.dest_selector::text,
cr.onramp, cr.min_seq_nr, cr.max_seq_nr, cr.merkle_root, cr.blessed,
cr.canonical, cr.final, cr.block_time
FROM roots cr WHERE $3 BETWEEN cr.min_seq_nr AND cr.max_seq_nr`
	args := []any{message.SourceSelector, message.DestSelector, *message.SequenceNumber, limit}
	if completeSendPointer(message) {
		args = append(args, message.OnRamp)
		query += fmt.Sprintf(` AND (cr.onramp = $%d OR
 (octet_length(cr.onramp) = 32 AND substring(cr.onramp FROM 13) = $%d))`, len(args), len(args))
	}
	if message.ExecChainID != nil {
		args = append(args, message.OffRamp)
		query += fmt.Sprintf(` AND cr.offramp = $%d`, len(args))
	}
	query += ` ORDER BY cr.chain_id, cr.block_number, cr.log_index, cr.block_hash, cr.root_index`
	return query, args
}

const executionEventsQuery = `SELECT me.chain_id, me.block_number, me.block_hash, me.log_index,
me.tx_hash, me.offramp, me.version, me.source_selector::text, me.dest_selector::text,
me.sequence_number, me.success, me.return_data, me.message_hash, me.gas_used::text,
me.enrichment, me.tx_from, me.tx_to, me.tx_selector, me.manual, me.verifiers,
me.gas_limit_override, me.canonical, me.final, me.block_time
FROM message_executions me WHERE me.message_id = $1
ORDER BY me.chain_id, me.block_number, me.log_index, me.block_hash`

func loadExecutionEvents(ctx context.Context, tx pgx.Tx, message messageRecord) ([]object, []object, error) {
	rows, err := tx.Query(ctx, executionEventsQuery, message.MessageID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	events := make([]object, 0)
	timeline := make([]object, 0)
	for rows.Next() {
		var (
			chainID, blockNumber, logIndex, sequence int64
			blockHash, txHash, offRamp, returnData   []byte
			messageHash, txFrom, txTo, txSelector    []byte
			version                                  core.MessageVersion
			source, dest, enrichment                 string
			gasUsed                                  *string
			success, canonical, final                bool
			manual, gasOverride                      *bool
			verifiers                                [][]byte
			blockTime                                time.Time
		)
		if err := rows.Scan(&chainID, &blockNumber, &blockHash, &logIndex, &txHash,
			&offRamp, &version, &source, &dest, &sequence, &success, &returnData,
			&messageHash, &gasUsed, &enrichment, &txFrom, &txTo, &txSelector, &manual,
			&verifiers, &gasOverride, &canonical, &final, &blockTime); err != nil {
			return nil, nil, err
		}
		events = append(events, eventRow(dest, blockNumber, blockHash, logIndex, nil, txHash,
			offRamp, "ExecutionStateChanged", version, canonical, final))
		status := "failed"
		if success {
			status = "done"
		}
		var anomaly any
		if canonical {
			switch {
			case source != message.SourceSelector || dest != message.DestSelector:
				anomaly = core.AnomalySelectorMismatch
			case version != message.Version:
				anomaly = core.AnomalyVersionMismatch
			}
		}
		details := object{"status": enrichment, "txFrom": nullableHex(txFrom),
			"txTo": nullableHex(txTo), "functionSelector": nullableHex(txSelector),
			"manual": manual, "verifiers": verifierStrings(verifiers), "gasLimitOverride": gasOverride}
		attempt := object{"success": success, "sequenceNumber": sequence, "offRamp": hexBytes(offRamp),
			"returnData": hexBytes(returnData), "messageHash": nullableHex(messageHash),
			"gasUsed": gasUsed, "details": details}
		timeline = append(timeline, timelineEntry("execution", status, core.Observed, canonical, final,
			timestamp(blockTime), evidenceReference(dest, blockNumber, blockHash, logIndex, txHash),
			nil, nil, attempt, anomaly, "ExecutionStateChanged with the recorded execution state."))
		_ = chainID
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return events, timeline, nil
}

func verifierStrings(values [][]byte) any {
	if values == nil {
		return nil
	}
	result := make([]string, 0, len(values))
	for _, value := range values {
		result = append(result, hexBytes(value))
	}
	return result
}

func eventRow(chain string, blockNumber int64, blockHash []byte, logIndex int64, rootIndex *int64,
	txHash, contract []byte, eventName string, version core.MessageVersion, canonical, final bool,
) object {
	return object{"chainSelector": chain, "blockNumber": blockNumber, "blockHash": hexBytes(blockHash),
		"logIndex": logIndex, "rootIndex": rootIndex, "txHash": hexBytes(txHash),
		"contract": hexBytes(contract), "eventName": eventName, "version": version,
		"canonical": canonical, "final": final}
}

func evidenceReference(chain string, blockNumber int64, blockHash []byte, logIndex int64, txHash []byte) object {
	return object{"chainSelector": chain, "blockNumber": blockNumber, "blockHash": hexBytes(blockHash),
		"logIndex": logIndex, "txHash": hexBytes(txHash)}
}

func timelineEntry(kind, status string, provenance any, canonical, final any, at any, ref any,
	sourceReady any, commit any, execution any, anomaly any, detail string,
) object {
	return object{"kind": kind, "status": status, "provenance": provenance,
		"canonical": canonical, "final": final, "at": at, "ref": ref,
		"sourceReady": sourceReady, "commit": commit, "execution": execution,
		"anomaly": anomaly, "detail": detail}
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
