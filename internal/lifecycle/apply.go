package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type decodedLog struct {
	log    core.Log
	source core.BatchSource
	event  ccip.Event
}

type failedLog struct {
	log    core.Log
	reason ccip.DecodeReason
	detail string
}

func (p *Projector) applyLogs(
	ctx context.Context,
	tx pgx.Tx,
	chain Chain,
	logs []core.Log,
	sources map[core.LogID]core.BatchSource,
	at time.Time,
	retry bool,
	work *projectionWork,
) error {
	decoded := make([]decodedLog, 0, len(logs))
	failed := make([]failedLog, 0)
	for _, log := range logs {
		event, err := p.decode(log)
		if err != nil {
			if errors.Is(err, ccip.ErrNotCCIP) {
				// Treat it as accepted for quarantine cleanup, but with no event to insert.
				decoded = append(decoded, decodedLog{log: log, source: sources[log.ID()]})
				continue
			}
			var decodeError *ccip.DecodeError
			if !errors.As(err, &decodeError) {
				return fmt.Errorf("decode log %v: %w", log.ID(), err)
			}
			failed = append(failed, failedLog{log: log, reason: decodeError.Reason, detail: err.Error()})
			continue
		}
		switch value := event.(type) {
		case ccip.Send:
			if value.BodyDecoded && value.SourceSelector != chain.Selector {
				failed = append(failed, failedLog{log: log, reason: ccip.ReasonChainSelector,
					detail: fmt.Sprintf("send source selector %s does not equal configured selector %s", value.SourceSelector, chain.Selector)})
				continue
			}
		case ccip.CommitReport:
			wide := false
			for _, root := range value.Roots {
				span := root.MaxSequence - root.MinSequence + 1
				if span > p.cfg.MaxRootSpan {
					failed = append(failed, failedLog{log: log, reason: ccip.ReasonRootSpan,
						detail: fmt.Sprintf("commit root span %d exceeds maximum %d", span, p.cfg.MaxRootSpan)})
					wide = true
					break
				}
			}
			if wide {
				continue
			}
		}
		decoded = append(decoded, decodedLog{log: log, source: sources[log.ID()], event: event})
	}

	slices.SortFunc(decoded, func(a, b decodedLog) int {
		if cmp := intCompare(a.log.BlockNumber, b.log.BlockNumber); cmp != 0 {
			return cmp
		}
		if cmp := intCompare(a.log.LogIndex, b.log.LogIndex); cmp != 0 {
			return cmp
		}
		return bytes.Compare(a.log.BlockHash[:], b.log.BlockHash[:])
	})

	if err := p.insertSends(ctx, tx, chain, decoded, at, work); err != nil {
		return err
	}
	if err := p.insertExecutions(ctx, tx, chain, decoded, at, work); err != nil {
		return err
	}
	if err := p.insertRoots(ctx, tx, chain, decoded, at, work); err != nil {
		return err
	}
	if len(decoded) > 0 {
		deleted, err := deleteAcceptedFailures(ctx, tx, decoded)
		if err != nil {
			return err
		}
		work.quarantineChanged = work.quarantineChanged || deleted > 0
	}
	if len(failed) > 0 {
		inserted, err := p.storeFailures(ctx, tx, chain, failed, at, retry)
		if err != nil {
			return err
		}
		work.quarantineChanged = work.quarantineChanged || inserted > 0 || retry
	}
	return nil
}

func (p *Projector) insertSends(
	ctx context.Context, tx pgx.Tx, chain Chain, decoded []decodedLog, at time.Time, work *projectionWork,
) error {
	rows := make([]map[string]any, 0)
	for _, item := range decoded {
		send, ok := item.event.(ccip.Send)
		if !ok {
			continue
		}
		var sequence any
		var receiver any
		var payload any
		if send.BodyDecoded {
			sequence = send.SequenceNumber
			receiver = bytea(send.Receiver)
			payload = send.PayloadLength
		}
		transfers, err := encodeTransfers(send.TokenTransfers)
		if err != nil {
			return err
		}
		rows = append(rows, map[string]any{
			"chain_id": item.log.ChainID, "block_hash": bytea(item.log.BlockHash[:]),
			"log_index": item.log.LogIndex, "block_number": item.log.BlockNumber,
			"block_time": item.log.BlockTime, "tx_hash": bytea(item.log.TxHash[:]),
			"onramp": bytea(item.log.Address[:]), "version": send.Version,
			"message_id": bytea(send.MessageID[:]), "source_selector": decimal(chain.Selector),
			"dest_selector": decimal(send.DestinationSelector), "body_decoded": send.BodyDecoded,
			"sequence_number": sequence, "sender": bytea(send.Sender[:]), "receiver": receiver,
			"fee_token": bytea(send.FeeToken[:]), "fee_amount": send.FeeAmount.String(),
			"finality_mode": send.RequestedFinality.Mode, "finality_depth": send.RequestedFinality.Depth,
			"finality_raw": nullableBytea(send.RequestedFinality.Raw), "token_transfers": transfers,
			"payload_length": payload, "canonical": true, "orphaned_at": nil,
			"final": false, "ready": false, "ready_by": nil, "ready_block_number": nil,
			"ready_head_time": nil, "ready_observed_at": nil, "ready_witnessed": false,
			"observed_at": at, "observed_source": item.source,
		})
	}
	if len(rows) == 0 {
		return nil
	}
	payload, err := marshalRows(rows)
	if err != nil {
		return err
	}
	dbRows, err := tx.Query(ctx, `
INSERT INTO message_sends
SELECT * FROM jsonb_populate_recordset(NULL::message_sends, $1::jsonb)
ORDER BY block_number, log_index, block_hash
ON CONFLICT (chain_id, block_hash, log_index) DO UPDATE
SET canonical = TRUE, orphaned_at = NULL, final = FALSE, ready = FALSE,
    ready_by = NULL, ready_block_number = NULL, ready_head_time = NULL,
    ready_observed_at = NULL, ready_witnessed = FALSE
WHERE NOT message_sends.canonical
RETURNING message_id, source_selector::text, dest_selector::text, version, (xmax = 0)`, payload)
	if err != nil {
		return classify(err)
	}
	defer dbRows.Close()
	for dbRows.Next() {
		var idBytes []byte
		var sourceText, destText string
		var version core.MessageVersion
		var inserted bool
		if err := dbRows.Scan(&idBytes, &sourceText, &destText, &version, &inserted); err != nil {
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
		if inserted {
			p.metrics.events.WithLabelValues(chain.Name, "send", string(version)).Inc()
		}
	}
	return classify(dbRows.Err())
}

func (p *Projector) insertExecutions(
	ctx context.Context, tx pgx.Tx, chain Chain, decoded []decodedLog, at time.Time, work *projectionWork,
) error {
	rows := make([]map[string]any, 0)
	for _, item := range decoded {
		execution, ok := item.event.(ccip.Execution)
		if !ok {
			continue
		}
		var messageHash any
		var gasUsed any
		if execution.Version == core.Version16 {
			messageHash = bytea(execution.MessageHash[:])
			gasUsed = execution.GasUsed.String()
		}
		rows = append(rows, map[string]any{
			"chain_id": item.log.ChainID, "block_hash": bytea(item.log.BlockHash[:]),
			"log_index": item.log.LogIndex, "block_number": item.log.BlockNumber,
			"block_time": item.log.BlockTime, "tx_hash": bytea(item.log.TxHash[:]),
			"offramp": bytea(item.log.Address[:]), "version": execution.Version,
			"message_id": bytea(execution.MessageID[:]), "source_selector": decimal(execution.SourceSelector),
			"dest_selector": decimal(chain.Selector), "sequence_number": execution.SequenceNumber,
			"success": execution.State == 2, "return_data": bytea(execution.ReturnData),
			"message_hash": messageHash, "gas_used": gasUsed,
			"enrichment": "pending", "enrich_attempts": 0, "enrich_error": nil,
			"enriched_at": nil, "tx_from": nil, "tx_to": nil, "tx_selector": nil,
			"manual": nil, "verifiers": nil, "gas_limit_override": nil,
			"canonical": true, "orphaned_at": nil, "final": false,
			"observed_at": at, "observed_source": item.source,
		})
	}
	if len(rows) == 0 {
		return nil
	}
	payload, err := marshalRows(rows)
	if err != nil {
		return err
	}
	dbRows, err := tx.Query(ctx, `
INSERT INTO message_executions
SELECT * FROM jsonb_populate_recordset(NULL::message_executions, $1::jsonb)
ORDER BY block_number, log_index, block_hash
ON CONFLICT (chain_id, block_hash, log_index) DO UPDATE
SET canonical = TRUE, orphaned_at = NULL, final = FALSE
WHERE NOT message_executions.canonical
RETURNING message_id, source_selector::text, dest_selector::text, version, (xmax = 0)`, payload)
	if err != nil {
		return classify(err)
	}
	defer dbRows.Close()
	for dbRows.Next() {
		var idBytes []byte
		var sourceText, destText string
		var version core.MessageVersion
		var inserted bool
		if err := dbRows.Scan(&idBytes, &sourceText, &destText, &version, &inserted); err != nil {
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
		if inserted {
			p.metrics.events.WithLabelValues(chain.Name, "execution", string(version)).Inc()
		}
	}
	return classify(dbRows.Err())
}

func (p *Projector) insertRoots(
	ctx context.Context, tx pgx.Tx, chain Chain, decoded []decodedLog, at time.Time, work *projectionWork,
) error {
	rows := make([]map[string]any, 0)
	for _, item := range decoded {
		report, ok := item.event.(ccip.CommitReport)
		if !ok {
			continue
		}
		for index, root := range report.Roots {
			rows = append(rows, map[string]any{
				"chain_id": item.log.ChainID, "block_hash": bytea(item.log.BlockHash[:]),
				"log_index": item.log.LogIndex, "root_index": index,
				"block_number": item.log.BlockNumber, "block_time": item.log.BlockTime,
				"tx_hash": bytea(item.log.TxHash[:]), "offramp": bytea(item.log.Address[:]),
				"dest_selector": decimal(chain.Selector), "source_selector": decimal(root.SourceSelector),
				"onramp": bytea(root.OnRamp), "min_seq_nr": root.MinSequence,
				"max_seq_nr": root.MaxSequence, "merkle_root": bytea(root.Root[:]),
				"blessed": root.Blessed, "canonical": true, "orphaned_at": nil,
				"final": false, "observed_at": at, "observed_source": item.source,
			})
		}
	}
	if len(rows) == 0 {
		return nil
	}
	payload, err := marshalRows(rows)
	if err != nil {
		return err
	}
	dbRows, err := tx.Query(ctx, `
INSERT INTO commit_roots
SELECT * FROM jsonb_populate_recordset(NULL::commit_roots, $1::jsonb)
ORDER BY block_number, log_index, block_hash, root_index
ON CONFLICT (chain_id, block_hash, log_index, root_index) DO UPDATE
SET canonical = TRUE, orphaned_at = NULL, final = FALSE
WHERE NOT commit_roots.canonical
RETURNING source_selector::text, dest_selector::text, onramp, offramp,
          min_seq_nr, max_seq_nr, (xmax = 0)`, payload)
	if err != nil {
		return classify(err)
	}
	defer dbRows.Close()
	for dbRows.Next() {
		var sourceText, destText string
		var onRamp, offRampBytes []byte
		var minValue, maxValue int64
		var inserted bool
		if err := dbRows.Scan(&sourceText, &destText, &onRamp, &offRampBytes, &minValue, &maxValue, &inserted); err != nil {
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
		work.addRoot(rootTouch{source: source, dest: dest, onRamp: bytes.Clone(onRamp), offRamp: offRamp, min: min, max: max})
		if inserted {
			p.metrics.events.WithLabelValues(chain.Name, "commit_root", string(core.Version16)).Inc()
		}
	}
	return classify(dbRows.Err())
}

func encodeTransfers(transfers []ccip.TokenTransfer) (json.RawMessage, error) {
	rows := make([]map[string]any, 0, len(transfers))
	for _, transfer := range transfers {
		row := map[string]any{"amount": decimalBig(transfer.Amount)}
		if transfer.SourcePool != nil {
			row["sourcePool"] = nullableHex(transfer.SourcePool)
		}
		if transfer.SourceToken != nil {
			row["sourceToken"] = nullableHex(transfer.SourceToken)
		}
		if transfer.DestinationToken != nil {
			row["destToken"] = nullableHex(transfer.DestinationToken)
		}
		if transfer.Receiver != nil {
			row["receiver"] = nullableHex(transfer.Receiver)
		}
		if transfer.AmountBeforePoolFees != nil {
			row["requestedAmount"] = transfer.AmountBeforePoolFees.String()
		}
		rows = append(rows, row)
	}
	return json.Marshal(rows)
}

func nullableHex(value []byte) any {
	if value == nil {
		return nil
	}
	return fmt.Sprintf("0x%x", value)
}

func decimalBig(value *big.Int) any {
	if value == nil {
		return nil
	}
	return value.String()
}

func deleteAcceptedFailures(ctx context.Context, tx pgx.Tx, decoded []decodedLog) (int64, error) {
	rows := make([]map[string]any, 0, len(decoded))
	for _, item := range decoded {
		rows = append(rows, map[string]any{"chain_id": item.log.ChainID,
			"block_hash": bytea(item.log.BlockHash[:]), "log_index": item.log.LogIndex})
	}
	payload, err := marshalRows(rows)
	if err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, `
DELETE FROM decode_failures d
USING jsonb_to_recordset($1::jsonb) AS x(chain_id bigint, block_hash bytea, log_index integer)
WHERE d.chain_id = x.chain_id AND d.block_hash = x.block_hash AND d.log_index = x.log_index`, payload)
	if err != nil {
		return 0, classify(err)
	}
	return tag.RowsAffected(), nil
}

func (p *Projector) storeFailures(
	ctx context.Context, tx pgx.Tx, chain Chain, failures []failedLog, at time.Time, retry bool,
) (int, error) {
	rows := make([]map[string]any, 0, len(failures))
	for _, failure := range failures {
		topic, ok := failure.log.Topic0()
		var topicValue any
		if ok {
			topicValue = bytea(topic[:])
		}
		rows = append(rows, map[string]any{
			"chain_id": failure.log.ChainID, "block_hash": bytea(failure.log.BlockHash[:]),
			"log_index": failure.log.LogIndex, "block_number": failure.log.BlockNumber,
			"address": bytea(failure.log.Address[:]), "topic0": topicValue,
			"reason": failure.reason, "detail": failure.detail,
			"decoder_version": ccip.DecoderVersion, "retry_requested": false,
			"first_failed_at": at, "last_failed_at": at,
		})
	}
	payload, err := marshalRows(rows)
	if err != nil {
		return 0, err
	}
	conflict := "DO NOTHING"
	if retry {
		conflict = `DO UPDATE SET reason = EXCLUDED.reason, detail = EXCLUDED.detail,
decoder_version = EXCLUDED.decoder_version, retry_requested = FALSE,
last_failed_at = EXCLUDED.last_failed_at`
	}
	dbRows, err := tx.Query(ctx, `
INSERT INTO decode_failures
SELECT * FROM jsonb_populate_recordset(NULL::decode_failures, $1::jsonb)
ORDER BY block_number, log_index, block_hash
ON CONFLICT (chain_id, block_hash, log_index) `+conflict+`
RETURNING reason, (xmax = 0)`, payload)
	if err != nil {
		return 0, classify(err)
	}
	defer dbRows.Close()
	inserted := 0
	for dbRows.Next() {
		var reason string
		var wasInserted bool
		if err := dbRows.Scan(&reason, &wasInserted); err != nil {
			return 0, classify(err)
		}
		if wasInserted {
			inserted++
			p.metrics.decodeFailures.WithLabelValues(chain.Name, reason).Inc()
		}
	}
	return inserted, classify(dbRows.Err())
}
