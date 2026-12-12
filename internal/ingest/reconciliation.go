package ingest

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

type reconciliationOutcome string

const (
	reconciliationMatch        reconciliationOutcome = "match"
	reconciliationRepaired     reconciliationOutcome = "repaired"
	reconciliationInconclusive reconciliationOutcome = "inconclusive"
)

type reconciliationDiff struct {
	missing []core.Log
	extra   []core.Log
}

func (d reconciliationDiff) equal() bool { return len(d.missing) == 0 && len(d.extra) == 0 }

type reconciliationRecord struct {
	outcome       reconciliationOutcome
	missing       int
	extra         int
	refetched     int
	orphaned      int
	projectedLogs int
}

type reconciliationRangeError struct {
	err        error
	blockRange core.BlockRange
}

func (e *reconciliationRangeError) Error() string { return e.err.Error() }
func (e *reconciliationRangeError) Unwrap() error { return e.err }

// reconcilePass checks at most one finalized range. It returns false when the
// verified frontier, finalized frontier and live cursor leave no range to read.
func (e *Engine) reconcilePass(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	primary core.ChainClient,
	span uint64,
) (bool, error) {
	cursor, err := e.readCursor(ctx)
	if err != nil {
		return false, err
	}
	if cursor.filterHash != filter.Fingerprint() {
		return false, ErrStaleFilter
	}
	if cursor.status != "active" {
		return false, nil
	}
	position, err := e.readPosition(ctx)
	if err != nil {
		return false, err
	}
	if !position.finalizedKnown || cursor.nextBlock == 0 {
		return false, nil
	}
	from := cursor.fromBlock
	if position.verifiedKnown {
		from = position.verified + 1
	}
	if from > position.finalized.Number || from >= cursor.nextBlock {
		return false, nil
	}
	to := rangeEnd(from, span, position.finalized.Number)
	to = min(to, cursor.nextBlock-1)
	blockRange := core.BlockRange{From: from, To: to}

	firstClient, firstRelease, err := e.pinReconciliationClient(ctx, primary, primary)
	if err != nil {
		return true, err
	}
	first, err := e.fetchRange(ctx, firstClient, filter, blockRange, nil, position)
	if err != nil {
		firstRelease()
		return true, &reconciliationRangeError{err: err, blockRange: blockRange}
	}
	stored, err := e.readCanonicalLogs(ctx, e.pool, filter, blockRange)
	if err != nil {
		firstRelease()
		return true, err
	}
	firstDiff := compareReconciliationLogs(stored, first.logs)
	if firstDiff.equal() {
		firstRelease()
		record, err := e.commitReconciliationMatch(ctx, lease, filter, blockRange, len(stored), len(first.logs))
		if err != nil {
			return true, err
		}
		e.observeReconciliation(record)
		return true, nil
	}

	secondClient, secondRelease, err := e.pinReconciliationClient(ctx, firstClient, firstClient)
	if err != nil {
		firstRelease()
		return true, err
	}
	second, secondErr := e.fetchRange(ctx, secondClient, filter, blockRange, nil, position)
	secondRelease()
	firstRelease()
	if secondErr != nil {
		return true, &reconciliationRangeError{err: secondErr, blockRange: blockRange}
	}
	if !compareReconciliationLogs(first.logs, second.logs).equal() {
		record, err := e.commitReconciliationInconclusive(
			ctx, lease, filter, blockRange, len(stored), len(first.logs), firstDiff,
		)
		if err != nil {
			return true, err
		}
		e.observeReconciliation(record)
		return true, nil
	}

	record, err := e.commitReconciliationRepair(ctx, lease, filter, second)
	if err != nil {
		return true, &reconciliationRangeError{err: err, blockRange: blockRange}
	}
	e.observeReconciliation(record)
	return true, nil
}

func (e *Engine) pinReconciliationClient(
	ctx context.Context,
	avoid core.ChainClient,
	fallback core.ChainClient,
) (core.ChainClient, func(), error) {
	client, release, err := e.deps.Pinner.PinOther(ctx, avoid)
	if err == nil {
		return client, release, nil
	}
	if errors.Is(err, core.ErrNoProvider) {
		return fallback, func() {}, nil
	}
	return nil, nil, err
}

func compareReconciliationLogs(stored, refetched []core.Log) reconciliationDiff {
	storedByID := make(map[core.LogID]core.Log, len(stored))
	refetchedByID := make(map[core.LogID]core.Log, len(refetched))
	for _, log := range stored {
		storedByID[log.ID()] = log
	}
	for _, log := range refetched {
		refetchedByID[log.ID()] = log
	}
	diff := reconciliationDiff{}
	for _, log := range refetched {
		previous, ok := storedByID[log.ID()]
		if !ok || !sameLog(previous, log) {
			diff.missing = append(diff.missing, log)
		}
	}
	for _, log := range stored {
		current, ok := refetchedByID[log.ID()]
		if !ok || !sameLog(log, current) {
			diff.extra = append(diff.extra, log)
		}
	}
	return diff
}

type reconciliationQueryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func (e *Engine) readCanonicalLogs(
	ctx context.Context,
	queryer reconciliationQueryer,
	filter core.LogFilter,
	blockRange core.BlockRange,
) ([]core.Log, error) {
	addresses := make([][]byte, len(filter.Addresses))
	for index, address := range filter.Addresses {
		addresses[index] = address.Bytes()
	}
	topics := make([][]byte, len(filter.Topic0))
	for index, topic := range filter.Topic0 {
		topics[index] = topic.Bytes()
	}
	rows, err := queryer.Query(ctx, `SELECT block_number, block_hash, block_time,
tx_hash, tx_index, log_index, address, topics, data
FROM raw_logs
WHERE chain_id = $1 AND canonical
  AND block_number BETWEEN $2 AND $3
  AND address = ANY($4::bytea[])
  AND (cardinality($5::bytea[]) = 0 OR topic0 = ANY($5::bytea[]))
ORDER BY block_number, log_index, block_hash`, e.chain, blockRange.From, blockRange.To, addresses, topics)
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	logs := make([]core.Log, 0)
	for rows.Next() {
		var log core.Log
		var blockNumber int64
		var txIndex, logIndex int32
		var blockHash, txHash, address []byte
		var rawTopics [][]byte
		if err := rows.Scan(
			&blockNumber, &blockHash, &log.BlockTime, &txHash, &txIndex,
			&logIndex, &address, &rawTopics, &log.Data,
		); err != nil {
			return nil, store.Classify(err)
		}
		if blockNumber < 0 || txIndex < 0 || logIndex < 0 {
			return nil, core.Errorf(core.KindUnknown, "ingest.reconcile.scan", "negative raw log position")
		}
		log.ChainID = e.chain
		log.BlockNumber = uint64(blockNumber)
		log.TxIndex = uint32(txIndex)
		log.LogIndex = uint32(logIndex)
		if log.BlockHash, err = core.HashFromBytes(blockHash); err != nil {
			return nil, core.E(core.KindUnknown, "ingest.reconcile.scan", err)
		}
		if log.TxHash, err = core.HashFromBytes(txHash); err != nil {
			return nil, core.E(core.KindUnknown, "ingest.reconcile.scan", err)
		}
		if log.Address, err = core.AddressFromBytes(address); err != nil {
			return nil, core.E(core.KindUnknown, "ingest.reconcile.scan", err)
		}
		log.Topics = make([]core.Hash, len(rawTopics))
		for index, rawTopic := range rawTopics {
			if log.Topics[index], err = core.HashFromBytes(rawTopic); err != nil {
				return nil, core.E(core.KindUnknown, "ingest.reconcile.scan", err)
			}
		}
		logs = append(logs, log)
	}
	if err := rows.Err(); err != nil {
		return nil, store.Classify(err)
	}
	return logs, nil
}

func (e *Engine) commitReconciliationMatch(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	blockRange core.BlockRange,
	stored, refetched int,
) (reconciliationRecord, error) {
	record := reconciliationRecord{outcome: reconciliationMatch, refetched: refetched}
	now := e.deps.Clock.Now()
	err := store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if _, err := e.lockReconciliationRange(ctx, tx, lease, filter, blockRange); err != nil {
			return err
		}
		if err := e.insertReconciliationRun(
			ctx, tx, blockRange, now, record.outcome, stored, refetched, 0, 0,
		); err != nil {
			return err
		}
		return e.deps.Window.SetVerified(ctx, tx, e.chain, blockRange.To, now)
	})
	return record, err
}

func (e *Engine) commitReconciliationInconclusive(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	blockRange core.BlockRange,
	stored, refetched int,
	diff reconciliationDiff,
) (reconciliationRecord, error) {
	record := reconciliationRecord{
		outcome: reconciliationInconclusive,
		missing: len(diff.missing),
		extra:   len(diff.extra),
	}
	now := e.deps.Clock.Now()
	err := store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if _, err := e.lockReconciliationRange(ctx, tx, lease, filter, blockRange); err != nil {
			return err
		}
		return e.insertReconciliationRun(
			ctx, tx, blockRange, now, record.outcome, stored, refetched, record.missing, record.extra,
		)
	})
	return record, err
}

func (e *Engine) commitReconciliationRepair(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	confirmed rangeWork,
) (reconciliationRecord, error) {
	record := reconciliationRecord{}
	now := e.deps.Clock.Now()
	err := store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		position, err := e.lockReconciliationRange(ctx, tx, lease, filter, confirmed.blockRange)
		if err != nil {
			return err
		}
		stored, err := e.readCanonicalLogs(ctx, tx, filter, confirmed.blockRange)
		if err != nil {
			return err
		}
		diff := compareReconciliationLogs(stored, confirmed.logs)
		record.refetched = len(confirmed.logs)
		record.missing = len(diff.missing)
		record.extra = len(diff.extra)
		if diff.equal() {
			record.outcome = reconciliationMatch
			if err := e.insertReconciliationRun(
				ctx, tx, confirmed.blockRange, now, record.outcome, len(stored), len(confirmed.logs), 0, 0,
			); err != nil {
				return err
			}
			return e.deps.Window.SetVerified(ctx, tx, e.chain, confirmed.blockRange.To, now)
		}

		reverted, heights := affectedReconciliationBlocks(diff)
		orphaned, err := e.orphanReconciliationExtras(ctx, tx, diff.extra, now)
		if err != nil {
			return err
		}
		record.orphaned = orphaned
		affectedLogs := logsAtHeights(confirmed.logs, heights)
		if err := e.insertRawLogsFrom(
			ctx, tx, affectedLogs, core.SourceReconcile, confirmed.readAt, true,
		); err != nil {
			return err
		}
		batch := &core.LogBatch{
			ChainID:         e.chain,
			Range:           confirmed.blockRange,
			Logs:            confirmed.logs,
			Source:          core.SourceReconcile,
			ObservedAt:      confirmed.readAt,
			FinalizedKnown:  position.finalizedKnown,
			FinalizedNumber: position.finalized.Number,
			HeadTime:        position.headTime,
		}
		if err := e.deps.Sink.Project(ctx, tx, core.Change{
			ChainID:  e.chain,
			At:       now,
			Reverted: reverted,
			Batch:    batch,
		}); err != nil {
			return err
		}
		record.outcome = reconciliationRepaired
		record.projectedLogs = len(confirmed.logs)
		if err := e.insertReconciliationRun(
			ctx, tx, confirmed.blockRange, now, record.outcome,
			len(stored), len(confirmed.logs), record.missing, record.extra,
		); err != nil {
			return err
		}
		if err := e.openReconciliationIncident(ctx, tx, confirmed.blockRange, diff, now); err != nil {
			return err
		}
		return e.deps.Window.SetVerified(ctx, tx, e.chain, confirmed.blockRange.To, now)
	})
	return record, err
}

func (e *Engine) lockReconciliationRange(
	ctx context.Context,
	tx pgx.Tx,
	lease core.Lease,
	filter core.LogFilter,
	blockRange core.BlockRange,
) (recordedPosition, error) {
	if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
		return recordedPosition{}, err
	}
	cursor, err := e.lockCursor(ctx, tx)
	if err != nil {
		return recordedPosition{}, err
	}
	if cursor.filterHash != filter.Fingerprint() {
		return recordedPosition{}, ErrStaleFilter
	}
	if cursor.status != "active" || cursor.nextBlock == 0 || blockRange.To >= cursor.nextBlock {
		return recordedPosition{}, errCycleRestart
	}
	position, err := e.readPositionInTx(ctx, tx)
	if err != nil {
		return recordedPosition{}, err
	}
	if !position.finalizedKnown || blockRange.To > position.finalized.Number {
		return recordedPosition{}, errCycleRestart
	}
	if position.verifiedKnown && blockRange.From <= position.verified {
		return recordedPosition{}, errCycleRestart
	}
	return position, nil
}

func (e *Engine) insertReconciliationRun(
	ctx context.Context,
	tx pgx.Tx,
	blockRange core.BlockRange,
	checkedAt time.Time,
	outcome reconciliationOutcome,
	stored, refetched, missing, extra int,
) error {
	_, err := tx.Exec(ctx, `INSERT INTO reconciliation_runs (
chain_id, from_block, to_block, checked_at, outcome,
logs_stored, logs_refetched, missing, extra
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		e.chain, blockRange.From, blockRange.To, checkedAt, outcome,
		stored, refetched, missing, extra)
	return store.Classify(err)
}

func affectedReconciliationBlocks(diff reconciliationDiff) ([]core.BlockRef, map[uint64]struct{}) {
	blocks := make(map[core.BlockRef]struct{}, len(diff.missing)+len(diff.extra))
	heights := make(map[uint64]struct{}, len(diff.missing)+len(diff.extra))
	for _, logs := range [][]core.Log{diff.missing, diff.extra} {
		for _, log := range logs {
			blocks[core.BlockRef{Number: log.BlockNumber, Hash: log.BlockHash}] = struct{}{}
			heights[log.BlockNumber] = struct{}{}
		}
	}
	refs := make([]core.BlockRef, 0, len(blocks))
	for block := range blocks {
		refs = append(refs, block)
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].Number != refs[j].Number {
			return refs[i].Number < refs[j].Number
		}
		return refs[i].Hash.String() < refs[j].Hash.String()
	})
	return refs, heights
}

func logsAtHeights(logs []core.Log, heights map[uint64]struct{}) []core.Log {
	result := make([]core.Log, 0, len(logs))
	for _, log := range logs {
		if _, ok := heights[log.BlockNumber]; ok {
			result = append(result, log)
		}
	}
	return result
}

func (e *Engine) orphanReconciliationExtras(
	ctx context.Context,
	tx pgx.Tx,
	logs []core.Log,
	at time.Time,
) (int, error) {
	if len(logs) == 0 {
		return 0, nil
	}
	type identity struct {
		BlockHash string `json:"block_hash"`
		LogIndex  uint32 `json:"log_index"`
	}
	identities := make([]identity, len(logs))
	for index, log := range logs {
		identities[index] = identity{
			BlockHash: hex.EncodeToString(log.BlockHash.Bytes()),
			LogIndex:  log.LogIndex,
		}
	}
	payload, err := json.Marshal(identities)
	if err != nil {
		return 0, core.E(core.KindUnknown, "ingest.reconcile.orphan", err)
	}
	command, err := tx.Exec(ctx, `UPDATE raw_logs AS stored
SET canonical = FALSE, orphaned_at = $3
FROM jsonb_to_recordset($2::jsonb) AS changed(block_hash text, log_index integer)
WHERE stored.chain_id = $1 AND stored.canonical
  AND stored.block_hash = decode(changed.block_hash, 'hex')
  AND stored.log_index = changed.log_index`, e.chain, payload, at)
	if err != nil {
		return 0, store.Classify(err)
	}
	return int(command.RowsAffected()), nil
}

func (e *Engine) openReconciliationIncident(
	ctx context.Context,
	tx pgx.Tx,
	blockRange core.BlockRange,
	diff reconciliationDiff,
	at time.Time,
) error {
	evidence := []core.Evidence{{Label: "range", Value: blockRange.String()}}
	for _, log := range diff.missing {
		evidence = append(evidence, core.Evidence{
			Label: "missing",
			Value: fmt.Sprintf("%s/%d", log.BlockHash, log.LogIndex),
		})
	}
	for _, log := range diff.extra {
		evidence = append(evidence, core.Evidence{
			Label: "extra",
			Value: fmt.Sprintf("%s/%d", log.BlockHash, log.LogIndex),
		})
	}
	_, _, err := e.deps.Incidents.Open(ctx, tx, core.Incident{
		Kind:     core.IncidentReconciliationMismatch,
		Key:      e.chain.String(),
		Severity: core.SeverityWarning,
		Title:    "Finalized chain data repaired",
		Summary: fmt.Sprintf(
			"Finalized range %s differed from stored data: %d missing and %d extra logs",
			blockRange, len(diff.missing), len(diff.extra),
		),
		Provenance: core.Observed,
		DataSource: e.config.DataSource,
		ChainID:    e.chain,
		Evidence:   evidence,
		At:         at,
	})
	return err
}

func (e *Engine) observeReconciliation(record reconciliationRecord) {
	e.metrics.reconcileRuns.WithLabelValues(e.config.ChainName, string(record.outcome)).Inc()
	e.metrics.reconcileMissing.WithLabelValues(e.config.ChainName).Add(float64(record.missing))
	e.metrics.reconcileExtra.WithLabelValues(e.config.ChainName).Add(float64(record.extra))
	if record.outcome == reconciliationRepaired {
		e.metrics.batches.WithLabelValues(e.config.ChainName, string(core.SourceReconcile), "ok").Inc()
		e.metrics.logs.WithLabelValues(e.config.ChainName, string(core.SourceReconcile)).Add(
			float64(record.projectedLogs),
		)
		e.metrics.logsOrphaned.WithLabelValues(e.config.ChainName).Add(float64(record.orphaned))
	}
}
