package ingest

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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

type reconciliationPassState uint8

const (
	reconciliationNoWork reconciliationPassState = iota
	reconciliationComplete
	reconciliationNeedsRetry
)

type reconciliationPassResult struct {
	state      reconciliationPassState
	blockRange core.BlockRange
}

type reconciliationProviderChoices struct {
	blockRange core.BlockRange
	known      bool
	attempts   int
}

func (c *reconciliationProviderChoices) next(blockRange core.BlockRange) bool {
	if !c.known || c.blockRange != blockRange {
		c.blockRange = blockRange
		c.known = true
		c.attempts = 0
	}
	hearLiveProvider := c.attempts%2 == 1
	c.attempts++
	return hearLiveProvider
}

func (c *reconciliationProviderChoices) clear() { *c = reconciliationProviderChoices{} }

type reconciliationRead struct {
	rangeWork
	headers map[uint64]core.Hash
}

type reconciliationHashConflict struct {
	number   uint64
	stored   core.Hash
	observed core.Hash
}

// reconcilePass checks at most one finalized range. It returns false when the
// verified frontier, finalized frontier and live cursor leave no range to read.
func (e *Engine) reconcilePass(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	primary core.ChainClient,
	span uint64,
) (bool, error) {
	choices := reconciliationProviderChoices{}
	result, err := e.reconcilePassAttempt(ctx, lease, filter, primary, span, &choices)
	return result.state != reconciliationNoWork, err
}

func (e *Engine) reconcilePassAttempt(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	primary core.ChainClient,
	span uint64,
	providerChoices *reconciliationProviderChoices,
) (reconciliationPassResult, error) {
	cursor, err := e.readCursor(ctx)
	if err != nil {
		return reconciliationPassResult{}, err
	}
	if cursor.filterHash != filter.Fingerprint() {
		return reconciliationPassResult{}, ErrStaleFilter
	}
	if cursor.status != "active" {
		return reconciliationPassResult{}, nil
	}
	position, err := e.readPosition(ctx)
	if err != nil {
		return reconciliationPassResult{}, err
	}
	if !position.finalizedKnown || cursor.nextBlock == 0 {
		return reconciliationPassResult{}, nil
	}
	from := cursor.fromBlock
	if position.verifiedKnown {
		from = position.verified + 1
	}
	if from > position.finalized.Number || from >= cursor.nextBlock {
		return reconciliationPassResult{}, nil
	}
	to := rangeEnd(from, span, position.finalized.Number)
	to = min(to, cursor.nextBlock-1)
	owed, owedKnown, err := e.readReconciliationOwed(ctx, e.pool, from)
	if err != nil {
		return reconciliationPassResult{}, err
	}
	if owedKnown {
		if owed <= from {
			return reconciliationPassResult{}, nil
		}
		to = min(to, owed-1)
	}
	blockRange := core.BlockRange{From: from, To: to}
	result := reconciliationPassResult{state: reconciliationComplete, blockRange: blockRange}

	stored, err := e.readCanonicalLogs(ctx, e.pool, filter, blockRange)
	if err != nil {
		return result, err
	}
	storedHashes := reconciliationStoredHashes(stored, blockRange, position)
	firstClient, firstRelease, _, err := e.pinReconciliationClient(ctx, []core.ChainClient{primary}, primary)
	if err != nil {
		return result, err
	}
	first, err := e.fetchReconciliationRange(ctx, firstClient, filter, blockRange, position, storedHashes)
	if err != nil {
		firstRelease()
		return result, &reconciliationRangeError{err: err, blockRange: blockRange}
	}
	firstDiff := compareReconciliationLogs(stored, first.logs)
	firstConflicts := reconciliationHashConflicts(storedHashes, first.headers)
	if firstDiff.equal() && len(firstConflicts) == 0 {
		firstRelease()
		record, err := e.commitReconciliationMatch(ctx, lease, filter, blockRange, len(stored), len(first.logs))
		if err != nil {
			return result, err
		}
		e.observeReconciliation(record)
		providerChoices.clear()
		return result, nil
	}

	hearLiveProvider := providerChoices.next(blockRange)
	secondClient, secondRelease, secondDifferent, err := e.pinSecondReconciliationClient(
		ctx, firstClient, primary, hearLiveProvider,
	)
	if err != nil {
		firstRelease()
		return result, err
	}
	second, secondErr := e.fetchReconciliationRange(ctx, secondClient, filter, blockRange, position, storedHashes)
	secondRelease()
	firstRelease()
	if secondErr != nil {
		return result, &reconciliationRangeError{err: secondErr, blockRange: blockRange}
	}
	readsAgree := reconciliationReadsEqual(first, second)
	secondDiff := compareReconciliationLogs(stored, second.logs)
	secondConflicts := reconciliationHashConflicts(storedHashes, second.headers)
	if !readsAgree && secondDifferent && secondDiff.equal() && len(secondConflicts) == 0 &&
		reconciliationReadHasNoNewIdentity(first.logs, stored) {
		e.deps.Pinner.Distrust(firstClient, core.Errorf(
			core.KindInconsistent, "ingest.reconcile.provider", "provider contradicted finalized stored data",
		))
		record, commitErr := e.commitReconciliationMatch(
			ctx, lease, filter, blockRange, len(stored), len(second.logs),
		)
		if commitErr != nil {
			return result, commitErr
		}
		e.observeReconciliation(record)
		providerChoices.clear()
		return result, nil
	}
	if !readsAgree {
		record, err := e.commitReconciliationInconclusive(
			ctx, lease, filter, blockRange, len(stored), len(first.logs), firstDiff,
		)
		if err != nil {
			return result, err
		}
		e.observeReconciliation(record)
		result.state = reconciliationNeedsRetry
		return result, nil
	}

	if len(firstConflicts) > 0 || len(secondConflicts) > 0 {
		record, err := e.commitReconciliationFinalityViolation(
			ctx, lease, filter, second, firstDiff,
			firstClient, secondClient,
		)
		if err != nil {
			return result, &reconciliationRangeError{err: err, blockRange: blockRange}
		}
		e.observeReconciliation(record)
		providerChoices.clear()
		result.state = reconciliationNeedsRetry
		return result, nil
	}
	if !secondDifferent && len(secondDiff.extra) > 0 {
		record, err := e.commitReconciliationInconclusive(
			ctx, lease, filter, blockRange, len(stored), len(first.logs), firstDiff,
		)
		if err != nil {
			return result, err
		}
		e.observeReconciliation(record)
		result.state = reconciliationNeedsRetry
		return result, nil
	}

	record, err := e.commitReconciliationRepair(ctx, lease, filter, second, secondDifferent)
	if err != nil {
		return result, &reconciliationRangeError{err: err, blockRange: blockRange}
	}
	e.observeReconciliation(record)
	if record.outcome == reconciliationInconclusive {
		result.state = reconciliationNeedsRetry
	} else {
		providerChoices.clear()
	}
	return result, nil
}

func (e *Engine) pinReconciliationClient(
	ctx context.Context,
	avoid []core.ChainClient,
	fallback core.ChainClient,
) (core.ChainClient, func(), bool, error) {
	client, release, err := e.deps.Pinner.PinOther(ctx, avoid...)
	if err == nil {
		return client, release, true, nil
	}
	if errors.Is(err, core.ErrNoProvider) {
		return fallback, func() {}, false, nil
	}
	return nil, nil, false, err
}

func (e *Engine) pinSecondReconciliationClient(
	ctx context.Context,
	first core.ChainClient,
	primary core.ChainClient,
	hearLiveProvider bool,
) (core.ChainClient, func(), bool, error) {
	if !hearLiveProvider {
		client, release, err := e.deps.Pinner.PinOther(ctx, first, primary)
		if err == nil {
			return client, release, true, nil
		}
		if !errors.Is(err, core.ErrNoProvider) {
			return nil, nil, false, err
		}
	}
	client, release, err := e.deps.Pinner.PinOther(ctx, first)
	if err == nil {
		return client, release, true, nil
	}
	if errors.Is(err, core.ErrNoProvider) {
		return first, func() {}, false, nil
	}
	return nil, nil, false, err
}

func (e *Engine) readReconciliationOwed(
	ctx context.Context,
	queryer interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	},
	from uint64,
) (uint64, bool, error) {
	var owed *int64
	err := queryer.QueryRow(ctx, `SELECT min(next_block)
FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND status <> 'complete' AND to_block >= $2`,
		e.chain, from).Scan(&owed)
	if err != nil {
		return 0, false, store.Classify(err)
	}
	if owed == nil {
		return 0, false, nil
	}
	if *owed < 0 {
		return 0, false, core.Errorf(core.KindUnknown, "ingest.reconcile.owed", "negative backfill position")
	}
	return uint64(*owed), true, nil
}

func (e *Engine) fetchReconciliationRange(
	ctx context.Context,
	client core.ChainClient,
	filter core.LogFilter,
	blockRange core.BlockRange,
	position recordedPosition,
	storedHashes map[uint64][]core.Hash,
) (reconciliationRead, error) {
	work, err := e.fetchRange(ctx, client, filter, blockRange, nil, position)
	if err != nil {
		return reconciliationRead{}, err
	}
	headers := map[uint64]core.Hash{work.anchor.Number: work.anchor.Hash}
	for _, log := range work.logs {
		headers[log.BlockNumber] = log.BlockHash
	}
	numbers := make([]uint64, 0, len(storedHashes))
	for number := range storedHashes {
		if _, ok := headers[number]; !ok {
			numbers = append(numbers, number)
		}
	}
	slices.Sort(numbers)
	if len(numbers) > 0 {
		fetched, err := client.HeadersByNumbers(ctx, numbers)
		if err != nil {
			return reconciliationRead{}, err
		}
		if len(fetched) != len(numbers) {
			return reconciliationRead{}, core.Errorf(
				core.KindInconsistent, "ingest.reconcile.headers",
				"received %d headers for %d stored heights", len(fetched), len(numbers),
			)
		}
		for index, header := range fetched {
			if err := validateHeader(header, numbers[index]); err != nil {
				return reconciliationRead{}, err
			}
			headers[header.Number] = header.Hash
		}
	}
	return reconciliationRead{rangeWork: work, headers: headers}, nil
}

func reconciliationStoredHashes(
	stored []core.Log,
	blockRange core.BlockRange,
	position recordedPosition,
) map[uint64][]core.Hash {
	sets := make(map[uint64]map[core.Hash]struct{})
	for _, log := range stored {
		if sets[log.BlockNumber] == nil {
			sets[log.BlockNumber] = make(map[core.Hash]struct{})
		}
		sets[log.BlockNumber][log.BlockHash] = struct{}{}
	}
	if position.finalizedKnown && blockRange.To == position.finalized.Number {
		if sets[position.finalized.Number] == nil {
			sets[position.finalized.Number] = make(map[core.Hash]struct{})
		}
		sets[position.finalized.Number][position.finalized.Hash] = struct{}{}
	}
	hashes := make(map[uint64][]core.Hash, len(sets))
	for number, set := range sets {
		for hash := range set {
			hashes[number] = append(hashes[number], hash)
		}
		sort.Slice(hashes[number], func(i, j int) bool {
			return hashes[number][i].String() < hashes[number][j].String()
		})
	}
	return hashes
}

func reconciliationHashConflicts(
	stored map[uint64][]core.Hash,
	observed map[uint64]core.Hash,
) []reconciliationHashConflict {
	conflicts := make([]reconciliationHashConflict, 0)
	for number, storedAtHeight := range stored {
		observedHash, ok := observed[number]
		if !ok {
			continue
		}
		for _, storedHash := range storedAtHeight {
			if storedHash != observedHash {
				conflicts = append(conflicts, reconciliationHashConflict{
					number: number, stored: storedHash, observed: observedHash,
				})
			}
		}
	}
	sort.Slice(conflicts, func(i, j int) bool {
		if conflicts[i].number != conflicts[j].number {
			return conflicts[i].number < conflicts[j].number
		}
		return conflicts[i].stored.String() < conflicts[j].stored.String()
	})
	return conflicts
}

func reconciliationReadsEqual(first, second reconciliationRead) bool {
	if !compareReconciliationLogs(first.logs, second.logs).equal() || len(first.headers) != len(second.headers) {
		return false
	}
	for number, hash := range first.headers {
		if second.headers[number] != hash {
			return false
		}
	}
	return true
}

func reconciliationReadHasNoNewIdentity(read, stored []core.Log) bool {
	storedIDs := make(map[core.LogID]struct{}, len(stored))
	for _, log := range stored {
		storedIDs[log.ID()] = struct{}{}
	}
	for _, log := range read {
		if _, ok := storedIDs[log.ID()]; !ok {
			return false
		}
	}
	return true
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
	confirmed reconciliationRead,
	allowRemoval bool,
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
		storedHashes := reconciliationStoredHashes(stored, confirmed.blockRange, position)
		if len(reconciliationHashConflicts(storedHashes, confirmed.headers)) > 0 {
			return errCycleRestart
		}
		if !allowRemoval && len(diff.extra) > 0 {
			record.outcome = reconciliationInconclusive
			return e.insertReconciliationRun(
				ctx, tx, confirmed.blockRange, now, record.outcome,
				len(stored), len(confirmed.logs), record.missing, record.extra,
			)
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

func (e *Engine) commitReconciliationFinalityViolation(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	confirmed reconciliationRead,
	diff reconciliationDiff,
	firstProvider, secondProvider core.ChainClient,
) (reconciliationRecord, error) {
	record := reconciliationRecord{
		outcome: reconciliationInconclusive,
		missing: len(diff.missing),
		extra:   len(diff.extra),
	}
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
		conflicts := reconciliationHashConflicts(
			reconciliationStoredHashes(stored, confirmed.blockRange, position), confirmed.headers,
		)
		if len(conflicts) == 0 {
			return errCycleRestart
		}
		if err := e.insertReconciliationRun(
			ctx, tx, confirmed.blockRange, now, record.outcome,
			len(stored), len(confirmed.logs), record.missing, record.extra,
		); err != nil {
			return err
		}
		reason := core.ErrReorgBeyondFinality.Error()
		if _, err := tx.Exec(ctx, `UPDATE ingest_cursors
SET status = 'halted', halt_kind = 'finality_violation', status_reason = $3, updated_at = $4
WHERE chain_id = $1 AND stream = $2`, e.chain, "live", reason, now); err != nil {
			return store.Classify(err)
		}
		evidence := []core.Evidence{
			{Label: "range", Value: confirmed.blockRange.String()},
			{Label: "first provider", Value: reconciliationProviderName(firstProvider)},
			{Label: "second provider", Value: reconciliationProviderName(secondProvider)},
		}
		for _, conflict := range conflicts {
			evidence = append(evidence, core.Evidence{
				Label: "block hash",
				Value: fmt.Sprintf("%d: stored %s, observed %s", conflict.number, conflict.stored, conflict.observed),
			})
		}
		if _, _, err := e.deps.Incidents.Open(ctx, tx, core.Incident{
			Kind:       core.IncidentReorgBeyondFinality,
			Key:        e.chain.String(),
			Severity:   core.SeverityCritical,
			Title:      "Reorganisation crossed finality",
			Summary:    reason,
			Provenance: core.Observed,
			DataSource: e.config.DataSource,
			ChainID:    e.chain,
			Evidence:   evidence,
			At:         now,
		}); err != nil {
			return err
		}
		return e.deps.Window.SetStatus(ctx, tx, e.chain, core.ChainHalted, reason, now)
	})
	return record, err
}

func reconciliationProviderName(client core.ChainClient) string {
	if named, ok := client.(core.ProviderNamer); ok {
		return named.ProviderName()
	}
	return fmt.Sprintf("%T", client)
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
