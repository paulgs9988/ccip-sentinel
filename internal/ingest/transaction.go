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

var errTooManyLogs = errors.New("range returned more than the configured log batch limit")

type rangeWork struct {
	blockRange  core.BlockRange
	logs        []core.Log
	anchor      core.Header
	append      []core.Header
	observation *core.Observation
	position    recordedPosition
	readAt      time.Time
}

func (e *Engine) fetchRange(
	ctx context.Context,
	client core.ChainClient,
	filter core.LogFilter,
	blockRange core.BlockRange,
	observation *core.Observation,
	position recordedPosition,
) (rangeWork, error) {
	logs, anchor, err := client.Logs(ctx, filter, blockRange.From, blockRange.To)
	if err != nil {
		return rangeWork{}, err
	}
	if err := validateHeader(anchor, blockRange.To); err != nil {
		return rangeWork{}, err
	}
	type logIdentity struct {
		blockHash core.Hash
		logIndex  uint32
	}
	uniqueLogs := make([]core.Log, 0, len(logs))
	seenLogs := make(map[logIdentity]int, len(logs))
	for _, log := range logs {
		identity := logIdentity{blockHash: log.BlockHash, logIndex: log.LogIndex}
		if previous, ok := seenLogs[identity]; ok {
			if !sameLog(log, uniqueLogs[previous]) {
				return rangeWork{}, core.Errorf(core.KindInconsistent, "ingest.fetch.logs",
					"provider returned conflicting values for log %s/%d", log.BlockHash, log.LogIndex)
			}
			continue
		}
		seenLogs[identity] = len(uniqueLogs)
		uniqueLogs = append(uniqueLogs, log)
	}
	logs = uniqueLogs
	if len(logs) > e.config.MaxLogsPerBatch && blockRange.Len() > 1 {
		return rangeWork{}, errTooManyLogs
	}

	numberSet := make(map[uint64]struct{})
	for _, log := range logs {
		if log.BlockNumber != anchor.Number {
			numberSet[log.BlockNumber] = struct{}{}
		}
	}
	var expected *core.BlockRef
	if observation != nil {
		if observation.Tip != nil {
			copy := *observation.Tip
			expected = &copy
		} else {
			copy := observation.Finalized.Ref()
			expected = &copy
		}
		if expected.Number != anchor.Number {
			numberSet[expected.Number] = struct{}{}
		}
	}
	numbers := make([]uint64, 0, len(numberSet))
	for number := range numberSet {
		numbers = append(numbers, number)
	}
	slices.Sort(numbers)
	headers := make(map[uint64]core.Header, len(numbers)+1)
	headers[anchor.Number] = anchor
	if len(numbers) > 0 {
		fetched, err := client.HeadersByNumbers(ctx, numbers)
		if err != nil {
			return rangeWork{}, err
		}
		if len(fetched) != len(numbers) {
			return rangeWork{}, core.Errorf(core.KindInconsistent, "ingest.fetch.headers",
				"received %d headers for %d heights", len(fetched), len(numbers))
		}
		for index, header := range fetched {
			if err := validateHeader(header, numbers[index]); err != nil {
				return rangeWork{}, err
			}
			headers[header.Number] = header
		}
	}
	if expected != nil {
		header := headers[expected.Number]
		if header.Hash != expected.Hash {
			return rangeWork{}, core.Errorf(core.KindInconsistent, "ingest.fetch.tip",
				"stored block %d changed during range read", expected.Number)
		}
	}

	preparedLogs := make([]core.Log, len(logs))
	copy(preparedLogs, logs)
	for index := range preparedLogs {
		log := &preparedLogs[index]
		if log.ChainID != e.chain {
			return rangeWork{}, core.Errorf(core.KindInconsistent, "ingest.fetch.log",
				"log chain %s does not match engine chain %s", log.ChainID, e.chain)
		}
		if log.BlockNumber < blockRange.From || log.BlockNumber > blockRange.To {
			return rangeWork{}, core.Errorf(core.KindInconsistent, "ingest.fetch.log",
				"log block %d is outside %s", log.BlockNumber, blockRange)
		}
		if !filter.Matches(*log) {
			return rangeWork{}, core.Errorf(core.KindInconsistent, "ingest.fetch.log", "log does not match the requested filter")
		}
		header, ok := headers[log.BlockNumber]
		if !ok || header.Hash != log.BlockHash {
			return rangeWork{}, core.Errorf(core.KindInconsistent, "ingest.fetch.log",
				"log block hash does not match header at %d", log.BlockNumber)
		}
		log.BlockTime = header.Time
	}
	sort.SliceStable(preparedLogs, func(i, j int) bool {
		if preparedLogs[i].BlockNumber != preparedLogs[j].BlockNumber {
			return preparedLogs[i].BlockNumber < preparedLogs[j].BlockNumber
		}
		return preparedLogs[i].LogIndex < preparedLogs[j].LogIndex
	})

	appendHeaders := make([]core.Header, 0)
	if observation != nil {
		appendByNumber := make(map[uint64]core.Header)
		for _, log := range preparedLogs {
			if log.BlockNumber > observation.Finalized.Number {
				appendByNumber[log.BlockNumber] = headers[log.BlockNumber]
			}
		}
		if anchor.Number > observation.Finalized.Number {
			appendByNumber[anchor.Number] = anchor
		}
		appendNumbers := make([]uint64, 0, len(appendByNumber))
		for number := range appendByNumber {
			appendNumbers = append(appendNumbers, number)
		}
		slices.Sort(appendNumbers)
		for _, number := range appendNumbers {
			appendHeaders = append(appendHeaders, appendByNumber[number])
		}
	}
	return rangeWork{
		blockRange:  blockRange,
		logs:        preparedLogs,
		anchor:      anchor,
		append:      appendHeaders,
		observation: observation,
		position:    position,
		readAt:      e.deps.Clock.Now(),
	}, nil
}

func sameLog(first, second core.Log) bool {
	return first.ChainID == second.ChainID &&
		first.BlockNumber == second.BlockNumber &&
		first.BlockHash == second.BlockHash &&
		first.BlockTime.Equal(second.BlockTime) &&
		first.TxHash == second.TxHash &&
		first.TxIndex == second.TxIndex &&
		first.LogIndex == second.LogIndex &&
		first.Address == second.Address &&
		slices.Equal(first.Topics, second.Topics) &&
		slices.Equal(first.Data, second.Data)
}

func validateHeader(header core.Header, expected uint64) error {
	if header.Number != expected {
		return core.Errorf(core.KindInconsistent, "ingest.fetch.header",
			"header number %d does not match requested height %d", header.Number, expected)
	}
	if header.Hash.IsZero() {
		return core.Errorf(core.KindInconsistent, "ingest.fetch.header", "header %d has a zero hash", expected)
	}
	return nil
}

func (e *Engine) writeRange(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	work rangeWork,
	headStalled bool,
	allowHalted bool,
) error {
	now := e.deps.Clock.Now()
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		if err := e.lockCursorForWrite(ctx, tx, filter, work.blockRange.From, allowHalted); err != nil {
			return err
		}
		if err := e.deps.Window.Append(ctx, tx, e.chain, work.append, work.readAt); err != nil {
			return err
		}
		if err := e.insertRawLogs(ctx, tx, work.logs, work.readAt); err != nil {
			return err
		}
		previous, err := e.readPositionInTx(ctx, tx)
		if err != nil {
			return err
		}

		var advance *core.ChainAdvance
		finalizedKnown := previous.finalizedKnown
		finalizedNumber := previous.finalized.Number
		headTime := previous.headTime
		statusHead := previous.head.Number
		if work.observation != nil {
			observation := *work.observation
			if err := e.deps.Window.SetPosition(ctx, tx, core.PositionUpdate{
				ChainID:    e.chain,
				ObservedAt: observation.ObservedAt,
				Head:       observation.Head,
				Safe:       observation.Safe,
				Finalized:  observation.Finalized,
			}); err != nil {
				return err
			}
			currentAdvance := chainAdvance(e.chain, observation, previous)
			advance = &currentAdvance
			finalizedKnown = true
			finalizedNumber = observation.Finalized.Number
			headTime = observation.Head.Time
			statusHead = observation.Head.Number
		}
		next := work.blockRange.To + 1
		status, reason := e.statusFor(statusHead, next, headStalled)
		if !previous.known || previous.status != status || previous.statusReason != reason {
			if err := e.deps.Window.SetStatus(ctx, tx, e.chain, status, reason, now); err != nil {
				return err
			}
		}
		if allowHalted {
			if _, err := e.deps.Incidents.Resolve(
				ctx, tx, core.IncidentChainHalted, e.chain.String(), core.ResolutionCleared, now,
			); err != nil {
				return err
			}
		}
		batch := &core.LogBatch{
			ChainID:         e.chain,
			Range:           work.blockRange,
			Logs:            work.logs,
			Source:          core.SourceLive,
			ObservedAt:      work.readAt,
			FinalizedKnown:  finalizedKnown,
			FinalizedNumber: finalizedNumber,
			HeadTime:        headTime,
		}
		if err := e.deps.Sink.Project(ctx, tx, core.Change{
			ChainID: e.chain,
			At:      now,
			Batch:   batch,
			Advance: advance,
		}); err != nil {
			return err
		}
		if work.observation != nil &&
			(!previous.finalizedKnown || work.observation.Finalized.Number > previous.finalized.Number) {
			if _, err := e.deps.Window.Prune(ctx, tx, e.chain, work.observation.Finalized.Number); err != nil {
				return err
			}
		}
		result, err := tx.Exec(ctx, `UPDATE ingest_cursors
SET next_block = $3,
    status = CASE WHEN $4 THEN 'active' ELSE status END,
    halt_kind = CASE WHEN $4 THEN NULL ELSE halt_kind END,
    status_reason = CASE WHEN $4 THEN NULL ELSE status_reason END,
    updated_at = $5
WHERE chain_id = $1 AND stream = $2`, e.chain, "live", next, allowHalted, now)
		if err != nil {
			return store.Classify(err)
		}
		if result.RowsAffected() != 1 {
			return core.Errorf(core.KindUnknown, "ingest.write.cursor", "live cursor disappeared")
		}
		return nil
	})
}

func (e *Engine) recordPosition(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	cursor liveCursor,
	observation core.Observation,
	headStalled bool,
	allowHalted bool,
) error {
	now := e.deps.Clock.Now()
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		if err := e.lockCursorForWrite(ctx, tx, filter, cursor.nextBlock, allowHalted); err != nil {
			return err
		}
		previous, err := e.readPositionInTx(ctx, tx)
		if err != nil {
			return err
		}
		if err := e.deps.Window.SetPosition(ctx, tx, core.PositionUpdate{
			ChainID:    e.chain,
			ObservedAt: observation.ObservedAt,
			Head:       observation.Head,
			Safe:       observation.Safe,
			Finalized:  observation.Finalized,
		}); err != nil {
			return err
		}
		status, reason := e.statusFor(observation.Head.Number, cursor.nextBlock, headStalled)
		if !allowHalted && (!previous.known || previous.status != status || previous.statusReason != reason) {
			if err := e.deps.Window.SetStatus(ctx, tx, e.chain, status, reason, now); err != nil {
				return err
			}
		}
		advance := chainAdvance(e.chain, observation, previous)
		if err := e.deps.Sink.Project(ctx, tx, core.Change{
			ChainID: e.chain,
			At:      now,
			Advance: &advance,
		}); err != nil {
			return err
		}
		if !previous.finalizedKnown || observation.Finalized.Number > previous.finalized.Number {
			if _, err := e.deps.Window.Prune(ctx, tx, e.chain, observation.Finalized.Number); err != nil {
				return err
			}
		}
		return nil
	})
}

func chainAdvance(chain core.ChainID, observation core.Observation, previous recordedPosition) core.ChainAdvance {
	advance := core.ChainAdvance{
		ChainID:            chain,
		ObservedAt:         observation.ObservedAt,
		Head:               observation.Head.Ref(),
		HeadTime:           observation.Head.Time,
		Finalized:          observation.Finalized.Ref(),
		PreviousObservedAt: previous.headObservedAt,
	}
	if observation.Safe != nil {
		safe := *observation.Safe
		advance.Safe = &safe
	} else if previous.safe != nil {
		safe := *previous.safe
		if safe.Number < observation.Finalized.Number {
			safe = observation.Finalized.Ref()
		}
		advance.Safe = &safe
	}
	if previous.headKnown && previous.finalizedKnown {
		advance.PreviousHead = previous.head
		advance.PreviousFinalized = previous.finalized
		if previous.safe != nil {
			safe := *previous.safe
			advance.PreviousSafe = &safe
		}
	} else {
		advance.PreviousObservedAt = time.Time{}
	}
	return advance
}

func (e *Engine) lockCursorForWrite(
	ctx context.Context,
	tx pgx.Tx,
	filter core.LogFilter,
	from uint64,
	allowHalted bool,
) error {
	cursor, err := e.lockCursor(ctx, tx)
	if err != nil {
		return err
	}
	if cursor.filterHash != filter.Fingerprint() {
		return ErrStaleFilter
	}
	if cursor.nextBlock != from {
		return errCycleRestart
	}
	if cursor.status == "active" {
		return nil
	}
	if allowHalted && cursor.status == "halted" && cursor.haltKind == "range_failed" {
		return nil
	}
	return errCycleRestart
}

func (e *Engine) insertRawLogs(ctx context.Context, tx pgx.Tx, logs []core.Log, ingestedAt time.Time) error {
	return e.insertRawLogsFrom(ctx, tx, logs, core.SourceLive, ingestedAt, false)
}

func (e *Engine) insertRawLogsFrom(
	ctx context.Context,
	tx pgx.Tx,
	logs []core.Log,
	source core.BatchSource,
	ingestedAt time.Time,
	replaceContent bool,
) error {
	if len(logs) == 0 {
		return nil
	}
	switch source {
	case core.SourceLive, core.SourceBackfill, core.SourceReconcile:
	default:
		return core.Errorf(core.KindInvalidRequest, "ingest.logs.insert", "unknown batch source %q", source)
	}
	type rawLogRow struct {
		BlockHash   string    `json:"block_hash"`
		LogIndex    uint32    `json:"log_index"`
		BlockNumber uint64    `json:"block_number"`
		BlockTime   time.Time `json:"block_time"`
		TxHash      string    `json:"tx_hash"`
		TxIndex     uint32    `json:"tx_index"`
		Address     string    `json:"address"`
		Topic0      *string   `json:"topic0"`
		Topics      []string  `json:"topics"`
		Data        string    `json:"data"`
	}
	rows := make([]rawLogRow, len(logs))
	for index, log := range logs {
		row := rawLogRow{
			BlockHash:   hex.EncodeToString(log.BlockHash.Bytes()),
			LogIndex:    log.LogIndex,
			BlockNumber: log.BlockNumber,
			BlockTime:   log.BlockTime,
			TxHash:      hex.EncodeToString(log.TxHash.Bytes()),
			TxIndex:     log.TxIndex,
			Address:     hex.EncodeToString(log.Address.Bytes()),
			Topics:      make([]string, len(log.Topics)),
			Data:        hex.EncodeToString(log.Data),
		}
		for topicIndex, topic := range log.Topics {
			row.Topics[topicIndex] = hex.EncodeToString(topic.Bytes())
		}
		if len(row.Topics) > 0 {
			row.Topic0 = &row.Topics[0]
		}
		rows[index] = row
	}
	payload, err := json.Marshal(rows)
	if err != nil {
		return core.E(core.KindUnknown, "ingest.logs.encode", err)
	}
	conflict := `ON CONFLICT (chain_id, block_hash, log_index) DO UPDATE SET
canonical = TRUE, orphaned_at = NULL
WHERE NOT raw_logs.canonical`
	if replaceContent {
		conflict = `ON CONFLICT (chain_id, block_hash, log_index) DO UPDATE SET
block_number = EXCLUDED.block_number,
block_time = EXCLUDED.block_time,
tx_hash = EXCLUDED.tx_hash,
tx_index = EXCLUDED.tx_index,
address = EXCLUDED.address,
topic0 = EXCLUDED.topic0,
topics = EXCLUDED.topics,
data = EXCLUDED.data,
canonical = TRUE,
source = EXCLUDED.source,
ingested_at = EXCLUDED.ingested_at,
orphaned_at = NULL
WHERE NOT raw_logs.canonical
   OR raw_logs.block_number IS DISTINCT FROM EXCLUDED.block_number
   OR raw_logs.block_time IS DISTINCT FROM EXCLUDED.block_time
   OR raw_logs.tx_hash IS DISTINCT FROM EXCLUDED.tx_hash
   OR raw_logs.tx_index IS DISTINCT FROM EXCLUDED.tx_index
   OR raw_logs.address IS DISTINCT FROM EXCLUDED.address
   OR raw_logs.topic0 IS DISTINCT FROM EXCLUDED.topic0
   OR raw_logs.topics IS DISTINCT FROM EXCLUDED.topics
   OR raw_logs.data IS DISTINCT FROM EXCLUDED.data`
	}
	_, err = tx.Exec(ctx, `INSERT INTO raw_logs (
chain_id, block_hash, log_index, block_number, block_time,
tx_hash, tx_index, address, topic0, topics, data, canonical, source, ingested_at, orphaned_at
)
SELECT $1, decode(row.block_hash, 'hex'), row.log_index, row.block_number, row.block_time,
       decode(row.tx_hash, 'hex'), row.tx_index, decode(row.address, 'hex'),
       CASE WHEN row.topic0 IS NULL THEN NULL ELSE decode(row.topic0, 'hex') END,
       ARRAY(SELECT decode(topic.value, 'hex')
             FROM jsonb_array_elements_text(row.topics) WITH ORDINALITY AS topic(value, ordinal)
             ORDER BY topic.ordinal),
       decode(row.data, 'hex'), TRUE, $3, $4, NULL
FROM jsonb_to_recordset($2::jsonb) AS row(
    block_hash text, log_index integer, block_number bigint, block_time timestamptz,
    tx_hash text, tx_index integer, address text, topic0 text, topics jsonb, data text
)
`+conflict, e.chain, payload, source, ingestedAt)
	return store.Classify(err)
}

func (e *Engine) rollback(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	reorg core.Reorg,
) error {
	if reorg.BeyondFinality {
		return core.E(core.KindInvalidRequest, "ingest.rollback", core.ErrReorgBeyondFinality)
	}
	now := e.deps.Clock.Now()
	var logsOrphaned int
	err := store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		cursor, err := e.lockCursor(ctx, tx)
		if err != nil {
			return err
		}
		if cursor.filterHash != filter.Fingerprint() {
			return ErrStaleFilter
		}
		if cursor.status != "active" && (cursor.status != "halted" || cursor.haltKind != "range_failed") {
			return errCycleRestart
		}
		orphanedWindow, err := e.deps.Window.Orphan(ctx, tx, e.chain, reorg.Ancestor.Number, now)
		if err != nil {
			return err
		}
		reverted, count, err := e.orphanRawLogs(ctx, tx, reorg.Ancestor.Number, now)
		if err != nil {
			return err
		}
		logsOrphaned = count
		if err := e.deps.Sink.Project(ctx, tx, core.Change{
			ChainID:  e.chain,
			At:       now,
			Reverted: reverted,
		}); err != nil {
			return err
		}
		if err := e.insertReorg(ctx, tx, reorg, len(orphanedWindow), logsOrphaned, false); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE ingest_cursors
SET next_block = $3, updated_at = $4
WHERE chain_id = $1 AND stream = $2`, e.chain, "live", reorg.Ancestor.Number+1, now)
		return store.Classify(err)
	})
	if err == nil {
		e.metrics.logsOrphaned.WithLabelValues(e.config.ChainName).Add(float64(logsOrphaned))
		e.metrics.nextBlock.WithLabelValues(e.config.ChainName).Set(float64(reorg.Ancestor.Number + 1))
	}
	return err
}

func (e *Engine) orphanRawLogs(
	ctx context.Context,
	tx pgx.Tx,
	above uint64,
	at time.Time,
) ([]core.BlockRef, int, error) {
	rows, err := tx.Query(ctx, `UPDATE raw_logs
SET canonical = FALSE, orphaned_at = $3
WHERE chain_id = $1 AND canonical AND block_number > $2
RETURNING block_number, block_hash`, e.chain, above, at)
	if err != nil {
		return nil, 0, store.Classify(err)
	}
	defer rows.Close()
	byNumber := make(map[uint64]core.Hash)
	count := 0
	for rows.Next() {
		var number uint64
		var hashBytes []byte
		if err := rows.Scan(&number, &hashBytes); err != nil {
			return nil, 0, store.Classify(err)
		}
		hash, err := core.HashFromBytes(hashBytes)
		if err != nil {
			return nil, 0, core.E(core.KindUnknown, "ingest.rollback.scan", err)
		}
		if existing, ok := byNumber[number]; ok && existing != hash {
			return nil, 0, core.Errorf(core.KindUnknown, "ingest.rollback.scan",
				"multiple canonical block hashes at height %d", number)
		}
		byNumber[number] = hash
		count++
	}
	if err := rows.Err(); err != nil {
		return nil, 0, store.Classify(err)
	}
	refs := make([]core.BlockRef, 0, len(byNumber))
	for number, hash := range byNumber {
		refs = append(refs, core.BlockRef{Number: number, Hash: hash})
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].Number < refs[j].Number })
	return refs, count, nil
}

func (e *Engine) insertReorg(
	ctx context.Context,
	tx pgx.Tx,
	reorg core.Reorg,
	blocksOrphaned int,
	logsOrphaned int,
	beyond bool,
) error {
	var ancestorNumber, ancestorHash any
	if !beyond {
		ancestorNumber = reorg.Ancestor.Number
		ancestorHash = reorg.Ancestor.Hash.Bytes()
	}
	_, err := tx.Exec(ctx, `INSERT INTO reorgs (
chain_id, detected_at, ancestor_number, ancestor_hash,
old_tip_number, old_tip_hash, new_head_number, new_head_hash,
depth, blocks_orphaned, logs_orphaned, beyond_finality
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
		e.chain, reorg.DetectedAt, ancestorNumber, ancestorHash,
		reorg.OldTip.Number, reorg.OldTip.Hash.Bytes(), reorg.NewHead.Number, reorg.NewHead.Hash.Bytes(),
		reorg.Depth(), blocksOrphaned, logsOrphaned, beyond)
	return store.Classify(err)
}

func (e *Engine) haltRange(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	from uint64,
	cause error,
) error {
	now := e.deps.Clock.Now()
	reason := "range starting at " + fmt.Sprint(from) + " failed repeatedly: " + cause.Error()
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		cursor, err := e.lockCursor(ctx, tx)
		if err != nil {
			return err
		}
		if cursor.filterHash != filter.Fingerprint() {
			return ErrStaleFilter
		}
		if cursor.nextBlock != from {
			return errCycleRestart
		}
		if cursor.status == "halted" && cursor.haltKind == "range_failed" {
			return nil
		}
		if cursor.status == "halted" && cursor.haltKind == "finality_violation" {
			return errCycleRestart
		}
		if cursor.status != "active" {
			return errCycleRestart
		}
		if _, err := tx.Exec(ctx, `UPDATE ingest_cursors
SET status = 'halted', halt_kind = 'range_failed', status_reason = $3, updated_at = $4
WHERE chain_id = $1 AND stream = $2`, e.chain, "live", reason, now); err != nil {
			return store.Classify(err)
		}
		if err := e.deps.Window.SetStatus(ctx, tx, e.chain, core.ChainHalted, reason, now); err != nil {
			return err
		}
		_, _, err = e.deps.Incidents.Open(ctx, tx, core.Incident{
			Kind:       core.IncidentChainHalted,
			Key:        e.chain.String(),
			Severity:   core.SeverityCritical,
			Title:      "Chain ingestion halted",
			Summary:    reason,
			Provenance: core.Observed,
			DataSource: e.config.DataSource,
			ChainID:    e.chain,
			At:         now,
		})
		return err
	})
}

func (e *Engine) haltFinality(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	reorg core.Reorg,
) error {
	now := e.deps.Clock.Now()
	reason := core.ErrReorgBeyondFinality.Error()
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		cursor, err := e.lockCursor(ctx, tx)
		if err != nil {
			return err
		}
		if cursor.filterHash != filter.Fingerprint() {
			return ErrStaleFilter
		}
		if cursor.status == "halted" && cursor.haltKind == "finality_violation" {
			return nil
		}
		if cursor.status != "active" && (cursor.status != "halted" || cursor.haltKind != "range_failed") {
			return errCycleRestart
		}
		if err := e.insertReorg(ctx, tx, reorg, 0, 0, true); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE ingest_cursors
SET status = 'halted', halt_kind = 'finality_violation', status_reason = $3, updated_at = $4
WHERE chain_id = $1 AND stream = $2`, e.chain, "live", reason, now); err != nil {
			return store.Classify(err)
		}
		if err := e.deps.Window.SetStatus(ctx, tx, e.chain, core.ChainHalted, reason, now); err != nil {
			return err
		}
		if cursor.status == "halted" && cursor.haltKind == "range_failed" {
			if _, err := e.deps.Incidents.Resolve(
				ctx, tx, core.IncidentChainHalted, e.chain.String(), core.ResolutionCleared, now,
			); err != nil {
				return err
			}
		}
		_, _, err = e.deps.Incidents.Open(ctx, tx, core.Incident{
			Kind:       core.IncidentReorgBeyondFinality,
			Key:        e.chain.String(),
			Severity:   core.SeverityCritical,
			Title:      "Reorganisation crossed finality",
			Summary:    reason,
			Provenance: core.Observed,
			DataSource: e.config.DataSource,
			ChainID:    e.chain,
			Evidence: []core.Evidence{
				{Label: "old tip", Value: reorg.OldTip.String()},
				{Label: "new head", Value: reorg.NewHead.String()},
			},
			At: now,
		})
		return err
	})
}

func (e *Engine) markProvidersDown(ctx context.Context, lease core.Lease, cause error) error {
	now := e.deps.Clock.Now()
	reason := "all configured providers are unavailable: " + cause.Error()
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		cursor, err := e.lockCursor(ctx, tx)
		if err != nil && !errors.Is(err, errNoCursor) {
			return err
		}
		if errors.Is(err, errNoCursor) || cursor.status != "halted" {
			if err := e.deps.Window.SetStatus(ctx, tx, e.chain, core.ChainDegraded, reason, now); err != nil {
				return err
			}
		}
		_, _, err = e.deps.Incidents.Open(ctx, tx, core.Incident{
			Kind:       core.IncidentAllProvidersDown,
			Key:        e.chain.String(),
			Severity:   core.SeverityWarning,
			Title:      "All chain providers unavailable",
			Summary:    reason,
			Provenance: core.Observed,
			DataSource: e.config.DataSource,
			ChainID:    e.chain,
			At:         now,
		})
		return err
	})
}

func (e *Engine) resolveProvidersDown(ctx context.Context, lease core.Lease) error {
	now := e.deps.Clock.Now()
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		if _, err := e.lockCursor(ctx, tx); err != nil && !errors.Is(err, errNoCursor) {
			return err
		}
		_, err := e.deps.Incidents.Resolve(
			ctx, tx, core.IncidentAllProvidersDown, e.chain.String(), core.ResolutionCleared, now,
		)
		return err
	})
}

func (e *Engine) markObservationDegraded(
	ctx context.Context,
	lease core.Lease,
	operation string,
	cause error,
) error {
	now := e.deps.Clock.Now()
	reason := operation + ": " + cause.Error()
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		cursor, err := e.lockCursor(ctx, tx)
		if err != nil {
			return err
		}
		if cursor.status == "halted" {
			return nil
		}
		return e.deps.Window.SetStatus(ctx, tx, e.chain, core.ChainDegraded, reason, now)
	})
}
