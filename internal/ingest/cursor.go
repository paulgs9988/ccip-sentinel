package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

var (
	// ErrStaleFilter means a transaction was about to commit data read with a
	// filter other than the one protected by the live cursor lock. The run
	// must end so discovery can start another under a new lease.
	ErrStaleFilter  = errors.New("ingestion filter changed while a range was in flight")
	errNoCursor     = errors.New("live cursor does not exist")
	errCycleRestart = errors.New("live cursor changed; restart cycle")
)

type liveCursor struct {
	filterHash    core.Hash
	filter        core.LogFilter
	fromBlock     uint64
	fromBlockTime time.Time
	nextBlock     uint64
	status        string
	haltKind      string
	statusReason  string
}

type recordedPosition struct {
	known               bool
	status              core.ChainStatus
	statusReason        string
	headKnown           bool
	head                core.BlockRef
	headTime            time.Time
	headObservedAt      time.Time
	safe                *core.BlockRef
	finalizedKnown      bool
	finalized           core.BlockRef
	finalizedTime       time.Time
	finalizedObservedAt time.Time
	verifiedKnown       bool
	verified            uint64
}

const liveCursorSelect = `SELECT filter_hash, filter, from_block, from_block_time,
next_block, status, COALESCE(halt_kind, ''), COALESCE(status_reason, '')
FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`

func (e *Engine) readCursor(ctx context.Context) (liveCursor, error) {
	return scanCursor(e.pool.QueryRow(ctx, liveCursorSelect, e.chain))
}

func (e *Engine) lockCursor(ctx context.Context, tx pgx.Tx) (liveCursor, error) {
	return scanCursor(tx.QueryRow(ctx, liveCursorSelect+` FOR UPDATE`, e.chain))
}

type scanner interface {
	Scan(dest ...any) error
}

func scanCursor(row scanner) (liveCursor, error) {
	var cursor liveCursor
	var hashBytes, filterJSON []byte
	if err := row.Scan(
		&hashBytes,
		&filterJSON,
		&cursor.fromBlock,
		&cursor.fromBlockTime,
		&cursor.nextBlock,
		&cursor.status,
		&cursor.haltKind,
		&cursor.statusReason,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return liveCursor{}, errNoCursor
		}
		return liveCursor{}, store.Classify(err)
	}
	var err error
	cursor.filterHash, err = core.HashFromBytes(hashBytes)
	if err != nil {
		return liveCursor{}, core.E(core.KindUnknown, "ingest.cursor.scan", err)
	}
	if err := json.Unmarshal(filterJSON, &cursor.filter); err != nil {
		return liveCursor{}, core.E(core.KindUnknown, "ingest.cursor.scan", fmt.Errorf("decode filter: %w", err))
	}
	cursor.filter = cursor.filter.Normalize()
	return cursor, nil
}

func (e *Engine) readPosition(ctx context.Context) (recordedPosition, error) {
	return scanRecordedPosition(e.pool.QueryRow(ctx, recordedPositionQuery, e.chain))
}

func (e *Engine) readPositionInTx(ctx context.Context, tx pgx.Tx) (recordedPosition, error) {
	return scanRecordedPosition(tx.QueryRow(ctx, recordedPositionQuery+` FOR UPDATE`, e.chain))
}

const recordedPositionQuery = `SELECT status, COALESCE(status_reason, ''),
head_number, head_hash, head_time, head_observed_at,
safe_number, safe_hash,
finalized_number, finalized_hash, finalized_time, finalized_observed_at,
verified_number
FROM chain_state WHERE chain_id = $1`

func scanRecordedPosition(row scanner) (recordedPosition, error) {
	var position recordedPosition
	var headNumber, safeNumber, finalizedNumber, verifiedNumber pgtype.Int8
	var headHash, safeHash, finalizedHash []byte
	var headTime, headObserved, finalizedTime, finalizedObserved pgtype.Timestamptz
	if err := row.Scan(
		&position.status,
		&position.statusReason,
		&headNumber,
		&headHash,
		&headTime,
		&headObserved,
		&safeNumber,
		&safeHash,
		&finalizedNumber,
		&finalizedHash,
		&finalizedTime,
		&finalizedObserved,
		&verifiedNumber,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return recordedPosition{}, nil
		}
		return recordedPosition{}, store.Classify(err)
	}
	position.known = true
	var err error
	if headNumber.Valid {
		if headNumber.Int64 < 0 {
			return recordedPosition{}, core.Errorf(core.KindUnknown, "ingest.position.scan", "negative head height")
		}
		position.headKnown = true
		position.head.Number = uint64(headNumber.Int64)
		position.head.Hash, err = core.HashFromBytes(headHash)
		if err != nil {
			return recordedPosition{}, core.E(core.KindUnknown, "ingest.position.scan", err)
		}
		position.headTime = headTime.Time.UTC()
		position.headObservedAt = headObserved.Time.UTC()
	}
	if safeNumber.Valid {
		if safeNumber.Int64 < 0 {
			return recordedPosition{}, core.Errorf(core.KindUnknown, "ingest.position.scan", "negative safe height")
		}
		ref := core.BlockRef{Number: uint64(safeNumber.Int64)}
		ref.Hash, err = core.HashFromBytes(safeHash)
		if err != nil {
			return recordedPosition{}, core.E(core.KindUnknown, "ingest.position.scan", err)
		}
		position.safe = &ref
	}
	if finalizedNumber.Valid {
		if finalizedNumber.Int64 < 0 {
			return recordedPosition{}, core.Errorf(core.KindUnknown, "ingest.position.scan", "negative finalized height")
		}
		position.finalizedKnown = true
		position.finalized.Number = uint64(finalizedNumber.Int64)
		position.finalized.Hash, err = core.HashFromBytes(finalizedHash)
		if err != nil {
			return recordedPosition{}, core.E(core.KindUnknown, "ingest.position.scan", err)
		}
		position.finalizedTime = finalizedTime.Time.UTC()
		position.finalizedObservedAt = finalizedObserved.Time.UTC()
	}
	if verifiedNumber.Valid {
		if verifiedNumber.Int64 < 0 {
			return recordedPosition{}, core.Errorf(core.KindUnknown, "ingest.position.scan", "negative verified height")
		}
		position.verifiedKnown = true
		position.verified = uint64(verifiedNumber.Int64)
	}
	return position, nil
}

func (e *Engine) createCursor(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	start core.Header,
) error {
	filterJSON, err := json.Marshal(filter)
	if err != nil {
		return core.E(core.KindInvalidRequest, "ingest.cursor.create", err)
	}
	now := e.deps.Clock.Now()
	err = store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		_, lockErr := e.lockCursor(ctx, tx)
		if lockErr == nil {
			return nil
		}
		if !errors.Is(lockErr, errNoCursor) {
			return lockErr
		}
		_, err := tx.Exec(ctx, `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
created_head_time, to_block, next_block, status, halt_kind, status_reason, created_at, updated_at
) VALUES ($1, 'live', 'live', $2, $3, $4, $5, NULL, NULL, $4, 'active', NULL, NULL, $6, $6)`,
			e.chain, filter.Fingerprint().Bytes(), filterJSON, start.Number, start.Time, now)
		if err != nil {
			return store.Classify(err)
		}
		return e.deps.Window.SetStatus(ctx, tx, e.chain, core.ChainUnknown, "no position recorded", now)
	})
	return err
}

func (e *Engine) synchronizeFilter(ctx context.Context, lease core.Lease, filter core.LogFilter) error {
	newJSON, err := json.Marshal(filter)
	if err != nil {
		return core.E(core.KindInvalidRequest, "ingest.filter", err)
	}
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		cursor, err := e.lockCursor(ctx, tx)
		if err != nil {
			return err
		}
		if cursor.filterHash == filter.Fingerprint() {
			return nil
		}
		now := e.deps.Clock.Now()
		if _, err := tx.Exec(ctx, `UPDATE ingest_cursors
SET filter_hash = $3, filter = $4, updated_at = $5
WHERE chain_id = $1 AND stream = $2`,
			e.chain, "live", filter.Fingerprint().Bytes(), newJSON, now); err != nil {
			return store.Classify(err)
		}
		if filterOnlyRemoves(cursor.filter, filter) || cursor.nextBlock == cursor.fromBlock {
			return nil
		}
		backfillFilter := filter
		if slices.Equal(cursor.filter.Topic0, filter.Topic0) {
			backfillFilter = core.LogFilter{
				Addresses: addedAddresses(cursor.filter.Addresses, filter.Addresses),
				Topic0:    slices.Clone(filter.Topic0),
			}.Normalize()
		}
		return e.createFilterBackfills(ctx, tx, cursor, backfillFilter, now)
	})
}

func filterOnlyRemoves(oldFilter, newFilter core.LogFilter) bool {
	if !isAddressSubset(newFilter.Addresses, oldFilter.Addresses) {
		return false
	}
	return topicSetSubset(newFilter.Topic0, oldFilter.Topic0)
}

func isAddressSubset(subset, set []core.Address) bool {
	for _, value := range subset {
		if !slices.Contains(set, value) {
			return false
		}
	}
	return true
}

func topicSetSubset(subset, set []core.Hash) bool {
	// An empty topic set denotes the universe of event signatures.
	if len(set) == 0 {
		return true
	}
	if len(subset) == 0 {
		return false
	}
	for _, value := range subset {
		if !slices.Contains(set, value) {
			return false
		}
	}
	return true
}

func addedAddresses(oldAddresses, newAddresses []core.Address) []core.Address {
	result := make([]core.Address, 0, len(newAddresses))
	for _, address := range newAddresses {
		if !slices.Contains(oldAddresses, address) {
			result = append(result, address)
		}
	}
	return result
}

func (e *Engine) createFilterBackfills(
	ctx context.Context,
	tx pgx.Tx,
	live liveCursor,
	filter core.LogFilter,
	createdAt time.Time,
) error {
	if err := filter.Validate(); err != nil {
		return core.E(core.KindInvalidRequest, "ingest.filter.backfill", err)
	}
	var createdHeadTime pgtype.Timestamptz
	if err := tx.QueryRow(ctx, `SELECT head_time FROM chain_state WHERE chain_id = $1`, e.chain).Scan(&createdHeadTime); err != nil &&
		!errors.Is(err, pgx.ErrNoRows) {
		return store.Classify(err)
	}
	var headTime *time.Time
	if createdHeadTime.Valid {
		value := createdHeadTime.Time.UTC()
		headTime = &value
	}
	last := live.nextBlock - 1
	return e.createBackfillSegments(
		ctx, tx, live.fromBlock, last, filter, headTime,
		"filter", createdAt,
	)
}

func backfillStreamName(origin string, first, last uint64, fingerprint core.Hash) string {
	return fmt.Sprintf("backfill/%s/%d-%d/%x", origin, first, last, fingerprint.Bytes())
}

func (e *Engine) createBackfillSegments(
	ctx context.Context,
	tx pgx.Tx,
	first uint64,
	last uint64,
	filter core.LogFilter,
	createdHeadTime *time.Time,
	key string,
	createdAt time.Time,
) error {
	if first > last {
		return nil
	}
	filterJSON, err := json.Marshal(filter)
	if err != nil {
		return core.E(core.KindInvalidRequest, "ingest.backfill.create", err)
	}
	var headTime any
	if createdHeadTime != nil {
		headTime = createdHeadTime.UTC()
	}
	for segmentFirst := first; segmentFirst <= last; {
		segmentLast := last
		if e.config.BackfillSegment-1 <= ^uint64(0)-segmentFirst {
			segmentLast = min(last, segmentFirst+e.config.BackfillSegment-1)
		}
		stream := backfillStreamName(key, segmentFirst, segmentLast, filter.Fingerprint())
		_, err := tx.Exec(ctx, `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
created_head_time, to_block, next_block, status, halt_kind, status_reason, created_at, updated_at
) VALUES ($1, $2, 'backfill', $3, $4, $5, NULL, $6, $7, $5, 'active', NULL, NULL, $8, $8)
ON CONFLICT (chain_id, stream) DO UPDATE SET
filter_hash = EXCLUDED.filter_hash,
filter = EXCLUDED.filter,
from_block = EXCLUDED.from_block,
from_block_time = NULL,
created_head_time = EXCLUDED.created_head_time,
to_block = EXCLUDED.to_block,
next_block = EXCLUDED.from_block,
status = 'active',
halt_kind = NULL,
status_reason = NULL,
created_at = EXCLUDED.created_at,
updated_at = EXCLUDED.updated_at`,
			e.chain, stream, filter.Fingerprint().Bytes(), filterJSON,
			segmentFirst, headTime, segmentLast, createdAt)
		if err != nil {
			return store.Classify(err)
		}
		if _, err := e.deps.Incidents.Resolve(
			ctx, tx, core.IncidentChainHalted, backfillIncidentKey(e.chain, stream),
			core.ResolutionCleared, createdAt,
		); err != nil {
			return err
		}
		if segmentLast == last || segmentLast == ^uint64(0) {
			break
		}
		segmentFirst = segmentLast + 1
	}
	return nil
}

func (e *Engine) splitBacklog(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	cursor liveCursor,
	position recordedPosition,
	observation *core.Observation,
) (bool, error) {
	finalizedKnown := position.finalizedKnown
	finalized := position.finalized.Number
	if observation != nil {
		finalizedKnown = true
		finalized = observation.Finalized.Number
	}
	if cursor.status != "active" || !finalizedKnown || cursor.nextBlock > finalized ||
		finalized-cursor.nextBlock < e.config.BackfillSegment {
		return false, nil
	}
	created := false
	now := e.deps.Clock.Now()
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
		if cursor.status != "active" {
			return nil
		}
		previous, err := e.readPositionInTx(ctx, tx)
		if err != nil {
			return err
		}
		finalizedKnown := previous.finalizedKnown
		finalized := previous.finalized.Number
		var headTime *time.Time
		if previous.headKnown {
			value := previous.headTime
			headTime = &value
		}
		if observation != nil {
			finalizedKnown = true
			finalized = observation.Finalized.Number
			value := observation.Head.Time
			headTime = &value
		}
		if !finalizedKnown || cursor.nextBlock > finalized {
			return nil
		}
		if finalized-cursor.nextBlock < e.config.BackfillSegment {
			return nil
		}
		if finalized == ^uint64(0) {
			return core.Errorf(core.KindInvalidRequest, "ingest.backlog.split", "finalized height cannot be advanced")
		}

		if observation != nil {
			if err := e.deps.Window.SetPosition(ctx, tx, core.PositionUpdate{
				ChainID:    e.chain,
				ObservedAt: observation.ObservedAt,
				Head:       observation.Head,
				Safe:       observation.Safe,
				Finalized:  observation.Finalized,
			}); err != nil {
				return err
			}
			advance := chainAdvance(e.chain, *observation, previous)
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
		}
		if err := e.createBackfillSegments(
			ctx, tx, cursor.nextBlock, finalized, filter, headTime,
			"backlog", now,
		); err != nil {
			return err
		}
		next := finalized + 1
		result, err := tx.Exec(ctx, `UPDATE ingest_cursors
SET next_block = $3, updated_at = $4
WHERE chain_id = $1 AND stream = $2`, e.chain, "live", next, now)
		if err != nil {
			return store.Classify(err)
		}
		if result.RowsAffected() != 1 {
			return core.Errorf(core.KindUnknown, "ingest.backlog.split", "live cursor disappeared")
		}
		statusHead := previous.head.Number
		if observation != nil {
			statusHead = observation.Head.Number
		}
		status, reason := e.statusFor(statusHead, next, false)
		if !previous.known || previous.status != status || previous.statusReason != reason {
			if err := e.deps.Window.SetStatus(ctx, tx, e.chain, status, reason, now); err != nil {
				return err
			}
		}
		created = true
		return nil
	})
	return created, err
}

// RequestHistory creates finalized-history streams for a range that ingestion
// has not read or scheduled with the current filter. The caller must hold the
// chain's ingestion lease; every stream uses the live cursor's current filter.
func (e *Engine) RequestHistory(ctx context.Context, lease core.Lease, blockRange core.BlockRange) error {
	if blockRange.To < blockRange.From {
		return core.Errorf(core.KindInvalidRequest, "ingest.history", "invalid block range %s", blockRange)
	}
	now := e.deps.Clock.Now()
	err := store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		live, err := e.lockCursor(ctx, tx)
		if err != nil {
			return err
		}
		position, err := e.readPositionInTx(ctx, tx)
		if err != nil {
			return err
		}
		if !position.finalizedKnown || blockRange.To > position.finalized.Number {
			return core.Errorf(core.KindInvalidRequest, "ingest.history",
				"range %s is above the recorded finalized block", blockRange)
		}
		if blockRange.To >= live.fromBlock {
			return core.Errorf(core.KindInvalidRequest, "ingest.history", "range %s is already covered", blockRange)
		}
		var overlaps bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM ingest_cursors
    WHERE chain_id = $1 AND kind = 'backfill'
      AND from_block <= $3 AND to_block >= $2
      AND filter_hash = $4
)`, e.chain, blockRange.From, blockRange.To, live.filterHash.Bytes()).Scan(&overlaps); err != nil {
			return store.Classify(err)
		}
		if overlaps {
			return core.Errorf(core.KindInvalidRequest, "ingest.history", "range %s is already covered", blockRange)
		}
		var headTime *time.Time
		if position.headKnown {
			value := position.headTime
			headTime = &value
		}
		return e.createBackfillSegments(
			ctx, tx, blockRange.From, blockRange.To, live.filter, headTime,
			"history", now,
		)
	})
	if err == nil {
		e.notifyBackfills()
	}
	return err
}
