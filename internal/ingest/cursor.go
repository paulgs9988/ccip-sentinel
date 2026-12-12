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
	filterJSON, err := json.Marshal(filter)
	if err != nil {
		return core.E(core.KindInvalidRequest, "ingest.filter.backfill", err)
	}
	var createdHeadTime pgtype.Timestamptz
	if err := tx.QueryRow(ctx, `SELECT head_time FROM chain_state WHERE chain_id = $1`, e.chain).Scan(&createdHeadTime); err != nil &&
		!errors.Is(err, pgx.ErrNoRows) {
		return store.Classify(err)
	}
	var headTime any
	if createdHeadTime.Valid {
		headTime = createdHeadTime.Time
	}
	last := live.nextBlock - 1
	for first := live.fromBlock; first <= last; {
		segmentLast := last
		if e.config.BackfillSegment-1 <= ^uint64(0)-first {
			segmentLast = min(last, first+e.config.BackfillSegment-1)
		}
		stream := fmt.Sprintf("backfill/%x/%d/%d-%d", filter.Fingerprint(), live.nextBlock, first, segmentLast)
		_, err := tx.Exec(ctx, `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
created_head_time, to_block, next_block, status, halt_kind, status_reason, created_at, updated_at
) VALUES ($1, $2, 'backfill', $3, $4, $5, NULL, $6, $7, $5, 'active', NULL, NULL, $8, $8)
ON CONFLICT (chain_id, stream) DO NOTHING`,
			e.chain, stream, filter.Fingerprint().Bytes(), filterJSON, first, headTime, segmentLast, createdAt)
		if err != nil {
			return store.Classify(err)
		}
		if segmentLast == last || segmentLast == ^uint64(0) {
			break
		}
		first = segmentLast + 1
	}
	return nil
}
