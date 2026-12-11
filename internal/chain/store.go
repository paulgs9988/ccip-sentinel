// Package chain stores the sparse block window and compares it with an
// upstream chain view.
package chain

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	dbstore "github.com/paulgs9988/ccip-sentinel/internal/store"
)

// Store is PostgreSQL-backed access to the sparse canonical block window and
// the last recorded position of each chain.
type Store struct {
	pool *pgxpool.Pool
}

var (
	_ core.BlockWindow       = (*Store)(nil)
	_ core.BlockWindowWriter = (*Store)(nil)
)

// NewStore constructs a block-window store and registers its committed-state
// collector. A registerer can contain only one Store collector; registering a
// second Store returns an error instead of retaining a collector for the first
// pool.
func NewStore(pool *pgxpool.Pool, reg prometheus.Registerer) (*Store, error) {
	if pool == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.store.new", "nil database pool")
	}
	if reg == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.store.new", "nil metrics registerer")
	}
	if err := registerStateCollector(reg, newStateCollector(pool)); err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// Tip returns the newest canonical header in a chain's sparse window.
func (s *Store) Tip(ctx context.Context, chain core.ChainID) (core.Header, bool, error) {
	row := s.pool.QueryRow(ctx, `SELECT number, hash, parent_hash, block_time
FROM blocks
WHERE chain_id = $1 AND canonical
ORDER BY number DESC
LIMIT 1`, chain)
	header, err := scanHeader(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return core.Header{}, false, nil
	}
	if err != nil {
		return core.Header{}, false, classifyStoreError(err)
	}
	return header, true, nil
}

// Descending returns canonical headers below a height, newest first.
func (s *Store) Descending(ctx context.Context, chain core.ChainID, below uint64, limit int) ([]core.Header, error) {
	if limit <= 0 {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.store.descending", "limit must be positive")
	}
	rows, err := s.pool.Query(ctx, `SELECT number, hash, parent_hash, block_time
FROM blocks
WHERE chain_id = $1 AND canonical AND number < $2
ORDER BY number DESC
LIMIT $3`, chain, below, limit)
	if err != nil {
		return nil, classifyStoreError(err)
	}
	defer rows.Close()

	var headers []core.Header
	for rows.Next() {
		header, scanErr := scanHeader(rows)
		if scanErr != nil {
			return nil, classifyStoreError(scanErr)
		}
		headers = append(headers, header)
	}
	if err := rows.Err(); err != nil {
		return nil, classifyStoreError(err)
	}
	return headers, nil
}

// Position returns the last position recorded for a chain.
func (s *Store) Position(ctx context.Context, chain core.ChainID) (core.ChainPosition, bool, error) {
	position, err := scanPosition(s.pool.QueryRow(ctx, positionQuery, chain))
	if errors.Is(err, pgx.ErrNoRows) {
		return core.ChainPosition{}, false, nil
	}
	if err != nil {
		return core.ChainPosition{}, false, classifyStoreError(err)
	}
	return position, true, nil
}

const positionQuery = `SELECT chain_id, status, COALESCE(status_reason, ''),
head_number, head_hash, head_time, head_observed_at,
safe_number, safe_hash,
finalized_number, finalized_hash, finalized_time, finalized_observed_at,
verified_number, updated_at
FROM chain_state WHERE chain_id = $1`

// Append adds canonical headers to the caller's transaction.
func (s *Store) Append(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	headers []core.Header,
	observedAt time.Time,
) error {
	if tx == nil {
		return core.Errorf(core.KindInvalidRequest, "chain.store.append", "nil transaction")
	}
	if len(headers) == 0 {
		return nil
	}
	previous := headers[0]
	for _, header := range headers[1:] {
		if header.Number <= previous.Number {
			return core.Errorf(core.KindInvalidRequest, "chain.store.append",
				"headers must have strictly increasing heights: %d then %d", previous.Number, header.Number)
		}
		if header.Hash == previous.Hash {
			return core.Errorf(core.KindInvalidRequest, "chain.store.append", "duplicate hash at heights %d and %d",
				previous.Number, header.Number)
		}
		if header.Number == previous.Number+1 && header.ParentHash != previous.Hash {
			return parentMismatch(previous, header)
		}
		previous = header
	}

	tip, found, err := tipInTx(ctx, tx, chain)
	if err != nil {
		return err
	}
	if found {
		if headers[0].Number <= tip.Number {
			return core.Errorf(core.KindInvalidRequest, "chain.store.append",
				"first header %d is not above stored tip %d", headers[0].Number, tip.Number)
		}
		if headers[0].Number == tip.Number+1 && headers[0].ParentHash != tip.Hash {
			return parentMismatch(tip, headers[0])
		}
	}

	batch := &pgx.Batch{}
	for _, header := range headers {
		batch.Queue(`INSERT INTO blocks (
chain_id, hash, number, parent_hash, block_time, canonical, observed_at, orphaned_at
) VALUES ($1, $2, $3, $4, $5, TRUE, $6, NULL)
ON CONFLICT (chain_id, hash) DO UPDATE SET
number = EXCLUDED.number,
parent_hash = EXCLUDED.parent_hash,
block_time = EXCLUDED.block_time,
canonical = TRUE,
observed_at = EXCLUDED.observed_at,
orphaned_at = NULL`, chain, header.Hash.Bytes(), header.Number, header.ParentHash.Bytes(), header.Time, observedAt)
	}
	results := tx.SendBatch(ctx, batch)
	for range headers {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return classifyStoreError(err)
		}
	}
	return classifyStoreError(results.Close())
}

// Orphan marks canonical blocks above a height non-canonical.
func (s *Store) Orphan(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	above uint64,
	at time.Time,
) ([]core.BlockRef, error) {
	if tx == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.store.orphan", "nil transaction")
	}
	rows, err := tx.Query(ctx, `WITH changed AS (
    UPDATE blocks
    SET canonical = FALSE, orphaned_at = $3
    WHERE chain_id = $1 AND canonical AND number > $2
    RETURNING number, hash
)
SELECT number, hash FROM changed ORDER BY number`, chain, above, at)
	if err != nil {
		return nil, classifyStoreError(err)
	}
	defer rows.Close()

	result := make([]core.BlockRef, 0)
	for rows.Next() {
		var number uint64
		var hashBytes []byte
		if err := rows.Scan(&number, &hashBytes); err != nil {
			return nil, classifyStoreError(err)
		}
		hash, err := core.HashFromBytes(hashBytes)
		if err != nil {
			return nil, corruptStore("chain.store.orphan", err)
		}
		result = append(result, core.BlockRef{Number: number, Hash: hash})
	}
	if err := rows.Err(); err != nil {
		return nil, classifyStoreError(err)
	}
	return result, nil
}

// Prune deletes block-window rows through a finalized height.
func (s *Store) Prune(ctx context.Context, tx pgx.Tx, chain core.ChainID, through uint64) (int64, error) {
	if tx == nil {
		return 0, core.Errorf(core.KindInvalidRequest, "chain.store.prune", "nil transaction")
	}
	tag, err := tx.Exec(ctx, `DELETE FROM blocks WHERE chain_id = $1 AND number <= $2`, chain, through)
	if err != nil {
		return 0, classifyStoreError(err)
	}
	return tag.RowsAffected(), nil
}

// SetPosition records one observation without permitting finalized history to
// move backwards or change identity.
func (s *Store) SetPosition(ctx context.Context, tx pgx.Tx, update core.PositionUpdate) error {
	if tx == nil {
		return core.Errorf(core.KindInvalidRequest, "chain.store.set_position", "nil transaction")
	}
	var oldNumber pgtype.Int8
	var oldHash []byte
	err := tx.QueryRow(ctx, `SELECT finalized_number, finalized_hash
FROM chain_state WHERE chain_id = $1 FOR UPDATE`, update.ChainID).Scan(&oldNumber, &oldHash)
	switch {
	case err == nil && oldNumber.Valid:
		oldFinalized, convErr := blockRefFromDB(oldNumber, oldHash)
		if convErr != nil {
			return corruptStore("chain.store.set_position", convErr)
		}
		if update.Finalized.Number < oldFinalized.Number {
			return core.Errorf(core.KindInvalidRequest, "chain.store.set_position",
				"finalized height moved backwards from %d to %d", oldFinalized.Number, update.Finalized.Number)
		}
		if update.Finalized.Number == oldFinalized.Number && update.Finalized.Hash != oldFinalized.Hash {
			return core.Errorf(core.KindInvalidRequest, "chain.store.set_position",
				"finalized hash changed at height %d", oldFinalized.Number)
		}
	case err == nil:
	case errors.Is(err, pgx.ErrNoRows):
	default:
		return classifyStoreError(err)
	}

	var safeNumber any
	var safeHash any
	if update.Safe != nil {
		safeNumber = update.Safe.Number
		safeHash = update.Safe.Hash.Bytes()
	}
	_, err = tx.Exec(ctx, `INSERT INTO chain_state (
chain_id, status, head_number, head_hash, head_time, head_observed_at,
safe_number, safe_hash,
finalized_number, finalized_hash, finalized_time, finalized_observed_at, updated_at
) VALUES ($1, 'unknown', $2, $3, $4, $5, $6, $7, $8, $9, $10, $5, $5)
ON CONFLICT (chain_id) DO UPDATE SET
head_number = EXCLUDED.head_number,
head_hash = EXCLUDED.head_hash,
head_time = EXCLUDED.head_time,
head_observed_at = EXCLUDED.head_observed_at,
safe_number = CASE
    WHEN EXCLUDED.safe_number IS NOT NULL THEN EXCLUDED.safe_number
    WHEN chain_state.safe_number IS NOT NULL AND chain_state.safe_number < EXCLUDED.finalized_number
        THEN EXCLUDED.finalized_number
    ELSE chain_state.safe_number
END,
safe_hash = CASE
    WHEN EXCLUDED.safe_hash IS NOT NULL THEN EXCLUDED.safe_hash
    WHEN chain_state.safe_number IS NOT NULL AND chain_state.safe_number < EXCLUDED.finalized_number
        THEN EXCLUDED.finalized_hash
    ELSE chain_state.safe_hash
END,
finalized_number = EXCLUDED.finalized_number,
finalized_hash = EXCLUDED.finalized_hash,
finalized_time = EXCLUDED.finalized_time,
finalized_observed_at = CASE
    WHEN chain_state.finalized_number = EXCLUDED.finalized_number
        AND chain_state.finalized_hash = EXCLUDED.finalized_hash
        THEN chain_state.finalized_observed_at
    ELSE EXCLUDED.finalized_observed_at
END,
updated_at = EXCLUDED.updated_at`,
		update.ChainID,
		update.Head.Number, update.Head.Hash.Bytes(), update.Head.Time, update.ObservedAt,
		safeNumber, safeHash,
		update.Finalized.Number, update.Finalized.Hash.Bytes(), update.Finalized.Time)
	return classifyStoreError(err)
}

// SetStatus records a chain's ingestion state, creating its state row when
// necessary.
func (s *Store) SetStatus(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	status core.ChainStatus,
	reason string,
	at time.Time,
) error {
	if tx == nil {
		return core.Errorf(core.KindInvalidRequest, "chain.store.set_status", "nil transaction")
	}
	if err := validateStatus(status); err != nil {
		return err
	}
	var storedReason any
	if reason != "" {
		storedReason = reason
	}
	_, err := tx.Exec(ctx, `INSERT INTO chain_state (chain_id, status, status_reason, updated_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (chain_id) DO UPDATE SET
status = EXCLUDED.status,
status_reason = EXCLUDED.status_reason,
updated_at = EXCLUDED.updated_at`, chain, status, storedReason, at)
	return classifyStoreError(err)
}

// SetVerified advances the monotonically increasing reconciliation height.
func (s *Store) SetVerified(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	through uint64,
	at time.Time,
) error {
	if tx == nil {
		return core.Errorf(core.KindInvalidRequest, "chain.store.set_verified", "nil transaction")
	}
	tag, err := tx.Exec(ctx, `UPDATE chain_state SET
verified_number = CASE
    WHEN verified_number IS NULL OR verified_number < $2 THEN $2
    ELSE verified_number
END,
updated_at = CASE
    WHEN verified_number IS NULL OR verified_number < $2 THEN $3
    ELSE updated_at
END
WHERE chain_id = $1 AND head_number IS NOT NULL`, chain, through, at)
	if err != nil {
		return classifyStoreError(err)
	}
	if tag.RowsAffected() == 0 {
		return core.Errorf(core.KindInvalidRequest, "chain.store.set_verified",
			"chain %s has no recorded position", chain)
	}
	return nil
}

// Rewind clears finality markers and lowers reconciliation progress.
func (s *Store) Rewind(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	to uint64,
	at time.Time,
) error {
	if tx == nil {
		return core.Errorf(core.KindInvalidRequest, "chain.store.rewind", "nil transaction")
	}
	_, err := tx.Exec(ctx, `UPDATE chain_state SET
safe_number = NULL,
safe_hash = NULL,
finalized_number = NULL,
finalized_hash = NULL,
finalized_time = NULL,
finalized_observed_at = NULL,
verified_number = CASE
    WHEN verified_number IS NOT NULL AND verified_number > $2 THEN $2
    ELSE verified_number
END,
updated_at = $3
WHERE chain_id = $1`, chain, to, at)
	return classifyStoreError(err)
}

func tipInTx(ctx context.Context, tx pgx.Tx, chain core.ChainID) (core.Header, bool, error) {
	header, err := scanHeader(tx.QueryRow(ctx, `SELECT number, hash, parent_hash, block_time
FROM blocks
WHERE chain_id = $1 AND canonical
ORDER BY number DESC
LIMIT 1`, chain))
	if errors.Is(err, pgx.ErrNoRows) {
		return core.Header{}, false, nil
	}
	if err != nil {
		return core.Header{}, false, classifyStoreError(err)
	}
	return header, true, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanHeader(row rowScanner) (core.Header, error) {
	var header core.Header
	var hashBytes, parentBytes []byte
	if err := row.Scan(&header.Number, &hashBytes, &parentBytes, &header.Time); err != nil {
		return core.Header{}, err
	}
	var err error
	header.Hash, err = core.HashFromBytes(hashBytes)
	if err != nil {
		return core.Header{}, corruptStore("chain.store.scan_header", fmt.Errorf("decode block hash: %w", err))
	}
	header.ParentHash, err = core.HashFromBytes(parentBytes)
	if err != nil {
		return core.Header{}, corruptStore("chain.store.scan_header", fmt.Errorf("decode parent hash: %w", err))
	}
	header.Time = header.Time.UTC()
	return header, nil
}

func scanPosition(row rowScanner) (core.ChainPosition, error) {
	var position core.ChainPosition
	var status string
	var headNumber, safeNumber, finalizedNumber, verifiedNumber pgtype.Int8
	var headHash, safeHash, finalizedHash []byte
	var headTime, headObservedAt, finalizedTime, finalizedObservedAt pgtype.Timestamptz
	err := row.Scan(
		&position.ChainID, &status, &position.StatusReason,
		&headNumber, &headHash, &headTime, &headObservedAt,
		&safeNumber, &safeHash,
		&finalizedNumber, &finalizedHash, &finalizedTime, &finalizedObservedAt,
		&verifiedNumber, &position.UpdatedAt,
	)
	if err != nil {
		return core.ChainPosition{}, err
	}
	position.Status = core.ChainStatus(status)
	if headNumber.Valid {
		ref, err := blockRefFromDB(headNumber, headHash)
		if err != nil {
			return core.ChainPosition{}, corruptStore("chain.store.scan_position", err)
		}
		position.HeadKnown = true
		position.Head = ref
		position.HeadTime = headTime.Time.UTC()
		position.HeadObservedAt = headObservedAt.Time.UTC()
	}
	if safeNumber.Valid {
		ref, err := blockRefFromDB(safeNumber, safeHash)
		if err != nil {
			return core.ChainPosition{}, corruptStore("chain.store.scan_position", err)
		}
		position.SafeKnown = true
		position.Safe = ref
	}
	if finalizedNumber.Valid {
		ref, err := blockRefFromDB(finalizedNumber, finalizedHash)
		if err != nil {
			return core.ChainPosition{}, corruptStore("chain.store.scan_position", err)
		}
		position.FinalizedKnown = true
		position.Finalized = ref
		position.FinalizedTime = finalizedTime.Time.UTC()
		position.FinalizedObservedAt = finalizedObservedAt.Time.UTC()
	}
	if verifiedNumber.Valid {
		position.VerifiedKnown = true
		position.Verified = uint64(verifiedNumber.Int64) // #nosec G115 -- the schema requires a non-negative BIGINT.
	}
	position.UpdatedAt = position.UpdatedAt.UTC()
	return position, nil
}

func blockRefFromDB(number pgtype.Int8, hashBytes []byte) (core.BlockRef, error) {
	hash, err := core.HashFromBytes(hashBytes)
	if err != nil {
		return core.BlockRef{}, err
	}
	return core.BlockRef{
		Number: uint64(number.Int64), // #nosec G115 -- the schema requires a non-negative BIGINT.
		Hash:   hash,
	}, nil
}

func parentMismatch(lower, upper core.Header) error {
	return core.Errorf(core.KindInconsistent, "chain.store.append",
		"block %d parent %s does not match block %d hash %s",
		upper.Number, upper.ParentHash, lower.Number, lower.Hash)
}

func validateStatus(status core.ChainStatus) error {
	switch status {
	case core.ChainSyncing, core.ChainLive, core.ChainDegraded, core.ChainHalted, core.ChainUnknown:
		return nil
	default:
		return core.Errorf(core.KindInvalidRequest, "chain.store.set_status", "invalid chain status %q", status)
	}
}

func corruptStore(op string, err error) error {
	return core.E(core.KindInconsistent, op, fmt.Errorf("invalid stored block-window data: %w", err))
}

func classifyStoreError(err error) error {
	if err == nil {
		return nil
	}
	var classified *core.Error
	if errors.As(err, &classified) {
		return err
	}
	return dbstore.Classify(err)
}
