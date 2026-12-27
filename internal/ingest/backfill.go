package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

const backfillSourceLabel = "backfill"

type backfillCursor struct {
	stream       string
	filterHash   core.Hash
	filter       core.LogFilter
	fromBlock    uint64
	toBlock      uint64
	nextBlock    uint64
	status       string
	haltKind     string
	statusReason string
	updatedAt    time.Time
}

type backfillClaims struct {
	mu           sync.Mutex
	streams      map[string]struct{}
	nextEligible map[string]time.Time
}

func newBackfillClaims() *backfillClaims {
	return &backfillClaims{
		streams:      make(map[string]struct{}),
		nextEligible: make(map[string]time.Time),
	}
}

func (c *backfillClaims) claim(stream string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.streams[stream]; exists {
		return false
	}
	c.streams[stream] = struct{}{}
	return true
}

func (c *backfillClaims) release(stream string) {
	c.mu.Lock()
	delete(c.streams, stream)
	c.mu.Unlock()
}

func (c *backfillClaims) deferUntil(stream string, eligibleAt time.Time) {
	c.mu.Lock()
	if eligibleAt.After(c.nextEligible[stream]) {
		c.nextEligible[stream] = eligibleAt
	}
	c.mu.Unlock()
}

func (c *backfillClaims) retryDelay(stream string, now time.Time) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	eligibleAt := c.nextEligible[stream]
	if !eligibleAt.After(now) {
		delete(c.nextEligible, stream)
		return 0
	}
	return eligibleAt.Sub(now)
}

func (c *backfillClaims) clearRetryDelay(stream string) {
	c.mu.Lock()
	delete(c.nextEligible, stream)
	c.mu.Unlock()
}

type deferredBackfillError struct {
	stream     string
	eligibleAt time.Time
	err        error
}

func (e *deferredBackfillError) Error() string { return e.err.Error() }
func (e *deferredBackfillError) Unwrap() error { return e.err }

func (e *Engine) runBackfillWorker(
	ctx context.Context,
	lease core.Lease,
	claims *backfillClaims,
) error {
	claimAttempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cursor, found, retryAfter, err := e.claimBackfill(ctx, claims)
		if err != nil {
			if terminalRunError(ctx, err) {
				return err
			}
			if err := e.sleepRetry(ctx, claimAttempt); err != nil {
				return err
			}
			claimAttempt++
			continue
		}
		claimAttempt = 0
		if !found {
			if err := e.waitForBackfill(ctx, retryAfter); err != nil {
				return err
			}
			continue
		}
		err = e.runBackfillStream(ctx, lease, cursor)
		var deferred *deferredBackfillError
		if errors.As(err, &deferred) {
			// This deadline belongs to this run. After a restart the database is
			// authoritative, so one immediate attempt is possible when refreshing
			// the halt failed; subsequent attempts in the new run are paced again.
			claims.deferUntil(deferred.stream, deferred.eligibleAt)
		}
		claims.release(cursor.stream)
		e.notifyBackfills()
		if deferred != nil {
			slog.Warn("halted backfill retry could not refresh its halt; deferring the stream",
				"chain", e.config.ChainName, "stream", deferred.stream, "error", deferred.err)
			continue
		}
		if err != nil {
			return err
		}
	}
}

func (e *Engine) claimBackfill(
	ctx context.Context,
	claims *backfillClaims,
) (backfillCursor, bool, time.Duration, error) {
	rows, err := e.pool.Query(ctx, `SELECT c.stream, c.filter_hash, c.filter, c.from_block, c.to_block,
c.next_block, c.status, COALESCE(c.halt_kind, ''), COALESCE(c.status_reason, ''), c.updated_at
FROM ingest_cursors c
JOIN chain_state s USING (chain_id)
WHERE c.chain_id = $1 AND c.kind = 'backfill' AND c.status <> 'complete'
  AND s.finalized_number IS NOT NULL AND c.next_block <= s.finalized_number
ORDER BY c.to_block DESC, c.from_block DESC, c.created_at DESC, c.stream DESC`, e.chain)
	if err != nil {
		return backfillCursor{}, false, 0, store.Classify(err)
	}
	defer rows.Close()
	now := e.deps.Clock.Now()
	var retryAfter time.Duration
	for rows.Next() {
		cursor, err := scanBackfillCursor(rows)
		if err != nil {
			return backfillCursor{}, false, 0, err
		}
		if cursor.status == "halted" {
			delay := max(
				cursor.updatedAt.Add(e.config.HaltedRetryInterval).Sub(now),
				claims.retryDelay(cursor.stream, now),
			)
			if delay > 0 {
				if retryAfter == 0 || delay < retryAfter {
					retryAfter = delay
				}
				continue
			}
		} else {
			claims.clearRetryDelay(cursor.stream)
		}
		if claims.claim(cursor.stream) {
			return cursor, true, 0, nil
		}
	}
	if err := rows.Err(); err != nil {
		return backfillCursor{}, false, 0, store.Classify(err)
	}
	return backfillCursor{}, false, retryAfter, nil
}

func scanBackfillCursor(row scanner) (backfillCursor, error) {
	var cursor backfillCursor
	var hashBytes, filterJSON []byte
	if err := row.Scan(
		&cursor.stream,
		&hashBytes,
		&filterJSON,
		&cursor.fromBlock,
		&cursor.toBlock,
		&cursor.nextBlock,
		&cursor.status,
		&cursor.haltKind,
		&cursor.statusReason,
		&cursor.updatedAt,
	); err != nil {
		return backfillCursor{}, store.Classify(err)
	}
	var err error
	cursor.filterHash, err = core.HashFromBytes(hashBytes)
	if err != nil {
		return backfillCursor{}, core.E(core.KindUnknown, "ingest.backfill.scan", err)
	}
	if err := json.Unmarshal(filterJSON, &cursor.filter); err != nil {
		return backfillCursor{}, core.E(core.KindUnknown, "ingest.backfill.scan", err)
	}
	cursor.filter = cursor.filter.Normalize()
	return cursor, nil
}

func (e *Engine) readBackfill(ctx context.Context, stream string) (backfillCursor, error) {
	return scanBackfillCursor(e.pool.QueryRow(ctx, `SELECT stream, filter_hash, filter, from_block, to_block,
next_block, status, COALESCE(halt_kind, ''), COALESCE(status_reason, ''), updated_at
FROM ingest_cursors WHERE chain_id = $1 AND stream = $2 AND kind = 'backfill'`, e.chain, stream))
}

func (e *Engine) lockBackfill(
	ctx context.Context,
	tx pgx.Tx,
	stream string,
) (backfillCursor, error) {
	return scanBackfillCursor(tx.QueryRow(ctx, `SELECT stream, filter_hash, filter, from_block, to_block,
next_block, status, COALESCE(halt_kind, ''), COALESCE(status_reason, ''), updated_at
FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2 AND kind = 'backfill'
FOR UPDATE`, e.chain, stream))
}

func (e *Engine) runBackfillStream(
	ctx context.Context,
	lease core.Lease,
	initial backfillCursor,
) error {
	span := spanState{span: e.config.InitialSpan}
	poison := poisonState{}
	retryAttempt := 0
	stream := initial.stream
	filterHash := initial.filterHash
	filter := initial.filter
	var client core.ChainClient
	var release func()
	dropPin := func() {
		if release != nil {
			release()
		}
		client = nil
		release = nil
	}
	defer dropPin()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cursor, err := e.readBackfill(ctx, stream)
		if err != nil {
			if terminalRunError(ctx, err) {
				return err
			}
			if err := e.sleepRetry(ctx, retryAttempt); err != nil {
				return err
			}
			retryAttempt++
			continue
		}
		if cursor.status == "complete" {
			return nil
		}
		if cursor.filterHash != filterHash {
			return ErrStaleFilter
		}
		cursor.filterHash = filterHash
		cursor.filter = filter
		allowHalted := cursor.status == "halted" && cursor.haltKind == "range_failed"
		if cursor.status != "active" && !allowHalted {
			return nil
		}
		position, err := e.readPosition(ctx)
		if err != nil {
			if err := e.sleepRetry(ctx, retryAttempt); err != nil {
				return err
			}
			retryAttempt++
			continue
		}
		if !position.finalizedKnown || cursor.nextBlock > position.finalized.Number {
			return nil
		}
		if client == nil {
			client, release, err = e.deps.Pinner.Pin(ctx)
			if err != nil {
				if err := e.sleepRetry(ctx, retryAttempt); err != nil {
					return err
				}
				retryAttempt++
				continue
			}
		}

		plannedSpan := span.current(e.deps.Clock.Now())
		to := min(cursor.toBlock, position.finalized.Number)
		to = rangeEnd(cursor.nextBlock, plannedSpan, to)
		blockRange := core.BlockRange{From: cursor.nextBlock, To: to}
		fetchStarted := e.deps.Clock.Now()
		work, fetchErr := e.fetchRange(ctx, client, cursor.filter, blockRange, nil, position)
		e.metrics.duration.WithLabelValues(e.config.ChainName, backfillSourceLabel, "fetch").Observe(
			e.deps.Clock.Now().Sub(fetchStarted).Seconds(),
		)
		if fetchErr != nil {
			outcome := core.KindOf(fetchErr).String()
			if errors.Is(fetchErr, errTooManyLogs) {
				outcome = "too_many_logs"
			}
			e.metrics.batches.WithLabelValues(e.config.ChainName, backfillSourceLabel, outcome).Inc()
			shrink := core.ShouldShrinkRange(fetchErr) || errors.Is(fetchErr, errTooManyLogs)
			if allowHalted {
				if haltErr := e.haltBackfill(ctx, lease, cursor, blockRange.From, fetchErr); haltErr != nil {
					if terminalRunError(ctx, haltErr) {
						return haltErr
					}
					return &deferredBackfillError{
						stream:     stream,
						eligibleAt: e.deps.Clock.Now().Add(e.config.HaltedRetryInterval),
						err:        errors.Join(fetchErr, haltErr),
					}
				}
				return nil
			}
			if shrink && blockRange.Len() > 1 {
				span.failed(blockRange.Len(), e.deps.Clock.Now(), e.config.SpanMemory)
				if err := e.sleepRetry(ctx, retryAttempt); err != nil {
					return err
				}
				retryAttempt++
				continue
			}
			kind := core.KindOf(fetchErr)
			if kind == core.KindUnsupported || kind == core.KindNotFound || kind == core.KindInconsistent ||
				(kind == core.KindRangeTooLarge && blockRange.Len() == 1) {
				dropPin()
			}
			if e.countsAgainstRange(failureRangeRead, fetchErr) &&
				poison.fail(blockRange.From) >= e.config.PoisonAttempts {
				if haltErr := e.haltBackfill(ctx, lease, cursor, blockRange.From, fetchErr); haltErr != nil {
					if terminalRunError(ctx, haltErr) {
						return haltErr
					}
				} else {
					poison.clear()
					return nil
				}
			}
			if err := e.sleepRetry(ctx, retryAttempt); err != nil {
				return err
			}
			retryAttempt++
			continue
		}

		writeStarted := e.deps.Clock.Now()
		err = e.writeBackfillRange(ctx, lease, cursor, work, allowHalted)
		e.metrics.duration.WithLabelValues(e.config.ChainName, backfillSourceLabel, "write").Observe(
			e.deps.Clock.Now().Sub(writeStarted).Seconds(),
		)
		if err != nil {
			e.metrics.batches.WithLabelValues(
				e.config.ChainName, backfillSourceLabel, core.KindOf(err).String(),
			).Inc()
			if errors.Is(err, errCycleRestart) {
				continue
			}
			if terminalRunError(ctx, err) {
				return err
			}
			if allowHalted {
				if haltErr := e.haltBackfill(ctx, lease, cursor, blockRange.From, err); haltErr != nil {
					if terminalRunError(ctx, haltErr) {
						return haltErr
					}
					return &deferredBackfillError{
						stream:     stream,
						eligibleAt: e.deps.Clock.Now().Add(e.config.HaltedRetryInterval),
						err:        errors.Join(err, haltErr),
					}
				}
				return nil
			}
			if store.IsStatementTimeout(err) && blockRange.Len() > 1 {
				span.failed(blockRange.Len(), e.deps.Clock.Now(), e.config.SpanMemory)
				if err := e.sleepRetry(ctx, retryAttempt); err != nil {
					return err
				}
				retryAttempt++
				continue
			}
			if e.countsAgainstRange(failureRangeWrite, err) &&
				poison.fail(blockRange.From) >= e.config.PoisonAttempts {
				if haltErr := e.haltBackfill(ctx, lease, cursor, blockRange.From, err); haltErr != nil {
					if terminalRunError(ctx, haltErr) {
						return haltErr
					}
				} else {
					poison.clear()
					return nil
				}
			}
			if err := e.sleepRetry(ctx, retryAttempt); err != nil {
				return err
			}
			retryAttempt++
			continue
		}

		e.metrics.batches.WithLabelValues(e.config.ChainName, backfillSourceLabel, "ok").Inc()
		e.metrics.logs.WithLabelValues(e.config.ChainName, backfillSourceLabel).Add(float64(len(work.logs)))
		span.succeeded(blockRange.Len(), e.config.MaxSpan, blockRange.Len() == plannedSpan, e.deps.Clock.Now())
		poison.clear()
		retryAttempt = 0
		if blockRange.To == cursor.toBlock {
			return nil
		}
		if blockRange.To == position.finalized.Number {
			return nil
		}
	}
}

func (e *Engine) writeBackfillRange(
	ctx context.Context,
	lease core.Lease,
	cursor backfillCursor,
	work rangeWork,
	allowHalted bool,
) error {
	now := e.deps.Clock.Now()
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		locked, err := e.lockBackfill(ctx, tx, cursor.stream)
		if err != nil {
			return err
		}
		if locked.filterHash != cursor.filterHash {
			return ErrStaleFilter
		}
		if locked.nextBlock != work.blockRange.From {
			return errCycleRestart
		}
		if locked.status != "active" &&
			(!allowHalted || locked.status != "halted" || locked.haltKind != "range_failed") {
			return errCycleRestart
		}
		if err := e.insertRawLogsFrom(ctx, tx, work.logs, core.SourceBackfill, work.readAt, false); err != nil {
			return err
		}
		position, err := scanRecordedPosition(tx.QueryRow(ctx, recordedPositionQuery, e.chain))
		if err != nil {
			return err
		}
		batch := &core.LogBatch{
			ChainID:         e.chain,
			Range:           work.blockRange,
			Logs:            work.logs,
			Source:          core.SourceBackfill,
			ObservedAt:      work.readAt,
			FinalizedKnown:  position.finalizedKnown,
			FinalizedNumber: position.finalized.Number,
			HeadTime:        position.headTime,
		}
		if err := e.deps.Sink.Project(ctx, tx, core.Change{
			ChainID: e.chain,
			At:      now,
			Batch:   batch,
		}); err != nil {
			return err
		}
		if _, err := e.deps.Incidents.Resolve(
			ctx, tx, core.IncidentChainHalted, backfillIncidentKey(e.chain, locked.stream),
			core.ResolutionCleared, now,
		); err != nil {
			return err
		}
		next := work.blockRange.To + 1
		status := "active"
		if next > locked.toBlock {
			status = "complete"
		}
		result, err := tx.Exec(ctx, `UPDATE ingest_cursors
SET next_block = $3, status = $4, halt_kind = NULL, status_reason = NULL, updated_at = $5
WHERE chain_id = $1 AND stream = $2`, e.chain, locked.stream, next, status, now)
		if err != nil {
			return store.Classify(err)
		}
		if result.RowsAffected() != 1 {
			return core.Errorf(core.KindUnknown, "ingest.backfill.write", "stream %q disappeared", locked.stream)
		}
		return nil
	})
}

func (e *Engine) haltBackfill(
	ctx context.Context,
	lease core.Lease,
	cursor backfillCursor,
	from uint64,
	cause error,
) error {
	now := e.deps.Clock.Now()
	reason := "range starting at " + fmt.Sprint(from) + " failed repeatedly: " + cause.Error()
	return store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		locked, err := e.lockBackfill(ctx, tx, cursor.stream)
		if err != nil {
			return err
		}
		if locked.filterHash != cursor.filterHash {
			return ErrStaleFilter
		}
		if locked.nextBlock != from {
			return errCycleRestart
		}
		if locked.status == "halted" && locked.haltKind == "range_failed" {
			_, err = tx.Exec(ctx, `UPDATE ingest_cursors
SET status_reason = $3, updated_at = $4
WHERE chain_id = $1 AND stream = $2`, e.chain, locked.stream, reason, now)
			if err != nil {
				return store.Classify(err)
			}
			return e.openBackfillHaltIncident(ctx, tx, locked, reason, now)
		}
		if locked.status != "active" {
			return errCycleRestart
		}
		_, err = tx.Exec(ctx, `UPDATE ingest_cursors
SET status = 'halted', halt_kind = 'range_failed', status_reason = $3, updated_at = $4
WHERE chain_id = $1 AND stream = $2`, e.chain, locked.stream, reason, now)
		if err != nil {
			return store.Classify(err)
		}
		return e.openBackfillHaltIncident(ctx, tx, locked, reason, now)
	})
}

func backfillIncidentKey(chain core.ChainID, stream string) string {
	return chain.String() + "/" + stream
}

func (e *Engine) openBackfillHaltIncident(
	ctx context.Context,
	tx pgx.Tx,
	cursor backfillCursor,
	reason string,
	at time.Time,
) error {
	summary := fmt.Sprintf(
		"backfill stream %q for range [%d,%d] halted: %s",
		cursor.stream, cursor.fromBlock, cursor.toBlock, reason,
	)
	_, _, err := e.deps.Incidents.Open(ctx, tx, core.Incident{
		Kind:       core.IncidentChainHalted,
		Key:        backfillIncidentKey(e.chain, cursor.stream),
		Severity:   core.SeverityWarning,
		Title:      fmt.Sprintf("Backfill stream %q halted", cursor.stream),
		Summary:    summary,
		Provenance: core.Observed,
		DataSource: e.config.DataSource,
		ChainID:    e.chain,
		Evidence: []core.Evidence{
			{Label: "stream", Value: cursor.stream},
			{Label: "range", Value: fmt.Sprintf("[%d,%d]", cursor.fromBlock, cursor.toBlock)},
			{Label: "reason", Value: reason},
		},
		At: at,
	})
	return err
}
