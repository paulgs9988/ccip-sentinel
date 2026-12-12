package alert

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

type failedRule struct{ ruleBase }

type failedCandidate struct {
	id     core.Hash
	execAt time.Time
}

const (
	failedCandidatesQuery = `
SELECT message_id, exec_time
FROM messages
WHERE source_selector = $1::numeric AND dest_selector = $2::numeric
  AND state = 'failed'
  AND exec_time <= $3
  AND exec_time > $4
  AND (version = '1.6' OR send_chain_id IS NOT NULL)
  AND exec_time >= $5
ORDER BY exec_time, message_id
LIMIT $6`
	failedExpiredCandidatesQuery = `
SELECT message_id, exec_time
FROM messages
WHERE source_selector = $1::numeric AND dest_selector = $2::numeric
  AND state = 'failed'
  AND exec_time <= $3
  AND exec_time > $4
  AND (version = '1.6' OR send_chain_id IS NOT NULL)
ORDER BY exec_time, message_id
LIMIT $5`
)

func (r *failedRule) Evaluate(ctx context.Context, tx pgx.Tx, at time.Time) ([]Result, error) {
	open, err := openKeys(ctx, tx, r.kind)
	if err != nil {
		return nil, err
	}
	lanes, err := loadLanes(ctx, tx)
	if err != nil {
		return nil, err
	}
	results := make([]Result, 0, len(lanes)+len(open))
	for _, item := range lanes {
		dest, err := loadDestination(ctx, tx, item)
		if err != nil {
			return nil, err
		}
		if messageRuleUnknown(dest.view) {
			results = append(results, Result{Key: item.key(), State: ResultUnknown})
			continue
		}
		candidates, limitReached, err := r.candidates(ctx, tx, dest, true, r.cfg.ScanLimit)
		if err != nil {
			return nil, err
		}
		if len(candidates) > 0 {
			ids := make([]core.Hash, 0, min(len(candidates), r.cfg.EvidenceLimit))
			for _, candidate := range candidates[:min(len(candidates), r.cfg.EvidenceLimit)] {
				ids = append(ids, candidate.id)
			}
			summary := fmt.Sprintf("%d execution attempts remain failed", len(candidates))
			if limitReached {
				summary = fmt.Sprintf("at least %d execution attempts remain failed", len(candidates))
			}
			incident := laneIncident(r.kind, item, core.SeverityWarning,
				"Execution attempts remain failed", summary,
				messageEvidence(len(candidates), limitReached, candidates[0].execAt, ids), at)
			results = append(results, Result{Key: item.key(), State: ResultFinding, Incident: incident})
			continue
		}
		if dest.view.CatchingUp || limitReached {
			results = append(results, Result{Key: item.key(), State: ResultUnknown})
			continue
		}
		result := Result{Key: item.key(), State: ResultClear}
		if _, wasOpen := open[item.key()]; wasOpen {
			older, _, err := r.candidates(ctx, tx, dest, false, 1)
			if err != nil {
				return nil, err
			}
			result.Expired = len(older) > 0
		}
		results = append(results, result)
	}
	return appendMissingOpen(results, open), nil
}

func (r *failedRule) candidates(
	ctx context.Context,
	tx pgx.Tx,
	dest destination,
	withLookback bool,
	limit int,
) ([]failedCandidate, bool, error) {
	query := failedExpiredCandidatesQuery
	args := []any{
		dest.lane.source.String(), dest.lane.dest.String(),
		dest.view.SeenUntil.Add(-r.cfg.FailedAfter), dest.view.CoverageFrom,
	}
	if withLookback {
		query = failedCandidatesQuery
		args = append(args, dest.view.SeenUntil.Add(-r.cfg.FailedLookback), limit)
	} else {
		args = append(args, limit)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, false, store.Classify(err)
	}
	defer rows.Close()
	result := make([]failedCandidate, 0, min(limit, 64))
	for rows.Next() {
		var candidate failedCandidate
		var id []byte
		if err := rows.Scan(&id, &candidate.execAt); err != nil {
			return nil, false, store.Classify(err)
		}
		candidate.id, err = scanHash(id)
		if err != nil {
			return nil, false, err
		}
		result = append(result, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, false, store.Classify(err)
	}
	return result, len(result) == limit, nil
}
