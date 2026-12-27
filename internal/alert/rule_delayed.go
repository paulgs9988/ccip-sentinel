package alert

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

type delayedRule struct{ ruleBase }

type delayedCandidate struct {
	id              core.Hash
	version         core.MessageVersion
	state           core.MessageState
	reorged         bool
	sendObserved    bool
	sentAt          time.Time
	ready           bool
	readyHeadTime   time.Time
	readyObservedAt time.Time
	readyWitnessed  bool
	committedAt     time.Time
}

const (
	delayedCandidatesQuery = `
SELECT message_id, version, state, reorged, send_chain_id IS NOT NULL, sent_at,
       source_ready, source_ready_head_time, source_ready_observed_at,
       source_ready_witnessed, committed_at
FROM messages
WHERE source_selector = $1::numeric AND dest_selector = $2::numeric
  AND source_ready AND state IN ('source_finalized', 'committed', 'failed')
  AND source_ready_head_time <= $3
  AND source_ready_observed_at <= $4
  AND sent_at >= $5
  AND source_ready_head_time >= $6
ORDER BY source_ready_head_time, message_id
LIMIT $7`
	delayedExpiredCandidatesQuery = `
SELECT message_id, version, state, reorged, send_chain_id IS NOT NULL, sent_at,
       source_ready, source_ready_head_time, source_ready_observed_at,
       source_ready_witnessed, committed_at
FROM messages
WHERE source_selector = $1::numeric AND dest_selector = $2::numeric
  AND source_ready AND state IN ('source_finalized', 'committed', 'failed')
  AND source_ready_head_time <= $3
  AND source_ready_observed_at <= $4
  AND sent_at >= $5
ORDER BY source_ready_head_time, message_id
LIMIT $6`
)

func (r *delayedRule) Evaluate(ctx context.Context, tx pgx.Tx, at time.Time) ([]Result, error) {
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
		thresholds := r.cfg.thresholds(item.source, item.dest)
		candidates, limitReached, err := r.candidates(ctx, tx, dest, thresholds, true, r.cfg.ScanLimit)
		if err != nil {
			return nil, err
		}
		findings := make([]delayedCandidate, 0, len(candidates))
		severity := core.SeverityWarning
		for _, candidate := range candidates {
			assessment := assessDelayed(candidate, dest.view, thresholds)
			if !assessment.Has(core.FlagDelayed) {
				continue
			}
			findings = append(findings, candidate)
			if assessment.Has(core.FlagStalled) {
				severity = core.SeverityCritical
			}
		}
		if len(findings) > 0 {
			ids := make([]core.Hash, 0, min(len(findings), r.cfg.EvidenceLimit))
			for _, finding := range findings[:min(len(findings), r.cfg.EvidenceLimit)] {
				ids = append(ids, finding.id)
			}
			countText := overdueCountText(len(findings), limitReached)
			incident := laneIncident(r.kind, item, severity, "Messages are overdue", countText,
				messageEvidence(len(findings), limitReached, findings[0].readyHeadTime, ids), at)
			results = append(results, Result{Key: item.key(), State: ResultFinding, Incident: incident})
			continue
		}
		if state := emptyMessageResultState(dest.view.CatchingUp, limitReached); state == ResultUnknown {
			results = append(results, Result{Key: item.key(), State: state})
			continue
		}
		result := Result{Key: item.key(), State: ResultClear}
		if _, wasOpen := open[item.key()]; wasOpen {
			older, _, err := r.candidates(ctx, tx, dest, thresholds, false, 1)
			if err != nil {
				return nil, err
			}
			for _, candidate := range older {
				if assessDelayed(candidate, dest.view, thresholds).Has(core.FlagDelayed) {
					result.Expired = true
					break
				}
			}
		}
		results = append(results, result)
	}
	return appendMissingOpen(results, open), nil
}

func overdueCountText(count int, lowerBound bool) string {
	if lowerBound {
		if count == 1 {
			return "at least 1 message is overdue"
		}
		return fmt.Sprintf("at least %d messages are overdue", count)
	}
	if count == 1 {
		return "1 message is overdue"
	}
	return fmt.Sprintf("%d messages are overdue", count)
}

func emptyMessageResultState(catchingUp, limitReached bool) ResultState {
	if catchingUp || limitReached {
		return ResultUnknown
	}
	return ResultClear
}

func (r *delayedRule) candidates(
	ctx context.Context,
	tx pgx.Tx,
	dest destination,
	thresholds core.LaneThresholds,
	withLookback bool,
	limit int,
) ([]delayedCandidate, bool, error) {
	query := delayedExpiredCandidatesQuery
	args := []any{
		dest.lane.source.String(), dest.lane.dest.String(),
		dest.view.SeenUntil.Add(-thresholds.DelayedAfter),
		dest.view.SeenAt.Add(-thresholds.DelayedAfter), dest.view.CoverageFrom,
	}
	if withLookback {
		query = delayedCandidatesQuery
		args = append(args, dest.view.SeenUntil.Add(-r.cfg.DelayedLookback), limit)
	} else {
		args = append(args, limit)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, false, store.Classify(err)
	}
	defer rows.Close()
	result := make([]delayedCandidate, 0, min(limit, 64))
	for rows.Next() {
		var (
			candidate delayedCandidate
			id        []byte
			committed *time.Time
		)
		if err := rows.Scan(&id, &candidate.version, &candidate.state, &candidate.reorged,
			&candidate.sendObserved, &candidate.sentAt, &candidate.ready,
			&candidate.readyHeadTime, &candidate.readyObservedAt,
			&candidate.readyWitnessed, &committed); err != nil {
			return nil, false, store.Classify(err)
		}
		candidate.id, err = scanHash(id)
		if err != nil {
			return nil, false, err
		}
		candidate.committedAt = valueTime(committed)
		result = append(result, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, false, store.Classify(err)
	}
	return result, len(result) == limit, nil
}

func assessDelayed(
	candidate delayedCandidate,
	view core.DestinationView,
	thresholds core.LaneThresholds,
) core.Assessment {
	return core.AssessMessage(core.AssessInput{
		Version: candidate.version, State: candidate.state, Reorged: candidate.reorged,
		SendObserved: candidate.sendObserved, SentAt: candidate.sentAt,
		Ready: candidate.ready, ReadyHeadTime: candidate.readyHeadTime,
		ReadyObservedAt: candidate.readyObservedAt, ReadyWitnessed: candidate.readyWitnessed,
		CommittedAt: candidate.committedAt, Destination: view, Thresholds: thresholds,
	})
}
