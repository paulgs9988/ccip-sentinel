package api

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type lanePair struct{ Source, Dest string }

const lanePairsQuery = `WITH pairs AS (
    SELECT source_selector, dest_selector FROM lanes
    UNION
    SELECT c.selector, lc.remote_selector FROM lane_contracts lc
      JOIN chains c ON c.chain_id = lc.chain_id WHERE lc.role = 'onramp'
    UNION
    SELECT lc.remote_selector, c.selector FROM lane_contracts lc
      JOIN chains c ON c.chain_id = lc.chain_id WHERE lc.role = 'offramp'
)
SELECT source_selector::text, dest_selector::text FROM pairs`

func (s *Server) listLanes(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r, "windowSeconds", "limit", "cursor"); err != nil {
		return queryResult{}, badRequest(err)
	}
	window, err := windowParameter(r)
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	limit, cursorValue, err := pageParameters(r)
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	filter := struct {
		Window int64 `json:"windowSeconds"`
	}{Window: window}
	digest, _ := digestFilters("lanes", filter)
	var cursorSource, cursorDest string
	if cursorValue != "" {
		key, decodeErr := decodeCursor(cursorValue, "lanes", digest)
		if decodeErr != nil {
			return queryResult{}, badRequest(decodeErr)
		}
		if _, err := parseSelector(key[0]); err != nil {
			return queryResult{}, badRequest(fmt.Errorf("malformed cursor"))
		}
		if _, err := parseSelector(key[1]); err != nil {
			return queryResult{}, badRequest(fmt.Errorf("malformed cursor"))
		}
		cursorSource, cursorDest = key[0], key[1]
	}
	views, err := s.loadDestinationViews(ctx, tx)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	chains, err := s.loadChains(ctx, tx)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	query := lanePairsQuery + ` WHERE true`
	args := []any{}
	if cursorSource != "" {
		args = append(args, cursorSource, cursorDest)
		query += ` AND (source_selector, dest_selector) > ($1::numeric, $2::numeric)`
	}
	args = append(args, limit+1)
	query += fmt.Sprintf(` ORDER BY source_selector, dest_selector LIMIT $%d`, len(args))
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	defer rows.Close()
	pairs := make([]lanePair, 0, limit+1)
	for rows.Next() {
		var pair lanePair
		if err := rows.Scan(&pair.Source, &pair.Dest); err != nil {
			return queryResult{}, internalError(err)
		}
		pairs = append(pairs, pair)
	}
	if err := rows.Err(); err != nil {
		return queryResult{}, internalError(err)
	}
	more := len(pairs) > limit
	if more {
		pairs = pairs[:limit]
	}
	end := s.clock.Now()
	start := end.Add(-time.Duration(window) * time.Second)
	items := make([]object, 0, len(pairs))
	for _, pair := range pairs {
		item, err := s.buildLane(ctx, tx, pair, window, start, end, chains, views)
		if err != nil {
			return queryResult{}, internalError(err)
		}
		items = append(items, item)
	}
	var next any
	if more {
		last := pairs[len(pairs)-1]
		next, err = encodeCursor("lanes", digest, last.Source, last.Dest)
		if err != nil {
			return queryResult{}, internalError(err)
		}
	}
	return queryResult{Status: http.StatusOK, Body: object{"items": items, "nextCursor": next}}, nil
}

func (s *Server) buildLane(ctx context.Context, tx pgx.Tx, pair lanePair, window int64,
	start, end time.Time, chains map[string]chainRecord, views map[string]destinationInfo,
) (object, error) {
	laneID := pair.Source + "-" + pair.Dest
	versions, err := loadLaneVersions(ctx, tx, pair)
	if err != nil {
		return nil, err
	}
	onRamps, err := loadRamps(ctx, tx, pair, "onramp")
	if err != nil {
		return nil, err
	}
	offRamps, err := loadRamps(ctx, tx, pair, "offramp")
	if err != nil {
		return nil, err
	}
	var messages, notExecuted, failed int64
	countsQuery, countsArgs := buildLaneStoredCountsQuery(pair, start, end)
	err = tx.QueryRow(ctx, countsQuery, countsArgs...).Scan(&messages, &notExecuted, &failed)
	if err != nil {
		return nil, err
	}
	flags, err := s.flagCountsLane(ctx, tx, pair, views[laneID], chains, start, &end)
	if err != nil {
		return nil, err
	}
	latency, err := laneLatencySummary(ctx, tx, pair, start, end)
	if err != nil {
		return nil, err
	}
	return object{"id": laneID, "source": chainReference(pair.Source, chains),
		"dest":       chainReference(pair.Dest, chains),
		"dataSource": laneDataSource(pair.Source, pair.Dest, chains), "versions": versions,
		"onRamps": onRamps, "offRamps": offRamps,
		"counts": object{"windowSeconds": window, "messages": messages,
			"notExecuted": notExecuted, "failed": failed,
			"delayed":  object{"count": flags.Delayed, "lowerBound": flags.LowerBound},
			"endToEnd": latency}}, nil
}

func buildLaneStoredCountsQuery(pair lanePair, start, end time.Time) (string, []any) {
	return `SELECT count(*)::bigint,
count(*) FILTER (WHERE state IN ('sent','source_finalized','committed','failed'))::bigint,
count(*) FILTER (WHERE state = 'failed')::bigint
FROM messages WHERE source_selector = $1::numeric AND dest_selector = $2::numeric
AND ordering_time >= $3 AND ordering_time < $4`, []any{pair.Source, pair.Dest, start, end}
}

const laneVersionsQuery = `SELECT DISTINCT ctr.family FROM lane_contracts lc
 JOIN contracts ctr ON ctr.chain_id = lc.chain_id AND ctr.address = lc.address
 JOIN chains c ON c.chain_id = lc.chain_id
 WHERE ctr.family IS NOT NULL AND ((lc.role = 'onramp' AND c.selector = $1::numeric AND lc.remote_selector = $2::numeric)
 OR (lc.role = 'offramp' AND lc.remote_selector = $1::numeric AND c.selector = $2::numeric))
 ORDER BY ctr.family`

func loadLaneVersions(ctx context.Context, tx pgx.Tx, pair lanePair) ([]string, error) {
	rows, err := tx.Query(ctx, laneVersionsQuery, pair.Source, pair.Dest)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	versions := make([]string, 0)
	for rows.Next() {
		var version string
		if err := rows.Scan(&version); err != nil {
			return nil, err
		}
		versions = append(versions, version)
	}
	return versions, rows.Err()
}

func loadRamps(ctx context.Context, tx pgx.Tx, pair lanePair, role string) ([]object, error) {
	query := `SELECT ctr.address, c.selector::text, ctr.type_and_version, ctr.family,
ctr.supported, ctr.unsupported_reason, lc.active, lc.confirmed, lc.watched,
lc.enabled, lc.fee_quoter_enabled, lc.cursed, lc.globally_cursed, lc.router_cursed,
lc.status_block_number, lc.status_checked_at, lc.status_error
FROM lane_contracts lc JOIN contracts ctr ON ctr.chain_id = lc.chain_id AND ctr.address = lc.address
JOIN chains c ON c.chain_id = lc.chain_id
WHERE lc.role = $1`
	if role == "onramp" {
		query += ` AND c.selector = $2::numeric AND lc.remote_selector = $3::numeric`
	} else {
		query += ` AND lc.remote_selector = $2::numeric AND c.selector = $3::numeric`
	}
	query += ` ORDER BY lc.active DESC, lc.confirmed DESC, ctr.address`
	rows, err := tx.Query(ctx, query, role, pair.Source, pair.Dest)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]object, 0)
	for rows.Next() {
		var (
			address                                                   []byte
			selector                                                  string
			typeVersion, family, unsupported, statusError             *string
			supported, active, confirmed, watched                     bool
			enabled, feeEnabled, cursed, globallyCursed, routerCursed *bool
			blockNumber                                               *int64
			checkedAt                                                 *time.Time
		)
		if err := rows.Scan(&address, &selector, &typeVersion, &family, &supported,
			&unsupported, &active, &confirmed, &watched, &enabled, &feeEnabled,
			&cursed, &globallyCursed, &routerCursed, &blockNumber, &checkedAt,
			&statusError); err != nil {
			return nil, err
		}
		item := object{"address": hexBytes(address), "chainSelector": selector,
			"typeAndVersion": typeVersion, "family": family, "supported": supported,
			"unsupportedReason": unsupported, "active": active, "confirmed": confirmed,
			"status": nil}
		if watched && active && confirmed && supported {
			enabledStatus := laneEnabled(role, enabled, feeEnabled)
			cursedStatus := laneCursed(cursed, globallyCursed, routerCursed)
			var unknown any
			if enabledStatus == "unknown" || cursedStatus == "unknown" {
				if statusError != nil {
					unknown = *statusError
				} else {
					unknown = "one or more lane gates have not been read"
				}
			}
			item["status"] = object{"provenance": core.Inferred, "rule": core.RuleLaneStatus,
				"gates": object{"enabled": enabled, "feeQuoterEnabled": feeEnabled,
					"cursed": cursed, "globallyCursed": globallyCursed, "routerCursed": routerCursed},
				"enabled": enabledStatus, "cursed": cursedStatus, "blockNumber": blockNumber,
				"checkedAt": nullableTimestamp(checkedAt), "unknownReason": unknown}
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func laneEnabled(role string, enabled, feeEnabled *bool) string {
	if enabled != nil && !*enabled || role == "onramp" && feeEnabled != nil && !*feeEnabled {
		return "disabled"
	}
	if enabled != nil && *enabled && (role == "offramp" || feeEnabled != nil && *feeEnabled) {
		return "enabled"
	}
	return "unknown"
}

func laneCursed(cursed, global, router *bool) string {
	if cursed != nil && *cursed || global != nil && *global || router != nil && *router {
		return "cursed"
	}
	if cursed != nil && !*cursed && global != nil && !*global && router != nil && !*router {
		return "not_cursed"
	}
	return "unknown"
}

func laneLatencySummary(ctx context.Context, tx pgx.Tx, pair lanePair, start, end time.Time) (any, error) {
	var p50, p95 *int64
	query, args := buildLaneLatencyQuery(pair, start, end)
	err := tx.QueryRow(ctx, query, args...).Scan(&p50, &p95)
	if err != nil {
		return nil, err
	}
	if p50 == nil {
		return nil, nil
	}
	return object{"p50": *p50, "p95": *p95}, nil
}

func buildLaneLatencyQuery(pair lanePair, start, end time.Time) (string, []any) {
	return `SELECT
percentile_disc(0.5) WITHIN GROUP (ORDER BY GREATEST(floor(extract(epoch FROM (exec_time - sent_at))), 0)::bigint),
percentile_disc(0.95) WITHIN GROUP (ORDER BY GREATEST(floor(extract(epoch FROM (exec_time - sent_at))), 0)::bigint)
FROM messages WHERE source_selector = $1::numeric AND dest_selector = $2::numeric
AND state = 'executed' AND sent_at IS NOT NULL AND exec_time >= $3 AND exec_time < $4`,
		[]any{pair.Source, pair.Dest, start, end}
}

type laneFlagCounts struct {
	Delayed    int64
	Stalled    int64
	LowerBound bool
}

const overviewStateCountsQuery = `SELECT requested.state,
 (SELECT count(*)::bigint FROM messages m WHERE m.state = requested.state)
FROM unnest($1::text[]) requested(state)`

func (s *Server) flagCountsLane(ctx context.Context, tx pgx.Tx, pair lanePair, info destinationInfo,
	chains map[string]chainRecord, start time.Time, end *time.Time,
) (laneFlagCounts, error) {
	view := info.View
	unknown := !view.Indexed || view.Status != core.ChainLive || view.SeenUntil.IsZero() ||
		view.SeenAt.IsZero() || view.Incomplete || view.LiveFrom.IsZero() || view.CoverageFrom.IsZero()
	if unknown {
		return laneFlagCounts{LowerBound: true}, nil
	}
	thresholds := s.config.thresholds(pair.Source + "-" + pair.Dest)
	query, args := buildLaneFlagCandidateQuery(pair, view, thresholds, s.config.DelayedLookback,
		start, end, s.config.FlagScanLimit)
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return laneFlagCounts{}, err
	}
	defer rows.Close()
	counts := laneFlagCounts{LowerBound: view.CatchingUp}
	examined := 0
	views := map[string]destinationInfo{pair.Source + "-" + pair.Dest: info}
	for rows.Next() {
		record, err := scanMessage(rows)
		if err != nil {
			return laneFlagCounts{}, err
		}
		examined++
		_, assessment, err := s.messageSummary(record, chains, views)
		if err != nil {
			return laneFlagCounts{}, err
		}
		if assessment.Has(core.FlagDelayed) {
			counts.Delayed++
		}
		if assessment.Has(core.FlagStalled) {
			counts.Stalled++
		}
	}
	if err := rows.Err(); err != nil {
		return laneFlagCounts{}, err
	}
	if examined >= s.config.FlagScanLimit {
		counts.LowerBound = true
	}
	return counts, nil
}

func buildLaneFlagCandidateQuery(pair lanePair, view core.DestinationView, thresholds core.LaneThresholds,
	delayedLookback time.Duration, start time.Time, end *time.Time, limit int,
) (string, []any) {
	query := messageSelect + ` WHERE m.source_selector = $1::numeric AND m.dest_selector = $2::numeric
AND m.source_ready AND m.state IN ('source_finalized','committed','failed')
AND m.source_ready_head_time <= $3 AND m.source_ready_observed_at <= $4
AND m.source_ready_head_time >= $5 AND m.sent_at >= $6`
	args := []any{pair.Source, pair.Dest, view.SeenUntil.Add(-thresholds.DelayedAfter),
		view.SeenAt.Add(-thresholds.DelayedAfter), view.SeenUntil.Add(-delayedLookback), view.CoverageFrom}
	if !start.IsZero() {
		args = append(args, start)
		query += fmt.Sprintf(` AND m.ordering_time >= $%d`, len(args))
	}
	if end != nil {
		args = append(args, *end)
		query += fmt.Sprintf(` AND m.ordering_time < $%d`, len(args))
	}
	args = append(args, limit)
	query += fmt.Sprintf(` ORDER BY m.source_ready_head_time, m.message_id LIMIT $%d`, len(args))
	return query, args
}

func (s *Server) getStatsOverview(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r); err != nil {
		return queryResult{}, badRequest(err)
	}
	views, err := s.loadDestinationViews(ctx, tx)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	chains, err := s.loadChains(ctx, tx)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	states := object{"sent": int64(0), "source_finalized": int64(0), "committed": int64(0),
		"failed": int64(0), "executed": int64(0), "orphaned": int64(0)}
	rows, err := tx.Query(ctx, overviewStateCountsQuery, messageStates)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	for rows.Next() {
		var state string
		var count int64
		if err := rows.Scan(&state, &count); err != nil {
			rows.Close()
			return queryResult{}, internalError(err)
		}
		states[state] = count
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return queryResult{}, internalError(err)
	}
	rows.Close()
	notExecuted := states["sent"].(int64) + states["source_finalized"].(int64) +
		states["committed"].(int64) + states["failed"].(int64)
	pairs, err := loadLanePairs(ctx, tx)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	delayedTotal, stalledTotal := int64(0), int64(0)
	delayedLower, stalledLower := false, false
	zero := time.Time{}
	for _, pair := range pairs {
		info := views[pair.Source+"-"+pair.Dest]
		flags, err := s.flagCountsLane(ctx, tx, pair, info, chains, zero, nil)
		if err != nil {
			return queryResult{}, internalError(err)
		}
		delayedTotal += flags.Delayed
		stalledTotal += flags.Stalled
		delayedLower = delayedLower || flags.LowerBound
		stalledLower = stalledLower || flags.LowerBound
	}
	incidentCounts := object{"info": int64(0), "warning": int64(0), "critical": int64(0)}
	rows, err = tx.Query(ctx, `SELECT severity, count(*)::bigint FROM incidents WHERE status = 'open' GROUP BY severity`)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	for rows.Next() {
		var name string
		var count int64
		if err := rows.Scan(&name, &count); err != nil {
			rows.Close()
			return queryResult{}, internalError(err)
		}
		incidentCounts[name] = count
	}
	rows.Close()
	chainCounts := object{"syncing": int64(0), "live": int64(0), "degraded": int64(0),
		"halted": int64(0), "unknown": int64(0)}
	rows, err = tx.Query(ctx, `SELECT COALESCE(cs.status, 'unknown'), count(*)::bigint
FROM chains c LEFT JOIN chain_state cs ON cs.chain_id = c.chain_id GROUP BY COALESCE(cs.status, 'unknown')`)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	for rows.Next() {
		var name string
		var count int64
		if err := rows.Scan(&name, &count); err != nil {
			rows.Close()
			return queryResult{}, internalError(err)
		}
		chainCounts[name] = count
	}
	rows.Close()
	return queryResult{Status: http.StatusOK, Body: object{"dataMode": s.config.DataMode,
		"messagesByState": states, "notExecuted": notExecuted,
		"delayed":       object{"count": delayedTotal, "lowerBound": delayedLower},
		"stalled":       object{"count": stalledTotal, "lowerBound": stalledLower},
		"openIncidents": incidentCounts, "chains": chainCounts}}, nil
}

func loadLanePairs(ctx context.Context, tx pgx.Tx) ([]lanePair, error) {
	rows, err := tx.Query(ctx, lanePairsQuery+` ORDER BY source_selector, dest_selector`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	pairs := make([]lanePair, 0)
	for rows.Next() {
		var pair lanePair
		if err := rows.Scan(&pair.Source, &pair.Dest); err != nil {
			return nil, err
		}
		pairs = append(pairs, pair)
	}
	return pairs, rows.Err()
}

var latencyStages = []string{"end_to_end", "source_finality", "commit", "execution_after_ready"}
var histogramBounds = []int64{5, 10, 30, 60, 120, 300, 600, 900, 1200, 1800, 3600, 7200, 14400, 43200, 86400}

func (s *Server) getStatsLatency(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r, "sourceSelector", "destSelector", "stage", "windowSeconds"); err != nil {
		return queryResult{}, badRequest(err)
	}
	source, err := selectorParameter(r, "sourceSelector")
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	dest, err := selectorParameter(r, "destSelector")
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	if (source == nil) != (dest == nil) {
		return queryResult{}, badRequest(fmt.Errorf("sourceSelector and destSelector must be given together"))
	}
	stage, present, err := singleParameter(r, "stage")
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	if !present {
		stage = "end_to_end"
	}
	if !slices.Contains(latencyStages, stage) {
		return queryResult{}, badRequest(fmt.Errorf("malformed stage"))
	}
	window, err := windowParameter(r)
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	end := s.clock.Now()
	start := end.Add(-time.Duration(window) * time.Second)
	stats, err := latencyStats(ctx, tx, source, dest, stage, start, end)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	stats["dataMode"] = s.config.DataMode
	stats["stage"] = stage
	stats["windowSeconds"] = window
	if source == nil {
		stats["sourceSelector"], stats["destSelector"] = nil, nil
	} else {
		stats["sourceSelector"], stats["destSelector"] = source.String(), dest.String()
	}
	return queryResult{Status: http.StatusOK, Body: stats}, nil
}

func latencyStats(ctx context.Context, tx pgx.Tx, source, dest *core.ChainSelector, stage string,
	start, end time.Time,
) (object, error) {
	provenance := core.Observed
	var rule any
	if stage == "source_finality" || stage == "execution_after_ready" {
		provenance, rule = core.Inferred, core.RuleSourceReady
	}
	query, unwitnessedQuery, args := buildLatencyQueries(source, dest, stage, start, end)
	values := make([]any, 0, 20)
	count := int64(0)
	var p50, p90, p95, p99 *int64
	values = append(values, &count, &p50, &p90, &p95, &p99)
	buckets := make([]int64, len(histogramBounds))
	for i := range buckets {
		values = append(values, &buckets[i])
	}
	if err := tx.QueryRow(ctx, query, args...).Scan(values...); err != nil {
		return nil, err
	}
	unwitnessed := int64(0)
	if unwitnessedQuery != "" {
		if err := tx.QueryRow(ctx, unwitnessedQuery, args...).Scan(&unwitnessed); err != nil {
			return nil, err
		}
	}
	histogram := make([]object, 0, len(histogramBounds))
	for i, bound := range histogramBounds {
		histogram = append(histogram, object{"leSeconds": bound, "count": buckets[i]})
	}
	return object{"provenance": provenance, "rule": rule, "count": count,
		"unwitnessedExcluded": unwitnessed,
		"percentiles":         object{"p50": p50, "p90": p90, "p95": p95, "p99": p99},
		"histogram":           histogram}, nil
}

func buildLatencyQueries(source, dest *core.ChainSelector, stage string, start, end time.Time) (string, string, []any) {
	condition, anchor, sample := "", "", ""
	switch stage {
	case "end_to_end":
		condition, anchor = `m.state = 'executed' AND m.sent_at IS NOT NULL`, "m.exec_time"
		sample = `GREATEST(floor(extract(epoch FROM (m.exec_time - m.sent_at))), 0)::bigint`
	case "source_finality":
		condition, anchor = `m.source_ready AND m.source_ready_witnessed = true AND m.sent_at IS NOT NULL`, "m.source_ready_head_time"
		sample = `GREATEST(floor(extract(epoch FROM (m.source_ready_head_time - m.sent_at))), 0)::bigint`
	case "commit":
		condition, anchor = `m.committed_at IS NOT NULL AND m.sent_at IS NOT NULL`, "m.committed_at"
		sample = `GREATEST(floor(extract(epoch FROM (m.committed_at - m.sent_at))), 0)::bigint`
	case "execution_after_ready":
		condition, anchor = `m.state = 'executed' AND m.source_ready AND m.source_ready_witnessed = true`, "m.exec_time"
		sample = `GREATEST(floor(extract(epoch FROM (m.exec_time - m.source_ready_head_time))), 0)::bigint`
	}
	pairsWhere := ""
	args := []any{start, end}
	if source != nil {
		args = append(args, source.String(), dest.String())
		pairsWhere = ` WHERE source_selector = $3::numeric AND dest_selector = $4::numeric`
	}
	query := `WITH lane_pairs AS (SELECT source_selector, dest_selector FROM lanes` + pairsWhere + `),
samples AS (
 SELECT value FROM lane_pairs lp CROSS JOIN LATERAL (
   SELECT ` + sample + ` AS value FROM messages m
    WHERE m.source_selector = lp.source_selector AND m.dest_selector = lp.dest_selector
      AND ` + condition + ` AND ` + anchor + ` >= $1 AND ` + anchor + ` < $2
 ) s
)
SELECT count(*)::bigint,
percentile_disc(0.5) WITHIN GROUP (ORDER BY value),
percentile_disc(0.9) WITHIN GROUP (ORDER BY value),
percentile_disc(0.95) WITHIN GROUP (ORDER BY value),
percentile_disc(0.99) WITHIN GROUP (ORDER BY value)`
	for _, bound := range histogramBounds {
		query += fmt.Sprintf(`, count(*) FILTER (WHERE value <= %d)::bigint`, bound)
	}
	query += ` FROM samples`
	unwitnessedQuery := ""
	if stage == "source_finality" || stage == "execution_after_ready" {
		unwitnessedCondition := `m.source_ready AND m.source_ready_witnessed = false`
		unwitnessedAnchor := "m.source_ready_head_time"
		if stage == "execution_after_ready" {
			unwitnessedCondition += ` AND m.state = 'executed'`
			unwitnessedAnchor = "m.exec_time"
		}
		unwitnessedQuery = `WITH lane_pairs AS (SELECT source_selector, dest_selector FROM lanes` + pairsWhere + `)
SELECT COALESCE(sum(found),0)::bigint FROM lane_pairs lp CROSS JOIN LATERAL (
 SELECT count(*)::bigint AS found FROM messages m
 WHERE m.source_selector = lp.source_selector AND m.dest_selector = lp.dest_selector
 AND ` + unwitnessedCondition + ` AND ` + unwitnessedAnchor + ` >= $1 AND ` + unwitnessedAnchor + ` < $2
) counts`
	}
	return query, unwitnessedQuery, args
}
