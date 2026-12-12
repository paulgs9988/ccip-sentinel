package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func (s *Server) getMeta(_ context.Context, _ pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r); err != nil {
		return queryResult{}, badRequest(err)
	}
	return queryResult{Status: http.StatusOK, Body: object{
		"name":          "ccip-sentinel",
		"version":       s.config.Meta.Version,
		"schemaVersion": expectedSchemaVersion,
		"commit":        s.config.Meta.Commit,
		"builtAt":       timestamp(s.config.Meta.BuiltAt),
		"startedAt":     timestamp(s.config.Meta.StartedAt),
		"dataMode":      s.config.DataMode,
		"notice":        notice,
		"apiVersion":    "v1",
	}}, nil
}

const chainSelect = `SELECT c.chain_id, c.selector::text, c.name, c.display_name, c.family,
c.network_type, c.data_source, c.enabled, c.finality_mode, c.finality_depth,
c.finality_tag_offset, c.safe_tag, COALESCE(cs.status, 'unknown'), cs.status_reason,
cs.head_number, cs.head_hash, cs.head_time, cs.head_observed_at,
cs.safe_number, cs.safe_hash, cs.finalized_number, cs.finalized_hash,
cs.finalized_time, cs.finalized_observed_at, cs.verified_number,
live.next_block,
CASE WHEN live.next_block IS NULL THEN NULL
     ELSE GREATEST(COALESCE(cs.head_number, live.next_block - 1) - live.next_block + 1, 0)
END AS lag_blocks,
COALESCE(providers.healthy, 0), COALESCE(providers.total, 0), reorg.detected_at,
COALESCE(cs.updated_at, c.updated_at)
FROM chains c
LEFT JOIN chain_state cs ON cs.chain_id = c.chain_id
LEFT JOIN ingest_cursors live ON live.chain_id = c.chain_id AND live.kind = 'live'
LEFT JOIN LATERAL (
    SELECT count(*) FILTER (WHERE state = 'healthy')::bigint AS healthy, count(*)::bigint AS total
    FROM provider_status ps WHERE ps.chain_id = c.chain_id
) providers ON true
LEFT JOIN LATERAL (
    SELECT detected_at FROM reorgs r WHERE r.chain_id = c.chain_id
    ORDER BY detected_at DESC, id DESC LIMIT 1
) reorg ON true`

func (s *Server) listChains(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r); err != nil {
		return queryResult{}, badRequest(err)
	}
	rows, err := tx.Query(ctx, chainSelect+` ORDER BY c.selector`)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	defer rows.Close()
	items := make([]object, 0)
	for rows.Next() {
		item, scanErr := s.scanChain(rows)
		if scanErr != nil {
			return queryResult{}, internalError(scanErr)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return queryResult{}, internalError(err)
	}
	return queryResult{Status: http.StatusOK, Body: object{"items": items}}, nil
}

func (s *Server) getChain(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r); err != nil {
		return queryResult{}, badRequest(err)
	}
	selector, err := parseSelector(r.PathValue("chainSelector"))
	if err != nil {
		return queryResult{}, badRequest(fmt.Errorf("malformed chainSelector"))
	}
	row := tx.QueryRow(ctx, chainSelect+` WHERE c.selector = $1::numeric`, selector.String())
	item, err := s.scanChain(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return queryResult{}, notFound("no chain with this selector")
		}
		return queryResult{}, internalError(err)
	}
	return queryResult{Status: http.StatusOK, Body: item}, nil
}

type rowScanner interface{ Scan(...any) error }

func (s *Server) scanChain(row rowScanner) (object, error) {
	var (
		finalityDepth, tagOffset, providersHealthy, providersTotal   int64
		chainID                                                      core.ChainID
		selector, name, displayName, family, networkType, dataSource string
		finalityMode, status                                         string
		enabled, safeTag                                             bool
		statusReason                                                 *string
		headNumber, safeNumber, finalizedNumber, verifiedNumber      *int64
		headHash, safeHash, finalizedHash                            []byte
		headTime, headObservedAt, finalizedTime, finalizedObservedAt *time.Time
		nextBlock, lagBlocks                                         *int64
		lastReorgAt                                                  *time.Time
		updatedAt                                                    time.Time
	)
	err := row.Scan(&chainID, &selector, &name, &displayName, &family, &networkType,
		&dataSource, &enabled, &finalityMode, &finalityDepth, &tagOffset, &safeTag,
		&status, &statusReason, &headNumber, &headHash, &headTime, &headObservedAt,
		&safeNumber, &safeHash, &finalizedNumber, &finalizedHash, &finalizedTime,
		&finalizedObservedAt, &verifiedNumber, &nextBlock, &lagBlocks,
		&providersHealthy, &providersTotal, &lastReorgAt, &updatedAt)
	if err != nil {
		return nil, err
	}
	policy, ok := s.config.Policies[chainID]
	if !ok {
		return nil, fmt.Errorf("chain %d has no API policy configuration", chainID)
	}
	finality := object{
		"mode":                    finalityMode,
		"safeTag":                 safeTag,
		"source":                  policy.Source,
		"expectedFinalitySeconds": policy.ExpectedFinalitySeconds,
	}
	if finalityMode == "depth" {
		finality["depth"] = finalityDepth
	}
	if finalityMode == "tag" && tagOffset > 0 {
		finality["tagOffset"] = tagOffset
	}
	item := object{
		"chainId":          chainID,
		"selector":         selector,
		"name":             name,
		"displayName":      displayName,
		"family":           family,
		"networkType":      networkType,
		"dataSource":       dataSource,
		"enabled":          enabled,
		"finality":         finality,
		"status":           status,
		"ingest":           nil,
		"providersHealthy": providersHealthy,
		"providersTotal":   providersTotal,
		"updatedAt":        timestamp(updatedAt),
	}
	if statusReason != nil {
		item["statusReason"] = *statusReason
	}
	if headNumber != nil && len(headHash) == 32 && headTime != nil && headObservedAt != nil {
		item["head"] = object{"number": *headNumber, "hash": hexBytes(headHash),
			"timestamp": timestamp(*headTime), "observedAt": timestamp(*headObservedAt)}
	}
	if safeNumber != nil && len(safeHash) == 32 {
		item["safe"] = object{"number": *safeNumber, "hash": hexBytes(safeHash)}
	}
	if finalizedNumber != nil && len(finalizedHash) == 32 && finalizedTime != nil && finalizedObservedAt != nil {
		item["finalized"] = object{"number": *finalizedNumber, "hash": hexBytes(finalizedHash),
			"timestamp": timestamp(*finalizedTime), "observedAt": timestamp(*finalizedObservedAt)}
	}
	if verifiedNumber != nil {
		item["verifiedThrough"] = *verifiedNumber
	}
	if nextBlock != nil && lagBlocks != nil {
		item["ingest"] = object{"nextBlock": *nextBlock, "lagBlocks": *lagBlocks}
	}
	if lastReorgAt != nil {
		item["lastReorgAt"] = timestamp(*lastReorgAt)
	}
	return item, nil
}

func (s *Server) listProviders(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r, "chainSelector"); err != nil {
		return queryResult{}, badRequest(err)
	}
	selector, err := selectorParameter(r, "chainSelector")
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	query := `SELECT c.selector::text, c.chain_id, c.data_source, ps.name, ps.host, ps.state,
ps.circuit, ps.latency_p50_ms, ps.latency_p95_ms, ps.success_rate, ps.requests_per_minute,
ps.rate_limited, ps.consecutive_failures, ps.head_number, ps.head_lag_blocks,
ps.supports_finalized, ps.last_success_at, ps.last_error_kind, ps.last_error_message,
ps.last_error_at, ps.window_seconds, ps.updated_at
FROM provider_status ps JOIN chains c ON c.chain_id = ps.chain_id`
	args := []any{}
	if selector != nil {
		query += ` WHERE c.selector = $1::numeric`
		args = append(args, selector.String())
	}
	query += ` ORDER BY c.selector, ps.name`
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	defer rows.Close()
	items := make([]object, 0)
	for rows.Next() {
		var (
			chainSelector, dataSource, name, host, state, circuit string
			chainID, p50, p95, limited, failures, window          int64
			successRate, requestsPerMinute                        float64
			headNumber, headLag                                   *int64
			supportsFinalized                                     bool
			lastSuccess, lastErrorAt                              *time.Time
			updatedAt                                             time.Time
			lastErrorKind, lastErrorMessage                       *string
		)
		if err := rows.Scan(&chainSelector, &chainID, &dataSource, &name, &host, &state,
			&circuit, &p50, &p95, &successRate, &requestsPerMinute, &limited, &failures,
			&headNumber, &headLag, &supportsFinalized, &lastSuccess, &lastErrorKind,
			&lastErrorMessage, &lastErrorAt, &window, &updatedAt); err != nil {
			return queryResult{}, internalError(err)
		}
		item := object{
			"chainSelector":        chainSelector,
			"chainId":              chainID,
			"dataSource":           dataSource,
			"name":                 name,
			"host":                 host,
			"state":                state,
			"circuit":              circuit,
			"latencyMs":            object{"p50": p50, "p95": p95},
			"successRate":          successRate,
			"requestsPerMinute":    requestsPerMinute,
			"rateLimitedCount":     limited,
			"consecutiveFailures":  failures,
			"supportsFinalizedTag": supportsFinalized,
			"windowSeconds":        window,
			"updatedAt":            timestamp(updatedAt),
		}
		if headNumber != nil {
			item["headNumber"] = *headNumber
		}
		if headLag != nil {
			item["headLagBlocks"] = *headLag
		}
		if lastSuccess != nil {
			item["lastSuccessAt"] = timestamp(*lastSuccess)
		}
		if lastErrorKind != nil && lastErrorMessage != nil && lastErrorAt != nil {
			item["lastError"] = object{"kind": *lastErrorKind, "message": *lastErrorMessage, "at": timestamp(*lastErrorAt)}
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return queryResult{}, internalError(err)
	}
	return queryResult{Status: http.StatusOK, Body: object{"items": items}}, nil
}

func (s *Server) listSyncStreams(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r, "chainSelector"); err != nil {
		return queryResult{}, badRequest(err)
	}
	selector, err := selectorParameter(r, "chainSelector")
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	query := `SELECT c.selector::text, c.chain_id, c.data_source, ic.stream, ic.kind,
ic.from_block, ic.to_block, ic.next_block, ic.status, ic.halt_kind, ic.status_reason,
CASE WHEN ic.kind = 'backfill' THEN
  100.0 * (ic.next_block - ic.from_block) / (ic.to_block - ic.from_block + 1)
END AS percent,
CASE WHEN ic.kind = 'backfill' AND ic.next_block > ic.from_block AND ic.updated_at > ic.created_at
  THEN (ic.next_block - ic.from_block) / extract(epoch FROM (ic.updated_at - ic.created_at))
END AS rate,
ic.created_at, ic.updated_at
FROM ingest_cursors ic JOIN chains c ON c.chain_id = ic.chain_id`
	args := []any{}
	if selector != nil {
		query += ` WHERE c.selector = $1::numeric`
		args = append(args, selector.String())
	}
	query += ` ORDER BY c.selector, ic.kind DESC, ic.stream`
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	defer rows.Close()
	items := make([]object, 0)
	for rows.Next() {
		var (
			selector, dataSource, stream, kind, status string
			chainID, fromBlock, nextBlock              int64
			toBlock                                    *int64
			haltKind, statusReason                     *string
			percent, rate                              *float64
			createdAt, updatedAt                       time.Time
		)
		if err := rows.Scan(&selector, &chainID, &dataSource, &stream, &kind, &fromBlock,
			&toBlock, &nextBlock, &status, &haltKind, &statusReason, &percent, &rate,
			&createdAt, &updatedAt); err != nil {
			return queryResult{}, internalError(err)
		}
		var eta any
		if status == "active" && toBlock != nil && rate != nil && *rate > 0 {
			eta = float64(*toBlock-nextBlock+1) / *rate
		}
		items = append(items, object{
			"chainSelector": selector, "chainId": chainID, "dataSource": dataSource,
			"stream": stream, "kind": kind, "fromBlock": fromBlock, "toBlock": toBlock,
			"nextBlock": nextBlock, "status": status, "haltKind": haltKind,
			"statusReason": statusReason, "percent": percent, "blocksPerSecond": rate,
			"etaSeconds": eta, "createdAt": timestamp(createdAt), "updatedAt": timestamp(updatedAt),
		})
	}
	if err := rows.Err(); err != nil {
		return queryResult{}, internalError(err)
	}
	return queryResult{Status: http.StatusOK, Body: object{"items": items}}, nil
}

type timeIDFilters struct {
	ChainSelector string `json:"chainSelector,omitempty"`
	Status        string `json:"status,omitempty"`
	Severity      string `json:"severity,omitempty"`
	Kind          string `json:"kind,omitempty"`
}

func (s *Server) listReorgs(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r, "chainSelector", "limit", "cursor"); err != nil {
		return queryResult{}, badRequest(err)
	}
	selector, err := selectorParameter(r, "chainSelector")
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	limit, cursorValue, err := pageParameters(r)
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	filters := timeIDFilters{}
	if selector != nil {
		filters.ChainSelector = selector.String()
	}
	digest, _ := digestFilters("reorgs", filters)
	var cursorTime *time.Time
	var cursorID int64
	if cursorValue != "" {
		key, decodeErr := decodeCursor(cursorValue, "reorgs", digest)
		if decodeErr != nil {
			return queryResult{}, badRequest(decodeErr)
		}
		parsedTime, parseErr := parseTimestamp(key[0])
		parsedID, idErr := parseDecimalID(key[1])
		if parseErr != nil || idErr != nil {
			return queryResult{}, badRequest(fmt.Errorf("malformed cursor"))
		}
		cursorTime, cursorID = &parsedTime, parsedID
	}
	query := `SELECT r.id, c.selector::text, c.chain_id, c.data_source, r.detected_at,
r.depth, r.ancestor_number, r.ancestor_hash, r.old_tip_number, r.old_tip_hash,
r.new_head_number, r.new_head_hash, r.blocks_orphaned, r.logs_orphaned, r.beyond_finality
FROM reorgs r JOIN chains c ON c.chain_id = r.chain_id WHERE true`
	args := []any{}
	if selector != nil {
		args = append(args, selector.String())
		query += fmt.Sprintf(` AND c.selector = $%d::numeric`, len(args))
	}
	if cursorTime != nil {
		args = append(args, *cursorTime, cursorID)
		query += fmt.Sprintf(` AND (r.detected_at, r.id) < ($%d, $%d)`, len(args)-1, len(args))
	}
	args = append(args, limit+1)
	query += fmt.Sprintf(` ORDER BY r.detected_at DESC, r.id DESC LIMIT $%d`, len(args))
	rows, queryErr := tx.Query(ctx, query, args...)
	if queryErr != nil {
		return queryResult{}, internalError(queryErr)
	}
	defer rows.Close()
	items := make([]object, 0, limit)
	var lastTime time.Time
	var lastID int64
	more := false
	for rows.Next() {
		var (
			id, chainID, depth, oldNumber, newNumber, blocks, logs int64
			selector, source                                       string
			detected                                               time.Time
			ancestorNumber                                         *int64
			ancestorHash, oldHash, newHash                         []byte
			beyond                                                 bool
		)
		if err := rows.Scan(&id, &selector, &chainID, &source, &detected, &depth,
			&ancestorNumber, &ancestorHash, &oldNumber, &oldHash, &newNumber, &newHash,
			&blocks, &logs, &beyond); err != nil {
			return queryResult{}, internalError(err)
		}
		if len(items) == limit {
			more = true
			break
		}
		item := object{"id": strconv.FormatInt(id, 10), "chainSelector": selector,
			"chainId": chainID, "dataSource": source, "detectedAt": timestamp(detected),
			"depth": depth, "oldTip": object{"number": oldNumber, "hash": hexBytes(oldHash)},
			"newHead":        object{"number": newNumber, "hash": hexBytes(newHash)},
			"blocksOrphaned": blocks, "logsOrphaned": logs, "beyondFinality": beyond}
		if ancestorNumber != nil {
			item["ancestor"] = object{"number": *ancestorNumber, "hash": hexBytes(ancestorHash)}
		}
		items = append(items, item)
		lastTime, lastID = detected, id
	}
	if err := rows.Err(); err != nil {
		return queryResult{}, internalError(err)
	}
	var next any
	if more {
		next, err = encodeCursor("reorgs", digest, timestamp(lastTime), strconv.FormatInt(lastID, 10))
		if err != nil {
			return queryResult{}, internalError(err)
		}
	}
	return queryResult{Status: http.StatusOK, Body: object{"items": items, "nextCursor": next}}, nil
}

func (s *Server) listReconciliations(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r, "chainSelector", "limit", "cursor"); err != nil {
		return queryResult{}, badRequest(err)
	}
	selector, err := selectorParameter(r, "chainSelector")
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	limit, cursorValue, err := pageParameters(r)
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	filters := timeIDFilters{}
	if selector != nil {
		filters.ChainSelector = selector.String()
	}
	digest, _ := digestFilters("reconciliations", filters)
	var cursorTime *time.Time
	var cursorID int64
	if cursorValue != "" {
		key, decodeErr := decodeCursor(cursorValue, "reconciliations", digest)
		if decodeErr != nil {
			return queryResult{}, badRequest(decodeErr)
		}
		parsedTime, timeErr := parseTimestamp(key[0])
		parsedID, idErr := parseDecimalID(key[1])
		if timeErr != nil || idErr != nil {
			return queryResult{}, badRequest(fmt.Errorf("malformed cursor"))
		}
		cursorTime, cursorID = &parsedTime, parsedID
	}
	// There is intentionally no global reconciliation time index. Read a
	// bounded prefix of each chain's index, then merge those prefixes.
	query := `SELECT rr.id, c.selector::text, c.chain_id, c.data_source, rr.from_block,
rr.to_block, rr.checked_at, rr.logs_stored, rr.logs_refetched, rr.missing, rr.extra, rr.outcome
FROM chains c CROSS JOIN LATERAL (
 SELECT run.id, run.from_block, run.to_block, run.checked_at, run.logs_stored,
        run.logs_refetched, run.missing, run.extra, run.outcome
 FROM reconciliation_runs run
 WHERE run.chain_id = c.chain_id`
	args := []any{}
	if cursorTime != nil {
		args = append(args, *cursorTime, cursorID)
		query += fmt.Sprintf(` AND (run.checked_at, run.id) < ($%d, $%d)`, len(args)-1, len(args))
	}
	args = append(args, limit+1)
	perChainLimit := len(args)
	query += fmt.Sprintf(` ORDER BY run.checked_at DESC, run.id DESC LIMIT $%d
) rr`, perChainLimit)
	if selector != nil {
		args = append(args, selector.String())
		query += fmt.Sprintf(` WHERE c.selector = $%d::numeric`, len(args))
	}
	query += fmt.Sprintf(` ORDER BY rr.checked_at DESC, rr.id DESC LIMIT $%d`, perChainLimit)
	rows, queryErr := tx.Query(ctx, query, args...)
	if queryErr != nil {
		return queryResult{}, internalError(queryErr)
	}
	defer rows.Close()
	items := make([]object, 0, limit)
	var lastTime time.Time
	var lastID int64
	more := false
	for rows.Next() {
		var id, chainID, fromBlock, toBlock, stored, refetched, missing, extra int64
		var selector, source, outcome string
		var checked time.Time
		if err := rows.Scan(&id, &selector, &chainID, &source, &fromBlock, &toBlock,
			&checked, &stored, &refetched, &missing, &extra, &outcome); err != nil {
			return queryResult{}, internalError(err)
		}
		if len(items) == limit {
			more = true
			break
		}
		items = append(items, object{"id": strconv.FormatInt(id, 10), "chainSelector": selector,
			"chainId": chainID, "dataSource": source, "fromBlock": fromBlock, "toBlock": toBlock,
			"checkedAt": timestamp(checked), "logsStored": stored, "logsRefetched": refetched,
			"missing": missing, "extra": extra, "outcome": outcome})
		lastTime, lastID = checked, id
	}
	if err := rows.Err(); err != nil {
		return queryResult{}, internalError(err)
	}
	var next any
	if more {
		next, err = encodeCursor("reconciliations", digest, timestamp(lastTime), strconv.FormatInt(lastID, 10))
		if err != nil {
			return queryResult{}, internalError(err)
		}
	}
	return queryResult{Status: http.StatusOK, Body: object{"items": items, "nextCursor": next}}, nil
}

var incidentStatuses = []string{"open", "resolved"}
var severities = []string{"info", "warning", "critical"}

func (s *Server) listIncidents(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r, "status", "severity", "chainSelector", "kind", "limit", "cursor"); err != nil {
		return queryResult{}, badRequest(err)
	}
	status, _, err := singleParameter(r, "status")
	if err != nil || (status != "" && !contains(incidentStatuses, status)) {
		return queryResult{}, badRequest(fmt.Errorf("malformed status"))
	}
	severity, _, err := singleParameter(r, "severity")
	if err != nil || (severity != "" && !contains(severities, severity)) {
		return queryResult{}, badRequest(fmt.Errorf("malformed severity"))
	}
	kind, _, err := singleParameter(r, "kind")
	if err != nil || (kind != "" && !validIncidentKind(kind)) {
		return queryResult{}, badRequest(fmt.Errorf("malformed kind"))
	}
	selector, err := selectorParameter(r, "chainSelector")
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	limit, cursorValue, err := pageParameters(r)
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	filters := timeIDFilters{Status: status, Severity: severity, Kind: kind}
	if selector != nil {
		filters.ChainSelector = selector.String()
	}
	digest, _ := digestFilters("incidents", filters)
	var cursorTime *time.Time
	var cursorID int64
	if cursorValue != "" {
		key, decodeErr := decodeCursor(cursorValue, "incidents", digest)
		if decodeErr != nil {
			return queryResult{}, badRequest(decodeErr)
		}
		parsedTime, timeErr := parseTimestamp(key[0])
		parsedID, idErr := parseDecimalID(key[1])
		if timeErr != nil || idErr != nil {
			return queryResult{}, badRequest(fmt.Errorf("malformed cursor"))
		}
		cursorTime, cursorID = &parsedTime, parsedID
	}
	// The time index begins with status. Read a bounded prefix of each of the
	// two statuses and merge them so the unfiltered list uses that index too.
	query := `SELECT i.id, i.kind, i.severity, i.status, i.resolution, i.title, i.summary,
i.provenance, i.data_source, c.selector::text, i.lane_id, i.message_id,
i.opened_at, i.updated_at, i.resolved_at, i.evidence
FROM (VALUES ('open'::text), ('resolved'::text)) listed(status)
CROSS JOIN LATERAL (
 SELECT item.* FROM incidents item WHERE item.status = listed.status`
	args := []any{}
	add := func(clause string, value any) {
		args = append(args, value)
		query += fmt.Sprintf(clause, len(args))
	}
	if status != "" {
		add(` AND item.status = $%d`, status)
	}
	if severity != "" {
		add(` AND item.severity = $%d`, severity)
	}
	if kind != "" {
		add(` AND item.kind = $%d`, kind)
	}
	if selector != nil {
		add(` AND item.chain_id = (SELECT chain_id FROM chains WHERE selector = $%d::numeric)`, selector.String())
	}
	if cursorTime != nil {
		args = append(args, *cursorTime, cursorID)
		query += fmt.Sprintf(` AND (item.opened_at, item.id) < ($%d, $%d)`, len(args)-1, len(args))
	}
	args = append(args, limit+1)
	perStatusLimit := len(args)
	query += fmt.Sprintf(` ORDER BY item.opened_at DESC, item.id DESC LIMIT $%d
) i LEFT JOIN chains c ON c.chain_id = i.chain_id
ORDER BY i.opened_at DESC, i.id DESC LIMIT $%d`, perStatusLimit, perStatusLimit)
	rows, queryErr := tx.Query(ctx, query, args...)
	if queryErr != nil {
		return queryResult{}, internalError(queryErr)
	}
	defer rows.Close()
	items := make([]object, 0, limit)
	var lastTime time.Time
	var lastID int64
	more := false
	for rows.Next() {
		item, opened, id, scanErr := scanIncident(rows)
		if scanErr != nil {
			return queryResult{}, internalError(scanErr)
		}
		if len(items) == limit {
			more = true
			break
		}
		items = append(items, item)
		lastTime, lastID = opened, id
	}
	if err := rows.Err(); err != nil {
		return queryResult{}, internalError(err)
	}
	var next any
	if more {
		next, err = encodeCursor("incidents", digest, timestamp(lastTime), strconv.FormatInt(lastID, 10))
		if err != nil {
			return queryResult{}, internalError(err)
		}
	}
	return queryResult{Status: http.StatusOK, Body: object{"items": items, "nextCursor": next}}, nil
}

func (s *Server) getIncident(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r); err != nil {
		return queryResult{}, badRequest(err)
	}
	id, err := parseDecimalID(r.PathValue("incidentId"))
	if err != nil {
		return queryResult{}, badRequest(fmt.Errorf("malformed incidentId"))
	}
	row := tx.QueryRow(ctx, `SELECT i.id, i.kind, i.severity, i.status, i.resolution, i.title, i.summary,
i.provenance, i.data_source, c.selector::text, i.lane_id, i.message_id,
i.opened_at, i.updated_at, i.resolved_at, i.evidence
FROM incidents i LEFT JOIN chains c ON c.chain_id = i.chain_id WHERE i.id = $1`, id)
	item, _, _, err := scanIncident(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return queryResult{}, notFound("no incident with this id")
		}
		return queryResult{}, internalError(err)
	}
	return queryResult{Status: http.StatusOK, Body: item}, nil
}

func scanIncident(row rowScanner) (object, time.Time, int64, error) {
	var (
		id                                                         int64
		kind, severity, status, title, summary, provenance, source string
		resolution, selector, laneID                               *string
		messageID                                                  []byte
		opened, updated                                            time.Time
		resolved                                                   *time.Time
		evidenceJSON                                               []byte
	)
	if err := row.Scan(&id, &kind, &severity, &status, &resolution, &title, &summary,
		&provenance, &source, &selector, &laneID, &messageID, &opened, &updated,
		&resolved, &evidenceJSON); err != nil {
		return nil, time.Time{}, 0, err
	}
	var evidence []core.Evidence
	if err := json.Unmarshal(evidenceJSON, &evidence); err != nil {
		return nil, time.Time{}, 0, fmt.Errorf("decode incident evidence: %w", err)
	}
	if evidence == nil {
		evidence = []core.Evidence{}
	}
	item := object{"id": strconv.FormatInt(id, 10), "kind": kind, "severity": severity,
		"status": status, "resolution": resolution, "title": title, "summary": summary,
		"provenance": provenance, "dataSource": source, "openedAt": timestamp(opened),
		"updatedAt": timestamp(updated), "evidence": evidence}
	if selector != nil {
		item["chainSelector"] = *selector
	}
	if laneID != nil {
		item["laneId"] = *laneID
	}
	if messageID != nil {
		item["messageId"] = hexBytes(messageID)
	}
	if resolved != nil {
		item["resolvedAt"] = timestamp(*resolved)
	}
	return item, opened, id, nil
}

func (s *Server) listAlertRules(_ context.Context, _ pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r); err != nil {
		return queryResult{}, badRequest(err)
	}
	rules := s.config.AlertRules
	if rules == nil {
		rules = []AlertRule{}
	}
	channels := s.config.AlertChannels
	if channels == nil {
		channels = []AlertChannel{}
	}
	return queryResult{Status: http.StatusOK, Body: object{"rules": rules, "channels": channels}}, nil
}

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func validIncidentKind(value string) bool {
	for _, kind := range core.IncidentKinds() {
		if string(kind) == value {
			return true
		}
	}
	return false
}
