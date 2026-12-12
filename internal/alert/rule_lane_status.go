package alert

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

type laneStatusRule struct {
	ruleBase
	cursed bool
}

type statusRow struct {
	chainID        core.ChainID
	local          core.ChainSelector
	remote         core.ChainSelector
	dataSource     core.DataSource
	role           string
	enabled        *bool
	feeEnabled     *bool
	cursed         *bool
	globallyCursed *bool
	routerCursed   *bool
}

type sideStatus struct {
	present       bool
	disabled      bool
	disabledKnown bool
	specificCurse bool
	globalCurse   bool
	curseKnown    bool
}

func (r *laneStatusRule) Evaluate(ctx context.Context, tx pgx.Tx, at time.Time) ([]Result, error) {
	open, err := openKeys(ctx, tx, r.kind)
	if err != nil {
		return nil, err
	}
	lanes, err := loadStatusLanes(ctx, tx)
	if err != nil {
		return nil, err
	}
	statuses, err := loadStatusRows(ctx, tx)
	if err != nil {
		return nil, err
	}
	results := make([]Result, 0, len(lanes)+len(open)+len(r.cfg.Chains))
	for _, item := range lanes {
		sourceRows := matchingStatus(statuses, item.source, "onramp", item.dest)
		destRows := matchingStatus(statuses, item.dest, "offramp", item.source)
		source := summarizeExistingSide(sourceRows, true, item.sourceIndexed)
		dest := summarizeExistingSide(destRows, false, item.destIndexed)
		if r.cursed {
			results = append(results, r.curseLaneResult(item, source, dest, at))
		} else {
			results = append(results, r.disabledLaneResult(item, source, dest, at))
		}
	}
	if r.cursed {
		for _, chain := range r.cfg.Chains {
			rows := matchingChainStatus(statuses, chain.Selector)
			results = append(results, globalCurseResult(chain, rows, at))
		}
	}
	return appendMissingOpen(results, open), nil
}

func loadStatusLanes(ctx context.Context, tx pgx.Tx) ([]lane, error) {
	rows, err := tx.Query(ctx, `
WITH status_lanes AS (
    SELECT source_selector, dest_selector FROM lanes
    UNION
    SELECT lc.remote_selector, c.selector
    FROM lane_contracts lc
    JOIN chains c ON c.chain_id = lc.chain_id
    WHERE lc.role = 'offramp' AND lc.active AND lc.confirmed AND lc.watched
    UNION
    SELECT c.selector, lc.remote_selector
    FROM lane_contracts lc
    JOIN chains c ON c.chain_id = lc.chain_id
    WHERE lc.role = 'onramp' AND lc.active AND lc.confirmed AND lc.watched
)
SELECT l.source_selector::text, l.dest_selector::text,
       s.chain_id, d.chain_id, COALESCE(d.name, s.name),
       CASE WHEN d.data_source = 'simulated' OR s.data_source = 'simulated'
            THEN 'simulated' ELSE 'live' END
FROM status_lanes l
LEFT JOIN chains d ON d.selector = l.dest_selector AND d.enabled
LEFT JOIN chains s ON s.selector = l.source_selector AND s.enabled
WHERE d.chain_id IS NOT NULL OR s.chain_id IS NOT NULL
ORDER BY l.source_selector, l.dest_selector`)
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	var result []lane
	for rows.Next() {
		var source, dest string
		var sourceID, destID *int64
		var item lane
		if err := rows.Scan(&source, &dest, &sourceID, &destID, &item.destName, &item.dataSource); err != nil {
			return nil, store.Classify(err)
		}
		item.source, err = core.ParseChainSelector(source)
		if err != nil {
			return nil, err
		}
		item.dest, err = core.ParseChainSelector(dest)
		if err != nil {
			return nil, err
		}
		if sourceID != nil {
			item.sourceID = core.ChainID(*sourceID) // #nosec G115 -- chain ids are constrained positive by the schema.
			item.sourceIndexed = true
		}
		if destID != nil {
			item.destID = core.ChainID(*destID) // #nosec G115 -- chain ids are constrained positive by the schema.
			item.destIndexed = true
		}
		result = append(result, item)
	}
	return result, store.Classify(rows.Err())
}

func (r *laneStatusRule) disabledLaneResult(item lane, source, dest sideStatus, at time.Time) Result {
	key := item.key()
	if source.disabled || dest.disabled {
		incident := laneIncident(r.kind, item, core.SeverityInfo,
			"Lane is disabled", "A lane configuration gate is disabled",
			[]core.Evidence{{Label: "rule", Value: core.RuleLaneStatus}}, at)
		return Result{Key: key, State: ResultFinding, Incident: incident}
	}
	if source.disabledKnown && dest.disabledKnown {
		return Result{Key: key, State: ResultClear}
	}
	return Result{Key: key, State: ResultUnknown}
}

func (r *laneStatusRule) curseLaneResult(item lane, source, dest sideStatus, at time.Time) Result {
	key := item.key()
	if source.specificCurse || dest.specificCurse {
		incident := laneIncident(r.kind, item, core.SeverityCritical,
			"Lane is cursed", "A lane RMN gate reports the remote chain cursed",
			[]core.Evidence{{Label: "rule", Value: core.RuleLaneStatus}}, at)
		return Result{Key: key, State: ResultFinding, Incident: incident}
	}
	// A solely global curse is represented once by chain:<selector>, not once
	// for every lane. A lane-specific finding on either side wins above even
	// when the other side is globally cursed.
	if source.globalCurse || dest.globalCurse {
		return Result{Key: key, State: ResultUnknown}
	}
	if source.curseKnown && dest.curseKnown {
		return Result{Key: key, State: ResultClear}
	}
	return Result{Key: key, State: ResultUnknown}
}

func globalCurseResult(chain ChainConfig, rows []statusRow, at time.Time) Result {
	key := "chain:" + chain.Selector.String()
	found, known := false, len(rows) > 0
	var chainID core.ChainID
	dataSource := core.DataLive
	for _, row := range rows {
		chainID, dataSource = row.chainID, row.dataSource
		if boolValue(row.globallyCursed) || boolValue(row.routerCursed) {
			found = true
		}
		if row.globallyCursed == nil || row.routerCursed == nil {
			known = false
		}
	}
	if found {
		incident := core.Incident{
			Kind: core.IncidentLaneCursed, Key: key, Severity: core.SeverityCritical,
			Title: "Chain is globally cursed", Summary: "An RMN or Router gate reports a global curse",
			Provenance: core.Inferred, DataSource: dataSource, ChainID: chainID,
			Evidence: []core.Evidence{{Label: "rule", Value: core.RuleLaneStatus}}, At: at,
		}
		return Result{Key: key, State: ResultFinding, Incident: incident}
	}
	if known {
		return Result{Key: key, State: ResultClear}
	}
	return Result{Key: key, State: ResultUnknown}
}

func loadStatusRows(ctx context.Context, tx pgx.Tx) ([]statusRow, error) {
	rows, err := tx.Query(ctx, `
SELECT c.chain_id, c.selector::text, lc.remote_selector::text, c.data_source, lc.role,
       lc.enabled, lc.fee_quoter_enabled, lc.cursed, lc.globally_cursed, lc.router_cursed
FROM lane_contracts lc
JOIN chains c ON c.chain_id = lc.chain_id AND c.enabled
WHERE lc.active AND lc.confirmed AND lc.watched
ORDER BY c.selector, lc.role, lc.remote_selector, lc.address`)
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	var result []statusRow
	for rows.Next() {
		var row statusRow
		var local, remote string
		if err := rows.Scan(&row.chainID, &local, &remote, &row.dataSource, &row.role,
			&row.enabled, &row.feeEnabled, &row.cursed, &row.globallyCursed, &row.routerCursed); err != nil {
			return nil, store.Classify(err)
		}
		row.local, err = core.ParseChainSelector(local)
		if err != nil {
			return nil, err
		}
		row.remote, err = core.ParseChainSelector(remote)
		if err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, store.Classify(rows.Err())
}

func summarizeSide(rows []statusRow, onramp bool) sideStatus {
	result := sideStatus{present: len(rows) > 0, disabledKnown: len(rows) > 0, curseKnown: len(rows) > 0}
	for _, row := range rows {
		if row.enabled != nil && !*row.enabled || onramp && row.feeEnabled != nil && !*row.feeEnabled {
			result.disabled = true
		}
		if row.enabled == nil || onramp && row.feeEnabled == nil {
			result.disabledKnown = false
		}
		if boolValue(row.cursed) {
			result.specificCurse = true
		}
		if boolValue(row.globallyCursed) || boolValue(row.routerCursed) {
			result.globalCurse = true
		}
		if row.cursed == nil || row.globallyCursed == nil || row.routerCursed == nil {
			result.curseKnown = false
		}
	}
	return result
}

func summarizeExistingSide(rows []statusRow, onramp, exists bool) sideStatus {
	if !exists {
		// There is no gate to answer on a side whose chain is not indexed. It is
		// neutral, not unknown, when combining the sides the lane actually has.
		return sideStatus{disabledKnown: true, curseKnown: true}
	}
	return summarizeSide(rows, onramp)
}

func matchingStatus(rows []statusRow, local core.ChainSelector, role string, remote core.ChainSelector) []statusRow {
	var result []statusRow
	for _, row := range rows {
		if row.local == local && row.role == role && row.remote == remote {
			result = append(result, row)
		}
	}
	return result
}

func matchingChainStatus(rows []statusRow, local core.ChainSelector) []statusRow {
	var result []statusRow
	for _, row := range rows {
		if row.local == local {
			result = append(result, row)
		}
	}
	return result
}

func boolValue(value *bool) bool { return value != nil && *value }

func (s sideStatus) String() string {
	return fmt.Sprintf("present=%t disabled=%t specific=%t global=%t", s.present, s.disabled, s.specificCurse, s.globalCurse)
}
