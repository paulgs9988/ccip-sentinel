package alert

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

var (
	executionTopic20 = mustHash("0x8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2")
	executionTopic16 = mustHash("0x05665fe9ad095383d018353f4cbcba77e84db27dd215081bbf7cdf9ae6fbe48b")
)

const (
	destinationCompletenessWithLiveQuery = `
SELECT EXISTS (
           SELECT 1 FROM lane_contracts lc
           JOIN contracts ct ON ct.chain_id = lc.chain_id AND ct.address = lc.address
           WHERE lc.chain_id = $1 AND lc.role = 'offramp' AND lc.remote_selector = $2::numeric
             AND ct.supported
             AND NOT (COALESCE($3::jsonb, '{}'::jsonb)->'addresses' ? ('0x' || encode(lc.address, 'hex')))
       ),
       EXISTS (
           SELECT 1 FROM lane_contracts lc
           JOIN contracts ct ON ct.chain_id = lc.chain_id AND ct.address = lc.address
           WHERE lc.chain_id = $1 AND lc.role = 'offramp' AND lc.remote_selector = $2::numeric
             AND lc.active AND NOT ct.supported AND ct.unsupported_reason <> 'older_version'
       ),
       EXISTS (
           SELECT 1 FROM decode_failures
           WHERE chain_id = $1 AND (topic0 = $4 OR topic0 = $5)
       )`
	destinationCompletenessWithoutLiveQuery = `
SELECT EXISTS (
           SELECT 1 FROM lane_contracts lc
           JOIN contracts ct ON ct.chain_id = lc.chain_id AND ct.address = lc.address
           WHERE lc.chain_id = $1 AND lc.role = 'offramp' AND lc.remote_selector = $2::numeric
             AND lc.active AND NOT ct.supported AND ct.unsupported_reason <> 'older_version'
       ),
       EXISTS (
           SELECT 1 FROM decode_failures
           WHERE chain_id = $1 AND (topic0 = $3 OR topic0 = $4)
       )`
)

type ruleBase struct {
	cfg  Config
	kind core.IncidentKind
}

func (r ruleBase) Kind() core.IncidentKind { return r.kind }

type lane struct {
	source        core.ChainSelector
	dest          core.ChainSelector
	sourceID      core.ChainID
	destID        core.ChainID
	destName      string
	dataSource    core.DataSource
	sourceIndexed bool
	destIndexed   bool
}

func (l lane) key() string { return laneKey(l.source, l.dest) }

type destination struct {
	lane lane
	view core.DestinationView
}

func configuredRules(cfg Config) []Rule {
	all := []Rule{
		&delayedRule{ruleBase{cfg: cfg, kind: core.IncidentMessagesDelayed}},
		&failedRule{ruleBase{cfg: cfg, kind: core.IncidentExecutionsFailed}},
		&commitRule{ruleBase{cfg: cfg, kind: core.IncidentCommitUnexecuted}},
		&finalityRule{ruleBase{cfg: cfg, kind: core.IncidentFinalityStalled}},
		&headRule{ruleBase{cfg: cfg, kind: core.IncidentHeadStalled}},
		&laneStatusRule{ruleBase: ruleBase{cfg: cfg, kind: core.IncidentLaneCursed}, cursed: true},
		&laneStatusRule{ruleBase: ruleBase{cfg: cfg, kind: core.IncidentLaneDisabled}},
	}
	result := make([]Rule, 0, len(all))
	for _, rule := range all {
		if cfg.enabled(rule.Kind()) {
			result = append(result, rule)
		} else {
			result = append(result, disabledRule{kind: rule.Kind()})
		}
	}
	return result
}

// disabledRule expires rather than clears every open incident for a rule that
// was switched off. Expired records that the evaluator deliberately stopped
// observing the condition; it must not claim that the condition ended.
type disabledRule struct{ kind core.IncidentKind }

func (r disabledRule) Kind() core.IncidentKind { return r.kind }

func (r disabledRule) Evaluate(ctx context.Context, tx pgx.Tx, _ time.Time) ([]Result, error) {
	open, err := openKeys(ctx, tx, r.kind)
	if err != nil {
		return nil, err
	}
	results := make([]Result, 0, len(open))
	for key := range open {
		results = append(results, Result{Key: key, State: ResultClear, Expired: true})
	}
	return results, nil
}

func loadLanes(ctx context.Context, tx pgx.Tx) ([]lane, error) {
	rows, err := tx.Query(ctx, `
SELECT l.source_selector::text, l.dest_selector::text, s.chain_id, d.chain_id, d.name,
       CASE WHEN d.data_source = 'simulated' OR s.data_source = 'simulated'
            THEN 'simulated' ELSE 'live' END
FROM lanes l
JOIN chains d ON d.selector = l.dest_selector AND d.enabled
LEFT JOIN chains s ON s.selector = l.source_selector AND s.enabled
ORDER BY l.source_selector, l.dest_selector`)
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	var result []lane
	for rows.Next() {
		var source, dest string
		var sourceID *int64
		var item lane
		if err := rows.Scan(&source, &dest, &sourceID, &item.destID, &item.destName, &item.dataSource); err != nil {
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
		item.destIndexed = true
		result = append(result, item)
	}
	return result, store.Classify(rows.Err())
}

// loadDestination reads all destination facts before a rule reads any
// messages or roots. This ordering is the safety property in section 25.1.
func loadDestination(ctx context.Context, tx pgx.Tx, item lane) (destination, error) {
	var (
		status                         string
		headNumber, liveNext, liveFrom *int64
		headTime, headAt, liveFromTime *time.Time
		rampsTime, rampsAt             *time.Time
		liveFilter                     []byte
	)
	err := tx.QueryRow(ctx, `
SELECT COALESCE(cs.status, 'unknown'), cs.head_number, cs.head_time, cs.head_observed_at,
       live.next_block, live.from_block, live.from_block_time, live.filter,
       CASE WHEN router.ramps_read_block_number IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM reorgs r
           WHERE r.chain_id = c.chain_id
             AND r.detected_at >= router.ramps_read_at
             AND (r.ancestor_number IS NULL OR r.ancestor_number < router.ramps_read_block_number)
       ) THEN router.ramps_read_block_time END,
       CASE WHEN router.ramps_read_block_number IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM reorgs r
           WHERE r.chain_id = c.chain_id
             AND r.detected_at >= router.ramps_read_at
             AND (r.ancestor_number IS NULL OR r.ancestor_number < router.ramps_read_block_number)
       ) THEN router.ramps_read_at END
FROM chains c
LEFT JOIN chain_state cs ON cs.chain_id = c.chain_id
LEFT JOIN LATERAL (
    SELECT next_block, from_block, from_block_time, filter
    FROM ingest_cursors WHERE chain_id = c.chain_id AND kind = 'live'
) live ON true
LEFT JOIN LATERAL (
    SELECT ramps_read_block_number, ramps_read_block_time, ramps_read_at
    FROM contracts WHERE chain_id = c.chain_id AND role = 'router'
    ORDER BY last_seen_at DESC, address LIMIT 1
) router ON true
WHERE c.chain_id = $1 AND c.enabled`, item.destID).Scan(
		&status, &headNumber, &headTime, &headAt,
		&liveNext, &liveFrom, &liveFromTime, &liveFilter, &rampsTime, &rampsAt)
	if err != nil {
		return destination{}, store.Classify(err)
	}
	facts := core.DestinationFacts{Indexed: true, Status: core.ChainStatus(status)}
	if headNumber != nil {
		facts.HeadKnown = true
		facts.HeadNumber = uint64(*headNumber) // #nosec G115 -- constrained non-negative by the schema.
		facts.HeadTime = valueTime(headTime)
		facts.HeadObservedAt = valueTime(headAt)
	}
	if liveNext != nil && liveFrom != nil {
		facts.LiveKnown = true
		facts.LiveNextBlock = uint64(*liveNext) // #nosec G115 -- constrained non-negative by the schema.
		facts.LiveFromBlock = uint64(*liveFrom) // #nosec G115 -- constrained non-negative by the schema.
		facts.LiveFromTime = valueTime(liveFromTime)
	}
	facts.RampsReadTime, facts.RampsReadAt = valueTime(rampsTime), valueTime(rampsAt)

	rows, err := tx.Query(ctx, `
SELECT to_block, created_head_time
FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND status <> 'complete'
ORDER BY stream`, item.destID)
	if err != nil {
		return destination{}, store.Classify(err)
	}
	for rows.Next() {
		var to int64
		var created *time.Time
		if err := rows.Scan(&to, &created); err != nil {
			rows.Close()
			return destination{}, store.Classify(err)
		}
		facts.Unfinished = append(facts.Unfinished, core.UnfinishedBackfill{
			ToBlock: uint64(to), HeadTime: valueTime(created), // #nosec G115 -- constrained non-negative by the schema.
		})
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return destination{}, store.Classify(err)
	}

	if facts.LiveKnown {
		err = tx.QueryRow(ctx, destinationCompletenessWithLiveQuery, item.destID, item.source.String(), liveFilter,
			executionTopic20.Bytes(), executionTopic16.Bytes()).Scan(
			&facts.UnfollowedOffRamp, &facts.UnreadableOffRamp, &facts.QuarantinedExecution)
	} else {
		err = tx.QueryRow(ctx, destinationCompletenessWithoutLiveQuery, item.destID, item.source.String(), executionTopic20.Bytes(), executionTopic16.Bytes()).Scan(
			&facts.UnreadableOffRamp, &facts.QuarantinedExecution)
	}
	if err != nil {
		return destination{}, store.Classify(err)
	}
	return destination{lane: item, view: facts.View()}, nil
}

func messageRuleUnknown(view core.DestinationView) bool {
	return !view.Indexed || view.Status != core.ChainLive || view.SeenUntil.IsZero() ||
		view.Incomplete || view.LiveFrom.IsZero() || view.CoverageFrom.IsZero()
}

func openKeys(ctx context.Context, tx pgx.Tx, kind core.IncidentKind) (map[string]struct{}, error) {
	rows, err := tx.Query(ctx, `SELECT dedup_key FROM incidents WHERE kind = $1 AND status = 'open'`, kind)
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	keys := make(map[string]struct{})
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, store.Classify(err)
		}
		keys[key] = struct{}{}
	}
	return keys, store.Classify(rows.Err())
}

func appendMissingOpen(results []Result, open map[string]struct{}) []Result {
	for _, result := range results {
		delete(open, result.Key)
	}
	for key := range open {
		results = append(results, Result{Key: key, State: ResultUnknown})
	}
	return results
}

func laneIncident(
	kind core.IncidentKind,
	item lane,
	severity core.Severity,
	title, summary string,
	evidence []core.Evidence,
	at time.Time,
) core.Incident {
	chainID := item.destID
	if !item.destIndexed {
		chainID = item.sourceID
	}
	return core.Incident{
		Kind: kind, Key: item.key(), Severity: severity, Title: title, Summary: summary,
		Provenance: core.Inferred, DataSource: item.dataSource, ChainID: chainID,
		LaneID: item.key(), Evidence: evidence, At: at,
	}
}

func messageEvidence(count int, lowerBound bool, oldest time.Time, ids []core.Hash) []core.Evidence {
	countValue := strconv.Itoa(count)
	if lowerBound {
		countValue = "at least " + countValue
	}
	evidence := []core.Evidence{
		{Label: "count", Value: countValue},
		{Label: "oldestAt", Value: oldest.UTC().Format(time.RFC3339)},
	}
	if len(ids) > 0 {
		evidence = append(evidence, core.Evidence{Label: "oldestMessage", Value: ids[0].Hex()})
	}
	for _, id := range ids {
		evidence = append(evidence, core.Evidence{Label: "messageId", Value: id.Hex()})
	}
	return evidence
}

func scanHash(value []byte) (core.Hash, error) {
	return core.HashFromBytes(value)
}

func mustHash(value string) core.Hash {
	hash, err := core.ParseHash(value)
	if err != nil {
		panic(fmt.Sprintf("invalid alert event topic: %v", err))
	}
	return hash
}

func valueTime(value *time.Time) time.Time {
	if value == nil {
		return time.Time{}
	}
	return *value
}
