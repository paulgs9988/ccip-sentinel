package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

var (
	messageStates = []string{"sent", "source_finalized", "committed", "failed", "executed", "orphaned"}
	messageFlags  = []string{"delayed", "stalled", "manual_execution_eligible", "reorged"}
	messageSorts  = []string{"sentAt_desc", "sentAt_asc", "updatedAt_desc"}
	messageKinds  = []string{"1.6", "2.0"}
)

type chainRecord struct {
	ChainID     core.ChainID
	Selector    string
	Name        string
	DisplayName string
	DataSource  core.DataSource
	Indexed     bool
	Policy      object
}

type destinationInfo struct {
	View                 core.DestinationView
	ManualThreshold      time.Duration
	ManualThresholdKnown bool
}

type messageRecord struct {
	MessageID      []byte
	State          core.MessageState
	Version        core.MessageVersion
	SourceSelector string
	DestSelector   string
	SequenceNumber *int64
	Sender         []byte
	Receiver       []byte

	SendChainID     *int64
	SendBlockNumber *int64
	SendBlockHash   []byte
	SendLogIndex    *int64
	SendTxHash      []byte
	SentAt          *time.Time
	OnRamp          []byte
	FinalityMode    *string
	FinalityDepth   *int64
	FinalityRaw     []byte
	SourceFinal     bool
	SourceReady     bool
	ReadyBy         *string
	ReadyBlock      *int64
	ReadyHeadTime   *time.Time
	ReadyObservedAt *time.Time
	ReadyWitnessed  bool

	CommitChainID     *int64
	CommitBlockNumber *int64
	CommitBlockHash   []byte
	CommitLogIndex    *int64
	CommitRootIndex   *int64
	CommitTxHash      []byte
	CommittedAt       *time.Time
	CommitFinal       bool

	ExecChainID     *int64
	ExecBlockNumber *int64
	ExecBlockHash   []byte
	ExecLogIndex    *int64
	ExecTxHash      []byte
	ExecTime        *time.Time
	ExecSuccess     *bool
	ExecFinal       bool
	OffRamp         []byte
	Attempts        int64
	FailedAttempts  int64
	FirstAttemptAt  *time.Time
	LastAttemptAt   *time.Time

	Reorged      bool
	Anomalies    []string
	OrderingTime time.Time
	UpdatedAt    time.Time
}

const messageSelect = `SELECT m.message_id, m.state, m.version, m.source_selector::text,
m.dest_selector::text, m.sequence_number, m.sender, m.receiver,
m.send_chain_id, m.send_block_number, m.send_block_hash, m.send_log_index, m.send_tx_hash,
m.sent_at, m.onramp, m.finality_mode, m.finality_depth, ms.finality_raw,
m.source_final, m.source_ready, ms.ready_by, ms.ready_block_number,
m.source_ready_head_time, m.source_ready_observed_at, m.source_ready_witnessed,
m.commit_chain_id, m.commit_block_number, m.commit_block_hash, m.commit_log_index,
m.commit_root_index, m.commit_tx_hash, m.committed_at, m.commit_final,
m.exec_chain_id, m.exec_block_number, m.exec_block_hash, m.exec_log_index, m.exec_tx_hash,
m.exec_time, m.exec_success, m.exec_final, m.offramp, m.attempts, m.failed_attempts,
m.first_attempt_at, m.last_attempt_at, m.reorged, m.anomalies, m.ordering_time, m.updated_at
FROM messages m
LEFT JOIN message_sends ms ON ms.chain_id = m.send_chain_id
 AND ms.block_hash = m.send_block_hash AND ms.log_index = m.send_log_index`

const messageListBase = messageSelect + ` WHERE m.state IS NOT NULL`

func (s *Server) loadChains(ctx context.Context, tx pgx.Tx) (map[string]chainRecord, error) {
	rows, err := tx.Query(ctx, `SELECT chain_id, selector::text, name, display_name, data_source, enabled,
finality_mode, finality_depth, finality_tag_offset, safe_tag FROM chains`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	chains := make(map[string]chainRecord)
	for rows.Next() {
		var record chainRecord
		var mode string
		var depth, offset int64
		var safe bool
		var enabled bool
		if err := rows.Scan(&record.ChainID, &record.Selector, &record.Name, &record.DisplayName,
			&record.DataSource, &enabled, &mode, &depth, &offset, &safe); err != nil {
			return nil, err
		}
		config, configured := s.config.Policies[record.ChainID]
		record.Indexed = enabled && configured
		record.Policy = object{"mode": mode, "safeTag": safe}
		if configured {
			record.Policy["source"] = config.Source
			record.Policy["expectedFinalitySeconds"] = config.ExpectedFinalitySeconds
		}
		if mode == "depth" {
			record.Policy["depth"] = depth
		}
		if mode == "tag" && offset > 0 {
			record.Policy["tagOffset"] = offset
		}
		chains[record.Selector] = record
	}
	return chains, rows.Err()
}

const destinationFactsQuery = `WITH pairs AS (
    SELECT source_selector, dest_selector FROM lanes
    UNION
    SELECT c.selector, lc.remote_selector
      FROM lane_contracts lc JOIN chains c ON c.chain_id = lc.chain_id
     WHERE lc.role = 'onramp'
    UNION
    SELECT lc.remote_selector, c.selector
      FROM lane_contracts lc JOIN chains c ON c.chain_id = lc.chain_id
     WHERE lc.role = 'offramp'
)
SELECT p.source_selector::text, p.dest_selector::text,
       dc.chain_id, COALESCE(dc.enabled, false), COALESCE(cs.status, 'unknown'),
       cs.head_number, cs.head_time, cs.head_observed_at,
       live.next_block, live.from_block, live.from_block_time,
       COALESCE(backfills.items, '[]'::jsonb), router.ramps_read_block_time,
       router.ramps_read_at,
       COALESCE(lane.unfollowed, false), COALESCE(lane.unreadable, false),
       COALESCE(quarantine.present, false), lane.manual_seconds
FROM pairs p
LEFT JOIN chains dc ON dc.selector = p.dest_selector
LEFT JOIN chain_state cs ON cs.chain_id = dc.chain_id
LEFT JOIN LATERAL (
    SELECT next_block, from_block, from_block_time, filter
      FROM ingest_cursors ic
     WHERE ic.chain_id = dc.chain_id AND ic.kind = 'live'
     LIMIT 1
) live ON true
LEFT JOIN LATERAL (
    SELECT jsonb_agg(jsonb_build_object('toBlock', ic.to_block, 'headTime', ic.created_head_time)
                     ORDER BY ic.to_block) AS items
      FROM ingest_cursors ic
     WHERE ic.chain_id = dc.chain_id AND ic.kind = 'backfill' AND ic.status <> 'complete'
) backfills ON true
LEFT JOIN LATERAL (
    SELECT ctr.ramps_read_block_time, ctr.ramps_read_at
      FROM contracts ctr
     WHERE ctr.chain_id = dc.chain_id AND ctr.role = 'router'
       AND ctr.ramps_read_block_number IS NOT NULL
       AND NOT EXISTS (
           SELECT 1 FROM reorgs r
            WHERE r.chain_id = dc.chain_id AND r.detected_at >= ctr.ramps_read_at
              AND (r.ancestor_number IS NULL OR r.ancestor_number < ctr.ramps_read_block_number)
       )
     ORDER BY ctr.ramps_read_at DESC LIMIT 1
) router ON true
LEFT JOIN LATERAL (
    SELECT bool_or(ctr.supported AND NOT COALESCE(
               live.filter->'addresses' ? ('0x' || encode(lc.address, 'hex')), false)) AS unfollowed,
           bool_or(lc.active AND NOT ctr.supported AND ctr.unsupported_reason <> 'older_version') AS unreadable,
           (array_agg(ctr.manual_execution_threshold_seconds ORDER BY lc.active DESC,
                      lc.confirmed DESC, ctr.last_seen_at DESC)
              FILTER (WHERE ctr.supported AND ctr.family = '1.6'
                            AND ctr.manual_execution_threshold_seconds IS NOT NULL))[1] AS manual_seconds
      FROM lane_contracts lc
      JOIN contracts ctr ON ctr.chain_id = lc.chain_id AND ctr.address = lc.address
     WHERE lc.chain_id = dc.chain_id AND lc.role = 'offramp'
       AND lc.remote_selector = p.source_selector
) lane ON true
LEFT JOIN LATERAL (
    SELECT true AS present FROM decode_failures df
     WHERE df.chain_id = dc.chain_id
       AND df.topic0 IN (
          decode('8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2', 'hex'),
          decode('05665fe9ad095383d018353f4cbcba77e84db27dd215081bbf7cdf9ae6fbe48b', 'hex')
       ) LIMIT 1
) quarantine ON true`

func (s *Server) loadDestinationViews(ctx context.Context, tx pgx.Tx) (map[string]destinationInfo, error) {
	rows, err := tx.Query(ctx, destinationFactsQuery)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]destinationInfo)
	for rows.Next() {
		var (
			source, dest                         string
			destinationChainID                   *core.ChainID
			indexed                              bool
			status                               core.ChainStatus
			headNumber, liveNext, liveFrom       *int64
			headTime, headObserved, liveFromTime *time.Time
			unfinishedJSON                       []byte
			rampsReadTime, rampsReadAt           *time.Time
			unfollowed, unreadable, quarantined  bool
			manualSeconds                        *int64
		)
		if err := rows.Scan(&source, &dest, &destinationChainID, &indexed, &status, &headNumber, &headTime,
			&headObserved, &liveNext, &liveFrom, &liveFromTime, &unfinishedJSON,
			&rampsReadTime, &rampsReadAt, &unfollowed, &unreadable, &quarantined,
			&manualSeconds); err != nil {
			return nil, err
		}
		if destinationChainID == nil {
			indexed = false
		} else if _, configured := s.config.Policies[*destinationChainID]; !configured {
			indexed = false
		}
		var stored []struct {
			ToBlock  int64      `json:"toBlock"`
			HeadTime *time.Time `json:"headTime"`
		}
		if err := json.Unmarshal(unfinishedJSON, &stored); err != nil {
			return nil, fmt.Errorf("decode unfinished backfills: %w", err)
		}
		facts := core.DestinationFacts{Indexed: indexed, Status: status,
			UnfollowedOffRamp: unfollowed, UnreadableOffRamp: unreadable,
			QuarantinedExecution: quarantined}
		if headNumber != nil {
			if *headNumber < 0 {
				return nil, fmt.Errorf("negative destination head number")
			}
			// #nosec G115 -- the schema rejects negative block numbers.
			facts.HeadKnown, facts.HeadNumber = true, uint64(*headNumber)
		}
		if headTime != nil {
			facts.HeadTime = *headTime
		}
		if headObserved != nil {
			facts.HeadObservedAt = *headObserved
		}
		if liveNext != nil && liveFrom != nil {
			if *liveNext < 0 || *liveFrom < 0 {
				return nil, fmt.Errorf("negative destination cursor block")
			}
			// #nosec G115 -- the schema rejects negative cursor blocks.
			facts.LiveKnown, facts.LiveNextBlock, facts.LiveFromBlock = true, uint64(*liveNext), uint64(*liveFrom)
		}
		if liveFromTime != nil {
			facts.LiveFromTime = *liveFromTime
		}
		if rampsReadTime != nil {
			facts.RampsReadTime = *rampsReadTime
		}
		if rampsReadAt != nil {
			facts.RampsReadAt = *rampsReadAt
		}
		for _, backfill := range stored {
			if backfill.ToBlock < 0 {
				return nil, fmt.Errorf("negative backfill end block")
			}
			// #nosec G115 -- the schema rejects negative backfill blocks.
			item := core.UnfinishedBackfill{ToBlock: uint64(backfill.ToBlock)}
			if backfill.HeadTime != nil {
				item.HeadTime = *backfill.HeadTime
			}
			facts.Unfinished = append(facts.Unfinished, item)
		}
		info := destinationInfo{View: facts.View()}
		if manualSeconds != nil {
			info.ManualThresholdKnown = true
			info.ManualThreshold = time.Duration(*manualSeconds) * time.Second
		}
		result[source+"-"+dest] = info
	}
	return result, rows.Err()
}

type messageFilters struct {
	SourceSelector string   `json:"sourceSelector,omitempty"`
	DestSelector   string   `json:"destSelector,omitempty"`
	States         []string `json:"states"`
	Flags          []string `json:"flags,omitempty"`
	Version        string   `json:"version,omitempty"`
	Sender         string   `json:"sender,omitempty"`
	Receiver       string   `json:"receiver,omitempty"`
	TxHash         string   `json:"txHash,omitempty"`
	SentAfter      string   `json:"sentAfter,omitempty"`
	SentBefore     string   `json:"sentBefore,omitempty"`
	Query          string   `json:"q,omitempty"`
	Sort           string   `json:"sort"`
}

func parseMessageFilters(r *http.Request) (messageFilters, []byte, []byte, []byte, *time.Time, *time.Time, *apiError) {
	allowed := []string{"sourceSelector", "destSelector", "state", "flag", "version", "sender",
		"receiver", "txHash", "sentAfter", "sentBefore", "q", "sort", "limit", "cursor"}
	if err := rejectUnknownParameters(r, allowed...); err != nil {
		return messageFilters{}, nil, nil, nil, nil, nil, badRequest(err)
	}
	filters := messageFilters{Sort: "sentAt_desc"}
	source, err := selectorParameter(r, "sourceSelector")
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(err)
	}
	if source != nil {
		filters.SourceSelector = source.String()
	}
	dest, err := selectorParameter(r, "destSelector")
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(err)
	}
	if dest != nil {
		filters.DestSelector = dest.String()
	}
	filters.States, err = repeatedEnum(r, "state", messageStates)
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(err)
	}
	if len(filters.States) == 0 {
		filters.States = []string{"committed", "executed", "failed", "sent", "source_finalized"}
	}
	filters.Flags, err = repeatedEnum(r, "flag", messageFlags)
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(err)
	}
	filters.Version, _, err = singleParameter(r, "version")
	if err != nil || (filters.Version != "" && !contains(messageKinds, filters.Version)) {
		return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed version"))
	}
	var sender, receiver, txHash []byte
	filters.Sender, _, err = singleParameter(r, "sender")
	if err == nil && filters.Sender != "" {
		sender, err = parseAddress(filters.Sender)
	}
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed sender"))
	}
	filters.Receiver, _, err = singleParameter(r, "receiver")
	if err == nil && filters.Receiver != "" {
		receiver, err = parseHexBytes(filters.Receiver)
	}
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed receiver"))
	}
	filters.TxHash, _, err = singleParameter(r, "txHash")
	if err == nil && filters.TxHash != "" {
		txHash, err = parseHash(filters.TxHash)
	}
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed txHash"))
	}
	var sentAfter, sentBefore *time.Time
	filters.SentAfter, _, err = singleParameter(r, "sentAfter")
	if err == nil && filters.SentAfter != "" {
		parsed, parseErr := parseTimestamp(filters.SentAfter)
		err, sentAfter = parseErr, &parsed
	}
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed sentAfter"))
	}
	filters.SentBefore, _, err = singleParameter(r, "sentBefore")
	if err == nil && filters.SentBefore != "" {
		parsed, parseErr := parseTimestamp(filters.SentBefore)
		err, sentBefore = parseErr, &parsed
	}
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed sentBefore"))
	}
	if sentAfter != nil && sentBefore != nil && !sentAfter.Before(*sentBefore) {
		return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("sentAfter must be before sentBefore"))
	}
	filters.Query, _, err = singleParameter(r, "q")
	if err != nil {
		return filters, nil, nil, nil, nil, nil, badRequest(err)
	}
	if filters.Query != "" {
		switch len(filters.Query) {
		case 42:
			if _, parseErr := parseAddress(filters.Query); parseErr != nil {
				return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed q"))
			}
		case 66:
			if _, parseErr := parseHash(filters.Query); parseErr != nil {
				return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed q"))
			}
		default:
			return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed q"))
		}
	}
	sortValue, present, err := singleParameter(r, "sort")
	if err != nil || (present && !contains(messageSorts, sortValue)) {
		return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("malformed sort"))
	}
	if present {
		filters.Sort = sortValue
	}
	if filters.Sort == "updatedAt_desc" {
		for name := range r.URL.Query() {
			if name != "sort" && name != "limit" && name != "cursor" {
				return filters, nil, nil, nil, nil, nil, badRequest(fmt.Errorf("sort=updatedAt_desc takes no filters"))
			}
		}
	}
	return filters, sender, receiver, txHash, sentAfter, sentBefore, nil
}

func (s *Server) listMessages(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	filters, sender, receiver, txHash, sentAfter, sentBefore, parseErr := parseMessageFilters(r)
	if parseErr != nil {
		return queryResult{}, parseErr
	}
	limit, cursorValue, err := pageParameters(r)
	if err != nil {
		return queryResult{}, badRequest(err)
	}
	digest, err := digestFilters("messages", filters)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	var cursorTime *time.Time
	var cursorID []byte
	if cursorValue != "" {
		key, decodeErr := decodeCursor(cursorValue, "messages", digest)
		if decodeErr != nil {
			return queryResult{}, badRequest(decodeErr)
		}
		parsedTime, timeErr := parseTimestamp(key[0])
		parsedID, idErr := parseHash(key[1])
		if timeErr != nil || idErr != nil {
			return queryResult{}, badRequest(fmt.Errorf("malformed cursor"))
		}
		cursorTime, cursorID = &parsedTime, parsedID
	}

	// The view must be read before the messages, as required by section 25.1.
	views, err := s.loadDestinationViews(ctx, tx)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	chains, err := s.loadChains(ctx, tx)
	if err != nil {
		return queryResult{}, internalError(err)
	}

	query := messageListBase
	args := []any{}
	lookupCTEs := make([]string, 0, 2)
	add := func(clause string, value any) {
		args = append(args, value)
		query += fmt.Sprintf(clause, len(args))
	}
	if filters.SourceSelector != "" {
		add(` AND m.source_selector = $%d::numeric`, filters.SourceSelector)
	}
	if filters.DestSelector != "" {
		add(` AND m.dest_selector = $%d::numeric`, filters.DestSelector)
	}
	add(` AND m.state = ANY($%d::text[])`, filters.States)
	if filters.Version != "" {
		add(` AND m.version = $%d`, filters.Version)
	}
	if sender != nil {
		add(` AND m.sender = $%d`, sender)
	}
	if receiver != nil {
		args = append(args, receiver)
		position := len(args)
		query += fmt.Sprintf(` AND (m.receiver = $%d`, position)
		if len(receiver) == 20 {
			query += fmt.Sprintf(` OR m.receiver = decode(repeat('00', 12), 'hex') || $%d`, position)
		}
		query += `)`
	}
	if txHash != nil {
		args = append(args, txHash)
		position := len(args)
		lookupCTEs = append(lookupCTEs, messageHashLookupCTE("tx_ids", position, false))
		query += ` AND m.message_id IN (SELECT message_id FROM tx_ids)`
	}
	if sentAfter != nil {
		add(` AND m.ordering_time >= $%d`, *sentAfter)
	}
	if sentBefore != nil {
		add(` AND m.ordering_time < $%d`, *sentBefore)
	}
	if filters.Query != "" {
		if len(filters.Query) == 66 {
			value, _ := parseHash(filters.Query)
			args = append(args, value)
			position := len(args)
			lookupCTEs = append(lookupCTEs, messageHashLookupCTE("query_ids", position, true))
			query += ` AND m.message_id IN (SELECT message_id FROM query_ids)`
		} else {
			value, _ := parseAddress(filters.Query)
			args = append(args, value)
			position := len(args)
			query += fmt.Sprintf(` AND (m.sender = $%d OR m.receiver = $%d
 OR m.receiver = decode(repeat('00', 12), 'hex') || $%d)`, position, position, position)
		}
	}
	if slices.Contains(filters.Flags, "reorged") {
		query += ` AND m.reorged`
	}
	computedFlag := slices.Contains(filters.Flags, "delayed") || slices.Contains(filters.Flags, "stalled") ||
		slices.Contains(filters.Flags, "manual_execution_eligible")
	if computedFlag {
		query += ` AND m.state IN ('sent', 'source_finalized', 'committed', 'failed')`
	}
	if len(lookupCTEs) > 0 {
		query = `WITH ` + strings.Join(lookupCTEs, ",\n") + "\n" + query
	}
	sortColumn, direction, operator := "m.ordering_time", "DESC", "<"
	if filters.Sort == "sentAt_asc" {
		direction, operator = "ASC", ">"
	}
	if filters.Sort == "updatedAt_desc" {
		sortColumn = "m.updated_at"
	}
	items := make([]object, 0, limit)
	examined := 0
	more := false
	var lastTime time.Time
	var lastID []byte
	scanTime, scanID := cursorTime, cursorID
	for {
		fetchLimit := limit + 1
		if computedFlag {
			remaining := s.config.FlagScanLimit - examined
			if remaining <= 0 {
				more = true
				break
			}
			fetchLimit = min(fetchLimit, remaining+1)
		}
		pageQuery, pageArgs := buildMessagePageQuery(query, args, sortColumn, direction, operator,
			scanTime, scanID, fetchLimit)
		rows, queryErr := tx.Query(ctx, pageQuery, pageArgs...)
		if queryErr != nil {
			return queryResult{}, internalError(queryErr)
		}
		read := 0
		for rows.Next() {
			record, scanErr := scanMessage(rows)
			if scanErr != nil {
				rows.Close()
				return queryResult{}, internalError(scanErr)
			}
			read++
			if len(items) == limit || computedFlag && examined == s.config.FlagScanLimit {
				more = true
				break
			}
			examined++
			if sortColumn == "m.updated_at" {
				lastTime = record.UpdatedAt
			} else {
				lastTime = record.OrderingTime
			}
			lastID = record.MessageID
			scanTime, scanID = &lastTime, lastID
			item, assessment, buildErr := s.messageSummary(record, chains, views)
			if buildErr != nil {
				rows.Close()
				return queryResult{}, internalError(buildErr)
			}
			matched := true
			for _, flag := range filters.Flags {
				if flag == "reorged" {
					continue
				}
				if !assessment.Has(core.MessageFlag(flag)) {
					matched = false
					break
				}
			}
			if matched {
				items = append(items, item)
			}
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return queryResult{}, internalError(rowsErr)
		}
		if more || read < fetchLimit {
			break
		}
	}
	var next any
	if more {
		next, err = encodeCursor("messages", digest, timestamp(lastTime), hexBytes(lastID))
		if err != nil {
			return queryResult{}, internalError(err)
		}
	}
	return queryResult{Status: http.StatusOK, Body: object{"items": items, "nextCursor": next}}, nil
}

func buildMessagePageQuery(base string, baseArgs []any, sortColumn, direction, operator string,
	cursorTime *time.Time, cursorID []byte, limit int,
) (string, []any) {
	query := base
	args := append([]any(nil), baseArgs...)
	if cursorTime != nil {
		args = append(args, *cursorTime, cursorID)
		query += fmt.Sprintf(` AND (%s, m.message_id) %s ($%d, $%d)`,
			sortColumn, operator, len(args)-1, len(args))
	}
	args = append(args, limit)
	query += fmt.Sprintf(` ORDER BY %s %s, m.message_id %s LIMIT $%d`,
		sortColumn, direction, direction, len(args))
	return query, args
}

func messageHashLookupCTE(name string, position int, includeMessageID bool) string {
	query := fmt.Sprintf(`%s(message_id) AS (
 SELECT sx.message_id FROM message_sends sx WHERE sx.tx_hash = $%d
 UNION
 SELECT ex.message_id FROM message_executions ex WHERE ex.tx_hash = $%d
 UNION
 SELECT cm.message_id FROM commit_roots cr
 JOIN messages cm ON cm.version = '1.6'
  AND cm.dest_selector = cr.dest_selector AND cm.source_selector = cr.source_selector
  AND cm.sequence_number BETWEEN cr.min_seq_nr AND cr.max_seq_nr
 WHERE cr.tx_hash = $%d`, name, position, position, position)
	if includeMessageID {
		query += fmt.Sprintf("\n UNION SELECT $%d::bytea", position)
	}
	return query + "\n)"
}

func scanMessage(row rowScanner) (messageRecord, error) {
	var record messageRecord
	err := row.Scan(&record.MessageID, &record.State, &record.Version, &record.SourceSelector,
		&record.DestSelector, &record.SequenceNumber, &record.Sender, &record.Receiver,
		&record.SendChainID, &record.SendBlockNumber, &record.SendBlockHash, &record.SendLogIndex,
		&record.SendTxHash, &record.SentAt, &record.OnRamp, &record.FinalityMode,
		&record.FinalityDepth, &record.FinalityRaw, &record.SourceFinal, &record.SourceReady,
		&record.ReadyBy, &record.ReadyBlock, &record.ReadyHeadTime, &record.ReadyObservedAt,
		&record.ReadyWitnessed, &record.CommitChainID, &record.CommitBlockNumber,
		&record.CommitBlockHash, &record.CommitLogIndex, &record.CommitRootIndex,
		&record.CommitTxHash, &record.CommittedAt, &record.CommitFinal,
		&record.ExecChainID, &record.ExecBlockNumber, &record.ExecBlockHash, &record.ExecLogIndex,
		&record.ExecTxHash, &record.ExecTime, &record.ExecSuccess, &record.ExecFinal, &record.OffRamp,
		&record.Attempts, &record.FailedAttempts, &record.FirstAttemptAt, &record.LastAttemptAt,
		&record.Reorged, &record.Anomalies, &record.OrderingTime, &record.UpdatedAt)
	return record, err
}

func (s *Server) messageSummary(record messageRecord, chains map[string]chainRecord,
	views map[string]destinationInfo,
) (object, core.Assessment, error) {
	laneID := record.SourceSelector + "-" + record.DestSelector
	destination := views[laneID]
	input := core.AssessInput{Version: record.Version, State: record.State, Reorged: record.Reorged,
		SendObserved: completeSendPointer(record), Ready: record.SourceReady,
		ReadyWitnessed: record.ReadyWitnessed, Destination: destination.View,
		Thresholds:                    s.config.thresholds(laneID),
		ManualExecutionThreshold:      destination.ManualThreshold,
		ManualExecutionThresholdKnown: destination.ManualThresholdKnown}
	if record.SentAt != nil {
		input.SentAt = *record.SentAt
	}
	if record.ReadyHeadTime != nil {
		input.ReadyHeadTime = *record.ReadyHeadTime
	}
	if record.ReadyObservedAt != nil {
		input.ReadyObservedAt = *record.ReadyObservedAt
	}
	if record.CommittedAt != nil {
		input.CommittedAt = *record.CommittedAt
	}
	assessment := core.AssessMessage(input)
	flags := assessment.Flags
	if flags == nil {
		flags = []core.MessageFlag{}
	}
	item := object{
		"messageId":       hexBytes(record.MessageID),
		"version":         record.Version,
		"state":           record.State,
		"stateProvenance": record.State.Provenance(),
		"dataSource":      laneDataSource(record.SourceSelector, record.DestSelector, chains),
		"laneId":          laneID,
		"source":          chainReference(record.SourceSelector, chains),
		"dest":            chainReference(record.DestSelector, chains),
		"sequenceNumber":  record.SequenceNumber,
		"sender":          nullableHex(record.Sender),
		"receiver":        nullableHex(record.Receiver),
		"sentAt":          nullableTimestamp(record.SentAt),
		"send":            nil,
		"sourceReady":     nil,
		"committedAt":     nullableTimestamp(record.CommittedAt),
		"commit":          nil,
		"executedAt":      nil,
		"execution":       nil,
		"attempts":        record.Attempts,
		"failedAttempts":  record.FailedAttempts,
		"firstAttemptAt":  nullableTimestamp(record.FirstAttemptAt),
		"lastAttemptAt":   nullableTimestamp(record.LastAttemptAt),
		"flags":           flags,
		"assessment": object{"provenance": core.Inferred, "rule": core.RuleExecutionDelay,
			"reason": assessment.Reason},
		"orderingTime": timestamp(record.OrderingTime),
		"updatedAt":    timestamp(record.UpdatedAt),
	}
	if completeSendPointer(record) {
		item["send"] = object{"chainSelector": record.SourceSelector,
			"blockNumber": *record.SendBlockNumber, "blockHash": hexBytes(record.SendBlockHash),
			"logIndex": *record.SendLogIndex, "txHash": hexBytes(record.SendTxHash),
			"at": timestamp(*record.SentAt), "final": record.SourceFinal}
	}
	if completeSourceReadinessInput(record) {
		ready, err := sourceReadiness(record, chains)
		if err != nil {
			return nil, assessment, err
		}
		item["sourceReady"] = ready
	}
	if completeCommitPointer(record) {
		item["commit"] = object{"chainSelector": record.DestSelector,
			"blockNumber": *record.CommitBlockNumber, "blockHash": hexBytes(record.CommitBlockHash),
			"logIndex": *record.CommitLogIndex, "rootIndex": *record.CommitRootIndex,
			"txHash": hexBytes(record.CommitTxHash), "at": timestamp(*record.CommittedAt),
			"final": record.CommitFinal}
	}
	if completeExecutionPointer(record) {
		item["execution"] = object{"chainSelector": record.DestSelector,
			"blockNumber": *record.ExecBlockNumber, "blockHash": hexBytes(record.ExecBlockHash),
			"logIndex": *record.ExecLogIndex, "txHash": hexBytes(record.ExecTxHash),
			"at": timestamp(*record.ExecTime), "final": record.ExecFinal,
			"success": *record.ExecSuccess, "offRamp": hexBytes(record.OffRamp)}
		if *record.ExecSuccess {
			item["executedAt"] = timestamp(*record.ExecTime)
		}
	}
	return item, assessment, nil
}

func completeSendPointer(record messageRecord) bool {
	return record.SendChainID != nil && record.SendBlockNumber != nil && len(record.SendBlockHash) == 32 &&
		record.SendLogIndex != nil && len(record.SendTxHash) == 32 && record.SentAt != nil
}

func completeSourceReadinessInput(record messageRecord) bool {
	return completeSendPointer(record) && record.FinalityMode != nil
}

func completeCommitPointer(record messageRecord) bool {
	return record.CommitChainID != nil && record.CommitBlockNumber != nil && len(record.CommitBlockHash) == 32 &&
		record.CommitLogIndex != nil && record.CommitRootIndex != nil && len(record.CommitTxHash) == 32 &&
		record.CommittedAt != nil
}

func completeExecutionPointer(record messageRecord) bool {
	return record.ExecChainID != nil && record.ExecBlockNumber != nil && len(record.ExecBlockHash) == 32 &&
		record.ExecLogIndex != nil && len(record.ExecTxHash) == 32 && record.ExecTime != nil &&
		record.ExecSuccess != nil && len(record.OffRamp) > 0
}

func sourceReadiness(record messageRecord, chains map[string]chainRecord) (object, error) {
	chain, ok := chains[record.SourceSelector]
	if !ok {
		return nil, fmt.Errorf("send source chain %s is absent", record.SourceSelector)
	}
	requested := object{"mode": *record.FinalityMode, "depth": nil, "raw": nil}
	if record.FinalityDepth != nil && *record.FinalityDepth > 0 {
		requested["depth"] = *record.FinalityDepth
	}
	if record.FinalityRaw != nil {
		requested["raw"] = hexBytes(record.FinalityRaw)
	}
	return object{
		"provenance":       core.Inferred,
		"rule":             core.RuleSourceReady,
		"ready":            record.SourceReady,
		"readyBy":          record.ReadyBy,
		"readyBlockNumber": record.ReadyBlock,
		"readyHeadTime":    nullableTimestamp(record.ReadyHeadTime),
		"readyObservedAt":  nullableTimestamp(record.ReadyObservedAt),
		"witnessed":        record.ReadyWitnessed,
		"inputs": object{
			"sendChainSelector": record.SourceSelector,
			"sendBlockNumber":   *record.SendBlockNumber,
			"requestedFinality": requested,
			"finalityPolicy":    chain.Policy,
		},
	}, nil
}

func chainReference(selector string, chains map[string]chainRecord) object {
	chain, ok := chains[selector]
	if !ok || !chain.Indexed {
		return object{"selector": selector, "indexed": false, "chainId": nil,
			"name": nil, "displayName": nil, "dataSource": nil}
	}
	return object{"selector": selector, "indexed": true, "chainId": chain.ChainID,
		"name": chain.Name, "displayName": chain.DisplayName, "dataSource": chain.DataSource}
}

func laneDataSource(source, dest string, chains map[string]chainRecord) core.DataSource {
	if chain, ok := chains[source]; ok && chain.DataSource == core.DataSimulated {
		return core.DataSimulated
	}
	if chain, ok := chains[dest]; ok && chain.DataSource == core.DataSimulated {
		return core.DataSimulated
	}
	return core.DataLive
}

func (s *Server) getMessage(ctx context.Context, tx pgx.Tx, r *http.Request) (queryResult, *apiError) {
	if err := rejectUnknownParameters(r); err != nil {
		return queryResult{}, badRequest(err)
	}
	id, err := parseHash(r.PathValue("messageId"))
	if err != nil {
		return queryResult{}, badRequest(fmt.Errorf("malformed messageId"))
	}
	views, err := s.loadDestinationViews(ctx, tx)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	chains, err := s.loadChains(ctx, tx)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	record, err := scanMessage(tx.QueryRow(ctx, messageSelect+` WHERE m.message_id = $1 AND m.state IS NOT NULL`, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return queryResult{}, notFound("no message with this id")
		}
		return queryResult{}, internalError(err)
	}
	summary, assessment, err := s.messageSummary(record, chains, views)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	detail, err := s.messageDetail(ctx, tx, record, summary, assessment, chains, views)
	if err != nil {
		return queryResult{}, internalError(err)
	}
	return queryResult{Status: http.StatusOK, Body: detail}, nil
}

func destinationObject(view core.DestinationView) object {
	return object{"indexed": view.Indexed, "status": nullableString(string(view.Status), view.Indexed),
		"seenUntil": optionalTime(view.SeenUntil), "seenAt": optionalTime(view.SeenAt),
		"liveFrom": optionalTime(view.LiveFrom), "coverageFrom": optionalTime(view.CoverageFrom),
		"catchingUp": view.CatchingUp, "incomplete": view.Incomplete}
}

func nullableString(value string, present bool) any {
	if !present || value == "" {
		return nil
	}
	return value
}

func secondsBetween(later, earlier time.Time) int64 {
	seconds := int64(later.Sub(earlier) / time.Second)
	if seconds < 0 {
		return 0
	}
	return seconds
}

func (s *Server) messageDetail(ctx context.Context, tx pgx.Tx, record messageRecord, summary object,
	assessment core.Assessment, chains map[string]chainRecord, views map[string]destinationInfo,
) (object, error) {
	laneID := record.SourceSelector + "-" + record.DestSelector
	info := views[laneID]
	thresholds := s.config.thresholds(laneID)
	var manual any
	if info.ManualThresholdKnown && record.Version == core.Version16 {
		manual = int64(info.ManualThreshold / time.Second)
	}
	summary["expectations"] = object{
		"provenance": core.Inferred, "rule": core.RuleExecutionDelay, "reason": assessment.Reason,
		"base": optionalTime(assessment.Base), "baseWitnessed": nullableBool(assessment.BaseWitnessed, assessment.Reason == core.AssessAssessed),
		"executionDue": optionalTime(assessment.ExecutionDue), "stalledAt": optionalTime(assessment.StalledAt),
		"inputs": object{"delayedAfterSeconds": int64(thresholds.DelayedAfter / time.Second),
			"stalledAfterSeconds":             int64(thresholds.StalledAfter / time.Second),
			"manualExecutionThresholdSeconds": manual, "destination": destinationObject(info.View)},
	}
	summary["latency"] = messageLatency(record)
	summary["anomalies"] = nonNilStrings(record.Anomalies)
	events, timeline, sendDetails, err := s.loadMessageEvents(ctx, tx, record, chains)
	if err != nil {
		return nil, err
	}
	summary["events"] = events
	summary["timeline"] = timeline
	summary["sendDetails"] = sendDetails
	return summary, nil
}

func nullableBool(value bool, present bool) any {
	if !present {
		return nil
	}
	return value
}

func messageLatency(record messageRecord) object {
	result := object{"endToEnd": nil, "commit": nil, "sourceFinality": nil, "executionAfterReady": nil}
	if record.SentAt != nil && record.ExecTime != nil && record.ExecSuccess != nil && *record.ExecSuccess {
		result["endToEnd"] = latencyObject(secondsBetween(*record.ExecTime, *record.SentAt), core.Observed, nil, false)
	}
	if record.SentAt != nil && record.CommittedAt != nil {
		result["commit"] = latencyObject(secondsBetween(*record.CommittedAt, *record.SentAt), core.Observed, nil, false)
	}
	if record.SentAt != nil && record.ReadyHeadTime != nil && record.ReadyWitnessed {
		rule := core.RuleSourceReady
		result["sourceFinality"] = latencyObject(secondsBetween(*record.ReadyHeadTime, *record.SentAt), core.Inferred, &rule, false)
	}
	if record.ReadyHeadTime != nil && record.ExecTime != nil && record.ExecSuccess != nil && *record.ExecSuccess {
		rule := core.RuleSourceReady
		result["executionAfterReady"] = latencyObject(secondsBetween(*record.ExecTime, *record.ReadyHeadTime),
			core.Inferred, &rule, !record.ReadyWitnessed)
	}
	return result
}

func latencyObject(seconds int64, provenance core.Provenance, rule *string, lowerBound bool) object {
	return object{"seconds": seconds, "provenance": provenance, "rule": rule, "lowerBound": lowerBound}
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}
