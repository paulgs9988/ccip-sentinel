package alert

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

type commitRule struct{ ruleBase }

type commitCandidate struct {
	chainID     core.ChainID
	blockHash   core.Hash
	logIndex    int
	rootIndex   int
	blockTime   time.Time
	offramp     []byte
	minSequence uint64
	maxSequence uint64
	merkleRoot  core.Hash
}

type missingRoot struct {
	root  commitCandidate
	first uint64
	count int
}

const (
	commitCandidatesQuery = `
SELECT chain_id, block_hash, log_index, root_index, block_time, offramp,
       min_seq_nr, max_seq_nr, merkle_root
FROM commit_roots
WHERE chain_id = $1 AND source_selector = $2::numeric AND canonical
  AND block_time > $3
  AND block_time <= $4
  AND block_time >= $5
ORDER BY block_time, block_hash, log_index, root_index
LIMIT $6`
	commitExpiredRootsQuery = `
SELECT root.chain_id, root.block_hash, root.log_index, root.root_index,
       root.block_time, root.offramp, root.min_seq_nr, root.max_seq_nr,
       root.merkle_root
FROM jsonb_to_recordset($1::jsonb) AS ref(block_hash text, log_index integer, root_index integer)
JOIN commit_roots root
  ON root.chain_id = $2
 AND root.block_hash = decode(ref.block_hash, 'hex')
 AND root.log_index = ref.log_index
 AND root.root_index = ref.root_index
WHERE root.source_selector = $3::numeric AND root.canonical
ORDER BY root.block_time, root.block_hash, root.log_index, root.root_index`
	missingSequencesQuery = `
WITH roots AS (
    SELECT ordinal, decode(offramp, 'hex') AS offramp, min_seq, max_seq
    FROM jsonb_to_recordset($1::jsonb)
      AS root(ordinal integer, offramp text, min_seq bigint, max_seq bigint)
), execution_sequences AS (
    SELECT root.ordinal, root.min_seq, root.max_seq, execution.sequence_number
    FROM roots root
    CROSS JOIN LATERAL (
        SELECT DISTINCT candidate.sequence_number
        FROM message_executions candidate
        WHERE candidate.chain_id = $2
          AND candidate.offramp = root.offramp
          AND candidate.source_selector = $3::numeric
          AND candidate.sequence_number BETWEEN root.min_seq AND root.max_seq
          AND candidate.canonical
        -- Keep the range lookup correlated. Without this harmless fence the
        -- planner can turn disjoint ranges into an all-roots hash join.
        OFFSET 0
    ) execution
), ordered AS (
    SELECT ordinal, min_seq, max_seq, sequence_number,
           lead(sequence_number) OVER (PARTITION BY ordinal ORDER BY sequence_number) AS next_sequence
    FROM execution_sequences
), stats AS (
    SELECT ordinal, count(*) AS seen, min(sequence_number) AS first_seen,
           min(sequence_number + 1) FILTER (
             WHERE next_sequence > sequence_number + 1
                OR (next_sequence IS NULL AND sequence_number < max_seq)
           ) AS first_gap
    FROM ordered
    GROUP BY ordinal
)
SELECT root.ordinal, root.min_seq, root.max_seq, COALESCE(stats.seen, 0),
       stats.first_seen, stats.first_gap
FROM roots root
LEFT JOIN stats USING (ordinal)
ORDER BY root.ordinal`
)

func (r *commitRule) Evaluate(ctx context.Context, tx pgx.Tx, at time.Time) ([]Result, error) {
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
		roots, limitReached, err := r.candidates(ctx, tx, dest, r.cfg.ScanLimit)
		if err != nil {
			return nil, err
		}
		missing, err := missingSequences(ctx, tx, item.source, roots)
		if err != nil {
			return nil, err
		}
		total := 0
		for _, root := range missing {
			total += root.count
		}
		if total > 0 {
			evidence := messageEvidence(total, limitReached, missing[0].root.blockTime, nil)
			for _, root := range missing[:min(len(missing), r.cfg.EvidenceLimit)] {
				evidence = append(evidence,
					core.Evidence{Label: "root", Value: root.root.merkleRoot.Hex()},
					core.Evidence{Label: "rootRef", Value: rootReference(root.root)},
					core.Evidence{Label: "firstMissingSequence", Value: strconv.FormatUint(root.first, 10)},
				)
			}
			if !limitReached && len(missing) <= r.cfg.EvidenceLimit {
				evidence = append(evidence, core.Evidence{Label: "rootSetComplete", Value: "true"})
			}
			summary := fmt.Sprintf("%d committed sequence numbers have no execution attempt", total)
			if limitReached {
				summary = fmt.Sprintf("at least %d committed sequence numbers have no execution attempt", total)
			}
			incident := laneIncident(r.kind, item, core.SeverityWarning,
				"Committed messages have no execution attempt", summary, evidence, at)
			results = append(results, Result{Key: item.key(), State: ResultFinding, Incident: incident})
			continue
		}
		if dest.view.CatchingUp || limitReached {
			results = append(results, Result{Key: item.key(), State: ResultUnknown})
			continue
		}
		result := Result{Key: item.key(), State: ResultClear}
		if _, wasOpen := open[item.key()]; wasOpen {
			var known bool
			result.Expired, known, err = r.hasExpiredEvidence(ctx, tx, dest)
			if err != nil {
				return nil, err
			}
			if !known {
				result.State = ResultUnknown
			}
		}
		results = append(results, result)
	}
	return appendMissingOpen(results, open), nil
}

func (r *commitRule) candidates(
	ctx context.Context,
	tx pgx.Tx,
	dest destination,
	limit int,
) ([]commitCandidate, bool, error) {
	args := []any{
		dest.lane.destID, dest.lane.source.String(), dest.view.CoverageFrom,
		dest.view.SeenUntil.Add(-r.cfg.CommitExecutionBudget), dest.view.SeenUntil.Add(-r.cfg.CommitLookback), limit,
	}
	rows, err := tx.Query(ctx, commitCandidatesQuery, args...)
	if err != nil {
		return nil, false, store.Classify(err)
	}
	result, err := scanCommitCandidates(rows, limit)
	if err != nil {
		return nil, false, err
	}
	return result, len(result) == limit, nil
}

func scanCommitCandidates(rows pgx.Rows, capacity int) ([]commitCandidate, error) {
	defer rows.Close()
	result := make([]commitCandidate, 0, min(capacity, 64))
	for rows.Next() {
		var (
			root                     commitCandidate
			blockHash, merkleRoot    []byte
			minSequence, maxSequence int64
		)
		if err := rows.Scan(&root.chainID, &blockHash, &root.logIndex, &root.rootIndex,
			&root.blockTime, &root.offramp, &minSequence, &maxSequence, &merkleRoot); err != nil {
			return nil, store.Classify(err)
		}
		var err error
		root.blockHash, err = scanHash(blockHash)
		if err != nil {
			return nil, err
		}
		root.merkleRoot, err = scanHash(merkleRoot)
		if err != nil {
			return nil, err
		}
		root.minSequence = uint64(minSequence) // #nosec G115 -- constrained non-negative by the schema.
		root.maxSequence = uint64(maxSequence) // #nosec G115 -- constrained non-negative by the schema.
		result = append(result, root)
	}
	if err := rows.Err(); err != nil {
		return nil, store.Classify(err)
	}
	return result, nil
}

func missingSequences(
	ctx context.Context,
	tx pgx.Tx,
	source core.ChainSelector,
	roots []commitCandidate,
) ([]missingRoot, error) {
	if len(roots) == 0 {
		return nil, nil
	}
	type rootArg struct {
		Ordinal int    `json:"ordinal"`
		Offramp string `json:"offramp"`
		Min     uint64 `json:"min_seq"`
		Max     uint64 `json:"max_seq"`
	}
	args := make([]rootArg, len(roots))
	for i, root := range roots {
		args[i] = rootArg{Ordinal: i, Offramp: hex.EncodeToString(root.offramp), Min: root.minSequence, Max: root.maxSequence}
	}
	encoded, err := json.Marshal(args)
	if err != nil {
		return nil, fmt.Errorf("encode commit roots: %w", err)
	}
	rows, err := tx.Query(ctx, missingSequencesQuery, encoded, roots[0].chainID, source.String())
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	result := make([]missingRoot, 0)
	for rows.Next() {
		var ordinal int
		var minSequence, maxSequence, seen int64
		var firstSeen, firstGap *int64
		if err := rows.Scan(&ordinal, &minSequence, &maxSequence, &seen, &firstSeen, &firstGap); err != nil {
			return nil, store.Classify(err)
		}
		span := maxSequence - minSequence + 1
		count := int(span - seen)
		if count == 0 {
			continue
		}
		first := minSequence
		if firstSeen != nil && *firstSeen == minSequence && firstGap != nil {
			first = *firstGap
		}
		result = append(result, missingRoot{root: roots[ordinal], first: uint64(first), count: count}) // #nosec G115 -- schema values are non-negative.
	}
	return result, store.Classify(rows.Err())
}

func (r *commitRule) hasExpiredEvidence(ctx context.Context, tx pgx.Tx, dest destination) (bool, bool, error) {
	var encoded []byte
	if err := tx.QueryRow(ctx, `
SELECT evidence FROM incidents
WHERE kind = $1 AND dedup_key = $2 AND status = 'open'`, r.kind, dest.lane.key()).Scan(&encoded); err != nil {
		return false, false, store.Classify(err)
	}
	var evidence []core.Evidence
	if err := json.Unmarshal(encoded, &evidence); err != nil {
		return false, false, fmt.Errorf("decode incident evidence: %w", err)
	}
	type rootRef struct {
		BlockHash string `json:"block_hash"`
		LogIndex  int    `json:"log_index"`
		RootIndex int    `json:"root_index"`
	}
	var refs []rootRef
	complete := false
	for _, item := range evidence {
		switch item.Label {
		case "rootRef":
			parts := strings.Split(item.Value, ":")
			if len(parts) != 3 {
				return false, false, nil
			}
			logIndex, logOK := parseEvidenceInt(parts[1])
			rootIndex, rootOK := parseEvidenceInt(parts[2])
			if !logOK || !rootOK {
				return false, false, nil
			}
			refs = append(refs, rootRef{BlockHash: strings.TrimPrefix(parts[0], "0x"), LogIndex: logIndex, RootIndex: rootIndex})
		case "rootSetComplete":
			complete = item.Value == "true"
		}
	}
	if len(refs) == 0 {
		return false, false, nil
	}
	refJSON, err := json.Marshal(refs)
	if err != nil {
		return false, false, fmt.Errorf("encode incident root evidence: %w", err)
	}
	rows, err := tx.Query(ctx, commitExpiredRootsQuery, refJSON, dest.lane.destID, dest.lane.source.String())
	if err != nil {
		return false, false, store.Classify(err)
	}
	roots, err := scanCommitCandidates(rows, len(refs))
	if err != nil {
		return false, false, err
	}
	missing, err := missingSequences(ctx, tx, dest.lane.source, roots)
	if err != nil {
		return false, false, err
	}
	if len(missing) > 0 {
		// Only roots named by the incident are probed, so work is bounded by
		// EvidenceLimit. A still-missing named root that no longer appears in
		// the current lookback aged out; it cannot be reported as cleared.
		return true, true, nil
	}
	return false, complete, nil
}

func rootReference(root commitCandidate) string {
	return root.blockHash.Hex() + ":" + strconv.Itoa(root.logIndex) + ":" + strconv.Itoa(root.rootIndex)
}

func parseEvidenceInt(value string) (int, bool) {
	parsed, err := strconv.Atoi(value)
	return parsed, err == nil
}
