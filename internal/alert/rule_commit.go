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
		roots, limitReached, err := r.candidates(ctx, tx, dest, true, r.cfg.ScanLimit)
		if err != nil {
			return nil, err
		}
		missing := make([]missingRoot, 0)
		total := 0
		for _, root := range roots {
			first, count, err := missingSequences(ctx, tx, item.source, root)
			if err != nil {
				return nil, err
			}
			if count == 0 {
				continue
			}
			total += count
			missing = append(missing, missingRoot{root: root, first: first, count: count})
		}
		if total > 0 {
			evidence := messageEvidence(total, limitReached, missing[0].root.blockTime, nil)
			for _, root := range missing[:min(len(missing), r.cfg.EvidenceLimit)] {
				evidence = append(evidence,
					core.Evidence{Label: "root", Value: root.root.merkleRoot.Hex()},
					core.Evidence{Label: "firstMissingSequence", Value: strconv.FormatUint(root.first, 10)},
				)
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
			result.Expired, err = r.hasExpiredEvidence(ctx, tx, dest)
			if err != nil {
				return nil, err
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
	withLookback bool,
	limit int,
) ([]commitCandidate, bool, error) {
	query := `
SELECT chain_id, block_hash, log_index, root_index, block_time, offramp,
       min_seq_nr, max_seq_nr, merkle_root
FROM commit_roots
WHERE chain_id = $1 AND source_selector = $2::numeric AND canonical
  AND block_time > $3
  AND block_time <= $4`
	args := []any{
		dest.lane.destID, dest.lane.source.String(), dest.view.CoverageFrom,
		dest.view.SeenUntil.Add(-r.cfg.CommitExecutionBudget),
	}
	if withLookback {
		query += "\n  AND block_time >= $5\nORDER BY block_time, block_hash, log_index, root_index\nLIMIT $6"
		args = append(args, dest.view.SeenUntil.Add(-r.cfg.CommitLookback), limit)
	} else {
		query += "\nORDER BY block_time, block_hash, log_index, root_index\nLIMIT $5"
		args = append(args, limit)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, false, store.Classify(err)
	}
	defer rows.Close()
	result := make([]commitCandidate, 0, min(limit, 64))
	for rows.Next() {
		var (
			root                     commitCandidate
			blockHash, merkleRoot    []byte
			minSequence, maxSequence int64
		)
		if err := rows.Scan(&root.chainID, &blockHash, &root.logIndex, &root.rootIndex,
			&root.blockTime, &root.offramp, &minSequence, &maxSequence, &merkleRoot); err != nil {
			return nil, false, store.Classify(err)
		}
		root.blockHash, err = scanHash(blockHash)
		if err != nil {
			return nil, false, err
		}
		root.merkleRoot, err = scanHash(merkleRoot)
		if err != nil {
			return nil, false, err
		}
		root.minSequence = uint64(minSequence) // #nosec G115 -- constrained non-negative by the schema.
		root.maxSequence = uint64(maxSequence) // #nosec G115 -- constrained non-negative by the schema.
		result = append(result, root)
	}
	if err := rows.Err(); err != nil {
		return nil, false, store.Classify(err)
	}
	return result, len(result) == limit, nil
}

func missingSequences(
	ctx context.Context,
	tx pgx.Tx,
	source core.ChainSelector,
	root commitCandidate,
) (uint64, int, error) {
	rows, err := tx.Query(ctx, `
SELECT sequence_number
FROM message_executions
WHERE chain_id = $1 AND offramp = $2 AND source_selector = $3::numeric
  AND sequence_number BETWEEN $4 AND $5 AND canonical
ORDER BY sequence_number`, root.chainID, root.offramp, source.String(), root.minSequence, root.maxSequence)
	if err != nil {
		return 0, 0, store.Classify(err)
	}
	seen := make(map[uint64]struct{})
	for rows.Next() {
		var sequence int64
		if err := rows.Scan(&sequence); err != nil {
			rows.Close()
			return 0, 0, store.Classify(err)
		}
		seen[uint64(sequence)] = struct{}{} // #nosec G115 -- constrained non-negative by the schema.
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, 0, store.Classify(err)
	}
	var first uint64
	count := 0
	for sequence := root.minSequence; ; sequence++ {
		if _, exists := seen[sequence]; !exists {
			if count == 0 {
				first = sequence
			}
			count++
		}
		if sequence == root.maxSequence {
			break
		}
	}
	return first, count, nil
}

func (r *commitRule) hasExpiredEvidence(ctx context.Context, tx pgx.Tx, dest destination) (bool, error) {
	var exists bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT 1
    FROM commit_roots root
    WHERE root.chain_id = $1 AND root.source_selector = $2::numeric AND root.canonical
      AND root.block_time > $3 AND root.block_time <= $4
      AND EXISTS (
          SELECT 1 FROM generate_series(root.min_seq_nr, root.max_seq_nr) AS seq(n)
          WHERE NOT EXISTS (
              SELECT 1 FROM message_executions execution
              WHERE execution.chain_id = root.chain_id
                AND execution.offramp = root.offramp
                AND execution.source_selector = root.source_selector
                AND execution.sequence_number = seq.n
                AND execution.canonical
          )
      )
    LIMIT 1
)`, dest.lane.destID, dest.lane.source.String(), dest.view.CoverageFrom,
		dest.view.SeenUntil.Add(-r.cfg.CommitExecutionBudget)).Scan(&exists)
	return exists, store.Classify(err)
}
