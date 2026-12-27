package ingest

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

// InspectState says whether InspectChain found a trustworthy rewind boundary.
type InspectState string

const (
	// InspectDetermined means Agreement is the highest stored block whose hash
	// the provider still serves. FirstMismatch is the first stored block above
	// it that the downward walk found to differ, when there was one.
	InspectDetermined InspectState = "determined"
	// InspectUndetermined means no stored block agreed, or a provider answer
	// was unavailable at one of the inspected heights.
	InspectUndetermined InspectState = "undetermined"
)

// InspectResult is the evidence returned by InspectChain.
type InspectResult struct {
	State         InspectState
	Agreement     *core.BlockRef
	FirstMismatch *core.BlockRef
	Provider      string
	Reason        string
}

// InspectChain walks stored canonical log-block hashes downward from the
// recorded finalized height and compares them with one pinned provider. It
// changes no state.
func InspectChain(
	ctx context.Context,
	pool *pgxpool.Pool,
	chain core.ChainID,
	client core.ChainClient,
	batchSize int,
) (InspectResult, error) {
	if pool == nil || client == nil || chain == 0 || batchSize < 1 || client.ChainID() != chain {
		return InspectResult{}, core.Errorf(core.KindInvalidRequest, "ingest.inspect", "invalid inspection request")
	}
	result := InspectResult{State: InspectUndetermined, Provider: providerName(client)}
	var finalized *uint64
	if err := pool.QueryRow(ctx, `SELECT finalized_number FROM chain_state WHERE chain_id = $1`, chain).
		Scan(&finalized); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			result.Reason = "the chain has no recorded position"
			return result, nil
		}
		return InspectResult{}, store.Classify(err)
	}
	if finalized == nil {
		result.Reason = "the chain has no recorded finalized block"
		return result, nil
	}
	before := *finalized
	visited := false
	for {
		rows, err := pool.Query(ctx, `SELECT block_number,
       decode(min(encode(block_hash, 'hex')), 'hex'), count(DISTINCT block_hash)
FROM raw_logs
WHERE chain_id = $1 AND canonical AND block_number <= $2
GROUP BY block_number
ORDER BY block_number DESC
LIMIT $3`, chain, before, batchSize)
		if err != nil {
			return InspectResult{}, store.Classify(err)
		}
		stored := make([]core.BlockRef, 0, batchSize)
		for rows.Next() {
			var ref core.BlockRef
			var hashBytes []byte
			var hashCount int
			if err := rows.Scan(&ref.Number, &hashBytes, &hashCount); err != nil {
				rows.Close()
				return InspectResult{}, store.Classify(err)
			}
			ref.Hash, err = core.HashFromBytes(hashBytes)
			if err != nil {
				rows.Close()
				return InspectResult{}, core.E(core.KindUnknown, "ingest.inspect", err)
			}
			if hashCount != 1 {
				rows.Close()
				result.Reason = fmt.Sprintf("more than one stored canonical block exists at height %d", ref.Number)
				return result, nil
			}
			stored = append(stored, ref)
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return InspectResult{}, store.Classify(rowsErr)
		}
		if len(stored) == 0 {
			if !visited {
				result.Reason = "no stored canonical log block is available at or below finality"
			} else {
				result.Reason = "no stored canonical log block agrees with the provider"
			}
			return result, nil
		}
		visited = true
		numbers := make([]uint64, len(stored))
		for index := range stored {
			numbers[index] = stored[index].Number
		}
		headers, headerErr := client.HeadersByNumbers(ctx, numbers)
		if headerErr != nil {
			result.Reason = "provider could not return every inspected header: " + headerErr.Error()
			return result, nil //nolint:nilerr // Provider failure makes the inspection undetermined.
		}
		if len(headers) != len(numbers) {
			result.Reason = fmt.Sprintf("provider returned %d headers for %d requested heights", len(headers), len(numbers))
			return result, nil
		}
		for index, header := range headers {
			storedRef := stored[index]
			if header.Number != storedRef.Number || header.Hash.IsZero() {
				result.Reason = fmt.Sprintf("provider returned no usable header at height %d", storedRef.Number)
				return result, nil
			}
			if header.Hash != storedRef.Hash {
				copy := storedRef
				result.FirstMismatch = &copy
				continue
			}
			copy := storedRef
			result.Agreement = &copy
			result.State = InspectDetermined
			result.Reason = ""
			return result, nil
		}
		lowest := stored[len(stored)-1].Number
		if lowest == 0 {
			result.Reason = "no stored canonical log block agrees with the provider"
			return result, nil
		}
		before = lowest - 1
	}
}

func providerName(client core.ChainClient) string {
	if named, ok := client.(core.ProviderNamer); ok {
		return named.ProviderName()
	}
	return ""
}

type resumeCursor struct {
	stream        string
	kind          string
	fromBlock     uint64
	fromBlockTime time.Time
	nextBlock     uint64
	status        string
	haltKind      string
}

type rewindEvidence struct {
	ancestor core.Header
	first    core.Header
	newHead  core.Header
}

// ResumeChain revokes the chain lease and reactivates its halted live stream
// in one transaction. With rewindTo it first takes back all canonical raw-log
// effects above that height and rewinds every affected backfill cursor.
func ResumeChain(
	ctx context.Context,
	pool *pgxpool.Pool,
	chain core.ChainID,
	rewindTo *uint64,
	leases core.LeaseManager,
	window core.BlockWindowWriter,
	incidents core.IncidentStore,
	sink core.LogSink,
	client core.ChainClient,
	clock core.Clock,
	registry prometheus.Registerer,
) error {
	if pool == nil || leases == nil || window == nil || incidents == nil || sink == nil ||
		clock == nil || registry == nil || chain == 0 {
		return core.Errorf(core.KindInvalidRequest, "ingest.resume", "invalid resume request")
	}
	var evidence rewindEvidence
	if rewindTo != nil {
		if client == nil || client.ChainID() != chain || *rewindTo == ^uint64(0) {
			return core.Errorf(core.KindInvalidRequest, "ingest.resume", "invalid rewind provider or block")
		}
		var recordedFinalized *uint64
		var liveFrom uint64
		if err := pool.QueryRow(
			ctx, `SELECT s.finalized_number, c.from_block
FROM chain_state s
JOIN ingest_cursors c USING (chain_id)
WHERE s.chain_id = $1 AND c.stream = 'live'`, chain,
		).Scan(&recordedFinalized, &liveFrom); err != nil {
			return store.Classify(err)
		}
		if recordedFinalized == nil || *rewindTo >= *recordedFinalized {
			return core.Errorf(core.KindInvalidRequest, "ingest.resume",
				"rewind block %d must be below the recorded finalized block", *rewindTo)
		}
		var err error
		evidence.ancestor, err = client.HeaderByNumber(ctx, *rewindTo)
		if err != nil {
			return err
		}
		first := max(*rewindTo+1, liveFrom)
		evidence.first, err = client.HeaderByNumber(ctx, first)
		if err != nil {
			return err
		}
		evidence.newHead, err = client.HeaderByTag(ctx, core.TagLatest)
		if err != nil {
			return err
		}
		if evidence.ancestor.Number != *rewindTo || evidence.first.Number != first ||
			evidence.newHead.Number < *rewindTo {
			return core.Errorf(core.KindInconsistent, "ingest.resume", "provider returned inconsistent rewind headers")
		}
	}
	metrics, err := newEngineMetrics(registry)
	if err != nil {
		return err
	}
	var chainName string
	if err := pool.QueryRow(ctx, `SELECT name FROM chains WHERE chain_id = $1`, chain).Scan(&chainName); err != nil {
		return store.Classify(err)
	}
	now := clock.Now()
	logsOrphaned := 0
	err = store.InTx(ctx, pool, func(tx pgx.Tx) error {
		leaseName := "ingest/" + chain.String()
		if err := leases.Revoke(ctx, tx, leaseName, now); err != nil {
			return err
		}
		cursor, err := lockResumeCursor(ctx, tx, chain, "live")
		if err != nil {
			return err
		}
		if cursor.status != "halted" {
			return core.Errorf(core.KindInvalidRequest, "ingest.resume", "live stream is not halted")
		}
		if rewindTo != nil {
			position, err := scanRecordedPosition(tx.QueryRow(
				ctx, recordedPositionQuery+` FOR UPDATE`, chain,
			))
			if err != nil {
				return err
			}
			block := *rewindTo
			if !position.finalizedKnown || block >= position.finalized.Number {
				return core.Errorf(core.KindInvalidRequest, "ingest.resume",
					"rewind block %d must be below the recorded finalized block", block)
			}
			if !position.headKnown || position.head.Number <= block {
				return core.Errorf(core.KindUnknown, "ingest.resume", "recorded head does not extend above rewind block")
			}
			if _, err := window.Orphan(ctx, tx, chain, block, now); err != nil {
				return err
			}
			reverted, count, err := orphanRawLogsForChain(ctx, tx, chain, block, now)
			if err != nil {
				return err
			}
			logsOrphaned = count
			if err := sink.Project(ctx, tx, core.Change{
				ChainID:  chain,
				At:       now,
				Reverted: reverted,
			}); err != nil {
				return err
			}
			if err := insertResumeReorg(
				ctx, tx, chain, block, position.head, evidence, len(reverted), count, now,
			); err != nil {
				return err
			}
			if err := window.Rewind(ctx, tx, chain, block, now); err != nil {
				return err
			}
			rows, err := tx.Query(ctx, `SELECT stream, status
FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND to_block > $2
FOR UPDATE`, chain, block)
			if err != nil {
				return store.Classify(err)
			}
			affected := make([]string, 0)
			for rows.Next() {
				var stream, status string
				if err := rows.Scan(&stream, &status); err != nil {
					rows.Close()
					return store.Classify(err)
				}
				if status == "halted" {
					affected = append(affected, stream)
				}
			}
			rowsErr := rows.Err()
			rows.Close()
			if rowsErr != nil {
				return store.Classify(rowsErr)
			}
			if _, err := tx.Exec(ctx, `UPDATE ingest_cursors
SET next_block = LEAST(next_block, GREATEST(from_block, $2 + 1)),
	status = 'active', halt_kind = NULL, status_reason = NULL,
	created_head_time = $3, updated_at = $4
WHERE chain_id = $1 AND kind = 'backfill' AND to_block > $2`,
				chain, block, evidence.newHead.Time, now); err != nil {
				return store.Classify(err)
			}
			for _, stream := range affected {
				if _, err := incidents.Resolve(
					ctx, tx, core.IncidentChainHalted, backfillIncidentKey(chain, stream),
					core.ResolutionCleared, now,
				); err != nil {
					return err
				}
			}
			cursor.nextBlock = max(block+1, cursor.fromBlock)
			if block < cursor.fromBlock {
				cursor.fromBlockTime = evidence.first.Time
			}
		}

		result, err := tx.Exec(ctx, `UPDATE ingest_cursors
SET from_block_time = $2, next_block = $3,
    status = 'active', halt_kind = NULL, status_reason = NULL, updated_at = $4
WHERE chain_id = $1 AND stream = 'live'`, chain,
			cursor.fromBlockTime, cursor.nextBlock, now)
		if err != nil {
			return store.Classify(err)
		}
		if result.RowsAffected() != 1 {
			return core.Errorf(core.KindUnknown, "ingest.resume", "live stream disappeared")
		}
		if err := window.SetStatus(
			ctx, tx, chain, core.ChainSyncing, "ingestion resumed", now,
		); err != nil {
			return err
		}
		incidentKind := core.IncidentChainHalted
		if cursor.haltKind == "finality_violation" {
			incidentKind = core.IncidentReorgBeyondFinality
		}
		_, err = incidents.Resolve(
			ctx, tx, incidentKind, chain.String(), core.ResolutionCleared, now,
		)
		return err
	})
	if err == nil && logsOrphaned > 0 {
		metrics.logsOrphaned.WithLabelValues(chainName).Add(float64(logsOrphaned))
	}
	return err
}

func insertResumeReorg(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	ancestor uint64,
	oldTip core.BlockRef,
	evidence rewindEvidence,
	blocksOrphaned int,
	logsOrphaned int,
	at time.Time,
) error {
	if oldTip.Number <= ancestor {
		return core.Errorf(core.KindUnknown, "ingest.resume", "rewind does not precede the recorded tip")
	}
	_, err := tx.Exec(ctx, `INSERT INTO reorgs (
chain_id, detected_at, ancestor_number, ancestor_hash,
old_tip_number, old_tip_hash, new_head_number, new_head_hash,
depth, blocks_orphaned, logs_orphaned, beyond_finality
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, FALSE)`,
		chain, at, ancestor, evidence.ancestor.Hash.Bytes(),
		oldTip.Number, oldTip.Hash.Bytes(), evidence.newHead.Number, evidence.newHead.Hash.Bytes(),
		oldTip.Number-ancestor, blocksOrphaned, logsOrphaned)
	return store.Classify(err)
}

func lockResumeCursor(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	stream string,
) (resumeCursor, error) {
	var cursor resumeCursor
	err := tx.QueryRow(ctx, `SELECT stream, kind, from_block, from_block_time,
next_block, status, COALESCE(halt_kind, '')
FROM ingest_cursors WHERE chain_id = $1 AND stream = $2 FOR UPDATE`, chain, stream).Scan(
		&cursor.stream,
		&cursor.kind,
		&cursor.fromBlock,
		&cursor.fromBlockTime,
		&cursor.nextBlock,
		&cursor.status,
		&cursor.haltKind,
	)
	if err != nil {
		return resumeCursor{}, store.Classify(err)
	}
	return cursor, nil
}

func orphanRawLogsForChain(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	above uint64,
	at time.Time,
) ([]core.BlockRef, int, error) {
	rows, err := tx.Query(ctx, `UPDATE raw_logs
SET canonical = FALSE, orphaned_at = $3
WHERE chain_id = $1 AND canonical AND block_number > $2
RETURNING block_number, block_hash`, chain, above, at)
	if err != nil {
		return nil, 0, store.Classify(err)
	}
	defer rows.Close()
	byNumber := make(map[uint64]core.Hash)
	count := 0
	for rows.Next() {
		var number uint64
		var hashBytes []byte
		if err := rows.Scan(&number, &hashBytes); err != nil {
			return nil, 0, store.Classify(err)
		}
		hash, err := core.HashFromBytes(hashBytes)
		if err != nil {
			return nil, 0, core.E(core.KindUnknown, "ingest.resume", err)
		}
		if existing, ok := byNumber[number]; ok && existing != hash {
			return nil, 0, core.Errorf(core.KindUnknown, "ingest.resume",
				"multiple canonical block hashes at height %d", number)
		}
		byNumber[number] = hash
		count++
	}
	if err := rows.Err(); err != nil {
		return nil, 0, store.Classify(err)
	}
	refs := make([]core.BlockRef, 0, len(byNumber))
	for number, hash := range byNumber {
		refs = append(refs, core.BlockRef{Number: number, Hash: hash})
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].Number < refs[j].Number })
	return refs, count, nil
}
