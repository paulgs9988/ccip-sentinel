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
	State             InspectState
	RecordedFinalized *core.BlockRef
	Agreement         *core.BlockRef
	FirstMismatch     *core.BlockRef
	Provider          string
	Reason            string
}

// InspectChain walks the recorded finalized block and stored canonical
// log-block hashes downward, comparing them with one pinned provider. It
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
	position, err := scanRecordedPosition(pool.QueryRow(ctx, recordedPositionQuery, chain))
	if err != nil {
		return InspectResult{}, err
	}
	if !position.known {
		result.Reason = "the chain has no recorded position"
		return result, nil
	}
	if !position.finalizedKnown {
		result.Reason = "the chain has no recorded finalized block"
		return result, nil
	}
	finalized := position.finalized
	result.RecordedFinalized = &finalized
	var contradictoryHash []byte
	err = pool.QueryRow(ctx, `SELECT block_hash
FROM raw_logs
WHERE chain_id = $1 AND canonical AND block_number = $2 AND block_hash <> $3
ORDER BY block_hash
LIMIT 1`, chain, finalized.Number, finalized.Hash.Bytes()).Scan(&contradictoryHash)
	if err == nil {
		storedHash, hashErr := core.HashFromBytes(contradictoryHash)
		if hashErr != nil {
			return InspectResult{}, core.E(core.KindUnknown, "ingest.inspect", hashErr)
		}
		result.Reason = fmt.Sprintf(
			"stored canonical log block at finalized height %d has hash %s, not recorded finalized hash %s",
			finalized.Number, storedHash.Hex(), finalized.Hash.Hex(),
		)
		return result, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return InspectResult{}, store.Classify(err)
	}

	includeFinalized := true
	rawBefore := finalized.Number
	rawExhausted := false
	visited := false
	var lastMismatch *core.BlockRef
	for {
		stored := make([]core.BlockRef, 0, batchSize)
		if includeFinalized {
			stored = append(stored, finalized)
			includeFinalized = false
		}
		remaining := batchSize - len(stored)
		if remaining > 0 && !rawExhausted {
			rows, queryErr := pool.Query(ctx, `SELECT block_number,
       decode(min(encode(block_hash, 'hex')), 'hex'), count(DISTINCT block_hash)
FROM raw_logs
WHERE chain_id = $1 AND canonical AND block_number < $2
GROUP BY block_number
ORDER BY block_number DESC
LIMIT $3`, chain, rawBefore, remaining)
			if queryErr != nil {
				return InspectResult{}, store.Classify(queryErr)
			}
			rawCount := 0
			for rows.Next() {
				var ref core.BlockRef
				var hashBytes []byte
				var hashCount int
				if scanErr := rows.Scan(&ref.Number, &hashBytes, &hashCount); scanErr != nil {
					rows.Close()
					return InspectResult{}, store.Classify(scanErr)
				}
				ref.Hash, queryErr = core.HashFromBytes(hashBytes)
				if queryErr != nil {
					rows.Close()
					return InspectResult{}, core.E(core.KindUnknown, "ingest.inspect", queryErr)
				}
				if hashCount != 1 {
					rows.Close()
					result.Reason = fmt.Sprintf("more than one stored canonical block exists at height %d", ref.Number)
					return result, nil
				}
				stored = append(stored, ref)
				rawBefore = ref.Number
				rawCount++
			}
			rowsErr := rows.Err()
			rows.Close()
			if rowsErr != nil {
				return InspectResult{}, store.Classify(rowsErr)
			}
			rawExhausted = rawCount < remaining
		}
		if len(stored) == 0 {
			if !visited {
				result.Reason = "no recorded finalized block or stored canonical log block is available"
			} else {
				result.Reason = "no stored block agrees with the provider"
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
				if result.FirstMismatch == nil {
					result.FirstMismatch = &copy
				}
				lastMismatch = &copy
				continue
			}
			copy := storedRef
			result.Agreement = &copy
			result.FirstMismatch = lastMismatch
			result.State = InspectDetermined
			result.Reason = ""
			return result, nil
		}
		if rawExhausted {
			result.Reason = "no stored block agrees with the provider"
			return result, nil
		}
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

type resumeTransactionError struct{ err error }

func (e *resumeTransactionError) Error() string { return e.err.Error() }
func (e *resumeTransactionError) Unwrap() error { return e.err }

// ResumeOutcomeUnknown reports whether a resume failure must be treated as a
// possibly committed transaction rather than a refusal or preflight failure.
func ResumeOutcomeUnknown(err error) bool {
	var transactionErr *resumeTransactionError
	return core.KindOf(err) != core.KindInvalidRequest && errors.As(err, &transactionErr)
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
	var comparedStored *core.BlockRef
	var comparedHashCount int
	if rewindTo != nil {
		if client == nil || client.ChainID() != chain || *rewindTo == ^uint64(0) {
			return core.Errorf(core.KindInvalidRequest, "ingest.resume", "invalid rewind provider or block")
		}
		var recordedFinalized *uint64
		var liveFrom uint64
		var liveStatus string
		if err := pool.QueryRow(
			ctx, `SELECT s.finalized_number, c.from_block, c.status
FROM chain_state s
JOIN ingest_cursors c USING (chain_id)
WHERE s.chain_id = $1 AND c.stream = 'live'`, chain,
		).Scan(&recordedFinalized, &liveFrom, &liveStatus); err != nil {
			return store.Classify(err)
		}
		if liveStatus != "halted" {
			return core.Errorf(core.KindInvalidRequest, "ingest.resume", "live stream is not halted")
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
		if evidence.ancestor.Number != *rewindTo || evidence.ancestor.Hash.IsZero() {
			return core.Errorf(core.KindInconsistent, "ingest.resume", "provider returned inconsistent rewind header")
		}
		stored, hashCount, err := highestCanonicalLogBlock(ctx, pool, chain, *rewindTo)
		if err != nil {
			return err
		}
		comparedStored = stored
		comparedHashCount = hashCount
		if hashCount > 1 {
			return core.Errorf(core.KindInvalidRequest, "ingest.resume",
				"more than one stored canonical block exists at height %d; run chain inspect", stored.Number)
		}
		if stored != nil {
			served := evidence.ancestor
			if stored.Number != *rewindTo {
				served, err = client.HeaderByNumber(ctx, stored.Number)
				if err != nil {
					return err
				}
			}
			if served.Number != stored.Number || served.Hash.IsZero() {
				return core.Errorf(core.KindInconsistent, "ingest.resume",
					"provider returned inconsistent stored-block header at height %d", stored.Number)
			}
			if served.Hash != stored.Hash {
				return core.Errorf(core.KindInvalidRequest, "ingest.resume",
					"stored block %d has hash %s but provider serves %s; run chain inspect",
					stored.Number, stored.Hash.Hex(), served.Hash.Hex())
			}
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
		if evidence.first.Number != first ||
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
	transactionStarted := false
	err = store.InTx(ctx, pool, func(tx pgx.Tx) error {
		transactionStarted = true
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
			// Revoke's UPDATE holds the lease row lock, so a writer waits at CheckFence's
			// SELECT FOR SHARE. Under READ COMMITTED this read sees writers Revoke waited for,
			// while later writers cannot pass CheckFence until this transaction ends.
			stored, hashCount, err := highestCanonicalLogBlock(ctx, tx, chain, *rewindTo)
			if err != nil {
				return err
			}
			if !sameCanonicalLogBoundary(comparedStored, comparedHashCount, stored, hashCount) {
				return core.Errorf(core.KindInvalidRequest, "ingest.resume",
					"stored record changed while the command ran; run chain inspect again")
			}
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
	if err != nil && transactionStarted {
		return &resumeTransactionError{err: err}
	}
	return err
}

func highestCanonicalLogBlock(
	ctx context.Context,
	queryer interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	},
	chain core.ChainID,
	atOrBelow uint64,
) (*core.BlockRef, int, error) {
	var ref core.BlockRef
	var hashBytes []byte
	var hashCount int
	err := queryer.QueryRow(ctx, `SELECT block_number,
       decode(min(encode(block_hash, 'hex')), 'hex'), count(DISTINCT block_hash)
FROM raw_logs
WHERE chain_id = $1 AND canonical AND block_number <= $2
GROUP BY block_number
ORDER BY block_number DESC
LIMIT 1`, chain, atOrBelow).Scan(&ref.Number, &hashBytes, &hashCount)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, store.Classify(err)
	}
	ref.Hash, err = core.HashFromBytes(hashBytes)
	if err != nil {
		return nil, 0, core.E(core.KindUnknown, "ingest.resume", err)
	}
	return &ref, hashCount, nil
}

func sameCanonicalLogBoundary(
	first *core.BlockRef,
	firstHashCount int,
	second *core.BlockRef,
	secondHashCount int,
) bool {
	if firstHashCount != secondHashCount || first == nil || second == nil {
		return firstHashCount == secondHashCount && first == nil && second == nil
	}
	return first.Number == second.Number && first.Hash == second.Hash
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
