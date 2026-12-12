package lifecycle

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

const (
	enrichmentBatchSize   = 128
	enrichmentConcurrency = 8
	enrichmentInterval    = time.Second
)

type enrichmentRow struct {
	chainID     core.ChainID
	blockNumber uint64
	blockHash   core.Hash
	logIndex    uint32
	txHash      core.Hash
	offRamp     core.Address
	version     core.MessageVersion
	attempts    int
}

type enrichmentFetch struct {
	tx  core.Transaction
	err error
}

type enrichmentResult struct {
	row              enrichmentRow
	fetch            enrichmentFetch
	state            string
	errorReason      string
	from             []byte
	to               []byte
	selector         []byte
	manual           *bool
	verifiers        [][]byte
	gasLimitOverride *bool
	outcome          string
}

// Enrich runs the execution-detail worker for one chain until ctx ends. The
// caller supplies the lease held by the chain role; every write is fenced.
func (p *Projector) Enrich(
	ctx context.Context,
	chainID core.ChainID,
	pinner core.Pinner,
	leases core.LeaseManager,
	lease core.Lease,
) error {
	for {
		if _, err := p.EnrichOnce(ctx, chainID, pinner, leases, lease); err != nil {
			return err
		}
		if err := p.clock.Sleep(ctx, enrichmentInterval); err != nil {
			return err
		}
	}
}

// EnrichOnce makes one bounded-memory pass over the canonical execution rows
// that are pending when it reaches them. It returns the number of rows for
// which a fetch was attempted. A later pass retries rows left pending.
func (p *Projector) EnrichOnce(
	ctx context.Context,
	chainID core.ChainID,
	pinner core.Pinner,
	leases core.LeaseManager,
	lease core.Lease,
) (int, error) {
	chain, ok := p.chains[chainID]
	if !ok {
		return 0, fmt.Errorf("lifecycle: chain %s is not configured", chainID)
	}
	if pinner == nil || leases == nil {
		return 0, fmt.Errorf("lifecycle: pinner and lease manager are required")
	}

	var cursorBlock uint64
	var cursorLog uint32
	haveCursor := false
	total := 0
	for {
		rows, err := p.pendingEnrichments(ctx, chainID, cursorBlock, cursorLog, haveCursor)
		if err != nil {
			return total, err
		}
		if len(rows) == 0 {
			return total, nil
		}
		last := rows[len(rows)-1]
		cursorBlock, cursorLog, haveCursor = last.blockNumber, last.logIndex, true

		client, release, err := pinner.Pin(ctx)
		if err != nil {
			return total, err
		}
		if client.ChainID() != chainID {
			release()
			return total, fmt.Errorf("lifecycle: pinned client chain %s differs from enrichment chain %s", client.ChainID(), chainID)
		}
		fetches := fetchTransactions(ctx, client, rows)
		release()
		if err := ctx.Err(); err != nil {
			return total, err
		}

		results := make([]enrichmentResult, len(rows))
		for i, row := range rows {
			results[i] = p.enrichmentResult(row, fetches[row.txHash])
		}
		if err := p.storeEnrichments(ctx, leases, lease, results); err != nil {
			return total, err
		}
		for _, result := range results {
			p.metrics.enrichment.WithLabelValues(chain.Name, result.outcome).Inc()
		}
		total += len(rows)
	}
}

func (p *Projector) pendingEnrichments(
	ctx context.Context, chainID core.ChainID, cursorBlock uint64, cursorLog uint32, haveCursor bool,
) ([]enrichmentRow, error) {
	query := `
SELECT block_number, block_hash, log_index, tx_hash, offramp, version, enrich_attempts
FROM message_executions
WHERE chain_id = $1 AND canonical AND enrichment = 'pending'
ORDER BY block_number, log_index
LIMIT $2`
	args := []any{chainID, enrichmentBatchSize}
	if haveCursor {
		query = `
SELECT block_number, block_hash, log_index, tx_hash, offramp, version, enrich_attempts
FROM message_executions
WHERE chain_id = $1 AND canonical AND enrichment = 'pending'
  AND (block_number, log_index) > ($2, $3)
ORDER BY block_number, log_index
LIMIT $4`
		args = []any{chainID, cursorBlock, cursorLog, enrichmentBatchSize}
	}
	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	result := make([]enrichmentRow, 0, enrichmentBatchSize)
	for rows.Next() {
		row := enrichmentRow{chainID: chainID}
		var blockNumber int64
		var logIndex int32
		var blockHash, txHash, offRamp []byte
		if err := rows.Scan(&blockNumber, &blockHash, &logIndex, &txHash, &offRamp, &row.version, &row.attempts); err != nil {
			return nil, classify(err)
		}
		var convertErr error
		if blockNumber < 0 {
			return nil, fmt.Errorf("lifecycle: database returned negative execution block number")
		}
		row.blockNumber = uint64(blockNumber) // #nosec G115 -- negative values are rejected above.
		if row.logIndex, convertErr = int32ToUint32(logIndex, "execution log index"); convertErr != nil {
			return nil, convertErr
		}
		if row.blockHash, convertErr = hashFromDB(blockHash); convertErr != nil {
			return nil, convertErr
		}
		if row.txHash, convertErr = hashFromDB(txHash); convertErr != nil {
			return nil, convertErr
		}
		if len(offRamp) != len(row.offRamp) {
			return nil, fmt.Errorf("lifecycle: database returned OffRamp with %d bytes", len(offRamp))
		}
		copy(row.offRamp[:], offRamp)
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, classify(err)
	}
	return result, nil
}

func fetchTransactions(ctx context.Context, client core.ChainClient, rows []enrichmentRow) map[core.Hash]enrichmentFetch {
	unique := make([]core.Hash, 0, len(rows))
	seen := make(map[core.Hash]struct{}, len(rows))
	for _, row := range rows {
		if _, exists := seen[row.txHash]; !exists {
			seen[row.txHash] = struct{}{}
			unique = append(unique, row.txHash)
		}
	}
	results := make(map[core.Hash]enrichmentFetch, len(unique))
	var mu sync.Mutex
	jobs := make(chan core.Hash)
	var workers sync.WaitGroup
	for range min(enrichmentConcurrency, len(unique)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for hash := range jobs {
				tx, err := client.TransactionByHash(ctx, hash)
				mu.Lock()
				results[hash] = enrichmentFetch{tx: tx, err: err}
				mu.Unlock()
			}
		}()
	}
send:
	for _, hash := range unique {
		select {
		case jobs <- hash:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	workers.Wait()
	return results
}

func (p *Projector) enrichmentResult(row enrichmentRow, fetch enrichmentFetch) enrichmentResult {
	result := enrichmentResult{row: row, fetch: fetch, state: "done", outcome: "ok"}
	if fetch.err != nil {
		result.errorReason = fetch.err.Error()
		if core.KindOf(fetch.err) == core.KindNotFound {
			if row.attempts+1 >= p.cfg.EnrichAttempts {
				result.state, result.outcome = "unavailable", "gave_up"
			} else {
				result.state, result.outcome = "pending", "retry"
			}
			return result
		}
		if core.IsRetryable(fetch.err) {
			result.state, result.outcome = "pending", "retry"
			return result
		}
		result.state, result.outcome = "unavailable", "gave_up"
		return result
	}
	if fetch.tx.Hash != row.txHash || fetch.tx.BlockNumber != row.blockNumber || fetch.tx.BlockHash != row.blockHash {
		result.state, result.outcome = "pending", "retry"
		result.errorReason = "fetched transaction does not belong to the execution block"
		return result
	}

	result.from = append([]byte(nil), fetch.tx.From[:]...)
	if fetch.tx.To != nil {
		result.to = append([]byte(nil), fetch.tx.To[:]...)
	}
	if len(fetch.tx.Input) < 4 {
		result.errorReason = "calldata is shorter than a function selector"
		return result
	}
	result.selector = append([]byte(nil), fetch.tx.Input[:4]...)
	kind := ccip.ClassifyExecutionCall(fetch.tx.Input)
	switch row.version {
	case core.Version16:
		switch kind {
		case ccip.ExecutionCallDON16:
			result.manual = boolPtr(false)
		case ccip.ExecutionCallManual16:
			result.manual = boolPtr(true)
		case ccip.ExecutionCallUnknown, ccip.ExecutionCallDirect20:
			result.errorReason = fmt.Sprintf("unknown 1.6 execution selector 0x%08x", binary.BigEndian.Uint32(fetch.tx.Input[:4]))
		}
	case core.Version20:
		if fetch.tx.To == nil || *fetch.tx.To != row.offRamp {
			return result
		}
		if kind != ccip.ExecutionCallDirect20 {
			result.errorReason = fmt.Sprintf("unknown 2.0 execution selector 0x%08x", binary.BigEndian.Uint32(fetch.tx.Input[:4]))
			return result
		}
		details, err := ccip.DecodeExecute20Call(fetch.tx.Input)
		if err != nil {
			result.errorReason = err.Error()
			return result
		}
		result.verifiers = make([][]byte, len(details.Verifiers))
		for i := range details.Verifiers {
			result.verifiers[i] = append([]byte(nil), details.Verifiers[i][:]...)
		}
		result.gasLimitOverride = boolPtr(details.GasLimitOverride)
	default:
		result.errorReason = fmt.Sprintf("unsupported message version %q", row.version)
	}
	return result
}

func (p *Projector) storeEnrichments(
	ctx context.Context, leases core.LeaseManager, lease core.Lease, results []enrichmentResult,
) error {
	return store.InTx(ctx, p.pool, func(tx pgx.Tx) error {
		if err := leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		for i := range results {
			result := &results[i]
			if result.fetch.err == nil && (result.fetch.tx.Hash != result.row.txHash ||
				result.fetch.tx.BlockNumber != result.row.blockNumber || result.fetch.tx.BlockHash != result.row.blockHash) {
				continue
			}
			attemptIncrement := 1
			if result.fetch.err != nil && core.KindOf(result.fetch.err) != core.KindNotFound && core.IsRetryable(result.fetch.err) {
				attemptIncrement = 0
			}
			var enrichedAt any
			if result.state == "done" {
				enrichedAt = p.clock.Now()
			}
			tag, err := tx.Exec(ctx, `
UPDATE message_executions
SET enrichment = $7, enrich_attempts = enrich_attempts + $8, enrich_error = $9, enriched_at = $10,
    tx_from = $11, tx_to = $12, tx_selector = $13, manual = $14, verifiers = $15,
    gas_limit_override = $16
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3
  AND block_number = $4 AND tx_hash = $5 AND canonical AND enrichment = 'pending'
  AND ($6::bytea IS NULL OR block_hash = $6)`,
				result.row.chainID, result.row.blockHash[:], result.row.logIndex, result.row.blockNumber,
				result.row.txHash[:], fetchedBlockHash(result.fetch), result.state, attemptIncrement,
				nullableString(result.errorReason), enrichedAt, nullableBytes(result.from), nullableBytes(result.to),
				nullableBytes(result.selector), result.manual, nullableByteSlices(result.verifiers), result.gasLimitOverride)
			if err != nil {
				return classify(err)
			}
			if tag.RowsAffected() == 0 {
				result.outcome = "retry"
			}
		}
		return nil
	})
}

func fetchedBlockHash(fetch enrichmentFetch) any {
	if fetch.err != nil {
		return nil
	}
	return fetch.tx.BlockHash[:]
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func nullableBytes(value []byte) any {
	if value == nil {
		return nil
	}
	return value
}

func nullableByteSlices(value [][]byte) any {
	if value == nil {
		return nil
	}
	return value
}

func boolPtr(value bool) *bool { return &value }
