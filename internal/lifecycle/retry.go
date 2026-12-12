package lifecycle

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// RequestRetry marks every quarantined log of a chain for another decode.
func RequestRetry(ctx context.Context, tx pgx.Tx, chain core.ChainID) (int, error) {
	if chain == 0 {
		return 0, fmt.Errorf("lifecycle: retry chain must be positive")
	}
	tag, err := tx.Exec(ctx, `
UPDATE decode_failures
SET retry_requested = TRUE
WHERE chain_id = $1`, chain)
	if err != nil {
		return 0, classify(err)
	}
	return int(tag.RowsAffected()), nil
}

// RetryLogs retries quarantined logs that were written by an older decoder or
// explicitly marked by an operator.
func (p *Projector) RetryLogs(ctx context.Context, tx pgx.Tx, retry core.LogRetry) (bool, error) {
	chain, ok := p.chains[retry.ChainID]
	if !ok {
		return false, fmt.Errorf("lifecycle: chain %s is not configured", retry.ChainID)
	}
	if retry.At.IsZero() {
		return false, fmt.Errorf("lifecycle: retry time is required")
	}
	if retry.Limit <= 0 {
		return false, fmt.Errorf("lifecycle: retry limit must be positive")
	}

	logs, sources, err := selectRetryLogs(ctx, tx, retry)
	if err != nil {
		return false, err
	}
	if len(logs) == 0 {
		return false, nil
	}
	work := newProjectionWork(retry.At)
	if err := p.applyLogs(ctx, tx, chain, logs, sources, retry.At, true, work); err != nil {
		return false, err
	}
	if retry.FinalizedKnown {
		batch := core.LogBatch{ChainID: retry.ChainID, Logs: logs, FinalizedKnown: true,
			FinalizedNumber: retry.FinalizedNumber, HeadTime: retry.HeadTime}
		if err := p.applyBatchFinality(ctx, tx, batch, retry.At, work); err != nil {
			return false, err
		}
	}
	if err := p.finish(ctx, tx, chain, work); err != nil {
		return false, err
	}
	if err := p.refreshDecodeIncident(ctx, tx, chain, retry.At); err != nil {
		return false, err
	}
	var more bool
	if err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT 1 FROM decode_failures
    WHERE chain_id = $1 AND (decoder_version <> $2 OR retry_requested)
)`, retry.ChainID, ccip.DecoderVersion).Scan(&more); err != nil {
		return false, classify(err)
	}
	return more, nil
}

func selectRetryLogs(
	ctx context.Context, tx pgx.Tx, retry core.LogRetry,
) ([]core.Log, map[core.LogID]core.BatchSource, error) {
	rows, err := tx.Query(ctx, `
SELECT r.chain_id, r.block_number, r.block_hash, r.block_time, r.tx_hash, r.tx_index,
       r.log_index, r.address, r.topics, r.data, r.source
FROM decode_failures d
JOIN raw_logs r USING (chain_id, block_hash, log_index)
WHERE d.chain_id = $1 AND r.canonical
  AND (d.decoder_version <> $2 OR d.retry_requested)
ORDER BY d.block_number, d.log_index, d.block_hash
LIMIT $3
FOR UPDATE OF d`, retry.ChainID, ccip.DecoderVersion, retry.Limit)
	if err != nil {
		return nil, nil, classify(err)
	}
	defer rows.Close()
	logs := make([]core.Log, 0, retry.Limit)
	sources := make(map[core.LogID]core.BatchSource, retry.Limit)
	for rows.Next() {
		var log core.Log
		var chainID, blockNumber int64
		var txIndex, logIndex int32
		var blockHash, txHash, address []byte
		var topics [][]byte
		var source core.BatchSource
		if err := rows.Scan(&chainID, &blockNumber, &blockHash, &log.BlockTime, &txHash, &txIndex,
			&logIndex, &address, &topics, &log.Data, &source); err != nil {
			return nil, nil, classify(err)
		}
		chain, err := int64ToUint64(chainID, "raw log chain id")
		if err != nil {
			return nil, nil, err
		}
		block, err := int64ToUint64(blockNumber, "raw log block number")
		if err != nil {
			return nil, nil, err
		}
		txPosition, err := int32ToUint32(txIndex, "raw log transaction index")
		if err != nil {
			return nil, nil, err
		}
		logPosition, err := int32ToUint32(logIndex, "raw log index")
		if err != nil {
			return nil, nil, err
		}
		log.ChainID, log.BlockNumber = core.ChainID(chain), block
		log.TxIndex, log.LogIndex = txPosition, logPosition
		if log.BlockHash, err = hashFromDB(blockHash); err != nil {
			return nil, nil, err
		}
		if log.TxHash, err = hashFromDB(txHash); err != nil {
			return nil, nil, err
		}
		if log.Address, err = addressFromDB(address); err != nil {
			return nil, nil, err
		}
		log.Topics = make([]core.Hash, len(topics))
		for i, topic := range topics {
			if log.Topics[i], err = hashFromDB(topic); err != nil {
				return nil, nil, err
			}
		}
		logs = append(logs, log)
		sources[log.ID()] = source
	}
	return logs, sources, classify(rows.Err())
}

func (p *Projector) refreshDecodeIncident(
	ctx context.Context, tx pgx.Tx, configured Chain, at time.Time,
) error {
	var name string
	var dataSource core.DataSource
	var count int
	if err := tx.QueryRow(ctx, `
SELECT c.name, c.data_source, count(d.chain_id)
FROM chains c LEFT JOIN decode_failures d ON d.chain_id = c.chain_id
WHERE c.chain_id = $1
GROUP BY c.name, c.data_source`, configured.ID).Scan(&name, &dataSource, &count); err != nil {
		return classify(err)
	}
	key := configured.ID.String()
	if count == 0 {
		_, err := p.incidents.Resolve(ctx, tx, core.IncidentDecodeFailures, key, core.ResolutionCleared, at)
		return err
	}

	rows, err := tx.Query(ctx, `
SELECT block_number, block_hash, log_index, reason
FROM decode_failures
WHERE chain_id = $1
ORDER BY block_number, log_index, block_hash
LIMIT 20`, configured.ID)
	if err != nil {
		return classify(err)
	}
	evidence := make([]core.Evidence, 0, 20)
	for rows.Next() {
		var blockNumber int64
		var blockHash []byte
		var logIndex int32
		var reason string
		if err := rows.Scan(&blockNumber, &blockHash, &logIndex, &reason); err != nil {
			rows.Close()
			return classify(err)
		}
		hash, err := hashFromDB(blockHash)
		if err != nil {
			rows.Close()
			return err
		}
		evidence = append(evidence, core.Evidence{Label: reason,
			Value: fmt.Sprintf("block %d %s log %d", blockNumber, hash, logIndex)})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return classify(err)
	}
	rows.Close()
	_, _, err = p.incidents.Open(ctx, tx, core.Incident{
		Kind: core.IncidentDecodeFailures, Key: key, Severity: core.SeverityCritical,
		Title:      fmt.Sprintf("CCIP logs could not be decoded on %s", name),
		Summary:    fmt.Sprintf("%d canonical CCIP logs are quarantined", count),
		Provenance: core.Observed, DataSource: dataSource, ChainID: configured.ID,
		Evidence: evidence, At: at,
	})
	return err
}
