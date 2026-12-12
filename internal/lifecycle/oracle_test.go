package lifecycle

import (
	"bytes"
	"context"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// assertStoredMatchesOracle deliberately does not call Fold, loadRows, or any
// lifecycle SQL constant. It is the executable form of sections 22.2, 22.3,
// and 22.5 used by the randomized projection test.
func assertStoredMatchesOracle(t *testing.T, db interface {
	Begin(context.Context) (pgx.Tx, error)
}) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	ids := oracleMessageIDs(t, tx)
	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM messages`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != len(ids) {
		t.Fatalf("stored summaries=%d event message ids=%d", count, len(ids))
	}
	for _, id := range ids {
		rows := oracleEventRows(t, tx, id)
		want, ok := oracleFold(rows)
		if !ok {
			t.Fatalf("oracle found no summary for %s", id)
		}
		got := oracleStoredSummary(t, tx, id)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("stored summary for %s differs from independent oracle\nstored: %#v\noracle: %#v", id, got, want)
		}
	}
}

func oracleMessageIDs(t *testing.T, tx pgx.Tx) []core.Hash {
	t.Helper()
	rows, err := tx.Query(context.Background(), `
SELECT message_id FROM message_sends
UNION
SELECT message_id FROM message_executions
ORDER BY message_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []core.Hash
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, oracleHash(t, raw))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

func oracleEventRows(t *testing.T, tx pgx.Tx, id core.Hash) Rows {
	t.Helper()
	var result Rows
	sends, err := tx.Query(context.Background(), `
SELECT chain_id, block_hash, log_index, block_number, block_time, tx_hash,
 onramp, version, source_selector::text, dest_selector::text, sequence_number,
 sender, receiver, finality_mode, finality_depth, canonical, orphaned_at,
 final, ready, ready_by, ready_block_number, ready_head_time,
 ready_observed_at, ready_witnessed
FROM message_sends WHERE message_id=$1`, id.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	for sends.Next() {
		var row SendRow
		var chain, block int64
		var logIndex, depth int32
		var blockHash, txHash, onRamp, sender, receiver []byte
		var source, dest string
		var sequence, readyBlock *int64
		var orphaned, readyHead, readyObserved *time.Time
		var readyBy *core.RequestedFinalityMode
		if err := sends.Scan(&chain, &blockHash, &logIndex, &block, &row.BlockTime, &txHash,
			&onRamp, &row.Version, &source, &dest, &sequence, &sender, &receiver,
			&row.FinalityMode, &depth, &row.Canonical, &orphaned, &row.Final, &row.Ready,
			&readyBy, &readyBlock, &readyHead, &readyObserved, &row.ReadyWitnessed); err != nil {
			sends.Close()
			t.Fatal(err)
		}
		row.ChainID, row.BlockNumber, row.LogIndex = core.ChainID(chain), uint64(block), uint32(logIndex) // #nosec G115 -- schema checks the stored ranges.
		row.BlockHash, row.TxHash, row.OnRamp = oracleHash(t, blockHash), oracleHash(t, txHash), oracleAddress(t, onRamp)
		row.MessageID, row.SourceSelector, row.DestSelector = id, oracleSelector(t, source), oracleSelector(t, dest)
		row.Sender, row.Receiver, row.FinalityDepth = oracleAddress(t, sender), bytes.Clone(receiver), uint16(depth) // #nosec G115 -- schema bounds finality_depth.
		if sequence != nil {
			value := uint64(*sequence) // #nosec G115 -- schema rejects negative sequences.
			row.SequenceNumber = &value
		}
		if orphaned != nil {
			row.OrphanedAt = *orphaned
		}
		if readyBy != nil {
			row.ReadyBy = *readyBy
		}
		if readyBlock != nil {
			row.ReadyBlockNumber = uint64(*readyBlock) // #nosec G115 -- schema rejects negative blocks.
		}
		if readyHead != nil {
			row.ReadyHeadTime = *readyHead
		}
		if readyObserved != nil {
			row.ReadyObservedAt = *readyObserved
		}
		result.Sends = append(result.Sends, row)
	}
	if err := sends.Err(); err != nil {
		t.Fatal(err)
	}
	sends.Close()

	executions, err := tx.Query(context.Background(), `
SELECT chain_id, block_hash, log_index, block_number, block_time, tx_hash,
 offramp, version, source_selector::text, dest_selector::text, sequence_number,
 success, canonical, orphaned_at, final
FROM message_executions WHERE message_id=$1`, id.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	for executions.Next() {
		var row ExecutionRow
		var chain, block, sequence int64
		var logIndex int32
		var blockHash, txHash, offRamp []byte
		var source, dest string
		var orphaned *time.Time
		if err := executions.Scan(&chain, &blockHash, &logIndex, &block, &row.BlockTime, &txHash,
			&offRamp, &row.Version, &source, &dest, &sequence, &row.Success,
			&row.Canonical, &orphaned, &row.Final); err != nil {
			executions.Close()
			t.Fatal(err)
		}
		row.ChainID, row.BlockNumber, row.LogIndex = core.ChainID(chain), uint64(block), uint32(logIndex) // #nosec G115 -- schema checks stored ranges.
		row.SequenceNumber = uint64(sequence)                                                             // #nosec G115 -- schema rejects negative sequences.
		row.BlockHash, row.TxHash, row.OffRamp = oracleHash(t, blockHash), oracleHash(t, txHash), oracleAddress(t, offRamp)
		row.MessageID, row.SourceSelector, row.DestSelector = id, oracleSelector(t, source), oracleSelector(t, dest)
		if orphaned != nil {
			row.OrphanedAt = *orphaned
		}
		result.Executions = append(result.Executions, row)
	}
	if err := executions.Err(); err != nil {
		t.Fatal(err)
	}
	executions.Close()
	result.Roots = oracleMatchingRoots(t, tx, result)
	return result
}

func oracleMatchingRoots(t *testing.T, tx pgx.Tx, rows Rows) []RootRow {
	t.Helper()
	canonicalSends := append([]SendRow(nil), rows.Sends...)
	canonicalSends = slices.DeleteFunc(canonicalSends, func(row SendRow) bool { return !row.Canonical })
	canonicalExecs := append([]ExecutionRow(nil), rows.Executions...)
	canonicalExecs = slices.DeleteFunc(canonicalExecs, func(row ExecutionRow) bool { return !row.Canonical })
	slices.SortFunc(canonicalSends, oracleCompareSend)
	slices.SortFunc(canonicalExecs, oracleCompareExecution)
	var version core.MessageVersion
	var source, dest core.ChainSelector
	var sequence uint64
	var onRamp *core.Address
	switch {
	case len(canonicalSends) > 0:
		row := canonicalSends[0]
		if row.SequenceNumber == nil {
			return nil
		}
		version, source, dest, sequence = row.Version, row.SourceSelector, row.DestSelector, *row.SequenceNumber
		value := row.OnRamp
		onRamp = &value
	case len(canonicalExecs) > 0:
		row := canonicalExecs[0]
		version, source, dest, sequence = row.Version, row.SourceSelector, row.DestSelector, row.SequenceNumber
	default:
		return nil
	}
	if version != core.Version16 {
		return nil
	}
	matchingExecs := slices.DeleteFunc(append([]ExecutionRow(nil), canonicalExecs...), func(row ExecutionRow) bool {
		return row.Version != version || row.SourceSelector != source || row.DestSelector != dest
	})
	dbRows, err := tx.Query(context.Background(), `
SELECT chain_id, block_hash, log_index, root_index, block_number, block_time,
 tx_hash, offramp, dest_selector::text, source_selector::text, onramp,
 min_seq_nr, max_seq_nr, final
FROM commit_roots WHERE canonical`)
	if err != nil {
		t.Fatal(err)
	}
	defer dbRows.Close()
	var result []RootRow
	for dbRows.Next() {
		var row RootRow
		var chain, block, minSequence, maxSequence int64
		var logIndex, rootIndex int32
		var blockHash, txHash, offRamp []byte
		var sourceText, destText string
		if err := dbRows.Scan(&chain, &blockHash, &logIndex, &rootIndex, &block, &row.BlockTime,
			&txHash, &offRamp, &destText, &sourceText, &row.OnRamp,
			&minSequence, &maxSequence, &row.Final); err != nil {
			t.Fatal(err)
		}
		row.ChainID, row.BlockNumber = core.ChainID(chain), uint64(block)           // #nosec G115 -- schema checks ranges.
		row.LogIndex, row.RootIndex = uint32(logIndex), uint32(rootIndex)           // #nosec G115 -- schema checks ranges.
		row.MinSequence, row.MaxSequence = uint64(minSequence), uint64(maxSequence) // #nosec G115 -- schema checks ranges.
		row.BlockHash, row.TxHash, row.OffRamp = oracleHash(t, blockHash), oracleHash(t, txHash), oracleAddress(t, offRamp)
		row.SourceSelector, row.DestSelector, row.Canonical = oracleSelector(t, sourceText), oracleSelector(t, destText), true
		if row.SourceSelector != source || row.DestSelector != dest || sequence < row.MinSequence || sequence > row.MaxSequence {
			continue
		}
		if onRamp != nil && !oracleRootOnRampMatches(row.OnRamp, *onRamp) {
			continue
		}
		if len(matchingExecs) > 0 && !slices.ContainsFunc(matchingExecs, func(execution ExecutionRow) bool {
			return execution.OffRamp == row.OffRamp
		}) {
			continue
		}
		result = append(result, row)
	}
	if err := dbRows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func oracleRootOnRampMatches(raw []byte, address core.Address) bool {
	if len(raw) == len(address) {
		return bytes.Equal(raw, address[:])
	}
	if len(raw) != 32 || !bytes.Equal(raw[:12], make([]byte, 12)) {
		return false
	}
	return bytes.Equal(raw[12:], address[:])
}

func oracleFold(input Rows) (Summary, bool) {
	if len(input.Sends) == 0 && len(input.Executions) == 0 {
		return Summary{}, false
	}
	canonicalSends := slices.DeleteFunc(append([]SendRow(nil), input.Sends...), func(row SendRow) bool { return !row.Canonical })
	canonicalExecs := slices.DeleteFunc(append([]ExecutionRow(nil), input.Executions...), func(row ExecutionRow) bool { return !row.Canonical })
	if len(canonicalSends) == 0 && len(canonicalExecs) == 0 {
		selected := Rows{Sends: oracleLatestOrphanSends(input.Sends), Executions: oracleLatestOrphanExecutions(input.Executions)}
		for i := range selected.Sends {
			selected.Sends[i].Canonical = true
			selected.Sends[i].Final, selected.Sends[i].Ready, selected.Sends[i].ReadyWitnessed = false, false, false
			selected.Sends[i].ReadyBy, selected.Sends[i].ReadyHeadTime, selected.Sends[i].ReadyObservedAt = "", time.Time{}, time.Time{}
		}
		for i := range selected.Executions {
			selected.Executions[i].Canonical, selected.Executions[i].Final = true, false
		}
		summary, ok := oracleFold(selected)
		if !ok {
			return Summary{}, false
		}
		summary.State, summary.Reorged, summary.CommitChainID = core.StateOrphaned, true, 0
		summary.CommitBlockNumber, summary.CommitBlockHash, summary.CommitLogIndex, summary.CommitRootIndex = 0, core.Hash{}, 0, 0
		summary.CommitTxHash, summary.CommittedAt, summary.CommitFinal = core.Hash{}, time.Time{}, false
		return summary, true
	}
	slices.SortFunc(canonicalSends, oracleCompareSend)
	slices.SortFunc(canonicalExecs, oracleCompareExecution)
	summary := Summary{}
	duplicateSend := len(canonicalSends) > 1
	var send *SendRow
	if len(canonicalSends) > 0 {
		row := canonicalSends[0]
		send = &row
		summary.MessageID, summary.Version = row.MessageID, row.Version
		summary.SourceSelector, summary.DestSelector, summary.SequenceNumber = row.SourceSelector, row.DestSelector, oracleUintPointer(row.SequenceNumber)
		sender := row.Sender
		summary.Sender, summary.Receiver = &sender, bytes.Clone(row.Receiver)
		summary.SendChainID, summary.SendBlockNumber, summary.SendBlockHash = row.ChainID, row.BlockNumber, row.BlockHash
		summary.SendLogIndex, summary.SendTxHash, summary.SentAt, summary.OnRamp = row.LogIndex, row.TxHash, row.BlockTime, row.OnRamp
		summary.FinalityMode, summary.FinalityDepth = row.FinalityMode, row.FinalityDepth
		summary.SourceFinal, summary.SourceReady = row.Final, row.Ready
		summary.SourceReadyHeadTime, summary.SourceReadyObservedAt, summary.SourceReadyWitnessed = row.ReadyHeadTime, row.ReadyObservedAt, row.ReadyWitnessed
		summary.OrderingTime = row.BlockTime
	} else {
		row := canonicalExecs[0]
		summary.MessageID, summary.Version = row.MessageID, row.Version
		summary.SourceSelector, summary.DestSelector = row.SourceSelector, row.DestSelector
		sequence := row.SequenceNumber
		summary.SequenceNumber = &sequence
	}
	selectorMismatch, versionMismatch := false, false
	var attempts []ExecutionRow
	for _, row := range canonicalExecs {
		if row.SourceSelector != summary.SourceSelector || row.DestSelector != summary.DestSelector {
			selectorMismatch = true
			continue
		}
		if row.Version != summary.Version {
			versionMismatch = true
			continue
		}
		attempts = append(attempts, row)
	}
	slices.SortFunc(attempts, oracleCompareExecution)
	summary.Attempts = len(attempts)
	var successes []ExecutionRow
	for _, row := range attempts {
		if row.Success {
			successes = append(successes, row)
		} else {
			summary.FailedAttempts++
		}
	}
	if len(attempts) > 0 {
		summary.FirstAttemptAt, summary.LastAttemptAt = attempts[0].BlockTime, attempts[len(attempts)-1].BlockTime
		if send == nil {
			summary.OrderingTime = attempts[0].BlockTime
		}
		deciding := attempts[len(attempts)-1]
		if len(successes) > 0 {
			deciding = successes[0]
		}
		success := deciding.Success
		summary.ExecChainID, summary.ExecBlockNumber, summary.ExecBlockHash = deciding.ChainID, deciding.BlockNumber, deciding.BlockHash
		summary.ExecLogIndex, summary.ExecTxHash, summary.ExecTime = deciding.LogIndex, deciding.TxHash, deciding.BlockTime
		summary.ExecSuccess, summary.ExecFinal, summary.OffRamp = &success, deciding.Final, deciding.OffRamp
	}
	canonicalRoots := slices.DeleteFunc(append([]RootRow(nil), input.Roots...), func(row RootRow) bool { return !row.Canonical })
	slices.SortFunc(canonicalRoots, oracleCompareRoot)
	if summary.Version == core.Version16 && len(canonicalRoots) > 0 {
		root := canonicalRoots[0]
		summary.CommitChainID, summary.CommitBlockNumber, summary.CommitBlockHash = root.ChainID, root.BlockNumber, root.BlockHash
		summary.CommitLogIndex, summary.CommitRootIndex, summary.CommitTxHash = root.LogIndex, root.RootIndex, root.TxHash
		summary.CommittedAt, summary.CommitFinal = root.BlockTime, root.Final
	}
	switch {
	case len(successes) > 0:
		summary.State = core.StateExecuted
	case len(attempts) > 0:
		summary.State = core.StateFailed
	case summary.CommitChainID != 0:
		summary.State = core.StateCommitted
	case summary.SourceReady:
		summary.State = core.StateSourceFinalized
	default:
		summary.State = core.StateSent
	}
	if duplicateSend {
		summary.Anomalies = append(summary.Anomalies, core.AnomalyDuplicateSend)
	}
	if selectorMismatch {
		summary.Anomalies = append(summary.Anomalies, core.AnomalySelectorMismatch)
	}
	if versionMismatch {
		summary.Anomalies = append(summary.Anomalies, core.AnomalyVersionMismatch)
	}
	if len(successes) > 1 {
		summary.Anomalies = append(summary.Anomalies, core.AnomalyMultipleSuccess)
	}
	summary.Reorged = slices.ContainsFunc(input.Sends, func(row SendRow) bool { return !row.Canonical }) ||
		slices.ContainsFunc(input.Executions, func(row ExecutionRow) bool { return !row.Canonical })
	return summary, true
}

func oracleStoredSummary(t *testing.T, tx pgx.Tx, id core.Hash) Summary {
	t.Helper()
	var summary Summary
	var source, dest string
	var sequence *int64
	var sender, receiver []byte
	var sendChain, sendBlock *int64
	var sendHash, sendTx, onRamp []byte
	var sendLog, depth *int32
	var sentAt *time.Time
	var finality *core.RequestedFinalityMode
	var readyHead, readyObserved *time.Time
	var commitChain, commitBlock *int64
	var commitHash, commitTx []byte
	var commitLog, commitRoot *int32
	var committedAt *time.Time
	var execChain, execBlock *int64
	var execHash, execTx, offRamp []byte
	var execLog *int32
	var execTime, firstAttempt, lastAttempt *time.Time
	var anomalies []string
	if err := tx.QueryRow(context.Background(), `
SELECT state, version, source_selector::text, dest_selector::text, sequence_number, sender, receiver,
 send_chain_id, send_block_number, send_block_hash, send_log_index, send_tx_hash, sent_at, onramp,
 finality_mode, finality_depth, source_final, source_ready, source_ready_head_time,
 source_ready_observed_at, source_ready_witnessed,
 commit_chain_id, commit_block_number, commit_block_hash, commit_log_index, commit_root_index,
 commit_tx_hash, committed_at, commit_final,
 exec_chain_id, exec_block_number, exec_block_hash, exec_log_index, exec_tx_hash, exec_time,
 exec_success, exec_final, offramp, attempts, failed_attempts, first_attempt_at, last_attempt_at,
 reorged, anomalies, ordering_time
FROM messages WHERE message_id=$1`, id.Bytes()).Scan(
		&summary.State, &summary.Version, &source, &dest, &sequence, &sender, &receiver,
		&sendChain, &sendBlock, &sendHash, &sendLog, &sendTx, &sentAt, &onRamp,
		&finality, &depth, &summary.SourceFinal, &summary.SourceReady, &readyHead,
		&readyObserved, &summary.SourceReadyWitnessed,
		&commitChain, &commitBlock, &commitHash, &commitLog, &commitRoot,
		&commitTx, &committedAt, &summary.CommitFinal,
		&execChain, &execBlock, &execHash, &execLog, &execTx, &execTime,
		&summary.ExecSuccess, &summary.ExecFinal, &offRamp, &summary.Attempts, &summary.FailedAttempts, &firstAttempt, &lastAttempt,
		&summary.Reorged, &anomalies, &summary.OrderingTime); err != nil {
		t.Fatal(err)
	}
	summary.MessageID, summary.SourceSelector, summary.DestSelector = id, oracleSelector(t, source), oracleSelector(t, dest)
	if sequence != nil {
		value := uint64(*sequence) // #nosec G115 -- schema rejects negative sequences.
		summary.SequenceNumber = &value
	}
	if sender != nil {
		value := oracleAddress(t, sender)
		summary.Sender = &value
	}
	summary.Receiver = bytes.Clone(receiver)
	if sendChain != nil {
		summary.SendChainID, summary.SendBlockNumber = core.ChainID(*sendChain), uint64(*sendBlock)                                                // #nosec G115 -- schema checks stored ranges.
		summary.SendBlockHash, summary.SendLogIndex, summary.SendTxHash = oracleHash(t, sendHash), uint32(*sendLog), oracleHash(t, sendTx)         // #nosec G115 -- schema checks stored ranges.
		summary.SentAt, summary.OnRamp, summary.FinalityMode, summary.FinalityDepth = *sentAt, oracleAddress(t, onRamp), *finality, uint16(*depth) // #nosec G115 -- schema bounds depth.
	}
	if readyHead != nil {
		summary.SourceReadyHeadTime = *readyHead
	}
	if readyObserved != nil {
		summary.SourceReadyObservedAt = *readyObserved
	}
	if commitChain != nil {
		summary.CommitChainID, summary.CommitBlockNumber = core.ChainID(*commitChain), uint64(*commitBlock)                                           // #nosec G115 -- schema checks stored ranges.
		summary.CommitBlockHash, summary.CommitLogIndex, summary.CommitRootIndex = oracleHash(t, commitHash), uint32(*commitLog), uint32(*commitRoot) // #nosec G115 -- schema checks stored ranges.
		summary.CommitTxHash, summary.CommittedAt = oracleHash(t, commitTx), *committedAt
	}
	if execChain != nil {
		summary.ExecChainID, summary.ExecBlockNumber = core.ChainID(*execChain), uint64(*execBlock)                                        // #nosec G115 -- schema checks stored ranges.
		summary.ExecBlockHash, summary.ExecLogIndex, summary.ExecTxHash = oracleHash(t, execHash), uint32(*execLog), oracleHash(t, execTx) // #nosec G115 -- schema checks stored ranges.
		summary.ExecTime, summary.OffRamp = *execTime, oracleAddress(t, offRamp)
	}
	if firstAttempt != nil {
		summary.FirstAttemptAt = *firstAttempt
	}
	if lastAttempt != nil {
		summary.LastAttemptAt = *lastAttempt
	}
	for _, anomaly := range anomalies {
		summary.Anomalies = append(summary.Anomalies, core.Anomaly(anomaly))
	}
	return summary
}

func oracleLatestOrphanSends(rows []SendRow) []SendRow {
	var latest time.Time
	for _, row := range rows {
		if !row.Canonical && row.OrphanedAt.After(latest) {
			latest = row.OrphanedAt
		}
	}
	return slices.DeleteFunc(append([]SendRow(nil), rows...), func(row SendRow) bool {
		return row.Canonical || !row.OrphanedAt.Equal(latest)
	})
}

func oracleLatestOrphanExecutions(rows []ExecutionRow) []ExecutionRow {
	var latest time.Time
	for _, row := range rows {
		if !row.Canonical && row.OrphanedAt.After(latest) {
			latest = row.OrphanedAt
		}
	}
	return slices.DeleteFunc(append([]ExecutionRow(nil), rows...), func(row ExecutionRow) bool {
		return row.Canonical || !row.OrphanedAt.Equal(latest)
	})
}

func oracleCompareSend(a, b SendRow) int {
	return oracleComparePosition(a.ChainID, a.BlockNumber, a.LogIndex, a.BlockHash, b.ChainID, b.BlockNumber, b.LogIndex, b.BlockHash)
}

func oracleCompareExecution(a, b ExecutionRow) int {
	return oracleComparePosition(a.ChainID, a.BlockNumber, a.LogIndex, a.BlockHash, b.ChainID, b.BlockNumber, b.LogIndex, b.BlockHash)
}

func oracleCompareRoot(a, b RootRow) int {
	if value := oracleComparePosition(a.ChainID, a.BlockNumber, a.LogIndex, a.BlockHash, b.ChainID, b.BlockNumber, b.LogIndex, b.BlockHash); value != 0 {
		return value
	}
	return oracleCompareUint(a.RootIndex, b.RootIndex)
}

func oracleComparePosition(aChain core.ChainID, aBlock uint64, aLog uint32, aHash core.Hash, bChain core.ChainID, bBlock uint64, bLog uint32, bHash core.Hash) int {
	if value := oracleCompareUint(aChain, bChain); value != 0 {
		return value
	}
	if value := oracleCompareUint(aBlock, bBlock); value != 0 {
		return value
	}
	if value := oracleCompareUint(aLog, bLog); value != 0 {
		return value
	}
	return bytes.Compare(aHash[:], bHash[:])
}

func oracleCompareUint[T ~uint32 | ~uint64](a, b T) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func oracleUintPointer(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func oracleHash(t *testing.T, raw []byte) core.Hash {
	t.Helper()
	value, err := core.HashFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func oracleAddress(t *testing.T, raw []byte) core.Address {
	t.Helper()
	value, err := core.AddressFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func oracleSelector(t *testing.T, raw string) core.ChainSelector {
	t.Helper()
	value, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return core.ChainSelector(value)
}
