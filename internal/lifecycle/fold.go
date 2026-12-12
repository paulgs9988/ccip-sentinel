package lifecycle

import (
	"bytes"
	"slices"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Fold computes the summary of one message from its event rows. It returns
// false when neither a send nor an execution row exists.
func Fold(rows Rows) (Summary, bool) {
	if len(rows.Sends) == 0 && len(rows.Executions) == 0 {
		return Summary{}, false
	}

	sends := slices.Clone(rows.Sends)
	executions := slices.Clone(rows.Executions)
	roots := slices.Clone(rows.Roots)
	slices.SortFunc(sends, compareSend)
	slices.SortFunc(executions, compareExecution)
	slices.SortFunc(roots, compareRoot)

	canonicalSends := selectSends(sends, func(row SendRow) bool { return row.Canonical })
	canonicalExecutions := selectExecutions(executions, func(row ExecutionRow) bool { return row.Canonical })
	orphaned := len(canonicalSends) == 0 && len(canonicalExecutions) == 0
	if orphaned {
		canonicalSends = mostRecentlyOrphanedSends(sends)
		canonicalExecutions = mostRecentlyOrphanedExecutions(executions)
		roots = nil
	}

	summary := foldCanonical(canonicalSends, canonicalExecutions, roots)
	summary.Reorged = orphaned || hasNonCanonical(sends, executions)
	if orphaned {
		summary.State = core.StateOrphaned
	}
	return summary, true
}

func foldCanonical(sends []SendRow, executions []ExecutionRow, roots []RootRow) Summary {
	var out Summary
	if len(sends) > 0 {
		send := sends[0]
		sequence := cloneUint64(send.SequenceNumber)
		sender := send.Sender
		out = Summary{
			MessageID: send.MessageID, Version: send.Version,
			SourceSelector: send.SourceSelector, DestSelector: send.DestSelector,
			SequenceNumber: sequence, Sender: &sender, Receiver: bytes.Clone(send.Receiver),
			SendChainID: send.ChainID, SendBlockNumber: send.BlockNumber,
			SendBlockHash: send.BlockHash, SendLogIndex: send.LogIndex,
			SendTxHash: send.TxHash, SentAt: send.BlockTime, OnRamp: send.OnRamp,
			FinalityMode: send.FinalityMode, FinalityDepth: send.FinalityDepth,
			SourceFinal: send.Final, SourceReady: send.Ready,
			SourceReadyHeadTime:   send.ReadyHeadTime,
			SourceReadyObservedAt: send.ReadyObservedAt,
			SourceReadyWitnessed:  send.ReadyWitnessed,
			OrderingTime:          send.BlockTime,
		}
		if len(sends) > 1 {
			out.Anomalies = append(out.Anomalies, core.AnomalyDuplicateSend)
		}
	} else {
		first := executions[0]
		sequence := first.SequenceNumber
		out = Summary{
			MessageID: first.MessageID, Version: first.Version,
			SourceSelector: first.SourceSelector, DestSelector: first.DestSelector,
			SequenceNumber: &sequence,
		}
	}

	counted := make([]ExecutionRow, 0, len(executions))
	selectorMismatch, versionMismatch := false, false
	for _, execution := range executions {
		if execution.SourceSelector != out.SourceSelector || execution.DestSelector != out.DestSelector {
			selectorMismatch = true
			continue
		}
		if execution.Version != out.Version {
			versionMismatch = true
			continue
		}
		counted = append(counted, execution)
	}
	if selectorMismatch {
		out.Anomalies = append(out.Anomalies, core.AnomalySelectorMismatch)
	}
	if versionMismatch {
		out.Anomalies = append(out.Anomalies, core.AnomalyVersionMismatch)
	}

	var deciding *ExecutionRow
	successes := 0
	for i := range counted {
		row := &counted[i]
		if row.Success {
			successes++
			if deciding == nil || !deciding.Success {
				deciding = row
			}
		} else if successes == 0 {
			deciding = row
		}
	}
	if successes > 1 {
		out.Anomalies = append(out.Anomalies, core.AnomalyMultipleSuccess)
	}
	if len(counted) > 0 {
		out.Attempts = len(counted)
		out.FirstAttemptAt = counted[0].BlockTime
		out.LastAttemptAt = counted[len(counted)-1].BlockTime
		if out.OrderingTime.IsZero() {
			out.OrderingTime = counted[0].BlockTime
		}
		for _, row := range counted {
			if !row.Success {
				out.FailedAttempts++
			}
		}
	}
	if deciding != nil {
		success := deciding.Success
		out.ExecChainID = deciding.ChainID
		out.ExecBlockNumber = deciding.BlockNumber
		out.ExecBlockHash = deciding.BlockHash
		out.ExecLogIndex = deciding.LogIndex
		out.ExecTxHash = deciding.TxHash
		out.ExecTime = deciding.BlockTime
		out.ExecSuccess = &success
		out.ExecFinal = deciding.Final
		out.OffRamp = deciding.OffRamp
	}

	if len(roots) > 0 {
		root := roots[0]
		out.CommitChainID = root.ChainID
		out.CommitBlockNumber = root.BlockNumber
		out.CommitBlockHash = root.BlockHash
		out.CommitLogIndex = root.LogIndex
		out.CommitRootIndex = root.RootIndex
		out.CommitTxHash = root.TxHash
		out.CommittedAt = root.BlockTime
		out.CommitFinal = root.Final
	}

	switch {
	case out.ExecSuccess != nil && *out.ExecSuccess:
		out.State = core.StateExecuted
	case out.ExecSuccess != nil:
		out.State = core.StateFailed
	case out.CommitChainID != 0:
		out.State = core.StateCommitted
	case out.SourceReady:
		out.State = core.StateSourceFinalized
	default:
		out.State = core.StateSent
	}
	return out
}

func compareSend(a, b SendRow) int {
	return comparePosition(a.ChainID, a.BlockNumber, a.LogIndex, a.BlockHash,
		b.ChainID, b.BlockNumber, b.LogIndex, b.BlockHash)
}

func compareExecution(a, b ExecutionRow) int {
	return comparePosition(a.ChainID, a.BlockNumber, a.LogIndex, a.BlockHash,
		b.ChainID, b.BlockNumber, b.LogIndex, b.BlockHash)
}

func compareRoot(a, b RootRow) int {
	if cmp := comparePosition(a.ChainID, a.BlockNumber, a.LogIndex, a.BlockHash,
		b.ChainID, b.BlockNumber, b.LogIndex, b.BlockHash); cmp != 0 {
		return cmp
	}
	return intCompare(a.RootIndex, b.RootIndex)
}

func comparePosition(aChain core.ChainID, aBlock uint64, aIndex uint32, aHash core.Hash,
	bChain core.ChainID, bBlock uint64, bIndex uint32, bHash core.Hash,
) int {
	if cmp := intCompare(aChain, bChain); cmp != 0 {
		return cmp
	}
	if cmp := intCompare(aBlock, bBlock); cmp != 0 {
		return cmp
	}
	if cmp := intCompare(aIndex, bIndex); cmp != 0 {
		return cmp
	}
	return bytes.Compare(aHash[:], bHash[:])
}

func intCompare[T ~uint32 | ~uint64](a, b T) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func selectSends(rows []SendRow, keep func(SendRow) bool) []SendRow {
	out := make([]SendRow, 0, len(rows))
	for _, row := range rows {
		if keep(row) {
			out = append(out, row)
		}
	}
	return out
}

func selectExecutions(rows []ExecutionRow, keep func(ExecutionRow) bool) []ExecutionRow {
	out := make([]ExecutionRow, 0, len(rows))
	for _, row := range rows {
		if keep(row) {
			out = append(out, row)
		}
	}
	return out
}

func mostRecentlyOrphanedSends(rows []SendRow) []SendRow {
	latest := latestSendOrphanedAt(rows)
	return selectSends(rows, func(row SendRow) bool { return row.OrphanedAt.Equal(latest) })
}

func mostRecentlyOrphanedExecutions(rows []ExecutionRow) []ExecutionRow {
	latest := latestExecutionOrphanedAt(rows)
	return selectExecutions(rows, func(row ExecutionRow) bool { return row.OrphanedAt.Equal(latest) })
}

func latestSendOrphanedAt(rows []SendRow) time.Time {
	var latest time.Time
	for _, row := range rows {
		if row.OrphanedAt.After(latest) {
			latest = row.OrphanedAt
		}
	}
	return latest
}

func latestExecutionOrphanedAt(rows []ExecutionRow) time.Time {
	var latest time.Time
	for _, row := range rows {
		if row.OrphanedAt.After(latest) {
			latest = row.OrphanedAt
		}
	}
	return latest
}

func hasNonCanonical(sends []SendRow, executions []ExecutionRow) bool {
	for _, row := range sends {
		if !row.Canonical {
			return true
		}
	}
	for _, row := range executions {
		if !row.Canonical {
			return true
		}
	}
	return false
}

func cloneUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}
