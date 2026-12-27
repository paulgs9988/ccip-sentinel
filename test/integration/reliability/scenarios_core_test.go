//go:build integration

package reliability_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"syscall"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit/rpcserver"
	"github.com/paulgs9988/ccip-sentinel/test/integration/harness"
)

type ingestionCrashPoint uint8

const (
	crashInsideWriteTransaction ingestionCrashPoint = iota
	crashDuringRollback
	crashBetweenRanges
	crashWithAnswerHeld
)

func (p ingestionCrashPoint) String() string {
	switch p {
	case crashInsideWriteTransaction:
		return "inside-write-transaction"
	case crashDuringRollback:
		return "during-rollback"
	case crashBetweenRanges:
		return "between-ranges"
	case crashWithAnswerHeld:
		return "answer-held"
	default:
		return "unknown"
	}
}

func TestScenarioWorkerCrashAtSeededIngestionPoints(t *testing.T) {
	seeds := []uint64{320403, 320404, 320406, 320407, 320409}
	covered := make(map[ingestionCrashPoint]bool)
	for _, seed := range seeds {
		random := splitMix{state: seed}
		point := ingestionCrashPoint(random.next() % 4)
		covered[point] = true
		t.Run(fmt.Sprintf("seed-%d-%s", seed, point), func(t *testing.T) {
			printSeedOnFailure(t, seed)
			runWorkerCrashAtPoint(t, seed, point)
		})
	}
	for point := crashInsideWriteTransaction; point <= crashWithAnswerHeld; point++ {
		if !covered[point] {
			t.Fatalf("seed list does not cover %s", point)
		}
	}
}

func runWorkerCrashAtPoint(t *testing.T, seed uint64, point ingestionCrashPoint) {
	t.Helper()
	h := harness.New(t)
	model := newScriptModel(h)
	startAndReady(t, h)
	random := splitMix{state: seed}
	_ = random.next() // The first value selects point.
	history, err := synth.GenerateHistory(random.next(), historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate history for %s: %v", point, err)
	}

	switch point {
	case crashInsideWriteTransaction:
		blocker, blockerPID := blockRawLogWrites(t, h)
		model.mineBlock(h.Source, point.String(), history.Send)
		log := model.events[len(model.events)-1].log
		waitForRawLogTableLock(t, h, blockerPID)
		killProcess(t, h, point.String())
		blocker.release()
		startAndReady(t, h)
		waitForCursorPastHead(t, h, h.Source)
		assertRawLogIdentity(t, h, log, true)
	case crashDuringRollback:
		model.mineBlock(h.Source, "before-rollback", history.Send)
		messageID := history.Send.Event.(ccip.Send).MessageID
		waitForMessageState(t, h, messageID, "sent")
		rollbackLog := model.events[len(model.events)-1].log
		blocker, blockerPID := blockRawLogWrites(t, h)
		model.replaceTip(h.Source, 1, false, nil)
		waitForRawLogTableLock(t, h, blockerPID)
		assertRawLogIdentity(t, h, rollbackLog, true)
		killProcess(t, h, point.String())
		blocker.release()
		startAndReady(t, h)
		waitForMessageState(t, h, messageID, "orphaned")
	case crashBetweenRanges:
		waitForCursorPastHead(t, h, h.Source)
		if err := h.Signal(syscall.SIGSTOP); err != nil {
			t.Fatalf("stop process at %s: %v", point, err)
		}
		model.mineBlock(h.Source, point.String(), history.Send)
		next := waitForCursor(t, h, h.Source.ID, func(value uint64) bool {
			return value <= h.Source.Chain.Head().Number
		})
		if next > h.Source.Chain.Head().Number {
			t.Fatalf("cursor at %s = %d, head = %d", point, next, h.Source.Chain.Head().Number)
		}
		killProcess(t, h, point.String())
		startAndReady(t, h)
		waitForMessageState(t, h, history.Send.Event.(ccip.Send).MessageID, "sent")
	case crashWithAnswerHeld:
		chain := h.Source
		generated := history.Send
		if random.next()&1 == 1 {
			chain = h.Destination
			generated = history.Executions[0]
		}
		hold := rpcserver.NewHold()
		chain.RPC.Fault("eth_getLogs", rpcserver.HeldResponse(hold), 1)
		model.mineBlock(chain, point.String(), generated)
		model.finalizeHead(chain)
		awaitHoldForCrash(t, h, hold, point.String())
		hold.Release()
		startAndReady(t, h)
	default:
		t.Fatalf("unknown crash point %d", point)
	}

	model.finalizeHead(h.Source)
	model.finalizeHead(h.Destination)
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioRestartRecoveryAfterEveryMessageStage(t *testing.T) {
	const seed = uint64(320409)
	printSeedOnFailure(t, seed)
	h := harness.NewVersion(t, core.Version16)
	model := newScriptModel(h)
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version16, true, true))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	messageID := history.Send.Event.(ccip.Send).MessageID

	// Before the first read, both chains advance while the process is down.
	mineWhileStoppedAndAssertResume(t, h, func() {
		model.mineBlock(h.Source, "send-while-stopped", history.Send)
		model.mineEmpty(h.Destination, 1)
	})
	waitForMessageState(t, h, messageID, "sent")
	stopProcess(t, h)

	// Source finality changes while down; an empty block on each chain forces
	// both live streams to issue a resumed range request.
	mineWhileStoppedAndAssertResume(t, h, func() {
		model.mineEmpty(h.Source, 1)
		model.mineEmpty(h.Destination, 1)
		model.finalizeHead(h.Source)
	})
	waitForMessageState(t, h, messageID, "source_finalized")
	stopProcess(t, h)

	mineWhileStoppedAndAssertResume(t, h, func() {
		model.mineEmpty(h.Source, 1)
		model.mineBlock(h.Destination, "commit-while-stopped", *history.Commit)
	})
	waitForMessageState(t, h, messageID, "committed")
	stopProcess(t, h)

	mineWhileStoppedAndAssertResume(t, h, func() {
		model.mineEmpty(h.Source, 1)
		model.mineBlock(h.Destination, "failed-execution-while-stopped", history.Executions[0])
	})
	waitForMessageState(t, h, messageID, "failed")
	stopProcess(t, h)

	mineWhileStoppedAndAssertResume(t, h, func() {
		model.mineEmpty(h.Source, 1)
		model.mineBlock(h.Destination, "successful-execution-while-stopped", history.Executions[1])
		model.finalizeHead(h.Destination)
	})
	waitForMessageState(t, h, messageID, "executed")

	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioConcurrentProcessingForWholeScript(t *testing.T) {
	const seed = uint64(320408)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	startAndReady(t, h)
	before := requireOneLeaseRowPerChain(t, h)
	peer := h.StartPeer("indexer,api")
	waitPeerReady(t, peer)
	for i := range 12 {
		history, err := synth.GenerateHistory(seed+uint64(i), historyConfig(h, core.Version20, false, i%5 == 0))
		if err != nil {
			t.Fatalf("generate history %d: %v", i, err)
		}
		model.mineBlock(h.Source, fmt.Sprintf("send-%d", i), history.Send)
		model.mineBlock(h.Destination, fmt.Sprintf("executions-%d", i), history.Executions...)
	}
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	if err := waitForClosingAssertion(ctx, peer, model); err != nil {
		cancel()
		t.Fatalf("first half did not catch up: %v", err)
	}
	cancel()
	stopProcess(t, h)
	for _, name := range []string{"ingest/71001", "ingest/71002"} {
		previous := leaseRecord{holder: before[name]}
		waitForLeaseChange(t, h, name, previous, func(record leaseRecord) bool {
			return record.holder != "" && record.holder != previous.holder
		})
	}
	after := requireOneLeaseRowPerChain(t, h)
	for name, holder := range after {
		if holder == before[name] {
			t.Fatalf("peer did not take over %s: holder stayed %q", name, holder)
		}
	}
	startAndReady(t, h)
	for i := 12; i < 24; i++ {
		history, err := synth.GenerateHistory(seed+uint64(i), historyConfig(h, core.Version20, false, i%5 == 0))
		if err != nil {
			t.Fatalf("generate history %d: %v", i, err)
		}
		model.mineBlock(h.Source, fmt.Sprintf("send-%d", i), history.Send)
		model.mineBlock(h.Destination, fmt.Sprintf("executions-%d", i), history.Executions...)
	}
	model.finalizeHead(h.Source)
	model.finalizeHead(h.Destination)
	requireClosingAssertion(t, peer, model)
	stopPeer(t, peer)
	stopProcess(t, h)
}

func TestScenarioConcurrentProcessingStoppedBeyondExpiryWritesNothingAfterTakeover(t *testing.T) {
	const seed = uint64(32040802)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	startAndReady(t, h)
	waitForCursorPastHead(t, h, h.Source)
	firstUnread := storedNextOrZero(t, h, h.Source.ID)
	oldLease := waitForLeaseChange(t, h, "ingest/71001", leaseRecord{}, func(record leaseRecord) bool {
		return record.holder != "" && record.token > 0
	})
	peer := h.StartPeer("indexer,api")
	waitPeerReady(t, peer)

	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	oldAnswer := rpcserver.NewHold()
	h.Source.RPC.Fault("eth_getLogs", rpcserver.HeldLogRangeAnswer(oldAnswer, firstUnread), 1)
	model.mineBlock(h.Source, "stale-holder-send", history.Send)
	oldLog := model.events[len(model.events)-1].log
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	if err := oldAnswer.Await(ctx); err != nil {
		cancel()
		t.Fatalf("wait for old holder's range answer: %v", err)
	}
	lostBefore := readMetric(t, h, `sentinel_lease_lost_total{name="ingest/71001"}`)
	if err := h.Signal(syscall.SIGSTOP); err != nil {
		cancel()
		t.Fatalf("stop lease holder: %v", err)
	}
	cancel()
	t.Cleanup(func() { _ = h.Signal(syscall.SIGCONT) })
	oldAnswer.Release()
	ctx, cancel = context.WithTimeout(context.Background(), reliabilityDeadline)
	if err := oldAnswer.AwaitAnswered(ctx); err != nil {
		cancel()
		t.Fatalf("wait for old holder's answer to enter its socket: %v", err)
	}
	cancel()

	newLease := waitForLeaseChange(t, h, "ingest/71001", oldLease, func(record leaseRecord) bool {
		return record.holder != oldLease.holder && record.token > oldLease.token
	})
	if newLease.holder == oldLease.holder || newLease.token <= oldLease.token {
		t.Fatalf("lease after takeover = %+v, before %+v", newLease, oldLease)
	}
	waitForMessageState(t, peer, history.Send.Event.(ccip.Send).MessageID, "sent")
	assertRawLogIdentity(t, h, oldLog, true)
	waitForCursorPastHead(t, h, h.Source)

	// The replacement holder rolls the cursor back to the old range and is
	// held before its re-read. The stale holder's cursor check can now pass.
	newAnswer := rpcserver.NewHold()
	h.Source.RPC.Fault("eth_getLogs", rpcserver.HeldResponse(newAnswer), 1)
	model.replaceTip(h.Source, 1, false, nil)
	ctx, cancel = context.WithTimeout(context.Background(), reliabilityDeadline)
	if err := newAnswer.Await(ctx); err != nil {
		cancel()
		t.Fatalf("wait for replacement holder's re-read: %v", err)
	}
	cancel()
	waitForCursor(t, h, h.Source.ID, func(next uint64) bool { return next == oldLog.BlockNumber })
	assertRawLogIdentity(t, h, oldLog, false)

	cursorBeforeResume := storedNextOrZero(t, h, h.Source.ID)
	if err := h.Signal(syscall.SIGCONT); err != nil {
		t.Fatalf("resume stale lease holder: %v", err)
	}
	waitForLeaseLossWhileCursorAndLogStayPut(t, h, oldLog, cursorBeforeResume, lostBefore)
	assertRawLogIdentity(t, h, oldLog, false)
	newAnswer.Release()
	requireClosingAssertion(t, peer, model)
	stopPeer(t, peer)
	reacquired := waitForLeaseChange(t, h, "ingest/71001", newLease, func(record leaseRecord) bool {
		return record.holder == oldLease.holder && record.token > newLease.token
	})
	if reacquired.holder != oldLease.holder || reacquired.token <= newLease.token {
		t.Fatalf("old process did not reacquire with a higher token: got %+v after %+v", reacquired, newLease)
	}
	recovery, err := synth.GenerateHistory(seed+1, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate recovery history: %v", err)
	}
	model.mineBlock(h.Source, "send-after-reacquire", recovery.Send)
	model.finalizeHead(h.Source)
	model.mineBlock(h.Destination, "execution-after-reacquire", recovery.Executions[0])
	model.finalizeHead(h.Destination)
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioConcurrentProcessingRevokedLeaseRefusesTheWriteInFlight(t *testing.T) {
	const seed = uint64(32040803)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	// Leave a full interval to lock the revoked row after the command commits;
	// the shared lock then blocks Renew until the in-flight write checks its fence.
	h.SetLeaseTTL(30 * time.Second)
	model := newScriptModel(h)
	startAndReady(t, h)
	waitForCursorPastHead(t, h, h.Source)
	oldLease := waitForLeaseChange(t, h, "ingest/71001", leaseRecord{}, func(record leaseRecord) bool {
		return record.holder != "" && record.token > 0
	})

	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate held history: %v", err)
	}
	firstUnread := storedNextOrZero(t, h, h.Source.ID)
	held := rpcserver.NewHold()
	h.Source.RPC.Fault("eth_getLogs", rpcserver.HeldLogRangeAnswer(held, firstUnread), 1)
	header, logs := h.Source.Chain.MineBlock(testkit.LogSpec{
		Address: history.Send.Log.Address,
		Topics:  history.Send.Log.Topics,
		Data:    history.Send.Log.Data,
		Tx:      "revoked-holder-send",
	})
	if len(logs) != 1 {
		t.Fatalf("held block logs = %d, want 1", len(logs))
	}
	if header.Number != firstUnread {
		t.Fatalf("held block number = %d, want first unread block %d", header.Number, firstUnread)
	}
	abandoned := logs[0]
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	if err := held.Await(ctx); err != nil {
		cancel()
		t.Fatalf("wait for source range answer to be captured: %v", err)
	}
	cancel()
	assertRawLogAbsent(t, h, abandoned)
	if next := storedNextOrZero(t, h, h.Source.ID); next != header.Number {
		t.Fatalf("cursor while range answer is held = %d, want first unread block %d", next, header.Number)
	}

	model.replaceTip(h.Source, 1, false, nil)
	model.mineEmpty(h.Source, 1)
	model.finalizeHead(h.Source)
	ctx, cancel = context.WithTimeout(context.Background(), reliabilityDeadline)
	result := h.RunCommand(ctx, "decode", "retry", "--config", h.ConfigPath, "--chain", h.Source.Name)
	cancel()
	if result.ExitCode != 0 {
		t.Fatalf("decode retry exit = %d, want 0; stdout=%q stderr=%q", result.ExitCode, result.Stdout, result.Stderr)
	}

	// CheckFence takes FOR SHARE too, while Renew updates this row. Taking the
	// lock after revocation lets the in-flight write reach its fence before a
	// renewal can observe the changed token and cancel the role.
	leaseLock, revokedLease := lockLeaseForShare(t, h, "ingest/71001")
	if revokedLease.token <= oldLease.token {
		t.Fatalf("decode retry lease token = %d, want greater than %d", revokedLease.token, oldLease.token)
	}
	cursorBeforeRelease := storedNextOrZero(t, h, h.Source.ID)
	fencedBefore := readMetric(t, h, `sentinel_fenced_writes_total{name="ingest/71001"}`)
	held.Release()
	waitForFenceWhileCursorAndLogStayPut(t, h, abandoned, cursorBeforeRelease, fencedBefore)
	assertRawLogAbsent(t, h, abandoned)
	leaseLock.release()

	reacquired := waitForLeaseChange(t, h, "ingest/71001", revokedLease, func(record leaseRecord) bool {
		return record.holder == oldLease.holder && record.token > revokedLease.token
	})
	if reacquired.token <= revokedLease.token {
		t.Fatalf("lease after fenced write = %+v, want token above %+v", reacquired, revokedLease)
	}
	waitForCursorPastHead(t, h, h.Source)
	assertChainNotHalted(t, h, h.Source.ID)
	assertMetric(t, h, `sentinel_fenced_writes_total{name="ingest/71001"}`, fencedBefore+1)

	recovery, err := synth.GenerateHistory(seed+1, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate recovery history: %v", err)
	}
	model.mineBlock(h.Source, "send-after-revocation", recovery.Send)
	model.finalizeHead(h.Source)
	model.mineBlock(h.Destination, "execution-after-revocation", recovery.Executions[0])
	model.finalizeHead(h.Destination)
	requireClosingAssertion(t, h, model)
	assertRawLogAbsent(t, h, abandoned)
	assertMetric(t, h, `sentinel_fenced_writes_total{name="ingest/71001"}`, fencedBefore+1)
	stopProcess(t, h)
}

func TestScenarioSourceReorganisationAtSeededDepthsAboveFinality(t *testing.T) {
	const seed = uint64(320406)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	startAndReady(t, h)
	for i, depth := range []int{1, 3, 2, 5} {
		history, err := synth.GenerateHistory(seed+uint64(i), historyConfig(h, core.Version20, false, false))
		if err != nil {
			t.Fatalf("generate depth %d history: %v", depth, err)
		}
		model.mineEmpty(h.Source, depth-1)
		model.mineBlock(h.Source, fmt.Sprintf("old-send-%d", depth), history.Send)
		messageID := history.Send.Event.(ccip.Send).MessageID
		waitForMessageState(t, h, messageID, "sent")
		replacements := make([][]synth.Generated, depth)
		replacements[depth-1] = []synth.Generated{history.Send}
		model.replaceTip(h.Source, depth, false, replacements...)
		model.finalizeHead(h.Source)
		model.mineBlock(h.Destination, fmt.Sprintf("execution-%d", depth), history.Executions[0])
		model.finalizeHead(h.Destination)
		waitForMessageState(t, h, messageID, "executed")
	}
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioDestinationReorganisationRemovesExecutionThenExecutesAgain(t *testing.T) {
	const seed = uint64(32040621)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	model.mineBlock(h.Source, "send", history.Send)
	model.finalizeHead(h.Source)
	model.mineBlock(h.Destination, "old-execution", history.Executions[0])
	oldExecution := model.events[len(model.events)-1].log
	startAndReady(t, h)
	messageID := history.Send.Event.(ccip.Send).MessageID
	waitForMessageState(t, h, messageID, "executed")

	model.replaceTip(h.Destination, 1, false, nil)
	waitForRawLogCanonical(t, h, oldExecution, false)
	assertMessageState(t, h, messageID, "source_finalized")
	assertMessageAttempts(t, h, messageID, 0, 0)
	assertDetailEventCanonical(t, h, messageID, oldExecution, false)

	model.mineBlock(h.Destination, "new-execution", history.Executions[0])
	model.finalizeHead(h.Destination)
	waitForMessageState(t, h, messageID, "executed")
	assertMessageAttempts(t, h, messageID, 1, 0)
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioDestinationReorganisationRemovesCommitRoot(t *testing.T) {
	const seed = uint64(32040622)
	printSeedOnFailure(t, seed)
	h := harness.NewVersion(t, core.Version16)
	model := newScriptModel(h)
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version16, true, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	model.mineBlock(h.Source, "send", history.Send)
	model.finalizeHead(h.Source)
	model.mineBlock(h.Destination, "old-commit-root", *history.Commit)
	oldCommit := model.events[len(model.events)-1].log
	startAndReady(t, h)
	messageID := history.Send.Event.(ccip.Send).MessageID
	waitForMessageState(t, h, messageID, "committed")

	model.replaceTip(h.Destination, 1, false, nil)
	waitForRawLogCanonical(t, h, oldCommit, false)
	assertMessageState(t, h, messageID, "source_finalized")
	assertDetailEventCanonical(t, h, messageID, oldCommit, false)
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioSourceReorganisationRemovesSendWithoutReplacement(t *testing.T) {
	const seed = uint64(32040623)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	model.mineBlock(h.Source, "send-that-does-not-return", history.Send)
	oldSend := model.events[len(model.events)-1].log
	startAndReady(t, h)
	messageID := history.Send.Event.(ccip.Send).MessageID
	waitForMessageState(t, h, messageID, "sent")
	model.replaceTip(h.Source, 1, false, nil)
	waitForRawLogCanonical(t, h, oldSend, false)
	assertMessageState(t, h, messageID, "orphaned")
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioSourceReorganisationReplacedFinalBlockHaltsWithoutChangingRows(t *testing.T) {
	const seed = uint64(32040699)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	model.mineBlock(h.Source, "final-send", history.Send)
	model.finalizeHead(h.Source)
	model.mineBlock(h.Destination, "final-execution", history.Executions[0])
	model.finalizeHead(h.Destination)
	startAndReady(t, h)
	requireClosingAssertion(t, h, model)
	before := snapshotMessageRows(t, h)
	model.replaceTip(h.Source, 1, true, nil)
	waitForFinalityHalt(t, h, h.Source.ID)
	after := snapshotMessageRows(t, h)
	if fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("message and log rows changed after a replaced final block\nbefore=%v\nafter=%v", before, after)
	}
	stopProcess(t, h)
}

func TestScenarioDuplicateEventsProviderReturnsRepeatedLogAndRange(t *testing.T) {
	const seed = uint64(320401)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	model.declareProviderFaults()
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	model.mineBlock(h.Source, "send", history.Send)
	model.finalizeHead(h.Source)
	model.mineBlock(h.Destination, "execution", history.Executions[0])
	model.finalizeHead(h.Destination)
	h.Source.RPC.RepeatLogs(1)
	h.Destination.RPC.RepeatLogs(1)
	startAndReady(t, h)
	waitForMetric(t, h, `sentinel_rpc_requests_total{chain="source",method="eth_getLogs",outcome="inconsistent",provider="scripted"}`)
	waitForMetric(t, h, `sentinel_rpc_requests_total{chain="destination",method="eth_getLogs",outcome="inconsistent",provider="scripted"}`)
	if got := h.Source.RPC.RepeatedLogAnswers(); got != 1 {
		t.Fatalf("source repeated-log answers = %d, want armed count 1", got)
	}
	if got := h.Destination.RPC.RepeatedLogAnswers(); got != 1 {
		t.Fatalf("destination repeated-log answers = %d, want armed count 1", got)
	}
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioDuplicateEventsStoredLogWrittenAgainAfterForkReturns(t *testing.T) {
	const seed = uint64(32040177)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	model.mineBlock(h.Source, "stored-send", history.Send)
	fork := h.Source.Chain.SnapshotFork()
	log := model.events[len(model.events)-1].log
	startAndReady(t, h)
	waitForMessageState(t, h, history.Send.Event.(ccip.Send).MessageID, "sent")
	assertRawLogIdentity(t, h, log, true)

	model.replaceTip(h.Source, 1, false, nil)
	waitForMessageState(t, h, history.Send.Event.(ccip.Send).MessageID, "orphaned")
	assertRawLogIdentity(t, h, log, false)

	restored := h.Source.Chain.RestoreFork(fork)
	if len(restored) != 1 || restored[0].Hash != log.BlockHash {
		t.Fatalf("restored fork = %+v, want original block %s", restored, log.BlockHash)
	}
	model.finalizeHead(h.Source)
	waitForRawLogCanonicalOrRangeHalt(t, h, log)
	assertRawLogIdentity(t, h, log, true)
	assertMessageState(t, h, history.Send.Event.(ccip.Send).MessageID, "source_finalized")
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioOutOfOrderEventsCommitAndExecutionReadableBeforeSend(t *testing.T) {
	const seed = uint64(320402)
	printSeedOnFailure(t, seed)
	h := harness.NewVersion(t, core.Version16)
	model := newScriptModel(h)
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version16, true, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	model.mineBlock(h.Destination, "commit-before-send", *history.Commit)
	model.mineBlock(h.Destination, "execution-before-send", history.Executions[0])
	model.finalizeHead(h.Destination)
	startAndReady(t, h)
	messageID := history.Send.Event.(ccip.Send).MessageID
	waitForMessageState(t, h, messageID, "executed")
	model.mineBlock(h.Source, "late-send", history.Send)
	model.finalizeHead(h.Source)
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioOutOfOrderEventsCommitAndExecutionWithoutStoredSend(t *testing.T) {
	const seed = uint64(32040216)
	printSeedOnFailure(t, seed)
	h := harness.NewVersion(t, core.Version16)
	model := newScriptModel(h)
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version16, true, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	model.mineBlock(h.Destination, "commit-without-send", *history.Commit)
	model.mineBlock(h.Destination, "execution-without-send", history.Executions[0])
	model.finalizeHead(h.Destination)
	startAndReady(t, h)
	waitForCursorPastHead(t, h, h.Destination)
	assertMessageState(t, h, history.Send.Event.(ccip.Send).MessageID, "executed")
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioOutOfOrderEventsChainsStartedInEitherOrder(t *testing.T) {
	for _, first := range []string{"source", "destination"} {
		t.Run(first+"-first", func(t *testing.T) {
			const seed = uint64(32040277)
			printSeedOnFailure(t, seed)
			h := harness.NewVersion(t, core.Version16)
			model := newScriptModel(h)
			history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version16, true, false))
			if err != nil {
				t.Fatalf("generate history: %v", err)
			}
			model.mineBlock(h.Source, "send", history.Send)
			model.finalizeHead(h.Source)
			model.mineBlock(h.Destination, "commit", *history.Commit)
			model.mineBlock(h.Destination, "execution", history.Executions[0])
			model.finalizeHead(h.Destination)
			stopped := h.Destination
			if first == "destination" {
				stopped = h.Source
			}
			stopped.RPC.Stop()
			startAndReady(t, h)
			waitForCursorPastHead(t, h, oppositeChain(h, stopped))
			stopped.RPC.Start()
			restartCleanly(t, h)
			requireClosingAssertion(t, h, model)
			stopProcess(t, h)
		})
	}
}

type splitMix struct{ state uint64 }

func (r *splitMix) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func awaitHoldForCrash(t *testing.T, h *harness.Harness, hold *rpcserver.Hold, point string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	if err := hold.Await(ctx); err != nil {
		t.Fatalf("wait for %s: %v\nlogs:\n%s", point, err, h.Logs())
	}
	if err := h.Kill(ctx); err != nil {
		t.Fatalf("kill at %s: %v", point, err)
	}
}

func killProcess(t *testing.T, h *harness.Harness, point string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	if err := h.Kill(ctx); err != nil {
		t.Fatalf("kill at %s: %v\nlogs:\n%s", point, err, h.Logs())
	}
}

func restartCleanly(t *testing.T, h *harness.Harness) {
	t.Helper()
	stopProcess(t, h)
	startAndReady(t, h)
}

func waitForMessageState(t *testing.T, process processAPI, id core.Hash, state string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	var last string
	for {
		var detail apiDetail
		err := getJSON(ctx, process.URL("/api/v1/messages/"+id.Hex()), &detail)
		if err == nil {
			last = detail.State
			if detail.State == state {
				return
			}
		} else {
			last = err.Error()
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for message %s state %s: last=%s: %v\nlogs:\n%s", id, state, last, err, process.Logs())
		}
	}
}

func assertMessageAttempts(t *testing.T, process processAPI, id core.Hash, attempts, failed int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	var detail apiDetail
	if err := getJSON(ctx, process.URL("/api/v1/messages/"+id.Hex()), &detail); err != nil {
		t.Fatalf("message %s detail: %v", id, err)
	}
	if detail.Attempts != attempts || detail.FailedAttempts != failed {
		t.Fatalf("message %s attempts = %d/%d, want %d/%d", id, detail.Attempts, detail.FailedAttempts, attempts, failed)
	}
}

func assertMessageState(t *testing.T, process processAPI, id core.Hash, state string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	var detail apiDetail
	if err := getJSON(ctx, process.URL("/api/v1/messages/"+id.Hex()), &detail); err != nil {
		t.Fatalf("message %s detail: %v", id, err)
	}
	if detail.State != state {
		t.Fatalf("message %s state = %s, want %s", id, detail.State, state)
	}
}

func assertDetailEventCanonical(t *testing.T, process processAPI, id core.Hash, log core.Log, canonical bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	var detail apiDetail
	if err := getJSON(ctx, process.URL("/api/v1/messages/"+id.Hex()), &detail); err != nil {
		t.Fatalf("message %s detail: %v", id, err)
	}
	for _, event := range detail.Events {
		if event.BlockHash == log.BlockHash.Hex() && event.LogIndex == log.LogIndex {
			if event.Canonical != canonical {
				t.Fatalf("message %s event %s/%d canonical = %t, want %t", id, log.BlockHash, log.LogIndex, event.Canonical, canonical)
			}
			return
		}
	}
	t.Fatalf("message %s detail is missing event %s/%d", id, log.BlockHash, log.LogIndex)
}

type leaseRecord struct {
	holder string
	token  int64
}

func waitForLeaseChange(
	t *testing.T,
	h *harness.Harness,
	name string,
	previous leaseRecord,
	accept func(leaseRecord) bool,
) leaseRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		var record leaseRecord
		err := h.DB.QueryRow(ctx, `SELECT holder, fencing_token FROM leases WHERE name = $1`, name).
			Scan(&record.holder, &record.token)
		if err == nil && accept(record) {
			return record
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for lease %s after %+v: last=%+v query=%v wait=%v", name, previous, record, err, err)
		}
	}
}

func waitPeerReady(t *testing.T, peer *harness.Peer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	if err := peer.WaitReady(ctx); err != nil {
		t.Fatalf("wait for peer readiness: %v\nlogs:\n%s", err, peer.Logs())
	}
}

func stopPeer(t *testing.T, peer *harness.Peer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	if err := peer.Stop(ctx, harness.TermSignal); err != nil {
		t.Fatalf("stop peer: %v\nlogs:\n%s", err, peer.Logs())
	}
}

func waitForHTTPStatus(t *testing.T, process interface {
	Poll(context.Context, string, func(int, []byte) bool) error
	Logs() string
}, path string, status int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	if err := process.Poll(ctx, path, func(got int, _ []byte) bool { return got == status }); err != nil {
		t.Fatalf("wait for %s status %d: %v\nlogs:\n%s", path, status, err, process.Logs())
	}
}

func waitForMetric(t *testing.T, h *harness.Harness, series string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	var lastErr error
	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.URL("/metrics"), nil)
		if err != nil {
			t.Fatalf("build metrics request: %v", err)
		}
		response, err := http.DefaultClient.Do(request)
		var body []byte
		if err == nil {
			body, err = io.ReadAll(io.LimitReader(response.Body, 1<<20))
			_ = response.Body.Close()
			if response.StatusCode != http.StatusOK {
				err = fmt.Errorf("metrics status %d", response.StatusCode)
			}
		}
		lastErr = err
		for _, line := range splitLines(string(body)) {
			if len(line) > len(series) && line[:len(series)] == series && line[len(series)] == ' ' {
				value, parseErr := strconvParseFloat(line[len(series)+1:])
				if parseErr == nil && value >= 1 {
					return
				}
			}
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for metric %s >= 1: request=%v wait=%v\nlogs:\n%s", series, lastErr, err, h.Logs())
		}
	}
}

func waitForLeaseLossWhileCursorAndLogStayPut(
	t *testing.T,
	h *harness.Harness,
	log core.Log,
	wantCursor uint64,
	metricBefore float64,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		count, canonical, logErr := rawLogState(ctx, h, log)
		if logErr == nil && (count != 1 || canonical == nil || *canonical) {
			t.Fatalf("abandoned-fork raw log changed before local lease loss: count=%d canonical=%v", count, canonical)
		}
		cursor, cursorErr := cursorValue(ctx, h, log.ChainID)
		if cursorErr == nil && cursor != wantCursor {
			t.Fatalf("stale holder moved live cursor from %d to %d before local lease loss", wantCursor, cursor)
		}
		metric, metricErr := fetchMetric(ctx, h.URL("/metrics"), `sentinel_lease_lost_total{name="ingest/71001"}`)
		if metricErr == nil && metric > metricBefore {
			return
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for local lease loss with cursor and log unchanged: metric=%v log=%v cursor=%v wait=%v\nlogs:\n%s",
				metricErr, logErr, cursorErr, err, h.Logs())
		}
	}
}

func waitForFenceWhileCursorAndLogStayPut(
	t *testing.T,
	h *harness.Harness,
	log core.Log,
	wantCursor uint64,
	metricBefore float64,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	wantMetric := metricBefore + 1
	for {
		count, _, logErr := rawLogState(ctx, h, log)
		if logErr == nil && count != 0 {
			t.Fatalf("revoked holder stored abandoned-fork raw log %d/%s/%d", log.ChainID, log.BlockHash, log.LogIndex)
		}
		cursor, cursorErr := cursorValue(ctx, h, log.ChainID)
		if cursorErr == nil && cursor != wantCursor {
			t.Fatalf("revoked holder moved live cursor from %d to %d", wantCursor, cursor)
		}
		metric, metricErr := fetchMetric(ctx, h.URL("/metrics"), `sentinel_fenced_writes_total{name="ingest/71001"}`)
		switch {
		case metricErr == nil && metric == wantMetric:
			return
		case metricErr == nil && metric > wantMetric:
			t.Fatalf("fenced write metric = %g, want exactly %g", metric, wantMetric)
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for revoked holder's fence with cursor and log unchanged: metric=%g metric_error=%v log=%v cursor=%v wait=%v\nlogs:\n%s",
				metric, metricErr, logErr, cursorErr, err, h.Logs())
		}
	}
}

func readMetric(t *testing.T, h *harness.Harness, series string) float64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	value, err := fetchMetric(ctx, h.URL("/metrics"), series)
	if err != nil {
		t.Fatalf("read metric %s: %v", series, err)
	}
	return value
}

func assertMetric(t *testing.T, h *harness.Harness, series string, want float64) {
	t.Helper()
	if got := readMetric(t, h, series); got != want {
		t.Fatalf("metric %s = %g, want %g", series, got, want)
	}
}

func fetchMetric(ctx context.Context, url, series string) (float64, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, err
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	_ = response.Body.Close()
	if readErr != nil {
		return 0, readErr
	}
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("metrics status %d", response.StatusCode)
	}
	for _, line := range splitLines(string(body)) {
		if len(line) > len(series) && line[:len(series)] == series && line[len(series)] == ' ' {
			return strconvParseFloat(line[len(series)+1:])
		}
	}
	return 0, nil
}

func splitLines(value string) []string {
	var lines []string
	for len(value) > 0 {
		index := 0
		for index < len(value) && value[index] != '\n' {
			index++
		}
		lines = append(lines, value[:index])
		if index == len(value) {
			break
		}
		value = value[index+1:]
	}
	return lines
}

func strconvParseFloat(value string) (float64, error) {
	var parsed float64
	_, err := fmt.Sscan(value, &parsed)
	return parsed, err
}

func waitForFinalityHalt(t *testing.T, h *harness.Harness, chain core.ChainID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		var status, kind, reason string
		err := h.DB.QueryRow(ctx, `SELECT status, halt_kind, COALESCE(status_reason, '')
FROM ingest_cursors WHERE chain_id = $1 AND kind = 'live'`, chain).Scan(&status, &kind, &reason)
		if err == nil && status == "halted" && kind == "finality_violation" && reason != "" {
			var incidents int
			if countErr := h.DB.QueryRow(ctx, `SELECT count(*) FROM incidents
WHERE kind = 'reorg_beyond_finality' AND status = 'open'`).Scan(&incidents); countErr == nil && incidents == 1 {
				return
			}
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for finality halt: status=%s kind=%s reason=%q query=%v wait=%v\nlogs:\n%s",
				status, kind, reason, err, err, h.Logs())
		}
	}
}

func snapshotMessageRows(t *testing.T, h *harness.Harness) map[string]string {
	t.Helper()
	result := make(map[string]string)
	for _, table := range []string{"raw_logs", "message_sends", "message_executions", "commit_roots", "messages"} {
		query := fmt.Sprintf(`SELECT COALESCE(jsonb_agg(to_jsonb(t))::text, '[]') FROM (SELECT * FROM %s ORDER BY 1, 2, 3) t`, table)
		if table == "messages" {
			query = `SELECT COALESCE(jsonb_agg(to_jsonb(t))::text, '[]') FROM (SELECT * FROM messages ORDER BY message_id) t`
		}
		var snapshot string
		if err := h.DB.QueryRow(context.Background(), query).Scan(&snapshot); err != nil {
			t.Fatalf("snapshot %s: %v", table, err)
		}
		result[table] = snapshot
	}
	return result
}

func waitForCursorPastHead(t *testing.T, h *harness.Harness, chain harness.ScriptedChain) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		var next uint64
		err := h.DB.QueryRow(ctx, `SELECT next_block FROM ingest_cursors WHERE chain_id = $1 AND kind = 'live'`, chain.ID).Scan(&next)
		if err == nil && next > chain.Chain.Head().Number {
			return
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			var cursorStatus, haltKind, reason, chainStatus string
			diagnosticErr := h.DB.QueryRow(context.Background(), `SELECT c.status, COALESCE(c.halt_kind, ''),
COALESCE(c.status_reason, ''), s.status FROM ingest_cursors c JOIN chain_state s USING (chain_id)
WHERE c.chain_id = $1 AND c.kind = 'live'`, chain.ID).Scan(&cursorStatus, &haltKind, &reason, &chainStatus)
			t.Fatalf("wait for chain %d cursor: next=%d head=%d query=%v wait=%v cursor_status=%s halt=%s reason=%q chain_status=%s diagnostic=%v ranges=%v\nlogs:\n%s",
				chain.ID, next, chain.Chain.Head().Number, err, err, cursorStatus, haltKind, reason, chainStatus, diagnosticErr, requestedLogRanges(chain.RPC), h.Logs())
		}
	}
}

func oppositeChain(h *harness.Harness, stopped harness.ScriptedChain) harness.ScriptedChain {
	if stopped.ID == h.Source.ID {
		return h.Destination
	}
	return h.Source
}
