package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestProjectSkipsLogsWhoseFirstTopicIsNotCCIP(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 301, Selector: 3001, Name: "skip-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 302, Selector: 3002, Name: "skip-dest"})
	history := mustHistory(t, 301, source, dest, core.Version20, false, false)
	unknown := history.Send.Log
	unknown.BlockHash, unknown.TxHash, unknown.LogIndex = foldHash(201), foldHash(202), history.Send.Log.LogIndex+1
	unknown.Topics, unknown.Data = []core.Hash{foldHash(203)}, nil
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{unknown, history.Send.Log}, Source: core.SourceLive}})
	var sends, failures int
	if err := pool.QueryRow(context.Background(), `SELECT
 (SELECT count(*) FROM message_sends), (SELECT count(*) FROM decode_failures)`).Scan(&sends, &failures); err != nil {
		t.Fatal(err)
	}
	if sends != 1 || failures != 0 {
		t.Fatalf("sends=%d decode_failures=%d, want 1 and 0", sends, failures)
	}
}

func TestProjectReturnsUnexpectedDecoderError(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 303, Selector: 3003, Name: "error-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 304, Selector: 3004, Name: "error-dest"})
	history := mustHistory(t, 303, source, dest, core.Version20, false, false)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	want := errors.New("decoder infrastructure failed")
	projector.decode = func(core.Log) (ccip.Event, error) { return nil, want }
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	err = projector.Project(context.Background(), tx, core.Change{ChainID: source.ChainID,
		At:    time.Date(2026, 12, 2, 0, 1, 0, 0, time.UTC),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	_ = tx.Rollback(context.Background())
	if !errors.Is(err, want) {
		t.Fatalf("Project error = %v, want wrapped decoder error", err)
	}
}

func TestRetryLogsDropsQuarantineForLogThatIsNotCCIP(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 332, Selector: 3032, Name: "retry-skip-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 333, Selector: 3033, Name: "retry-skip-dest"})
	history := mustHistory(t, 332, source, dest, core.Version20, false, false)
	unknown := history.Send.Log
	unknown.Topics, unknown.Data = []core.Hash{foldHash(240)}, []byte{}
	base := time.Date(2026, 12, 2, 0, 30, 0, 0, time.UTC)
	insertRawLogs(t, pool, []core.Log{unknown}, base)
	if _, err := pool.Exec(context.Background(), `
INSERT INTO decode_failures (
 chain_id, block_hash, log_index, block_number, address, topic0, reason, detail,
 decoder_version, retry_requested, first_failed_at, last_failed_at
) VALUES ($1,$2,$3,$4,$5,$6,'topics','old quarantine',$7,TRUE,$8,$8)`,
		unknown.ChainID, unknown.BlockHash.Bytes(), unknown.LogIndex, unknown.BlockNumber,
		unknown.Address.Bytes(), unknown.Topics[0].Bytes(), ccip.DecoderVersion, base); err != nil {
		t.Fatal(err)
	}
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	more, err := projector.RetryLogs(ctx, tx, core.LogRetry{ChainID: source.ChainID, At: base.Add(time.Minute), Limit: 1})
	if err != nil || more {
		_ = tx.Rollback(ctx)
		t.Fatalf("RetryLogs = (%v,%v), want (false,nil)", more, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var failures int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM decode_failures`).Scan(&failures); err != nil {
		t.Fatal(err)
	}
	if failures != 0 {
		t.Fatalf("non-CCIP quarantine rows remaining = %d", failures)
	}
}

func TestCommitRootRevertRefoldsCoveredMessage(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 305, Selector: 3005, Name: "revert-root-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 306, Selector: 3006, Name: "revert-root-dest"})
	history := mustHistory(t, 305, source, dest, core.Version16, true, false)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	base := time.Date(2026, 12, 2, 1, 0, 0, 0, time.UTC)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(time.Second),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{history.Commit.Log}, Source: core.SourceLive}})
	assertMessageStateAndCommit(t, pool, core.StateCommitted, true)
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(2 * time.Second),
		Reverted: []core.BlockRef{{Number: history.Commit.Log.BlockNumber, Hash: history.Commit.Log.BlockHash}}})
	assertMessageStateAndCommit(t, pool, core.StateSent, false)
}

func TestCommitRootMatchingChecksOnRampAndOffRamp(t *testing.T) {
	tests := []struct {
		name             string
		mismatchOnRamp   bool
		includeExecution bool
		mismatchOffRamp  bool
	}{
		{name: "onramp mismatch", mismatchOnRamp: true},
		{name: "offramp mismatch", includeExecution: true, mismatchOffRamp: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pool := testkit.NewDB(t)
			source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 307, Selector: 3007, Name: "match-source"})
			dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 308, Selector: 3008, Name: "match-dest"})
			history := mustHistory(t, 307, source, dest, core.Version16, false, test.includeExecution)
			send := history.Send.Event.(ccip.Send)
			onRamp := testAddress(31).Bytes()
			offRamp := testAddress(32)
			if test.mismatchOnRamp {
				onRamp = testAddress(99).Bytes()
			}
			if test.mismatchOffRamp {
				offRamp = testAddress(98)
			}
			insertRootRow(t, pool, dest, send, onRamp, offRamp)
			projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
			base := time.Date(2026, 12, 2, 2, 0, 0, 0, time.UTC)
			if test.includeExecution {
				projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base,
					Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{history.Executions[0].Log}, Source: core.SourceLive}})
			}
			projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(time.Second),
				Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
			var commits int
			if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM messages WHERE commit_chain_id IS NOT NULL`).Scan(&commits); err != nil {
				t.Fatal(err)
			}
			if commits != 0 {
				t.Fatalf("mismatched root attached to %d messages", commits)
			}
		})
	}
}

func TestRootSpanAtConfiguredMaximumIsAccepted(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 309, Selector: 3009, Name: "span-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 310, Selector: 3010, Name: "span-dest"})
	history := mustHistory(t, 309, source, dest, core.Version16, true, false)
	widenCommitRoot(t, &history.Commit.Log, DefaultConfig().MaxRootSpan)
	insertRawLogs(t, pool, []core.Log{history.Commit.Log}, time.Date(2026, 12, 2, 3, 0, 0, 0, time.UTC))
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: time.Date(2026, 12, 2, 3, 1, 0, 0, time.UTC),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{history.Commit.Log}, Source: core.SourceLive}})
	var roots, failures int
	if err := pool.QueryRow(context.Background(), `SELECT
 (SELECT count(*) FROM commit_roots), (SELECT count(*) FROM decode_failures)`).Scan(&roots, &failures); err != nil {
		t.Fatal(err)
	}
	if roots != 1 || failures != 0 {
		t.Fatalf("roots=%d failures=%d, want 1 and 0", roots, failures)
	}
}

func TestProjectTakesLaneLockBeforeRootMatching(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 311, Selector: 3011, Name: "lane-lock-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 312, Selector: 3012, Name: "lane-lock-dest"})
	history := mustHistory(t, 311, source, dest, core.Version16, false, false)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO lanes VALUES ($1,$2,$3)`, source.Selector, dest.Selector, time.Date(2026, 12, 2, 4, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	locker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = locker.Rollback(ctx) }()
	if _, err := locker.Exec(ctx, `SELECT 1 FROM lanes WHERE source_selector=$1 AND dest_selector=$2 FOR UPDATE`, source.Selector, dest.Selector); err != nil {
		t.Fatal(err)
	}
	worker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = worker.Rollback(ctx) }()
	if _, err := worker.Exec(ctx, `SET LOCAL lock_timeout='25ms'`); err != nil {
		t.Fatal(err)
	}
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	err = projector.Project(ctx, worker, core.Change{ChainID: source.ChainID, At: time.Date(2026, 12, 2, 4, 1, 0, 0, time.UTC),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	if err == nil {
		t.Fatal("Project completed while its 1.6 lane row was locked")
	}
}

func TestLaneLockSerializesConcurrentSendAndRootBeforeMatching(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 326, Selector: 3026, Name: "interleave-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 327, Selector: 3027, Name: "interleave-dest"})
	history := mustHistory(t, 326, source, dest, core.Version16, true, false)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, `INSERT INTO lanes VALUES ($1,$2,$3)`, source.Selector, dest.Selector,
		time.Date(2026, 12, 2, 4, 30, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	blocker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blocker.Exec(ctx, `SELECT 1 FROM lanes WHERE source_selector=$1 AND dest_selector=$2 FOR UPDATE`, source.Selector, dest.Selector); err != nil {
		_ = blocker.Rollback(ctx)
		t.Fatal(err)
	}
	type pendingProjection struct {
		tx     pgx.Tx
		pid    int
		change core.Change
	}
	newPending := func(change core.Change) pendingProjection {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var pid int
		if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		return pendingProjection{tx: tx, pid: pid, change: change}
	}
	base := time.Date(2026, 12, 2, 4, 31, 0, 0, time.UTC)
	send := newPending(core.Change{ChainID: source.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	root := newPending(core.Change{ChainID: dest.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{history.Commit.Log}, Source: core.SourceLive}})
	started := make(chan struct{})
	errors := make(chan error, 2)
	run := func(item pendingProjection) {
		<-started
		if err := projector.Project(ctx, item.tx, item.change); err != nil {
			_ = item.tx.Rollback(context.WithoutCancel(ctx))
			errors <- err
			return
		}
		errors <- item.tx.Commit(ctx)
	}
	go run(send)
	go run(root)
	close(started)
	for {
		var sendBlocked, rootBlocked bool
		if err := pool.QueryRow(ctx, `SELECT
 cardinality(pg_blocking_pids($1)) > 0,
 cardinality(pg_blocking_pids($2)) > 0`, send.pid, root.pid).Scan(&sendBlocked, &rootBlocked); err != nil {
			_ = blocker.Rollback(context.WithoutCancel(ctx))
			t.Fatal(err)
		}
		if sendBlocked && rootBlocked {
			break
		}
	}
	if err := blocker.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-errors; err != nil {
			t.Fatal(err)
		}
	}
	assertStoredMatchesOracle(t, pool)
	assertMessageStateAndCommit(t, pool, core.StateCommitted, true)
}

func TestProjectLocksExistingSummaryBeforeFold(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 313, Selector: 3013, Name: "summary-lock-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 314, Selector: 3014, Name: "summary-lock-dest"})
	history := mustHistory(t, 313, source, dest, core.Version20, false, false)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	base := time.Date(2026, 12, 2, 5, 0, 0, 0, time.UTC)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	id := history.Send.Event.(ccip.Send).MessageID
	ctx := context.Background()
	locker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = locker.Rollback(ctx) }()
	if _, err := locker.Exec(ctx, `SELECT 1 FROM messages WHERE message_id=$1 FOR UPDATE`, id.Bytes()); err != nil {
		t.Fatal(err)
	}
	worker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = worker.Rollback(ctx) }()
	if _, err := worker.Exec(ctx, `SET LOCAL lock_timeout='25ms'`); err != nil {
		t.Fatal(err)
	}
	advance := core.ChainAdvance{ChainID: source.ChainID, ObservedAt: base.Add(time.Minute),
		Head: core.BlockRef{Number: history.Send.Log.BlockNumber + 1, Hash: foldHash(11)}, HeadTime: base.Add(time.Minute),
		Finalized:          core.BlockRef{Number: history.Send.Log.BlockNumber, Hash: foldHash(12)},
		PreviousHead:       core.BlockRef{Number: history.Send.Log.BlockNumber, Hash: foldHash(13)},
		PreviousFinalized:  core.BlockRef{Number: history.Send.Log.BlockNumber - 1, Hash: foldHash(14)},
		PreviousObservedAt: base,
	}
	err = projector.Project(ctx, worker, core.Change{ChainID: source.ChainID, At: base.Add(time.Minute), Advance: &advance})
	if err == nil {
		t.Fatal("Project completed while the existing summary row was locked")
	}
}

func TestSummaryLocksUseGlobalAscendingOrder(t *testing.T) {
	if strings.Contains(strings.ToUpper(lockSummariesSQL), "MESSAGE_ID DESC") ||
		!strings.Contains(strings.ToUpper(lockSummariesSQL), "ORDER BY M.MESSAGE_ID\nFOR UPDATE") {
		t.Fatalf("summary lock query is not ascending by message id: %s", lockSummariesSQL)
	}
}

func mustHistory(t *testing.T, seed uint64, source, dest testkit.ChainSeed, version core.MessageVersion, commit, success bool) synth.History {
	t.Helper()
	history, err := synth.GenerateHistory(seed, synth.HistoryConfig{Config: synth.Config{
		SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(31), OffRamp: testAddress(32),
	}, Version: version, IncludeCommit: commit, IncludeSuccess: success})
	if err != nil {
		t.Fatal(err)
	}
	normalizeHistory(&history)
	return history
}

func normalizeHistory(history *synth.History) {
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	history.Send.Log.BlockNumber, history.Send.Log.LogIndex, history.Send.Log.TxIndex = 10, 0, 0
	history.Send.Log.BlockTime = base
	if history.Commit != nil {
		history.Commit.Log.BlockNumber, history.Commit.Log.LogIndex, history.Commit.Log.TxIndex = 20, 0, 0
		history.Commit.Log.BlockTime = base.Add(time.Minute)
	}
	for i := range history.Executions {
		// #nosec G115 -- a synthetic history contains only a few executions.
		index := uint32(i)
		history.Executions[i].Log.BlockNumber = 30 + uint64(i)
		history.Executions[i].Log.LogIndex, history.Executions[i].Log.TxIndex = index, index
		history.Executions[i].Log.BlockTime = base.Add(time.Duration(i+2) * time.Minute)
	}
}

func insertRootRow(t *testing.T, db interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, dest testkit.ChainSeed, send ccip.Send, onRamp []byte, offRamp core.Address) {
	t.Helper()
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	if _, err := db.Exec(context.Background(), `
INSERT INTO commit_roots (
 chain_id, block_hash, log_index, root_index, block_number, block_time, tx_hash,
 offramp, dest_selector, source_selector, onramp, min_seq_nr, max_seq_nr,
 merkle_root, blessed, observed_at, observed_source
) VALUES ($1,$2,0,0,1,$3,$4,$5,$6,$7,$8,$9,$9,$10,FALSE,$3,'live')`,
		dest.ChainID, foldHash(211).Bytes(), base, foldHash(212).Bytes(), offRamp.Bytes(),
		dest.Selector, send.SourceSelector, onRamp, send.SequenceNumber, foldHash(213).Bytes()); err != nil {
		t.Fatal(err)
	}
}

func assertMessageStateAndCommit(t *testing.T, pool interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, want core.MessageState, hasCommit bool) {
	t.Helper()
	var state core.MessageState
	var commitHash []byte
	if err := pool.QueryRow(context.Background(), `SELECT state, commit_block_hash FROM messages`).Scan(&state, &commitHash); err != nil {
		t.Fatal(err)
	}
	if state != want || (len(commitHash) != 0) != hasCommit {
		t.Fatalf("state=%s commit=%x, want state=%s hasCommit=%v", state, commitHash, want, hasCommit)
	}
}

func TestProjectDurationUsesInjectedClock(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 315, Selector: 3015, Name: "clock-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 316, Selector: 3016, Name: "clock-dest"})
	history := mustHistory(t, 315, source, dest, core.Version20, false, false)
	clock := testkit.NewClock(time.Date(2026, 12, 2, 6, 0, 0, 0, time.UTC))
	registry := prometheus.NewRegistry()
	projector, err := New(Config{}, []Chain{{ID: source.ChainID, Selector: source.Selector, Name: source.Name},
		{ID: dest.ChainID, Selector: dest.Selector, Name: dest.Name}}, pool, recordingIncidents{}, clock, registry)
	if err != nil {
		t.Fatal(err)
	}
	decode := projector.decode
	projector.decode = func(log core.Log) (ccip.Event, error) {
		clock.Advance(3 * time.Second)
		return decode(log)
	}
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: clock.Now(),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	if got := histogramSampleSum(t, registry, "sentinel_lifecycle_project_duration_seconds"); got != 3 {
		t.Fatalf("duration sample sum = %v, want 3", got)
	}
}

func TestProjectionCountersCountFirstAttemptWithKnownUnreadySendAndNotRedelivery(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 317, Selector: 3017, Name: "metric-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 318, Selector: 3018, Name: "metric-dest"})
	first := mustHistory(t, 317, source, dest, core.Version20, false, true)
	second := mustHistory(t, 318, source, dest, core.Version20, false, true)
	registry := prometheus.NewRegistry()
	projector, err := New(Config{}, []Chain{{ID: source.ChainID, Selector: source.Selector, Name: source.Name},
		{ID: dest.ChainID, Selector: dest.Selector, Name: dest.Name}}, pool, recordingIncidents{}, core.SystemClock{}, registry)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 2, 7, 0, 0, 0, time.UTC)
	sendChange := core.Change{ChainID: source.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{first.Send.Log}, Source: core.SourceLive}}
	projectChange(t, pool, projector, sendChange)
	projectChange(t, pool, projector, sendChange)
	if got := counterTotal(t, registry, "sentinel_ccip_events_total"); got != 1 {
		t.Fatalf("event counter after canonical redelivery = %v, want 1", got)
	}
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{first.Executions[0].Log}, Source: core.SourceLive}})
	if got := counterTotal(t, registry, "sentinel_messages_executed_before_ready_total"); got != 1 {
		t.Fatalf("executed-before-ready after first attempt = %v, want 1", got)
	}
	// An execution whose send has never been observed does not contribute.
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(2 * time.Minute),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{second.Executions[0].Log}, Source: core.SourceLive}})
	if got := counterTotal(t, registry, "sentinel_messages_executed_before_ready_total"); got != 1 {
		t.Fatalf("execution-only message changed executed-before-ready to %v", got)
	}
	// Removal takes the summary back to zero attempts. Restoring the event is
	// another first execution observation and is counted again by section 30.
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(3 * time.Minute),
		Reverted: []core.BlockRef{{Number: first.Executions[0].Log.BlockNumber, Hash: first.Executions[0].Log.BlockHash}}})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(4 * time.Minute),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{first.Executions[0].Log}, Source: core.SourceLive}})
	if got := counterTotal(t, registry, "sentinel_messages_executed_before_ready_total"); got != 2 {
		t.Fatalf("executed-before-ready after restored attempt = %v, want 2", got)
	}
}

func TestDecodeFailureCounterCountsEachQuarantinedReason(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 328, Selector: 3028, Name: "quarantine-metric-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 329, Selector: 3029, Name: "quarantine-metric-dest"})
	wrongConfig := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: 9999, DestinationSelector: dest.Selector, OnRamp: testAddress(31), OffRamp: testAddress(32)}
	wrong, err := synth.GenerateHistory(328, synth.HistoryConfig{Config: wrongConfig, Version: core.Version20})
	if err != nil {
		t.Fatal(err)
	}
	normalizeHistory(&wrong)
	valid := mustHistory(t, 329, source, dest, core.Version20, false, true)
	undecodable := valid.Executions[0].Log
	undecodable.Data = []byte{}
	root := mustHistory(t, 330, source, dest, core.Version16, true, false)
	widenCommitRoot(t, &root.Commit.Log, DefaultConfig().MaxRootSpan+1)
	base := time.Date(2026, 12, 2, 7, 30, 0, 0, time.UTC)
	insertRawLogs(t, pool, []core.Log{wrong.Send.Log, undecodable, root.Commit.Log}, base)
	registry := prometheus.NewRegistry()
	projector, err := New(Config{}, []Chain{{ID: source.ChainID, Selector: source.Selector, Name: source.Name},
		{ID: dest.ChainID, Selector: dest.Selector, Name: dest.Name}}, pool, recordingIncidents{}, core.SystemClock{}, registry)
	if err != nil {
		t.Fatal(err)
	}
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{wrong.Send.Log}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(time.Second),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{undecodable, root.Commit.Log}, Source: core.SourceLive}})
	values := counterByLabel(t, registry, "sentinel_ccip_decode_failures_total", "reason")
	for _, reason := range []string{string(ccip.ReasonChainSelector), string(ccip.ReasonRootSpan), string(ccip.ReasonLayout)} {
		if values[reason] != 1 {
			t.Fatalf("decode failure counter %s = %v, want 1; all=%v", reason, values[reason], values)
		}
	}
}

func TestAdvanceThatDoesNotChangeSummaryDoesNotWriteOrAnnounce(t *testing.T) {
	pool, databaseURL := testkit.NewDBURL(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 319, Selector: 3019, Name: "unchanged-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 320, Selector: 3020, Name: "unchanged-dest"})
	history, err := synth.GenerateHistory(319, synth.HistoryConfig{Config: synth.Config{
		SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(31), OffRamp: testAddress(32),
	}, Version: core.Version20, IncludeFailure: true, IncludeSuccess: true})
	if err != nil {
		t.Fatal(err)
	}
	normalizeHistory(&history)
	var success, failure core.Log
	for _, item := range history.Executions {
		event := item.Event.(ccip.Execution)
		if event.State == 2 {
			success = item.Log
		} else {
			failure = item.Log
		}
	}
	base := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)
	success.BlockNumber, success.LogIndex, success.BlockTime = 10, 0, base
	failure.BlockNumber, failure.LogIndex, failure.BlockTime = 11, 1, base.Add(time.Second)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	ctx := context.Background()
	listener, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close(ctx) }()
	if _, err := listener.Exec(ctx, `LISTEN sentinel_events`); err != nil {
		t.Fatal(err)
	}
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{success, failure}, Source: core.SourceLive,
			FinalizedKnown: true, FinalizedNumber: 10, HeadTime: base.Add(time.Minute)}})
	_ = notificationsBeforeMarker(t, listener, pool, "clear initial summary")
	var before time.Time
	if err := pool.QueryRow(ctx, `SELECT updated_at FROM messages`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	advance := core.ChainAdvance{ChainID: dest.ChainID, ObservedAt: base.Add(2 * time.Minute),
		Head: core.BlockRef{Number: 12, Hash: foldHash(12)}, HeadTime: base.Add(2 * time.Minute),
		Finalized:          core.BlockRef{Number: 11, Hash: foldHash(11)},
		PreviousHead:       core.BlockRef{Number: 11, Hash: foldHash(21)},
		PreviousFinalized:  core.BlockRef{Number: 10, Hash: foldHash(20)},
		PreviousObservedAt: base.Add(time.Minute),
	}
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(2 * time.Minute), Advance: &advance})
	var after time.Time
	var finalFailures int
	if err := pool.QueryRow(ctx, `SELECT m.updated_at,
 (SELECT count(*) FROM message_executions WHERE NOT success AND final)
 FROM messages m`).Scan(&after, &finalFailures); err != nil {
		t.Fatal(err)
	}
	if !after.Equal(before) || finalFailures != 1 {
		t.Fatalf("updated_at moved %s -> %s or finalized failures=%d", before, after, finalFailures)
	}
	if got := notificationsBeforeMarker(t, listener, pool, "unchanged advance"); len(got) != 0 {
		t.Fatalf("unchanged refold announced %d hints", len(got))
	}
}

func TestSummaryLaneMoveAnnouncesLaneLeftAndLaneJoined(t *testing.T) {
	pool, databaseURL := testkit.NewDBURL(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 321, Selector: 3021, Name: "move-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 322, Selector: 3022, Name: "move-dest"})
	other := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 323, Selector: 3023, Name: "move-other"})
	history := mustHistory(t, 321, source, dest, core.Version20, false, false)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest, other}, Config{})
	base := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	send := history.Send.Event.(ccip.Send)
	if _, err := pool.Exec(context.Background(), `
INSERT INTO message_executions (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp,
 version, message_id, source_selector, dest_selector, sequence_number,
 success, return_data, observed_at, observed_source
) VALUES ($1,$2,0,20,$3,$4,$5,'2.0',$6,$7,$8,$9,FALSE,''::bytea,$3,'live')`,
		dest.ChainID, foldHash(221).Bytes(), base.Add(time.Second), foldHash(222).Bytes(), testAddress(32).Bytes(),
		send.MessageID.Bytes(), other.Selector, dest.Selector, send.SequenceNumber); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	listener, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close(ctx) }()
	if _, err := listener.Exec(ctx, `LISTEN sentinel_events`); err != nil {
		t.Fatal(err)
	}
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(time.Minute),
		Reverted: []core.BlockRef{{Number: history.Send.Log.BlockNumber, Hash: history.Send.Log.BlockHash}}})
	payloads := notificationsBeforeMarker(t, listener, pool, "lane moved")
	if len(payloads) != 2 {
		t.Fatalf("lane move notifications = %d, want 2", len(payloads))
	}
	sources := make(map[string]bool)
	for _, payload := range payloads {
		var hint core.Hint
		if err := json.Unmarshal([]byte(payload), &hint); err != nil {
			t.Fatal(err)
		}
		if hint.Dest != dest.Selector.String() || hint.Count != 1 || len(hint.IDs) != 1 {
			t.Fatalf("lane move hint = %#v", hint)
		}
		sources[hint.Source] = true
	}
	if !sources[source.Selector.String()] || !sources[other.Selector.String()] {
		t.Fatalf("announced source lanes = %v", sources)
	}
}

func TestPruneOrphanedStampsNowAndAnnouncesChangedAndDeletedSummaries(t *testing.T) {
	pool, databaseURL := testkit.NewDBURL(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 324, Selector: 3024, Name: "prune-hint-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 325, Selector: 3025, Name: "prune-hint-dest"})
	first := mustHistory(t, 324, source, dest, core.Version20, false, false)
	second := mustHistory(t, 325, source, dest, core.Version20, false, false)
	base := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	first.Send.Log.BlockNumber, first.Send.Log.BlockTime = 1, base
	fork := first.Send.Log
	fork.BlockNumber, fork.BlockHash, fork.TxHash, fork.LogIndex = 2, foldHash(231), foldHash(232), 1
	fork.BlockTime = base.Add(time.Second)
	second.Send.Log.BlockNumber, second.Send.Log.BlockTime = 3, base.Add(2*time.Second)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{first.Send.Log, fork, second.Send.Log}, Source: core.SourceLive}})
	orphanedAt := base.Add(2 * time.Minute)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: orphanedAt,
		Reverted: []core.BlockRef{{Number: fork.BlockNumber, Hash: fork.BlockHash},
			{Number: second.Send.Log.BlockNumber, Hash: second.Send.Log.BlockHash}}})
	ctx := context.Background()
	listener, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close(ctx) }()
	if _, err := listener.Exec(ctx, `LISTEN sentinel_events`); err != nil {
		t.Fatal(err)
	}
	now := base.Add(4 * time.Minute)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := projector.PruneOrphaned(ctx, tx, now, base.Add(3*time.Minute), 2)
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if deleted != 2 {
		_ = tx.Rollback(ctx)
		t.Fatalf("deleted = %d, want 2", deleted)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	firstID := first.Send.Event.(ccip.Send).MessageID
	var updated time.Time
	var reorged bool
	if err := pool.QueryRow(ctx, `SELECT updated_at, reorged FROM messages WHERE message_id=$1`, firstID.Bytes()).Scan(&updated, &reorged); err != nil {
		t.Fatal(err)
	}
	if !updated.Equal(now) || reorged {
		t.Fatalf("kept summary updated_at=%s reorged=%v, want now and false", updated, reorged)
	}
	secondID := second.Send.Event.(ccip.Send).MessageID
	var secondCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM messages WHERE message_id=$1`, secondID.Bytes()).Scan(&secondCount); err != nil {
		t.Fatal(err)
	}
	if secondCount != 0 {
		t.Fatal("summary whose last event was pruned still exists")
	}
	payloads := notificationsBeforeMarker(t, listener, pool, "prune summaries")
	if len(payloads) != 1 {
		t.Fatalf("prune notifications = %d, want one lane hint", len(payloads))
	}
	var hint core.Hint
	if err := json.Unmarshal([]byte(payloads[0]), &hint); err != nil {
		t.Fatal(err)
	}
	if hint.Source != source.Selector.String() || hint.Dest != dest.Selector.String() || hint.Count != 2 || len(hint.IDs) != 2 {
		t.Fatalf("prune hint = %#v", hint)
	}
}

func TestPruneOrphanedValidatesNowAndCutoff(t *testing.T) {
	projector := &Projector{}
	fixed := time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC)
	if _, err := projector.PruneOrphaned(context.Background(), nil, time.Time{}, fixed, 1); err == nil {
		t.Fatal("zero now accepted")
	}
	now := fixed
	if _, err := projector.PruneOrphaned(context.Background(), nil, now, now.Add(time.Nanosecond), 1); err == nil {
		t.Fatal("cutoff after now accepted")
	}
}

func TestPruneOrphanedLocksAtMostGlobalLimitAcrossTables(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 330, Selector: 3030, Name: "prune-limit-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 331, Selector: 3031, Name: "prune-limit-dest"})
	history := mustHistory(t, 331, source, dest, core.Version16, true, true)
	base := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{history.Commit.Log, history.Executions[0].Log}, Source: core.SourceLive}})
	orphanedAt := base.Add(time.Minute)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: orphanedAt,
		Reverted: []core.BlockRef{{Number: history.Send.Log.BlockNumber, Hash: history.Send.Log.BlockHash}}})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: orphanedAt,
		Reverted: []core.BlockRef{{Number: history.Commit.Log.BlockNumber, Hash: history.Commit.Log.BlockHash},
			{Number: history.Executions[0].Log.BlockNumber, Hash: history.Executions[0].Log.BlockHash}}})
	ctx := context.Background()
	pruner, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pruner.Rollback(ctx) }()
	deleted, err := projector.PruneOrphaned(ctx, pruner, base.Add(3*time.Minute), base.Add(2*time.Minute), 1)
	if err != nil || deleted != 1 {
		t.Fatalf("PruneOrphaned = (%d,%v), want (1,nil)", deleted, err)
	}
	contender, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = contender.Rollback(ctx) }()
	if _, err := contender.Exec(ctx, `SET LOCAL lock_timeout='25ms'`); err != nil {
		t.Fatal(err)
	}
	if _, err := contender.Exec(ctx, `SELECT 1 FROM message_executions FOR UPDATE`); err != nil {
		t.Fatalf("execution outside global prune limit was locked: %v", err)
	}
	if _, err := contender.Exec(ctx, `SELECT 1 FROM commit_roots FOR UPDATE`); err != nil {
		t.Fatalf("root outside global prune limit was locked: %v", err)
	}
}

func histogramSampleSum(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == name && len(family.Metric) > 0 {
			return family.Metric[0].GetHistogram().GetSampleSum()
		}
	}
	t.Fatalf("metric %s not found", name)
	return 0
}

func counterTotal(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		var total float64
		for _, metric := range family.Metric {
			total += metric.GetCounter().GetValue()
		}
		return total
	}
	t.Fatalf("metric %s not found", name)
	return 0
}

func counterByLabel(t *testing.T, registry *prometheus.Registry, name, labelName string) map[string]float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	values := make(map[string]float64)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == labelName {
					values[label.GetValue()] += metric.GetCounter().GetValue()
				}
			}
		}
	}
	return values
}

func notificationsBeforeMarker(t *testing.T, listener *pgx.Conn, db dbExecer, label string) []string {
	t.Helper()
	marker := "lifecycle test marker: " + t.Name() + ": " + label
	if _, err := db.Exec(context.Background(), `SELECT pg_notify($1,$2)`, core.NotifyChannel, marker); err != nil {
		t.Fatal(err)
	}
	var payloads []string
	for {
		notification, err := listener.WaitForNotification(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if notification.Payload == marker {
			return payloads
		}
		payloads = append(payloads, notification.Payload)
	}
}
