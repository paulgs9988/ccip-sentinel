package ingest

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type selectiveFailureSink struct {
	databaseSink
	remaining atomic.Int32
	kind      core.ErrorKind
	match     func(core.Change) bool
	failures  atomic.Int32
}

func (s *selectiveFailureSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	for {
		remaining := s.remaining.Load()
		if remaining <= 0 || !s.match(change) {
			return s.databaseSink.Project(ctx, tx, change)
		}
		if s.remaining.CompareAndSwap(remaining, remaining-1) {
			s.failures.Add(1)
			return core.E(s.kind, "test.sink", errors.New("injected projection failure"))
		}
	}
}

func awaitWaiter(t *testing.T, clock *testkit.Clock) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := clock.AwaitWaiters(ctx, 1); err != nil {
		t.Fatalf("await injected-clock waiter: %v", err)
	}
}

func assertRunActive(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("Run returned during retry: %v", err)
	default:
	}
}

func TestTransientPositionFailureWaitsAndRetries(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0xA0)
	sink := &selectiveFailureSink{
		kind: core.KindTransient,
		match: func(change core.Change) bool {
			return change.Batch == nil && change.Advance != nil
		},
	}
	sink.remaining.Store(1)
	engine := h.newEngine(t, sink, func(config *Config) { config.PoisonAttempts = 1 })
	lease := h.acquire(t, "position-transient")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)

	h.clock.Advance(2 * time.Second)
	awaitWaiter(t, h.clock)
	assertRunActive(t, done)
	if sink.failures.Load() != 1 {
		t.Fatalf("position failures = %d, want 1", sink.failures.Load())
	}
	var status, haltKind string
	if err := h.pool.QueryRow(context.Background(), `SELECT status, COALESCE(halt_kind, '')
FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&status, &haltKind); err != nil {
		t.Fatal(err)
	}
	if status != "active" || haltKind != "" {
		t.Fatalf("transient position failure changed cursor to %s/%s", status, haltKind)
	}

	h.clock.Advance(time.Second)
	awaitWaiter(t, h.clock)
	var positionOnly int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes
WHERE payload->>'Batch' IS NULL AND payload->>'Advance' IS NOT NULL`).Scan(&positionOnly); err != nil {
		t.Fatal(err)
	}
	if positionOnly == 0 {
		t.Fatal("position-only change was not retried")
	}
}

func TestTransientRollbackFailureWaitsAndRetries(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 4, 0xA1)
	sink := &selectiveFailureSink{
		kind:  core.KindTransient,
		match: func(change core.Change) bool { return len(change.Reverted) > 0 },
	}
	sink.remaining.Store(1)
	engine := h.newEngine(t, sink, func(config *Config) { config.PoisonAttempts = 1 })
	lease := h.acquire(t, "rollback-transient")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	old := h.chain.CanonicalLogs(testFilter, 3, 4)
	h.chain.Reorg(2,
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xA2, 0}}},
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xA2, 1}}},
	)
	h.clock.Advance(2 * time.Second)
	awaitWaiter(t, h.clock)
	assertRunActive(t, done)
	var reorgs int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs WHERE chain_id = $1`, testChainID).Scan(&reorgs); err != nil {
		t.Fatal(err)
	}
	if reorgs != 0 {
		t.Fatalf("failed rollback committed %d reorganisation rows", reorgs)
	}
	for _, log := range old {
		var canonical bool
		if err := h.pool.QueryRow(context.Background(), `SELECT canonical FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
			testChainID, log.BlockHash.Bytes(), log.LogIndex).Scan(&canonical); err != nil {
			t.Fatal(err)
		}
		if !canonical {
			t.Fatalf("failed rollback orphaned block %d", log.BlockNumber)
		}
	}
	h.clock.Advance(time.Second)
	driveUntilNext(t, h.pool, h.clock, 5)
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs WHERE chain_id = $1`, testChainID).Scan(&reorgs); err != nil {
		t.Fatal(err)
	}
	if reorgs != 1 {
		t.Fatalf("retried rollback recorded %d reorganisation rows, want 1", reorgs)
	}
}

type transientRetrySink struct {
	databaseSink
	calls atomic.Int32
}

func (s *transientRetrySink) RetryLogs(context.Context, pgx.Tx, core.LogRetry) (bool, error) {
	if s.calls.Add(1) == 1 {
		return false, core.E(core.KindTransient, "test.retry", errors.New("injected"))
	}
	return false, nil
}

func TestTransientQuarantinedLogRetryWaitsAndContinues(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0xB1)
	setup := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "retry-transient-setup")
	cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	readsBefore := len(h.upstream.Calls())
	sink := &transientRetrySink{}
	engine := h.newEngine(t, sink, nil)
	lease = h.acquire(t, "retry-transient-run")
	ctx, cancel := context.WithCancel(context.Background())
	doneChannel := make(chan error, 1)
	go func() { doneChannel <- engine.Run(ctx, lease, testFilter) }()
	awaitWaiter(t, h.clock)
	assertRunActive(t, doneChannel)
	if sink.calls.Load() != 1 {
		cancel()
		t.Fatalf("RetryLogs calls before pause = %d, want 1", sink.calls.Load())
	}
	if reads := len(h.upstream.Calls()); reads != readsBefore {
		cancel()
		t.Fatalf("chain was read before retry succeeded: calls %d -> %d", readsBefore, reads)
	}
	h.clock.Advance(time.Second)
	awaitWaiter(t, h.clock)
	if sink.calls.Load() != 2 {
		cancel()
		t.Fatalf("RetryLogs calls after retry = %d, want 2", sink.calls.Load())
	}
	cancel()
	stopRun(t, func() {}, doneChannel)
}

func TestHaltedRangeRollsBackBeforeItResumes(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0xA3)
	setup := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "halted-reorg-setup")
	cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	oldBlockTwo := h.chain.CanonicalLogs(testFilter, 2, 2)[0]
	mineLogs(h.chain, 2, 0xA4)

	sink := &failThenSink{}
	sink.remaining.Store(2)
	engine := h.newEngine(t, sink, func(config *Config) {
		config.PoisonAttempts = 2
		config.HaltedRetryInterval = time.Second
		config.InitialSpan = 2
		config.MaxSpan = 2
	})
	lease = h.acquire(t, "halted-reorg-run")
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run(ctx, lease, testFilter) }()
	awaitWaiter(t, h.clock)
	h.clock.Advance(time.Second)
	awaitCursorStatus(t, h, "halted", "range_failed")

	h.chain.Reorg(3,
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xA5, 0}}},
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xA5, 1}}},
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xA5, 2}}},
	)
	sink.remaining.Store(-1)
	for range 4 {
		h.clock.Advance(2 * time.Second)
		awaitWaiter(t, h.clock)
	}
	driveUntilNext(t, h.pool, h.clock, 5)
	awaitCursorStatus(t, h, "active", "")
	cancel()
	stopRun(t, func() {}, runDone)

	var canonical bool
	if err := h.pool.QueryRow(context.Background(), `SELECT canonical FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
		testChainID, oldBlockTwo.BlockHash.Bytes(), oldBlockTwo.LogIndex).Scan(&canonical); err != nil {
		t.Fatal(err)
	}
	if canonical {
		t.Fatal("pre-halt block orphaned by the reorganisation is still canonical")
	}
	var reorgs int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs WHERE chain_id = $1`, testChainID).Scan(&reorgs); err != nil {
		t.Fatal(err)
	}
	if reorgs != 1 {
		t.Fatalf("reorganisation rows = %d, want 1", reorgs)
	}
}

func TestFinalityViolationReplacesRangeFailedHalt(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 4, 0xB2)
	h.chain.SetFinalized(4)
	setup := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "halt-finality-setup")
	cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	h.chain.MineBlock(testkit.LogSpec{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xB3}})
	sink := &failThenSink{}
	sink.remaining.Store(1)
	engine := h.newEngine(t, sink, func(config *Config) {
		config.PoisonAttempts = 1
		config.HaltedRetryInterval = time.Second
	})
	lease = h.acquire(t, "halt-finality-run")
	ctx, cancel := context.WithCancel(context.Background())
	doneChannel := make(chan error, 1)
	go func() { doneChannel <- engine.Run(ctx, lease, testFilter) }()
	awaitCursorStatus(t, h, "halted", "range_failed")
	h.chain.ReorgFinalized(2,
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xB4, 0}}},
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xB4, 1}}},
	)
	awaitWaiter(t, h.clock)
	h.clock.Advance(2 * time.Second)
	awaitCursorStatus(t, h, "halted", "finality_violation")
	assertRunActive(t, doneChannel)
	var violations, incidents int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs
WHERE chain_id = $1 AND beyond_finality`, testChainID).Scan(&violations); err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = 'reorg_beyond_finality' AND resolved_at IS NULL`).Scan(&incidents); err != nil {
		cancel()
		t.Fatal(err)
	}
	if violations != 1 || incidents != 1 {
		cancel()
		t.Fatalf("finality violations/incidents = %d/%d, want 1/1", violations, incidents)
	}
	cancel()
	stopRun(t, func() {}, doneChannel)
}

func TestReadFailuresPauseBeforeRetry(t *testing.T) {
	kinds := []core.ErrorKind{
		core.KindUnknown,
		core.KindTransient,
		core.KindRateLimited,
		core.KindRangeTooLarge,
		core.KindResponseTooLarge,
		core.KindNotFound,
		core.KindUnsupported,
		core.KindInconsistent,
		core.KindInvalidRequest,
		core.KindFatal,
		core.KindCanceled,
	}
	for _, kind := range kinds {
		t.Run("logs/"+kind.String(), func(t *testing.T) {
			h := newEngineHarness(t)
			mineLogs(h.chain, 1, 0xA6)
			h.upstream.Fail(testkit.MethodLogs, core.E(kind, "test.logs", errors.New("injected")), 200)
			engine := h.newEngine(t, databaseSink{}, func(config *Config) {
				config.InitialSpan = 1
				config.MaxSpan = 1
			})
			lease := h.acquire(t, "read-wait-"+kind.String())
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- engine.Run(ctx, lease, testFilter) }()
			awaitWaiter(t, h.clock)
			assertRunActive(t, done)
			calls := 0
			for _, call := range h.upstream.Calls() {
				if call.Method == testkit.MethodLogs {
					calls++
				}
			}
			if calls != 1 {
				cancel()
				t.Fatalf("Logs calls before the retry pause = %d, want 1", calls)
			}
			cancel()
			stopRun(t, func() {}, done)
		})
	}

	for _, kind := range []core.ErrorKind{core.KindNotFound, core.KindInconsistent, core.KindUnsupported} {
		t.Run("headers/"+kind.String(), func(t *testing.T) {
			h := newEngineHarness(t)
			mineLogs(h.chain, 2, 0xA7)
			h.upstream.Fail(
				testkit.MethodHeadersByNumbers,
				core.E(kind, "test.headers", errors.New("injected")),
				200,
			)
			engine := h.newEngine(t, databaseSink{}, func(config *Config) {
				config.InitialSpan = 2
				config.MaxSpan = 2
			})
			lease := h.acquire(t, "header-wait-"+kind.String())
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- engine.Run(ctx, lease, testFilter) }()
			awaitWaiter(t, h.clock)
			assertRunActive(t, done)
			calls := 0
			for _, call := range h.upstream.Calls() {
				if call.Method == testkit.MethodHeadersByNumbers {
					calls++
				}
			}
			if calls != 1 {
				cancel()
				t.Fatalf("HeadersByNumbers calls before the retry pause = %d, want 1", calls)
			}
			cancel()
			stopRun(t, func() {}, done)
		})
	}
}

func TestStatementTimeoutPoisonsOnlyAtOneBlock(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 4, 0xA8)
	// store.IsStatementTimeout examines the PostgreSQL cause, so use a
	// dedicated sink here instead of selectiveFailureSink's classified error.
	timeoutSink := &statementTimeoutSink{remaining: 100}
	engine := h.newEngine(t, timeoutSink, func(config *Config) {
		config.InitialSpan = 4
		config.MaxSpan = 4
		config.PoisonAttempts = 2
	})
	lease := h.acquire(t, "timeout-poison")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()
	awaitWaiter(t, h.clock)
	var status string
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&status); err != nil {
		cancel()
		t.Fatal(err)
	}
	if status != "active" {
		cancel()
		t.Fatalf("statement timeout halted before span one: %s", status)
	}
	var spans []uint64
	for _, call := range h.upstream.Calls() {
		if call.Method == testkit.MethodLogs {
			spans = append(spans, call.To-call.From+1)
		}
	}
	if !slices.Equal(spans[:min(len(spans), 3)], []uint64{4, 2, 1}) {
		cancel()
		t.Fatalf("timeout spans = %v, want prefix [4 2 1]", spans)
	}
	h.clock.Advance(time.Second)
	awaitCursorStatus(t, h, "halted", "range_failed")
	assertRunActive(t, done)
	var chainStatus core.ChainStatus
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM chain_state
WHERE chain_id = $1`, testChainID).Scan(&chainStatus); err != nil {
		cancel()
		t.Fatal(err)
	}
	if chainStatus != core.ChainHalted {
		cancel()
		t.Fatalf("chain status after poison halt = %s, want halted", chainStatus)
	}
	cancel()
	stopRun(t, func() {}, done)
}

type statementTimeoutSink struct{ remaining int32 }

func (s *statementTimeoutSink) Project(context.Context, pgx.Tx, core.Change) error {
	if atomic.AddInt32(&s.remaining, -1) >= 0 {
		return &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}
	}
	return nil
}

func TestEveryAuxiliaryWriteChecksFence(t *testing.T) {
	tests := []struct {
		name string
		call func(context.Context, *Engine, core.Lease, liveCursor, core.Observation) error
	}{
		{
			name: "record position",
			call: func(ctx context.Context, engine *Engine, lease core.Lease, cursor liveCursor, observation core.Observation) error {
				return engine.recordPosition(ctx, lease, testFilter, cursor, observation, false, false)
			},
		},
		{
			name: "halt range",
			call: func(ctx context.Context, engine *Engine, lease core.Lease, cursor liveCursor, _ core.Observation) error {
				return engine.haltRange(ctx, lease, testFilter, cursor.nextBlock, errors.New("injected"))
			},
		},
		{
			name: "mark providers down",
			call: func(ctx context.Context, engine *Engine, lease core.Lease, _ liveCursor, _ core.Observation) error {
				return engine.markProvidersDown(ctx, lease, core.ErrNoProvider)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newEngineHarness(t)
			mineLogs(h.chain, 2, 0xA9)
			engine := h.newEngine(t, databaseSink{}, nil)
			lease := h.acquire(t, "fence-"+test.name)
			cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
			stopRun(t, cancel, done)
			cursor, err := engine.readCursor(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			client, release, err := h.pinner.Pin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			observation, err := h.view.Observe(context.Background(), client)
			release()
			if err != nil {
				t.Fatal(err)
			}
			tx, err := h.pool.Begin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := h.leases.Revoke(context.Background(), tx, lease.Name, h.clock.Now()); err != nil {
				_ = tx.Rollback(context.Background())
				t.Fatal(err)
			}
			if err := tx.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := test.call(context.Background(), engine, lease, cursor, observation); !errors.Is(err, core.ErrFenced) {
				t.Fatalf("write error = %v, want ErrFenced", err)
			}
			var status, haltKind string
			if err := h.pool.QueryRow(context.Background(), `SELECT status, COALESCE(halt_kind, '')
FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&status, &haltKind); err != nil {
				t.Fatal(err)
			}
			if status != "active" || haltKind != "" {
				t.Fatalf("fenced write changed cursor to %s/%s", status, haltKind)
			}
			var incidents int
			if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents`).Scan(&incidents); err != nil {
				t.Fatal(err)
			}
			if incidents != 0 {
				t.Fatalf("fenced write opened %d incidents", incidents)
			}
		})
	}
}

func TestWriteRangeRejectsChangedNextBlock(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0xAA)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "next-block-check")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	var changesBefore int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesBefore); err != nil {
		t.Fatal(err)
	}
	err := engine.writeRange(context.Background(), lease, testFilter, rangeWork{
		blockRange: core.BlockRange{From: 2, To: 2},
		readAt:     h.clock.Now(),
	}, false, false)
	if !errors.Is(err, errCycleRestart) {
		t.Fatalf("write with old next block returned %v, want cycle restart", err)
	}
	var changesAfter int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesAfter); err != nil {
		t.Fatal(err)
	}
	if changesAfter != changesBefore {
		t.Fatalf("stale range projected a change: %d -> %d", changesBefore, changesAfter)
	}
}

func TestPersistedProvidersDownIncidentResolvesOnNextRun(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0xAB)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "providers-incident-setup")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := engine.markProvidersDown(context.Background(), lease, core.ErrNoProvider); err != nil {
		t.Fatal(err)
	}
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	engine = h.newEngine(t, databaseSink{}, nil)
	lease = h.acquire(t, "providers-incident-restart")
	cancel, done = runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	var open, resolved int
	if err := h.pool.QueryRow(context.Background(), `SELECT
count(*) FILTER (WHERE resolved_at IS NULL), count(*) FILTER (WHERE resolved_at IS NOT NULL)
FROM incidents WHERE kind = 'all_providers_down'`).Scan(&open, &resolved); err != nil {
		t.Fatal(err)
	}
	if open != 0 || resolved != 1 {
		t.Fatalf("provider incident open/resolved = %d/%d, want 0/1", open, resolved)
	}
}

func TestObservationFailuresSetDegradedStatus(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0xB5)
	setup := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "observe-degraded-setup")
	cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	h.upstream.Fail(
		testkit.MethodHeaderByTag,
		core.E(core.KindTransient, "test.observe", errors.New("injected")),
		200,
	)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) { config.DegradedAfter = time.Millisecond })
	lease = h.acquire(t, "observe-degraded-run")
	ctx, cancel := context.WithCancel(context.Background())
	doneChannel := make(chan error, 1)
	go func() { doneChannel <- engine.Run(ctx, lease, testFilter) }()
	awaitWaiter(t, h.clock)
	h.clock.Advance(time.Second)
	awaitWaiter(t, h.clock)
	assertRunActive(t, doneChannel)
	var status core.ChainStatus
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM chain_state
WHERE chain_id = $1`, testChainID).Scan(&status); err != nil {
		cancel()
		t.Fatal(err)
	}
	if status != core.ChainDegraded {
		cancel()
		t.Fatalf("status after persistent observation failures = %s, want degraded", status)
	}
	cancel()
	stopRun(t, func() {}, doneChannel)
}

func TestSecondOpinionUsesRecordedFinalityAndRejectsStaleAgreement(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 8, 0xAC)
	h.chain.SetFinalized(4)
	second := h.chain.Client()
	second.Lag(2)
	second.Freeze()
	h.pinner = testkit.NewPinner(h.upstream, second)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 8
		config.MaxSpan = 8
	})
	lease := h.acquire(t, "second-stale")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	var changesBefore int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesBefore); err != nil {
		t.Fatal(err)
	}
	h.chain.SetFinalized(7)
	replacements := make([][]testkit.LogSpec, 5)
	for index := range replacements {
		replacements[index] = []testkit.LogSpec{{
			Address: testAddress,
			Topics:  []core.Hash{testTopic},
			Data:    []byte{0xAD, byte(index)}, // #nosec G115 -- five fixture blocks.
		}}
	}
	h.chain.ReorgFinalized(5, replacements...)
	h.clock.Advance(2 * time.Second)
	awaitWaiter(t, h.clock)
	if got := h.pinner.Distrusted(); !slices.Equal(got, []int{0}) {
		t.Fatalf("distrusted providers = %v, want [0]", got)
	}
	var head uint64
	if err := h.pool.QueryRow(context.Background(), `SELECT head_number FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&head); err != nil {
		t.Fatal(err)
	}
	if head != 8 {
		t.Fatalf("stale agreeing opinion moved recorded head to %d, want 8", head)
	}
	var changesAfter, violations int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesAfter); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs WHERE beyond_finality`).Scan(&violations); err != nil {
		t.Fatal(err)
	}
	if changesAfter != changesBefore || violations != 0 {
		t.Fatalf("stale opinion changed data: changes %d -> %d, violations %d", changesBefore, changesAfter, violations)
	}
}

func TestSecondOpinionRetriesTransientObservation(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 6, 0xAE)
	h.chain.SetFinalized(6)
	second := h.chain.Client()
	second.Freeze()
	h.pinner = testkit.NewPinner(h.upstream, second)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 6
		config.MaxSpan = 6
	})
	lease := h.acquire(t, "second-transient")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	second.Fail(
		testkit.MethodHeaderByTag,
		core.E(core.KindTransient, "test.observe", errors.New("injected")),
		1,
	)
	h.chain.ReorgFinalized(2,
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xAF, 0}}},
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xAF, 1}}},
	)
	h.clock.Advance(2 * time.Second)
	awaitWaiter(t, h.clock)
	assertRunActive(t, done)
	h.clock.Advance(time.Second)
	awaitWaiter(t, h.clock)
	if got := h.pinner.Distrusted(); !slices.Equal(got, []int{0}) {
		t.Fatalf("distrusted providers after retry = %v, want [0]", got)
	}
	if h.pinner.PinsTaken() != 3 {
		t.Fatalf("pins taken = %d, want cursor setup, the live pin, and one retried opinion", h.pinner.PinsTaken())
	}
	var status string
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "active" {
		t.Fatalf("transient second opinion halted cursor: %s", status)
	}
}

type advancingHistorySink struct {
	databaseSink
	clock *testkit.Clock
}

func (s advancingHistorySink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	if err := s.databaseSink.Project(ctx, tx, change); err != nil {
		return err
	}
	if change.Batch != nil {
		s.clock.Advance(2 * time.Second)
	}
	return nil
}

func TestHistoryModeRefreshesObservationAndRecordsPosition(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 8, 0xB0)
	h.chain.SetFinalized(6)
	engine := h.newEngine(t, advancingHistorySink{clock: h.clock}, func(config *Config) {
		config.InitialSpan = 2
		config.MaxSpan = 2
	})
	lease := h.acquire(t, "history-refresh")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	latestCalls := 0
	for _, call := range h.upstream.Calls() {
		if call.Method == testkit.MethodHeaderByTag && call.Tag == core.TagLatest {
			latestCalls++
		}
	}
	if latestCalls < 3 {
		t.Fatalf("history observations = %d, want at least 3", latestCalls)
	}
	changes := readChanges(t, h.pool, 0)
	historyAdvances := 0
	for _, change := range changes {
		if change.Batch != nil && change.Batch.Range.To <= 6 && change.Advance != nil {
			historyAdvances++
		}
	}
	if historyAdvances < 2 {
		t.Fatalf("history batches carrying refreshed positions = %d, want at least 2", historyAdvances)
	}
	var windowHistory int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM blocks
WHERE chain_id = $1 AND number <= 6`, testChainID).Scan(&windowHistory); err != nil {
		t.Fatal(err)
	}
	if windowHistory != 0 {
		t.Fatalf("history refresh appended %d finalized blocks to the window", windowHistory)
	}
}

func TestRawLogsUseOneStatementPerBatch(t *testing.T) {
	h := newEngineHarness(t)
	if _, err := h.pool.Exec(context.Background(), `CREATE TABLE ingest_test_insert_statements (calls integer NOT NULL);
INSERT INTO ingest_test_insert_statements VALUES (0);
CREATE FUNCTION ingest_test_count_raw_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE ingest_test_insert_statements SET calls = calls + 1;
    RETURN NEW;
END
$$;
CREATE TRIGGER ingest_test_count_raw_insert
BEFORE INSERT ON raw_logs FOR EACH STATEMENT EXECUTE FUNCTION ingest_test_count_raw_insert()`); err != nil {
		t.Fatal(err)
	}
	logs := make([]testkit.LogSpec, 100)
	for index := range logs {
		logs[index] = testkit.LogSpec{
			Address: testAddress,
			Topics:  []core.Hash{testTopic},
			Data:    []byte{0xB6, byte(index)}, // #nosec G115 -- one hundred fixture logs.
		}
	}
	h.chain.MineBlock(logs...)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 1
		config.MaxSpan = 1
		config.MaxLogsPerBatch = 200
	})
	lease := h.acquire(t, "raw-log-statement")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	var statements int
	if err := h.pool.QueryRow(context.Background(), `SELECT calls FROM ingest_test_insert_statements`).Scan(&statements); err != nil {
		t.Fatal(err)
	}
	if statements != 1 {
		t.Fatalf("raw-log insert statements = %d, want 1", statements)
	}
}

func TestHeadClippedReadDoesNotBecomeGoodSpan(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	state := spanState{span: 2_000}
	state.succeeded(2, 10_000, false, now)
	if state.good != 0 {
		t.Fatalf("head-clipped read recorded good span %d", state.good)
	}
	state.failed(2_000, now, time.Minute)
	if state.span != 1_000 {
		t.Fatalf("stream without a full read shrank to %d, want 1000", state.span)
	}
}

func TestObservationBelowRecordedFinalityIsStale(t *testing.T) {
	position := recordedPosition{
		finalizedKnown: true,
		finalized:      core.BlockRef{Number: 4},
	}
	observation := core.Observation{Head: core.Header{Number: 3}}
	if !observationIsStale(observation, position) {
		t.Fatal("observation below recorded finality was accepted with an empty window")
	}
}

func TestIngestionModelDeepReorgHaltsAtFinality(t *testing.T) {
	const seed = uint64(0xF1A117)
	h := newEngineHarness(t)
	h.useDepthFinality(t, 2)
	mineLogs(h.chain, 6, byte(seed&0xff)) // #nosec G115 -- masked to one fixture byte.
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 3
		config.MaxSpan = 3
	})
	lease := h.acquire(t, "model-deep-finality")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	before := h.chain.CanonicalLogs(testFilter, 1, 6)
	var changesBefore int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesBefore); err != nil {
		t.Fatalf("seed %d: changes before reorg: %v", seed, err)
	}
	replacements := make([][]testkit.LogSpec, 3)
	for index := range replacements {
		replacements[index] = []testkit.LogSpec{{
			Address: testAddress,
			Topics:  []core.Hash{testTopic},
			Data:    []byte{byte((seed >> 8) & 0xff), byte(index)}, // #nosec G115 -- masked fixture bytes.
		}}
	}
	h.chain.ReorgFinalized(3, replacements...)
	h.clock.Advance(2 * time.Second)
	awaitCursorStatus(t, h, "halted", "finality_violation")
	assertRunActive(t, done)
	var changesAfter, violations, depth int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesAfter); err != nil {
		t.Fatalf("seed %d: changes after reorg: %v", seed, err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*), COALESCE(max(depth), 0)
FROM reorgs WHERE chain_id = $1 AND beyond_finality`, testChainID).Scan(&violations, &depth); err != nil {
		t.Fatalf("seed %d: finality rows: %v", seed, err)
	}
	if changesAfter != changesBefore || violations != 1 || depth != 3 {
		t.Fatalf("seed %d: changes %d -> %d, violations/depth %d/%d; want unchanged and 1/3",
			seed, changesBefore, changesAfter, violations, depth)
	}
	for _, log := range before {
		var canonical bool
		if err := h.pool.QueryRow(context.Background(), `SELECT canonical FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
			testChainID, log.BlockHash.Bytes(), log.LogIndex).Scan(&canonical); err != nil {
			t.Fatalf("seed %d: stored log at %d: %v", seed, log.BlockNumber, err)
		}
		if !canonical {
			t.Fatalf("seed %d: finality halt changed stored log at %d", seed, log.BlockNumber)
		}
	}
}
