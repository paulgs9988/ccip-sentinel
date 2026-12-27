package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

type maximumRandomSource struct{}

func (maximumRandomSource) Uint64() uint64 { return ^uint64(0) }

type retryRecordingClock struct {
	now           time.Time
	sleeps        chan time.Duration
	continueSleep chan struct{}
}

type oneBlockFailureClient struct {
	core.ChainClient
	block        uint64
	calls        atomic.Int32
	called       chan struct{}
	firstStarted chan struct{}
	firstRelease chan struct{}
}

func (c *oneBlockFailureClient) Logs(
	ctx context.Context,
	filter core.LogFilter,
	from uint64,
	to uint64,
) ([]core.Log, core.Header, error) {
	if from <= c.block && c.block <= to {
		attempt := c.calls.Add(1)
		c.called <- struct{}{}
		if attempt == 1 {
			c.firstStarted <- struct{}{}
			select {
			case <-c.firstRelease:
			case <-ctx.Done():
				return nil, core.Header{}, ctx.Err()
			}
		}
		return nil, core.Header{}, core.E(core.KindUnknown, "test.logs", errors.New("range read failed"))
	}
	return c.ChainClient.Logs(ctx, filter, from, to)
}

func (c *retryRecordingClock) Now() time.Time { return c.now }

func (c *retryRecordingClock) Sleep(ctx context.Context, delay time.Duration) error {
	select {
	case c.sleeps <- delay:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-c.continueSleep:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (*retryRecordingClock) NewTimer(time.Duration) core.Timer { return nil }

func prepareBackfillStreamChain(t *testing.T, blocks int) *engineHarness {
	t.Helper()
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineTwoAddressLogs(h.chain, blocks, 0xA7)
	h.chain.SetFinalized(uint64(blocks)) // #nosec G115 -- bounded test fixture.
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "backfill-stream-prepare")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestBackfillWriteRejectsFilterChangedAfterRead(t *testing.T) {
	h := prepareBackfillStreamChain(t, 2)
	filter := core.LogFilter{
		Addresses: []core.Address{secondTestAddress},
		Topic0:    []core.Hash{testTopic},
	}.Normalize()
	const stream = "backfill/filter-change/1-2"
	insertTestBackfill(t, h, stream, filter, 1, 2)
	gated := &rangeGateClient{
		ChainClient: h.upstream,
		through:     2,
		started:     make(chan core.BlockRange, 1),
		release:     make(chan struct{}),
	}
	engine := h.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: gated}, func(config *Config) {
		config.BackfillWorkers = 1
	})
	lease := h.acquire(t, "backfill-filter-change")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	select {
	case <-gated.started:
	case <-waitCtx.Done():
		waitCancel()
		t.Fatal("backfill read did not start")
	}
	waitCancel()
	changed := filterWithSecondAddress()
	changedJSON, err := json.Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET filter_hash = $3, filter = $4, updated_at = $5
WHERE chain_id = $1 AND stream = $2`, testChainID, stream,
		changed.Fingerprint().Bytes(), changedJSON, h.clock.Now()); err != nil {
		t.Fatal(err)
	}
	close(gated.release)
	waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrStaleFilter) {
			t.Fatalf("run after backfill filter changed = %v, want stale filter", err)
		}
	case <-waitCtx.Done():
		t.Fatal("run did not reject the changed backfill filter")
	}
	var stored int
	var next uint64
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND address = $2 AND canonical`, testChainID, secondTestAddress.Bytes()).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if stored != 0 || next != 1 {
		t.Fatalf("changed-filter backfill stored/next = %d/%d, want 0/1", stored, next)
	}
}

func TestCreatingExistingBackfillResetsStream(t *testing.T) {
	h := newEngineHarness(t)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.BackfillSegment = 2
	})
	firstHead := h.clock.Now().Add(-time.Hour)
	secondHead := h.clock.Now().Add(time.Hour)
	create := func(head time.Time) {
		t.Helper()
		if err := store.InTx(context.Background(), h.pool, func(tx pgx.Tx) error {
			return engine.createBackfillSegments(
				context.Background(), tx, 1, 2, testFilter, &head, "backlog", h.clock.Now(),
			)
		}); err != nil {
			t.Fatal(err)
		}
	}
	create(firstHead)
	if _, err := h.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET next_block = 3, status = 'complete'
WHERE chain_id = $1 AND kind = 'backfill'`, testChainID); err != nil {
		t.Fatal(err)
	}
	create(secondHead)
	var stream, status string
	var next uint64
	var createdHead time.Time
	if err := h.pool.QueryRow(context.Background(), `SELECT stream, next_block, status, created_head_time
FROM ingest_cursors WHERE chain_id = $1 AND kind = 'backfill'`, testChainID).Scan(
		&stream, &next, &status, &createdHead,
	); err != nil {
		t.Fatal(err)
	}
	wantName := backfillStreamName("backlog", 1, 2, testFilter.Fingerprint())
	if stream != wantName || next != 1 || status != "active" || !createdHead.Equal(secondHead) {
		t.Fatalf("recreated stream = %q %d/%s head %s, want %q 1/active head %s",
			stream, next, status, createdHead, wantName, secondHead)
	}
}

func TestBacklogSplitAfterRewindAndFilterChangePreservesAddedLogs(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineTwoAddressLogs(h.chain, 6, 0xA8)
	h.chain.SetFinalized(6)
	first := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.Start = BlockStart(1)
		config.BackfillSegment = 2
		config.BackfillWorkers = 2
	})
	lease := h.acquire(t, "backlog-filter-first")
	cancel, done := runToWait(t, first, h.clock, lease, testFilter)
	awaitBackfillsComplete(t, h)
	stopRun(t, cancel, done)
	haltOperatorStream(t, h, "live", "finality_violation")
	rewindTo := uint64(0)
	if err := resumeChainForTest(t, h, &rewindTo, h.upstream, databaseSink{}); err != nil {
		t.Fatal(err)
	}

	lease = h.acquire(t, "backlog-filter-second")
	second := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.Start = BlockStart(1)
		config.BackfillSegment = 2
		config.BackfillWorkers = 2
	})
	cancel, done = runToWait(t, second, h.clock, lease, filterWithSecondAddress())
	defer stopRun(t, cancel, done)
	awaitBackfillsComplete(t, h)
	var firstAddress, secondAddress int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND canonical AND address = $2`, testChainID, testAddress.Bytes()).Scan(&firstAddress); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND canonical AND address = $2`, testChainID, secondTestAddress.Bytes()).Scan(&secondAddress); err != nil {
		t.Fatal(err)
	}
	if firstAddress != 6 || secondAddress != 6 {
		t.Fatalf("canonical logs after split/rewind/filter change = %d/%d, want 6/6",
			firstAddress, secondAddress)
	}
	var fingerprints int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(DISTINCT filter_hash) FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND stream LIKE 'backfill/backlog/%'`, testChainID).Scan(&fingerprints); err != nil {
		t.Fatal(err)
	}
	if fingerprints != 2 {
		t.Fatalf("backlog filter fingerprints = %d, want 2", fingerprints)
	}
}

func TestBacklogSplitPrecheckAndFence(t *testing.T) {
	h := prepareBackfillStreamChain(t, 5)
	header, err := h.upstream.HeaderByNumber(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET from_block = 1, from_block_time = $2, next_block = 1
WHERE chain_id = $1 AND stream = 'live'`, testChainID, header.Time); err != nil {
		t.Fatal(err)
	}
	lease := h.acquire(t, "backlog-split-stale")
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.BackfillSegment = 5
	})
	cursor, err := engine.readCursor(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	position, err := engine.readPosition(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.InTx(context.Background(), h.pool, func(tx pgx.Tx) error {
		return h.leases.Revoke(context.Background(), tx, lease.Name, h.clock.Now())
	}); err != nil {
		t.Fatal(err)
	}
	split, err := engine.splitBacklog(
		context.Background(), lease, testFilter, cursor, position, nil,
	)
	if err != nil || split {
		t.Fatalf("at-threshold split precheck = %v/%v, want false/nil", split, err)
	}
	engine.config.BackfillSegment = 4
	if _, err := engine.splitBacklog(
		context.Background(), lease, testFilter, cursor, position, nil,
	); !errors.Is(err, core.ErrFenced) {
		t.Fatalf("split under revoked lease = %v, want fenced", err)
	}
	var streams int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill'`, testChainID).Scan(&streams); err != nil {
		t.Fatal(err)
	}
	if streams != 0 {
		t.Fatalf("fenced split created %d streams", streams)
	}
}

func TestBackfillHaltChecksFence(t *testing.T) {
	h := prepareBackfillStreamChain(t, 1)
	const stream = "backfill/halt-fence/1-1"
	insertTestBackfill(t, h, stream, testFilter, 1, 1)
	lease := h.acquire(t, "backfill-halt-stale")
	engine := h.newEngine(t, databaseSink{}, nil)
	cursor, err := engine.readBackfill(context.Background(), stream)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.InTx(context.Background(), h.pool, func(tx pgx.Tx) error {
		return h.leases.Revoke(context.Background(), tx, lease.Name, h.clock.Now())
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.haltBackfill(
		context.Background(), lease, cursor, 1, errors.New("refused range"),
	); !errors.Is(err, core.ErrFenced) {
		t.Fatalf("halt under revoked lease = %v, want fenced", err)
	}
	var status string
	var incidents int
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = 'chain_halted'`).Scan(&incidents); err != nil {
		t.Fatal(err)
	}
	if status != "active" || incidents != 0 {
		t.Fatalf("fenced halt left status/incidents = %s/%d, want active/0", status, incidents)
	}
}

func TestBackfillHaltIncidentResolvesOnFirstSuccess(t *testing.T) {
	h := prepareBackfillStreamChain(t, 1)
	const stream = "backfill/incident/1-1"
	insertTestBackfill(t, h, stream, testFilter, 1, 1)
	lease := h.acquire(t, "backfill-halt-incident")
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.BackfillWorkers = 1
		config.HaltedRetryInterval = time.Second
	})
	cursor, err := engine.readBackfill(context.Background(), stream)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.haltBackfill(
		context.Background(), lease, cursor, 1, errors.New("damaged response"),
	); err != nil {
		t.Fatal(err)
	}
	var severity, title, summary, chainStatus string
	if err := h.pool.QueryRow(context.Background(), `SELECT severity, title, summary
FROM incidents WHERE kind = 'chain_halted' AND dedup_key = $1 AND status = 'open'`,
		backfillIncidentKey(testChainID, stream)).Scan(&severity, &title, &summary); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM chain_state
WHERE chain_id = $1`, testChainID).Scan(&chainStatus); err != nil {
		t.Fatal(err)
	}
	if severity != string(core.SeverityWarning) || !strings.Contains(title, stream) ||
		!strings.Contains(summary, "[1,1]") || chainStatus == string(core.ChainHalted) {
		t.Fatalf("backfill incident severity/title/summary/chain = %s/%q/%q/%s",
			severity, title, summary, chainStatus)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()
	advanceClockUntil(t, h.clock, func() bool {
		var status string
		var resolved int
		err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&status)
		if err != nil || status != "complete" {
			return false
		}
		err = h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = 'chain_halted' AND dedup_key = $1 AND status = 'resolved'`,
			backfillIncidentKey(testChainID, stream)).Scan(&resolved)
		return err == nil && resolved == 1
	}, "halted backfill first success to resolve its incident")
	cancel()
	stopRun(t, func() {}, done)
}

func TestBackfillClaimFailuresUseGrowingRetryAttempts(t *testing.T) {
	h := newEngineHarness(t)
	clock := &retryRecordingClock{
		now:           h.clock.Now(),
		sleeps:        make(chan time.Duration),
		continueSleep: make(chan struct{}),
	}
	engine := h.newEngine(t, databaseSink{}, nil)
	engine.deps.Clock = clock
	engine.rand = rand.New(maximumRandomSource{}) //nolint:gosec // Deterministic retry jitter in a test.
	h.pool.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- engine.runBackfillWorker(ctx, core.Lease{}, newBackfillClaims())
	}()
	first := <-clock.sleeps
	clock.continueSleep <- struct{}{}
	second := <-clock.sleeps
	if first != retryBaseBackoff || second != 2*retryBaseBackoff {
		cancel()
		t.Fatalf("claim retry delays = %s, %s; want %s, %s",
			first, second, retryBaseBackoff, 2*retryBaseBackoff)
	}
	cancel()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("claim retry worker = %v, want canceled", err)
		}
	case <-waitCtx.Done():
		t.Fatal("claim retry worker did not stop")
	}
}

func TestHaltedBackfillRetriesOncePerInterval(t *testing.T) {
	h := prepareBackfillStreamChain(t, 1)
	filter := core.LogFilter{
		Addresses: []core.Address{secondTestAddress}, Topic0: []core.Hash{testTopic},
	}.Normalize()
	const stream = "backfill/halted-interval/1-1"
	insertTestBackfill(t, h, stream, filter, 1, 1)
	lease := h.acquire(t, "backfill-halted-interval")
	client := &modelFailureClient{
		ChainClient: h.upstream,
		kind:        core.KindUnknown,
		called:      make(chan struct{}, 4),
	}
	client.remaining.Store(100)
	engine := h.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: client}, func(config *Config) {
		config.BackfillWorkers = 1
		config.HaltedRetryInterval = 10 * time.Second
		config.PoisonAttempts = 2
		config.PollInterval = time.Hour
	})
	cursor, err := engine.readBackfill(context.Background(), stream)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.haltBackfill(
		context.Background(), lease, cursor, 1, errors.New("range failed"),
	); err != nil {
		t.Fatal(err)
	}
	var haltedAt time.Time
	if err := h.pool.QueryRow(context.Background(), `SELECT updated_at FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&haltedAt); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()
	waitForClockWaiters(t, h.clock, 2, "initial live poll and halted backfill retry timers")
	h.clock.Advance(10 * time.Second)
	awaitLogsFailureCall(t, client.called, "first halted backfill retry call")
	refreshedAt := awaitBackfillUpdatedAfter(t, h, stream, haltedAt)
	const probe = "backfill/halted-interval/probe"
	insertTestBackfill(t, h, probe, testFilter.Normalize(), 1, 1)
	engine.notifyBackfills()
	awaitBackfillCursor(t, h, probe, 2, "complete")
	waitForClockWaiters(t, h.clock, 2, "live poll and halted backfill retry timers")
	for second := 1; second < 10; second++ {
		h.clock.Advance(time.Second)
		waitForClockWaiters(t, h.clock, 2, "backfill retry timer after clock step")
		if calls := client.calls.Load(); calls != 1 {
			cancel()
			t.Fatalf("halted backfill attempts after %d seconds = %d, want 1", second, calls)
		}
	}
	h.clock.Advance(time.Second)
	waitForClockWaiters(t, h.clock, 2, "next backfill retry timer")
	awaitLogsFailureCall(t, client.called, "second halted backfill retry call")
	if calls := client.calls.Load(); calls != 2 {
		cancel()
		t.Fatalf("halted backfill attempts after one interval = %d, want 2", calls)
	}
	if elapsed := h.clock.Now().Sub(refreshedAt); elapsed < 10*time.Second {
		cancel()
		t.Fatalf("halted retry interval = %s, want at least 10s", elapsed)
	}
	cancel()
	stopRun(t, func() {}, done)
}

func awaitBackfillUpdatedAfter(
	t *testing.T,
	h *engineHarness,
	stream string,
	after time.Time,
) time.Time {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	listener, err := h.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Release()
	if _, err := listener.Exec(ctx, `LISTEN ingest_cursor_status`); err != nil {
		t.Fatal(err)
	}
	for {
		var updated time.Time
		err := h.pool.QueryRow(ctx, `SELECT updated_at FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&updated)
		if err == nil && updated.After(after) {
			return updated
		}
		if _, err := listener.Conn().WaitForNotification(ctx); err != nil {
			t.Fatalf("backfill %q was not updated: %v", stream, err)
		}
	}
}

func TestFailedHaltRefreshDefersHaltedBackfillAndPreservesError(t *testing.T) {
	h := prepareBackfillStreamChain(t, 2)
	filter := core.LogFilter{
		Addresses: []core.Address{secondTestAddress}, Topic0: []core.Hash{testTopic},
	}.Normalize()
	const (
		newer = "backfill/halt-refresh/newer"
		older = "backfill/halt-refresh/older"
	)
	insertTestBackfill(t, h, newer, filter, 2, 2)
	lease := h.acquire(t, "backfill-halt-refresh")
	client := &oneBlockFailureClient{
		ChainClient:  h.upstream,
		block:        2,
		called:       make(chan struct{}, 4),
		firstStarted: make(chan struct{}, 1),
		firstRelease: make(chan struct{}),
	}
	engine := h.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: client}, func(config *Config) {
		config.BackfillWorkers = 1
		config.HaltedRetryInterval = 10 * time.Second
		config.PollInterval = time.Hour
	})
	cursor, err := engine.readBackfill(context.Background(), newer)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.haltBackfill(
		context.Background(), lease, cursor, 2, errors.New("range failed"),
	); err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(context.Background(), `CREATE FUNCTION ingest_test_reject_halt_refresh()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.stream = 'backfill/halt-refresh/newer' AND OLD.status = 'halted' THEN
    RAISE EXCEPTION 'halt refresh rejected';
  END IF;
  RETURN NEW;
END;
$$;
CREATE TRIGGER ingest_test_reject_halt_refresh
BEFORE UPDATE ON ingest_cursors
FOR EACH ROW EXECUTE FUNCTION ingest_test_reject_halt_refresh()`); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()
	advanceClockUntil(t, h.clock, func() bool {
		return client.calls.Load() == 1
	}, "first halted attempt with a rejected halt refresh")
	awaitLogsFailureCall(t, client.called, "first rejected halt-refresh attempt")
	awaitSignal(t, client.firstStarted, "blocked first halted attempt")
	insertTestBackfill(t, h, older, filter, 1, 1)
	close(client.firstRelease)
	awaitBackfillCursor(t, h, older, 2, "complete")
	if calls := client.calls.Load(); calls != 1 {
		cancel()
		t.Fatalf("newer stream reads before its next interval = %d, want 1", calls)
	}

	waitForClockWaiters(t, h.clock, 2, "live poll and deferred backfill timers")
	for second := 1; second < 10; second++ {
		h.clock.Advance(time.Second)
		waitForClockWaiters(t, h.clock, 2, "deferred backfill timer after clock step")
		if calls := client.calls.Load(); calls != 1 {
			cancel()
			t.Fatalf("rejected halt refresh retried after %d seconds: calls = %d, want 1", second, calls)
		}
	}
	h.clock.Advance(time.Second)
	waitForClockWaiters(t, h.clock, 2, "next deferred backfill timer")
	awaitLogsFailureCall(t, client.called, "retry after rejected halt refresh interval")
	if calls := client.calls.Load(); calls != 2 {
		cancel()
		t.Fatalf("rejected halt refresh calls after one interval = %d, want 2", calls)
	}
	cancel()
	stopRun(t, func() {}, done)

	cursor, err = engine.readBackfill(context.Background(), newer)
	if err != nil {
		t.Fatal(err)
	}
	err = engine.runBackfillStream(context.Background(), lease, cursor)
	var deferred *deferredBackfillError
	if !errors.As(err, &deferred) || !strings.Contains(err.Error(), "halt refresh rejected") ||
		!strings.Contains(err.Error(), "range read failed") {
		t.Fatalf("halted attempt error = %v, want preserved read and halt-refresh errors", err)
	}
}

func awaitSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", description, ctx.Err())
	}
}
