package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestPersistentInconsistentRangeReadsSetDegraded(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 2, 0x91)
	h.chain.SetFinalized(2)
	setup := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "range-read-degraded-setup")
	cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}

	mineLogs(h.chain, 1, 0x92)
	h.chain.SetFinalized(3)
	readsBefore := len(h.upstream.Calls())
	h.upstream.Fail(
		testkit.MethodLogs,
		core.E(core.KindInconsistent, "test.logs", errors.New("inconsistent range")),
		200,
	)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.DegradedAfter = time.Millisecond
		config.PoisonAttempts = 2
	})
	lease = h.acquire(t, "range-read-degraded-run")
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run(ctx, lease, testFilter) }()
	advanceClockUntil(t, h.clock, func() bool {
		var status core.ChainStatus
		var next uint64
		err := h.pool.QueryRow(context.Background(), `SELECT s.status, c.next_block
FROM chain_state s JOIN ingest_cursors c USING (chain_id)
WHERE s.chain_id = $1 AND c.stream = 'live'`, testChainID).Scan(&status, &next)
		return err == nil && status == core.ChainDegraded && next == 3
	}, "persistent inconsistent range read to degrade the chain")

	var status core.ChainStatus
	var cursorStatus string
	var statusReason string
	var next uint64
	if err := h.pool.QueryRow(context.Background(), `SELECT s.status, s.status_reason, c.status, c.next_block
FROM chain_state s JOIN ingest_cursors c USING (chain_id)
WHERE s.chain_id = $1 AND c.stream = 'live'`, testChainID).Scan(
		&status, &statusReason, &cursorStatus, &next,
	); err != nil {
		cancel()
		t.Fatal(err)
	}
	if status != core.ChainDegraded || cursorStatus != "active" || next != 3 {
		cancel()
		t.Fatalf("persistent inconsistent reads left chain/cursor/next = %s/%s/%d, want degraded/active/3",
			status, cursorStatus, next)
	}
	if !strings.Contains(statusReason, "provider range read") {
		cancel()
		t.Fatalf("degraded reason = %q, want provider range read", statusReason)
	}
	observations := 0
	for _, call := range h.upstream.Calls()[readsBefore:] {
		if call.Method == testkit.MethodHeaderByTag {
			observations++
		}
	}
	if observations < 2 {
		cancel()
		t.Fatalf("successful observation calls during failures = %d, want at least 2", observations)
	}
	cancel()
	stopRun(t, func() {}, runDone)
}

type failingRetrySink struct {
	databaseSink
	calls atomic.Int32
	kind  core.ErrorKind
	fail  atomic.Bool
}

func (s *failingRetrySink) RetryLogs(context.Context, pgx.Tx, core.LogRetry) (bool, error) {
	s.calls.Add(1)
	if s.fail.Load() {
		return false, core.E(s.kind, "test.retry", errors.New("retry failed"))
	}
	return false, nil
}

type durableFailingRetrySink struct {
	databaseSink
	calls atomic.Int32
}

type countedLogsFailureClient struct {
	core.ChainClient
	calls  atomic.Int32
	called chan struct{}
}

func (c *countedLogsFailureClient) Logs(
	context.Context,
	core.LogFilter,
	uint64,
	uint64,
) ([]core.Log, core.Header, error) {
	c.calls.Add(1)
	c.called <- struct{}{}
	return nil, core.Header{}, core.E(core.KindUnknown, "test.logs", errors.New("range read failed"))
}

func (s *durableFailingRetrySink) RetryLogs(ctx context.Context, tx pgx.Tx, _ core.LogRetry) (bool, error) {
	var due bool
	err := tx.QueryRow(ctx, `SELECT due FROM ingest_test_quarantine WHERE id = 1`).Scan(&due)
	if errors.Is(err, pgx.ErrNoRows) || !due {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	s.calls.Add(1)
	return false, core.E(core.KindUnknown, "test.retry", errors.New("durable quarantined log retry failed"))
}

func TestQuarantinedCountedRetriesGiveUpAndObservationResumes(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 2, 0x93)
	h.chain.SetFinalized(2)
	setup := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "retry-degraded-setup")
	cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(context.Background(), `CREATE TABLE ingest_test_quarantine (
id INTEGER PRIMARY KEY, due BOOLEAN NOT NULL
); INSERT INTO ingest_test_quarantine (id, due) VALUES (1, TRUE)`); err != nil {
		t.Fatal(err)
	}
	if err := store.InTx(context.Background(), h.pool, func(tx pgx.Tx) error {
		_, _, err := h.incident.Open(context.Background(), tx, core.Incident{
			Kind:       core.IncidentDecodeFailures,
			Key:        "ingest-test/durable-quarantine",
			Severity:   core.SeverityWarning,
			Title:      "Quarantined log is due",
			Summary:    "A durable quarantined log remains due for retry.",
			Provenance: core.Observed,
			DataSource: core.DataLive,
			ChainID:    testChainID,
			At:         h.clock.Now(),
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	readsBefore := len(h.upstream.Calls())
	sink := &durableFailingRetrySink{}
	engine := h.newEngine(t, sink, func(config *Config) {
		config.DegradedAfter = time.Millisecond
		config.PoisonAttempts = 3
	})
	lease = h.acquire(t, "retry-degraded-run")
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run(ctx, lease, testFilter) }()
	advanceClockUntil(t, h.clock, func() bool {
		return sink.calls.Load() >= 3 && len(h.upstream.Calls()) > readsBefore
	}, "counted quarantine retries to give up and observation to resume")

	var status core.ChainStatus
	var cursorStatus string
	if err := h.pool.QueryRow(context.Background(), `SELECT s.status, c.status
FROM chain_state s JOIN ingest_cursors c USING (chain_id)
WHERE s.chain_id = $1 AND c.stream = 'live'`, testChainID).Scan(&status, &cursorStatus); err != nil {
		cancel()
		t.Fatal(err)
	}
	if status == core.ChainDegraded || cursorStatus != "active" {
		cancel()
		t.Fatalf("counted retry failures left chain/cursor = %s/%s, want observed status/active",
			status, cursorStatus)
	}
	if sink.calls.Load() != 3 {
		cancel()
		t.Fatalf("RetryLogs calls = %d, want 3", sink.calls.Load())
	}
	if reads := len(h.upstream.Calls()); reads <= readsBefore {
		cancel()
		t.Fatalf("chain was not observed after retry gave up: calls %d -> %d", readsBefore, reads)
	}
	assertDurableQuarantineOpen(t, h)
	cancel()
	stopRun(t, func() {}, runDone)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	lease = h.acquire(t, "retry-degraded-next-run")
	ctx, cancel = context.WithCancel(context.Background())
	runDone = make(chan error, 1)
	go func() { runDone <- engine.Run(ctx, lease, testFilter) }()
	advanceClockUntil(t, h.clock, func() bool {
		return sink.calls.Load() >= 6
	}, "next run to begin with quarantined retries")
	assertDurableQuarantineOpen(t, h)
	cancel()
	stopRun(t, func() {}, runDone)
}

func assertDurableQuarantineOpen(t *testing.T, h *engineHarness) {
	t.Helper()
	var due bool
	if err := h.pool.QueryRow(context.Background(), `SELECT due FROM ingest_test_quarantine WHERE id = 1`).Scan(&due); err != nil {
		t.Fatal(err)
	}
	var open int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = $1 AND dedup_key = $2 AND status = 'open'`,
		core.IncidentDecodeFailures, "ingest-test/durable-quarantine").Scan(&open); err != nil {
		t.Fatal(err)
	}
	if !due || open != 1 {
		t.Fatalf("durable quarantine due/open incidents = %t/%d, want true/1", due, open)
	}
}

func TestHaltedLiveRetriesOncePerInterval(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 2, 0x95)
	h.chain.SetFinalized(2)
	setup := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "live-interval-setup")
	cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}

	mineLogs(h.chain, 1, 0x96)
	h.chain.SetFinalized(3)
	client := &countedLogsFailureClient{
		ChainClient: h.upstream,
		called:      make(chan struct{}, 4),
	}
	engine := h.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: client}, func(config *Config) {
		config.PoisonAttempts = 1
		config.HaltedRetryInterval = 10 * time.Second
	})
	lease = h.acquire(t, "live-interval-run")
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run(ctx, lease, testFilter) }()
	awaitLogsFailureCall(t, client.called, "initial live range failure")
	awaitCursorStatus(t, h, "halted", "range_failed")

	for interval := 1; interval <= 2; interval++ {
		waitForClockWaiters(t, h.clock, 1, "halted live retry timer")
		before := client.calls.Load()
		for second := 1; second < 10; second++ {
			h.clock.Advance(time.Second)
			waitForClockWaiters(t, h.clock, 1, "halted live retry timer after clock step")
			if calls := client.calls.Load(); calls != before {
				cancel()
				t.Fatalf("live interval %d second %d calls = %d, want %d",
					interval, second, calls, before)
			}
		}
		h.clock.Advance(time.Second)
		waitForClockWaiters(t, h.clock, 1, "next halted live retry timer")
		awaitLogsFailureCall(t, client.called, fmt.Sprintf("live retry at interval %d", interval))
		if calls := client.calls.Load(); calls != before+1 {
			cancel()
			t.Fatalf("live interval %d calls = %d, want %d", interval, calls, before+1)
		}
	}
	cancel()
	stopRun(t, func() {}, runDone)
}

func awaitLogsFailureCall(t *testing.T, called <-chan struct{}, description string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case <-called:
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", description, ctx.Err())
	}
}

func waitForClockWaiters(t *testing.T, clock *testkit.Clock, count int, description string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := clock.AwaitWaiters(ctx, count); err != nil {
		t.Fatalf("waiting for %s: %v", description, err)
	}
}

func TestQuarantinedTransientRetriesDegradeThenRecover(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 2, 0x94)
	h.chain.SetFinalized(2)
	setup := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "retry-transient-setup")
	cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}

	sink := &failingRetrySink{kind: core.KindTransient}
	sink.fail.Store(true)
	engine := h.newEngine(t, sink, func(config *Config) {
		config.DegradedAfter = time.Millisecond
		config.PoisonAttempts = 2
	})
	lease = h.acquire(t, "retry-transient-run")
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run(ctx, lease, testFilter) }()
	advanceClockUntil(t, h.clock, func() bool {
		var status core.ChainStatus
		var reason string
		err := h.pool.QueryRow(context.Background(), `SELECT status, status_reason
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&status, &reason)
		return err == nil && status == core.ChainDegraded &&
			strings.Contains(reason, "quarantined log retry")
	}, "transient quarantine retry to degrade the chain")
	if sink.calls.Load() < 2 {
		cancel()
		t.Fatalf("transient RetryLogs calls = %d, want at least 2", sink.calls.Load())
	}
	sink.fail.Store(false)
	advanceClockUntil(t, h.clock, func() bool {
		return len(h.upstream.Calls()) > 0
	}, "observation after transient quarantine retry recovery")
	cancel()
	stopRun(t, func() {}, runDone)
}

func advanceClockUntil(
	t *testing.T,
	clock *testkit.Clock,
	condition func() bool,
	description string,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for !condition() {
		if err := clock.AwaitWaiters(ctx, 1); err != nil {
			t.Fatalf("waiting for %s: %v", description, err)
		}
		clock.Advance(time.Second)
		if err := ctx.Err(); err != nil {
			t.Fatalf("waiting for %s: %v", description, err)
		}
	}
}
