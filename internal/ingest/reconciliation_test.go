package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type preparedReconciliation struct {
	h       *engineHarness
	engine  *Engine
	lease   core.Lease
	primary core.ChainClient
	release func()
}

type changingReconciliationClient struct {
	core.ChainClient
	change func([]core.Log) []core.Log
	calls  atomic.Int64
}

func (c *changingReconciliationClient) Logs(
	ctx context.Context,
	filter core.LogFilter,
	from, to uint64,
) ([]core.Log, core.Header, error) {
	logs, anchor, err := c.ChainClient.Logs(ctx, filter, from, to)
	if err != nil {
		return nil, core.Header{}, err
	}
	c.calls.Add(1)
	return c.change(logs), anchor, nil
}

type namedReconciliationClient struct {
	core.ChainClient
	name string
}

func (c namedReconciliationClient) ProviderName() string { return c.name }

type reconciliationTestPinner struct {
	mu         sync.Mutex
	clients    []core.ChainClient
	active     []int
	distrusted []int
	pinned     []int
}

func newReconciliationTestPinner(clients ...core.ChainClient) *reconciliationTestPinner {
	return &reconciliationTestPinner{clients: clients, active: make([]int, len(clients))}
}

func (p *reconciliationTestPinner) Pin(ctx context.Context) (core.ChainClient, func(), error) {
	return p.pin(ctx, 0)
}

func (p *reconciliationTestPinner) PinOther(
	ctx context.Context,
	avoid ...core.ChainClient,
) (core.ChainClient, func(), error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, func() {}, core.E(core.KindCanceled, "test.pin", err)
	}
	for index, candidate := range p.clients {
		if slices.Contains(avoid, candidate) || slices.Contains(p.distrusted, index) {
			continue
		}
		return p.pinLocked(index)
	}
	return nil, func() {}, core.ErrNoProvider
}

func (p *reconciliationTestPinner) Distrust(client core.ChainClient, reason error) {
	if reason == nil {
		panic("nil distrust reason")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for index, candidate := range p.clients {
		if candidate == client {
			p.distrusted = append(p.distrusted, index)
			return
		}
	}
	panic("unknown distrust client")
}

func (p *reconciliationTestPinner) pin(
	ctx context.Context,
	index int,
) (core.ChainClient, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, func() {}, core.E(core.KindCanceled, "test.pin", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pinLocked(index)
}

func (p *reconciliationTestPinner) pinLocked(index int) (core.ChainClient, func(), error) {
	p.active[index]++
	p.pinned = append(p.pinned, index)
	var once sync.Once
	return p.clients[index], func() {
		once.Do(func() {
			p.mu.Lock()
			p.active[index]--
			p.mu.Unlock()
		})
	}, nil
}

func replaceReconciliationPinner(
	t *testing.T,
	prepared *preparedReconciliation,
	pinner core.Pinner,
) *reconciliationTestPinner {
	t.Helper()
	prepared.release()
	primary, release, err := pinner.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	prepared.engine.deps.Pinner = pinner
	prepared.primary = primary
	prepared.release = release
	t.Cleanup(release)
	testPinner, _ := pinner.(*reconciliationTestPinner)
	return testPinner
}

func prepareReconciliation(
	t *testing.T,
	blocks, finalized uint64,
	sink core.LogSink,
	pinner func(*engineHarness) *testkit.Pinner,
) preparedReconciliation {
	return prepareReconciliationWithLogs(t, blocks, finalized, 1, sink, pinner)
}

func prepareReconciliationWithLogs(
	t *testing.T,
	blocks, finalized uint64,
	logsPerBlock int,
	sink core.LogSink,
	pinner func(*engineHarness) *testkit.Pinner,
) preparedReconciliation {
	t.Helper()
	h := newEngineHarness(t)
	for block := range blocks {
		specs := make([]testkit.LogSpec, logsPerBlock)
		for index := range specs {
			specs[index] = testkit.LogSpec{
				Address: testAddress,
				Topics:  []core.Hash{testTopic},
				Data: []byte{
					0xD0,
					byte(block), // #nosec G115 -- test cases use small fixture ranges.
					byte(index), // #nosec G115 -- test cases use small fixture batches.
				},
			}
		}
		h.chain.MineBlock(specs...)
	}
	setup := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = blocks
		config.MaxSpan = blocks
	})
	setupLease := h.acquire(t, "reconcile-setup")
	cancel, done := runToWait(t, setup, h.clock, setupLease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), setupLease); err != nil {
		t.Fatalf("release setup lease: %v", err)
	}

	head := h.chain.Head()
	finalizedHeader, ok := h.chain.HeaderAt(finalized)
	if !ok {
		t.Fatalf("missing finalized header %d", finalized)
	}
	tx, err := h.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := h.window.SetPosition(context.Background(), tx, core.PositionUpdate{
		ChainID:    testChainID,
		ObservedAt: h.clock.Now(),
		Head:       head,
		Finalized:  finalizedHeader,
	}); err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatalf("record final position: %v", err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}

	h.pinner = pinner(h)
	engine := h.newEngineUsing(t, sink, h.pinner, func(config *Config) {
		config.InitialSpan = blocks
		config.MaxSpan = blocks
	})
	lease := h.acquire(t, "reconcile-pass")
	primary, release, err := h.pinner.Pin(context.Background())
	if err != nil {
		t.Fatalf("pin primary: %v", err)
	}
	t.Cleanup(func() {
		release()
		_ = h.leases.Release(context.Background(), lease)
	})
	return preparedReconciliation{h: h, engine: engine, lease: lease, primary: primary, release: release}
}

func honestPair(h *engineHarness) *testkit.Pinner {
	return testkit.NewPinner(h.upstream, h.chain.Client())
}

func runReconciliationPass(t *testing.T, prepared preparedReconciliation, span uint64) {
	t.Helper()
	worked, err := prepared.engine.reconcilePass(
		context.Background(), prepared.lease, testFilter, prepared.primary, span,
	)
	if err != nil {
		t.Fatalf("reconcile pass: %v", err)
	}
	if !worked {
		t.Fatal("reconcile pass reported no work")
	}
}

func TestReconciliationMatchHonorsEveryRangeBound(t *testing.T) {
	tests := []struct {
		name      string
		blocks    uint64
		finalized uint64
		span      uint64
		next      uint64
		owed      uint64
		wantTo    uint64
	}{
		{name: "span", blocks: 6, finalized: 6, span: 2, next: 7, wantTo: 2},
		{name: "finalized", blocks: 6, finalized: 3, span: 6, next: 7, wantTo: 3},
		{name: "live cursor", blocks: 6, finalized: 6, span: 6, next: 4, wantTo: 3},
		{name: "backfill owed", blocks: 6, finalized: 6, span: 6, next: 7, owed: 4, wantTo: 3},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			prepared := prepareReconciliation(t, test.blocks, test.finalized, databaseSink{}, honestPair)
			if test.next != test.blocks+1 {
				if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET next_block = $2 WHERE chain_id = $1 AND stream = 'live'`, testChainID, test.next); err != nil {
					t.Fatal(err)
				}
			}
			if test.owed > 0 {
				if _, err := prepared.h.pool.Exec(context.Background(), `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
created_head_time, to_block, next_block, status, created_at, updated_at
)
SELECT chain_id, 'backfill/test', 'backfill', filter_hash, filter, from_block, NULL,
created_head_time, $2, $3, 'active', created_at, updated_at
FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live'`,
					testChainID, test.blocks, test.owed); err != nil {
					t.Fatal(err)
				}
			}
			runReconciliationPass(t, prepared, test.span)
			var from, to, verified uint64
			var outcome string
			if err := prepared.h.pool.QueryRow(context.Background(), `SELECT from_block, to_block, outcome
FROM reconciliation_runs WHERE chain_id = $1 ORDER BY id DESC LIMIT 1`, testChainID).Scan(&from, &to, &outcome); err != nil {
				t.Fatal(err)
			}
			if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
				t.Fatal(err)
			}
			if from != 1 || to != test.wantTo || outcome != string(reconciliationMatch) || verified != test.wantTo {
				t.Fatalf("run = %d-%d/%s verified %d, want 1-%d/match verified %d",
					from, to, outcome, verified, test.wantTo, test.wantTo)
			}
		})
	}
}

func TestReconciliationMovesPastCompletedBackfill(t *testing.T) {
	prepared := prepareReconciliation(t, 6, 6, databaseSink{}, honestPair)
	if _, err := prepared.h.pool.Exec(context.Background(), `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
created_head_time, to_block, next_block, status, created_at, updated_at
)
SELECT chain_id, 'backfill/reconcile-bound', 'backfill', filter_hash, filter, from_block, NULL,
created_head_time, 6, 4, 'active', created_at, updated_at
FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live'`, testChainID); err != nil {
		t.Fatal(err)
	}
	runReconciliationPass(t, prepared, 6)
	var verified uint64
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
		t.Fatal(err)
	}
	if verified != 3 {
		t.Fatalf("verified with unfinished backfill = %d, want 3", verified)
	}
	if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET next_block = 7, status = 'complete'
WHERE chain_id = $1 AND stream = 'backfill/reconcile-bound'`, testChainID); err != nil {
		t.Fatal(err)
	}
	runReconciliationPass(t, prepared, 6)
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
		t.Fatal(err)
	}
	if verified != 6 {
		t.Fatalf("verified after backfill completion = %d, want 6", verified)
	}
}

func TestEngineRunsReconciliationBetweenBoundedLiveCycles(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 4, 0xD1)
	h.chain.SetFinalized(4)
	other := h.chain.Client()
	h.pinner = testkit.NewPinner(h.upstream, other)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 2
		config.MaxSpan = 2
	})
	lease := h.acquire(t, "reconcile-loop")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	var runs int
	var verified uint64
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs
WHERE chain_id = $1 AND outcome = 'match'`, testChainID).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT verified_number FROM chain_state
WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
		t.Fatal(err)
	}
	if runs != 2 || verified != 4 {
		t.Fatalf("loop reconciliation runs/verified = %d/%d, want 2/4", runs, verified)
	}
	var reads []testkit.Call
	for _, call := range other.Calls() {
		if call.Method == testkit.MethodLogs {
			reads = append(reads, call)
		}
	}
	if len(reads) != 2 {
		t.Fatalf("reconciliation log reads = %d, want 2", len(reads))
	}
	for _, read := range reads {
		if read.To-read.From+1 > 2 {
			t.Fatalf("reconciliation read %d-%d exceeded span 2", read.From, read.To)
		}
	}
}

func TestEngineWaitsReconcileIntervalWhenThereIsNoFinalizedWork(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 1, 0xD2)
	other := h.chain.Client()
	h.pinner = testkit.NewPinner(h.upstream, other)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 1
		config.MaxSpan = 1
		config.ReconcileInterval = 30 * time.Second
	})
	lease := h.acquire(t, "reconcile-interval")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	h.chain.SetFinalized(1)
	h.clock.Advance(time.Second)
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		t.Fatal(err)
	}
	waitCancel()
	if calls := countLogCalls(other.Calls()); calls != 0 {
		t.Fatalf("reconciliation reads before interval = %d, want 0", calls)
	}
	h.clock.Advance(29 * time.Second)
	waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		t.Fatal(err)
	}
	waitCancel()
	var runs int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs
WHERE outcome = 'match'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != 1 || countLogCalls(other.Calls()) != 1 {
		t.Fatalf("reconciliation after interval runs/reads = %d/%d, want 1/1",
			runs, countLogCalls(other.Calls()))
	}
}

func TestEngineRetriesReconciliationFailureOnInjectedClock(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 1, 0xD3)
	h.chain.SetFinalized(1)
	other := h.chain.Client()
	other.Fail(
		testkit.MethodLogs,
		core.E(core.KindTransient, "test.reconcile", errors.New("injected")),
		1,
	)
	h.pinner = testkit.NewPinner(h.upstream, other)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 1
		config.MaxSpan = 1
		config.PollInterval = 100 * time.Millisecond
	})
	lease := h.acquire(t, "reconcile-retry")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	var next uint64
	var runs int
	if err := h.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if next != 2 || runs != 0 {
		t.Fatalf("after failed reconciliation next/runs = %d/%d, want 2/0", next, runs)
	}
	liveCalls := len(h.upstream.Calls())
	runCtx, runCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.Run(runCtx, 200*time.Millisecond, 1); err != nil {
		runCancel()
		t.Fatal(err)
	}
	runCancel()
	if got := len(h.upstream.Calls()); got <= liveCalls {
		t.Fatalf("failed reconciliation delayed the next live cycle: calls stayed at %d", liveCalls)
	}
	families, err := h.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var reconcileFailures float64
	for _, family := range families {
		if family.GetName() != "sentinel_ingest_batches_total" {
			continue
		}
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["source"] == string(core.SourceReconcile) && labels["outcome"] == core.KindTransient.String() {
				reconcileFailures += metric.Counter.GetValue()
			}
		}
	}
	if reconcileFailures != 1 {
		t.Fatalf("reconcile transient batch failures = %v, want 1", reconcileFailures)
	}
	h.clock.Advance(10 * time.Second)
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		t.Fatal(err)
	}
	waitCancel()
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs
WHERE outcome = 'match'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Fatalf("successful retry recorded %d runs, want 1", runs)
	}
}

func TestEngineReconciliationRefusalDoesNotShrinkLiveSpan(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 4, 0xD4)
	h.chain.SetFinalized(4)
	other := h.chain.Client()
	other.MaxRange(1)
	h.pinner = testkit.NewPinner(h.upstream, other)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 4
		config.MaxSpan = 4
	})
	lease := h.acquire(t, "reconcile-own-span")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	mineLogs(h.chain, 4, 0xD5)
	h.clock.Advance(2 * time.Second)
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		t.Fatal(err)
	}
	waitCancel()
	for _, call := range h.upstream.Calls() {
		if call.Method == testkit.MethodLogs && call.From == 5 && call.To == 8 {
			return
		}
	}
	t.Fatalf("live provider calls after reconciliation refusal = %+v, want Logs(5, 8)", h.upstream.Calls())
}

func TestEngineInconclusiveReconciliationWaitsBeforeRetry(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 4, 0xD6)
	h.chain.SetFinalized(4)
	liarChain := testkit.NewChain(t, testChainID, testkit.WithSeed("reconcile-inconclusive-delay"))
	mineLogs(liarChain, 4, 0xE6)
	liar := liarChain.Client()
	h.pinner = testkit.NewPinner(h.upstream, liar)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 4
		config.MaxSpan = 4
		config.ReconcileInterval = 30 * time.Second
	})
	lease := h.acquire(t, "reconcile-inconclusive-delay")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	if calls := countLogCalls(liar.Calls()); calls != 1 {
		t.Fatalf("initial inconclusive first-provider reads = %d, want 1", calls)
	}
	h.clock.Advance(2 * time.Second)
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		t.Fatal(err)
	}
	waitCancel()
	var runs int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs
WHERE outcome = 'inconclusive'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if calls := countLogCalls(liar.Calls()); calls != 1 || runs != 1 {
		t.Fatalf("inconclusive reads/runs before interval = %d/%d, want 1/1", calls, runs)
	}
}

func TestReconciliationInconclusiveDelayDoublesToThirtyTwoIntervals(t *testing.T) {
	interval := 30 * time.Second
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 0, want: interval},
		{attempt: 1, want: 2 * interval},
		{attempt: 4, want: 16 * interval},
		{attempt: 5, want: 32 * interval},
		{attempt: 20, want: 32 * interval},
	}
	for _, test := range tests {
		if got := reconciliationRetryDelay(interval, test.attempt); got != test.want {
			t.Errorf("attempt %d delay = %s, want %s", test.attempt, got, test.want)
		}
	}
}

func countLogCalls(calls []testkit.Call) int {
	count := 0
	for _, call := range calls {
		if call.Method == testkit.MethodLogs {
			count++
		}
	}
	return count
}

type storeDamage string

const (
	damageMissing storeDamage = "missing"
	damageExtra   storeDamage = "extra"
	damageContent storeDamage = "content"
	damageHash    storeDamage = "hash"
)

func corruptReconciliationData(
	t *testing.T,
	prepared preparedReconciliation,
	damages ...storeDamage,
) (wantMissing, wantExtra int) {
	t.Helper()
	trueLogs := prepared.h.chain.CanonicalLogs(testFilter, 1, 4)
	byBlock := make(map[uint64]core.Log, len(trueLogs))
	for _, log := range trueLogs {
		byBlock[log.BlockNumber] = log
	}
	for _, damage := range damages {
		switch damage {
		case damageMissing:
			log := byBlock[1]
			if _, err := prepared.h.pool.Exec(context.Background(), `DELETE FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
				testChainID, log.BlockHash.Bytes(), log.LogIndex); err != nil {
				t.Fatal(err)
			}
			wantMissing++
		case damageExtra:
			log := byBlock[2]
			log.LogIndex = 9
			log.TxIndex = 9
			log.TxHash[0] ^= 0xFF
			tx, err := prepared.h.pool.Begin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := prepared.engine.insertRawLogs(context.Background(), tx, []core.Log{log}, prepared.h.clock.Now()); err != nil {
				_ = tx.Rollback(context.Background())
				t.Fatal(err)
			}
			if err := tx.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}
			wantExtra++
		case damageContent:
			log := byBlock[3]
			if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE raw_logs SET data = $4
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
				testChainID, log.BlockHash.Bytes(), log.LogIndex, []byte("wrong")); err != nil {
				t.Fatal(err)
			}
			wantMissing++
			wantExtra++
		case damageHash:
			log := byBlock[4]
			wrongHash := log.BlockHash
			wrongHash[0] ^= 0xFF
			if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE raw_logs SET block_hash = $4
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
				testChainID, log.BlockHash.Bytes(), log.LogIndex, wrongHash.Bytes()); err != nil {
				t.Fatal(err)
			}
			wantMissing++
			wantExtra++
		default:
			t.Fatalf("unknown damage %q", damage)
		}
	}
	return wantMissing, wantExtra
}

func latestChangeID(t *testing.T, h *engineHarness) int64 {
	t.Helper()
	var id int64
	if err := h.pool.QueryRow(context.Background(), `SELECT COALESCE(max(id), 0) FROM ingest_test_changes`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func assertCanonicalLogsEqualChain(t *testing.T, prepared preparedReconciliation) {
	t.Helper()
	stored, err := prepared.engine.readCanonicalLogs(
		context.Background(), prepared.h.pool, testFilter, core.BlockRange{From: 1, To: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	want := prepared.h.chain.CanonicalLogs(testFilter, 1, 4)
	for index := range want {
		header, ok := prepared.h.chain.HeaderAt(want[index].BlockNumber)
		if !ok {
			t.Fatalf("missing header %d", want[index].BlockNumber)
		}
		want[index].BlockTime = header.Time
	}
	if diff := compareReconciliationLogs(stored, want); !diff.equal() {
		t.Fatalf("canonical logs differ after repair: missing=%d extra=%d", len(diff.missing), len(diff.extra))
	}
}

func TestReconciliationRepairsEveryDifferenceKindAndCombined(t *testing.T) {
	tests := []struct {
		name    string
		damages []storeDamage
	}{
		{name: "missing", damages: []storeDamage{damageMissing}},
		{name: "extra", damages: []storeDamage{damageExtra}},
		{name: "content", damages: []storeDamage{damageContent}},
		{name: "combined", damages: []storeDamage{
			damageMissing, damageExtra, damageContent,
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
			wantMissing, wantExtra := corruptReconciliationData(t, prepared, test.damages...)
			lastChange := latestChangeID(t, prepared.h)
			runReconciliationPass(t, prepared, 4)
			assertCanonicalLogsEqualChain(t, prepared)

			var outcome string
			var stored, refetched, missing, extra int
			if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome, logs_stored,
logs_refetched, missing, extra FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(
				&outcome, &stored, &refetched, &missing, &extra,
			); err != nil {
				t.Fatal(err)
			}
			if outcome != string(reconciliationRepaired) || missing != wantMissing || extra != wantExtra || refetched != 4 {
				t.Fatalf("run = %s stored/refetched %d/%d missing/extra %d/%d, want repaired _/4 %d/%d",
					outcome, stored, refetched, missing, extra, wantMissing, wantExtra)
			}
			changes := readChanges(t, prepared.h.pool, lastChange)
			if len(changes) != 1 || changes[0].Batch == nil || changes[0].Batch.Source != core.SourceReconcile ||
				len(changes[0].Batch.Logs) != 4 || len(changes[0].Reverted) == 0 {
				t.Fatalf("repair sink changes = %+v", changes)
			}

			var evidenceJSON []byte
			if err := prepared.h.pool.QueryRow(context.Background(), `SELECT evidence FROM incidents
WHERE kind = $1 AND status = 'open'`, core.IncidentReconciliationMismatch).Scan(&evidenceJSON); err != nil {
				t.Fatal(err)
			}
			var evidence []core.Evidence
			if err := json.Unmarshal(evidenceJSON, &evidence); err != nil {
				t.Fatal(err)
			}
			missingEvidence, extraEvidence, hasRange := 0, 0, false
			for _, item := range evidence {
				switch item.Label {
				case "range":
					hasRange = item.Value == "[1, 4]"
				case "missing":
					missingEvidence++
				case "extra":
					extraEvidence++
				}
			}
			if !hasRange || missingEvidence != wantMissing || extraEvidence != wantExtra {
				t.Fatalf("incident evidence range=%v missing/extra=%d/%d, want true %d/%d",
					hasRange, missingEvidence, extraEvidence, wantMissing, wantExtra)
			}
		})
	}
}

func TestReconciliationDamagedStoredBlockHashHaltsWithoutRepair(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	_, _ = corruptReconciliationData(t, prepared, damageHash)
	lastChange := latestChangeID(t, prepared.h)
	var beforeHash []byte
	var beforeCanonical bool
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT block_hash, canonical
FROM raw_logs WHERE chain_id = $1 AND block_number = 4`, testChainID).Scan(&beforeHash, &beforeCanonical); err != nil {
		t.Fatal(err)
	}
	runReconciliationPass(t, prepared, 4)
	var outcome, cursorStatus, haltKind string
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT status, halt_kind
FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&cursorStatus, &haltKind); err != nil {
		t.Fatal(err)
	}
	var afterHash []byte
	var afterCanonical bool
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT block_hash, canonical
FROM raw_logs WHERE chain_id = $1 AND block_number = 4`, testChainID).Scan(&afterHash, &afterCanonical); err != nil {
		t.Fatal(err)
	}
	var incidents, reorgs int
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = $1 AND status = 'open'`, core.IncidentReorgBeyondFinality).Scan(&incidents); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs
WHERE chain_id = $1`, testChainID).Scan(&reorgs); err != nil {
		t.Fatal(err)
	}
	if outcome != string(reconciliationInconclusive) || cursorStatus != "halted" || haltKind != "finality_violation" ||
		!slices.Equal(beforeHash, afterHash) || beforeCanonical != afterCanonical || incidents != 1 || reorgs != 0 {
		t.Fatalf("hash contradiction outcome/status/halt/unchanged/incidents/reorgs = %s/%s/%s/%v/%d/%d",
			outcome, cursorStatus, haltKind, slices.Equal(beforeHash, afterHash) && beforeCanonical == afterCanonical,
			incidents, reorgs)
	}
	if changes := readChanges(t, prepared.h.pool, lastChange); len(changes) != 0 {
		t.Fatalf("finality halt projected %d sink changes", len(changes))
	}
}

func TestReconciliationAnotherFinalBlockFromTwoProvidersHalts(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	before, err := prepared.engine.readCanonicalLogs(
		context.Background(), prepared.h.pool, testFilter, core.BlockRange{From: 1, To: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	var beforeRows int
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1`, testChainID).Scan(&beforeRows); err != nil {
		t.Fatal(err)
	}
	prepared.h.upstream.Freeze()
	first := &namedReconciliationClient{ChainClient: prepared.h.chain.Client(), name: "forked-b"}
	second := &namedReconciliationClient{ChainClient: prepared.h.chain.Client(), name: "forked-c"}
	prepared.h.chain.ReorgFinalized(1, []testkit.LogSpec{{
		Address: testAddress,
		Topics:  []core.Hash{testTopic},
		Data:    []byte("another final block"),
	}})
	replaceReconciliationPinner(t, &prepared, newReconciliationTestPinner(
		prepared.h.upstream, first, second,
	))
	lastChange := latestChangeID(t, prepared.h)
	runReconciliationPass(t, prepared, 4)

	after, err := prepared.engine.readCanonicalLogs(
		context.Background(), prepared.h.pool, testFilter, core.BlockRange{From: 1, To: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	var outcome, cursorStatus string
	var haltKind *string
	var afterRows, reorgs int
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT status, halt_kind
FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&cursorStatus, &haltKind); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1`, testChainID).Scan(&afterRows); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs
WHERE chain_id = $1`, testChainID).Scan(&reorgs); err != nil {
		t.Fatal(err)
	}
	var evidenceJSON []byte
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT evidence FROM incidents
WHERE kind = $1 AND status = 'open'`, core.IncidentReorgBeyondFinality).Scan(&evidenceJSON); err != nil {
		t.Fatal(err)
	}
	var evidence []core.Evidence
	if err := json.Unmarshal(evidenceJSON, &evidence); err != nil {
		t.Fatal(err)
	}
	providers := map[string]string{}
	for _, item := range evidence {
		if item.Label == "first provider" || item.Label == "second provider" {
			providers[item.Label] = item.Value
		}
	}
	unchanged := compareReconciliationLogs(before, after).equal() && beforeRows == afterRows
	halt := ""
	if haltKind != nil {
		halt = *haltKind
	}
	if outcome != string(reconciliationInconclusive) || cursorStatus != "halted" ||
		halt != "finality_violation" || !unchanged || reorgs != 0 ||
		providers["first provider"] != "forked-b" || providers["second provider"] != "forked-c" {
		t.Fatalf("another block outcome/status/halt/unchanged/reorgs/providers = %s/%s/%s/%v/%d/%v",
			outcome, cursorStatus, halt, unchanged, reorgs, providers)
	}
	if changes := readChanges(t, prepared.h.pool, lastChange); len(changes) != 0 {
		t.Fatalf("another final block projected %d sink changes", len(changes))
	}
}

func TestReconciliationDisagreeingReadsAreInconclusive(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, func(h *engineHarness) *testkit.Pinner {
		liar := testkit.NewChain(t, testChainID, testkit.WithSeed("reconciliation-liar"))
		mineLogs(liar, 4, 0xEE)
		return testkit.NewPinner(h.upstream, liar.Client())
	})
	lastChange := latestChangeID(t, prepared.h)
	runReconciliationPass(t, prepared, 4)
	runReconciliationPass(t, prepared, 4)
	var outcome string
	var runs int
	var verified *uint64
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs
WHERE from_block = 1 AND to_block = 4 AND outcome = 'inconclusive'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if outcome != string(reconciliationInconclusive) || verified != nil || runs != 2 {
		t.Fatalf("outcome/verified/retries = %s/%v/%d, want inconclusive/nil/2", outcome, verified, runs)
	}
	if changes := readChanges(t, prepared.h.pool, lastChange); len(changes) != 0 {
		t.Fatalf("inconclusive pass projected %d changes", len(changes))
	}
	assertCanonicalLogsEqualChain(t, prepared)
}

func TestReconciliationDistrustsProviderThatOmittedRecordedLog(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	liar := &changingReconciliationClient{
		ChainClient: prepared.h.chain.Client(),
		change: func(logs []core.Log) []core.Log {
			return append([]core.Log(nil), logs[:len(logs)-1]...)
		},
	}
	pinner := newReconciliationTestPinner(
		prepared.h.upstream, liar, prepared.h.chain.Client(),
	)
	replaceReconciliationPinner(t, &prepared, pinner)
	lastChange := latestChangeID(t, prepared.h)
	runReconciliationPass(t, prepared, 4)
	var outcome string
	var verified uint64
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
		t.Fatal(err)
	}
	if outcome != string(reconciliationMatch) || verified != 4 || !slices.Equal(pinner.distrusted, []int{1}) {
		t.Fatalf("omitting provider outcome/verified/distrusted = %s/%d/%v, want match/4/[1]",
			outcome, verified, pinner.distrusted)
	}
	if changes := readChanges(t, prepared.h.pool, lastChange); len(changes) != 0 {
		t.Fatalf("confirmed record projected %d changes", len(changes))
	}
}

func TestReconciliationDoesNotMatchOnOneProvidersInventedLog(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	liar := &changingReconciliationClient{
		ChainClient: prepared.h.chain.Client(),
		change: func(logs []core.Log) []core.Log {
			invented := logs[len(logs)-1]
			invented.LogIndex = 99
			invented.TxIndex = 99
			invented.TxHash[0] ^= 0xFF
			return append(append([]core.Log(nil), logs...), invented)
		},
	}
	pinner := newReconciliationTestPinner(
		prepared.h.upstream, liar, prepared.h.chain.Client(),
	)
	replaceReconciliationPinner(t, &prepared, pinner)
	lastChange := latestChangeID(t, prepared.h)
	runReconciliationPass(t, prepared, 4)
	var outcome string
	var verified *uint64
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
		t.Fatal(err)
	}
	if outcome != string(reconciliationInconclusive) || verified != nil || len(pinner.distrusted) != 0 {
		t.Fatalf("invented log outcome/verified/distrusted = %s/%v/%v, want inconclusive/nil/none",
			outcome, verified, pinner.distrusted)
	}
	if changes := readChanges(t, prepared.h.pool, lastChange); len(changes) != 0 {
		t.Fatalf("invented log projected %d changes", len(changes))
	}
}

func TestReconciliationProviderChoiceAlternatesAfterFailedReread(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	live := &changingReconciliationClient{
		ChainClient: prepared.h.upstream,
		change:      func(logs []core.Log) []core.Log { return logs },
	}
	first := &changingReconciliationClient{
		ChainClient: prepared.h.chain.Client(),
		change: func(logs []core.Log) []core.Log {
			invented := logs[len(logs)-1]
			invented.LogIndex = 99
			invented.TxIndex = 99
			invented.TxHash[0] ^= 0xFF
			return append(append([]core.Log(nil), logs...), invented)
		},
	}
	third := &changingReconciliationClient{
		ChainClient: prepared.h.chain.Client(),
		change:      func(logs []core.Log) []core.Log { return logs },
	}
	pinner := newReconciliationTestPinner(live, first, third)
	replaceReconciliationPinner(t, &prepared, pinner)
	choices := reconciliationProviderChoices{}
	firstResult, err := prepared.engine.reconcilePassAttempt(
		context.Background(), prepared.lease, testFilter, prepared.primary, 4, &choices,
	)
	if err != nil {
		t.Fatal(err)
	}
	if firstResult.state != reconciliationNeedsRetry {
		t.Fatalf("first result state = %v, want retry", firstResult.state)
	}
	prepared.h.upstream.Fail(
		testkit.MethodLogs,
		core.E(core.KindTransient, "test.reconcile.logs", errors.New("alternate provider unavailable")),
		1,
	)
	_, err = prepared.engine.reconcilePassAttempt(
		context.Background(), prepared.lease, testFilter, prepared.primary, 4, &choices,
	)
	if core.KindOf(err) != core.KindTransient {
		t.Fatalf("alternate provider error = %v, want transient", err)
	}
	thirdResult, err := prepared.engine.reconcilePassAttempt(
		context.Background(), prepared.lease, testFilter, prepared.primary, 4, &choices,
	)
	if err != nil {
		t.Fatal(err)
	}
	if thirdResult.state != reconciliationNeedsRetry || live.calls.Load() != 0 ||
		first.calls.Load() != 3 || third.calls.Load() != 2 || len(pinner.distrusted) != 0 ||
		!slices.Equal(pinner.pinned, []int{0, 1, 2, 1, 0, 1, 2}) {
		t.Fatalf("third result/live/first/third/distrusted/pins = %v/%d/%d/%d/%v/%v",
			thirdResult.state, live.calls.Load(), first.calls.Load(), third.calls.Load(),
			pinner.distrusted, pinner.pinned)
	}
}

func TestReconciliationSeededModel(t *testing.T) {
	const blocks = uint64(8)
	prepared := prepareReconciliationWithLogs(t, blocks, blocks, 3, databaseSink{}, honestPair)
	for seed := uint64(0); seed < 200; seed++ {
		random := rand.New(rand.NewPCG(seed+0xC0FFEE, seed^0x51A7)) //nolint:gosec // Deterministic property cases.
		if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE chain_state
SET verified_number = NULL WHERE chain_id = $1`, testChainID); err != nil {
			t.Fatal(err)
		}
		trueLogs := prepared.h.chain.CanonicalLogs(testFilter, 1, blocks)
		mode := seed % 7
		var owedVerified uint64
		var release func()
		switch mode {
		case 0, 1, 2:
			pinner := testkit.NewPinner(prepared.h.upstream, prepared.h.chain.Client())
			prepared.engine.deps.Pinner = pinner
			prepared.primary, release, _ = pinner.Pin(context.Background())
			log := trueLogs[random.IntN(len(trueLogs))]
			switch mode {
			case 0:
				if _, err := prepared.h.pool.Exec(context.Background(), `DELETE FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
					testChainID, log.BlockHash.Bytes(), log.LogIndex); err != nil {
					t.Fatalf("seed %d delete stored log: %v", seed, err)
				}
			case 1:
				extra := log
				extra.LogIndex = uint32(1000 + seed) // #nosec G115 -- bounded deterministic model index.
				extra.TxIndex = extra.LogIndex
				extra.TxHash[0] ^= byte(seed + 1) // #nosec G115 -- deterministic change to the fixture.
				tx, err := prepared.h.pool.Begin(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if err := prepared.engine.insertRawLogs(
					context.Background(), tx, []core.Log{extra}, prepared.h.clock.Now(),
				); err != nil {
					_ = tx.Rollback(context.Background())
					t.Fatalf("seed %d insert extra stored log: %v", seed, err)
				}
				if err := tx.Commit(context.Background()); err != nil {
					t.Fatal(err)
				}
			case 2:
				if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE raw_logs SET data = $4
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
					testChainID, log.BlockHash.Bytes(), log.LogIndex, []byte{byte(seed)}); err != nil {
					t.Fatalf("seed %d alter stored log: %v", seed, err)
				}
			}
			runReconciliationPass(t, prepared, blocks)
		case 3, 4:
			liar := &changingReconciliationClient{
				ChainClient: prepared.h.chain.Client(),
				change: func(logs []core.Log) []core.Log {
					changed := append([]core.Log(nil), logs...)
					position := random.IntN(len(changed))
					if mode == 3 {
						return append(changed[:position], changed[position+1:]...)
					}
					invented := changed[position]
					invented.LogIndex = uint32(2000 + seed) // #nosec G115 -- bounded deterministic model index.
					invented.TxIndex = invented.LogIndex
					invented.TxHash[0] ^= 0xFF
					return append(changed, invented)
				},
			}
			pinner := newReconciliationTestPinner(
				prepared.h.upstream, liar, prepared.h.chain.Client(),
			)
			prepared.engine.deps.Pinner = pinner
			prepared.primary, release, _ = pinner.Pin(context.Background())
			runReconciliationPass(t, prepared, blocks)
		case 5:
			pinner := testkit.NewPinner(prepared.h.upstream, prepared.h.chain.Client())
			prepared.engine.deps.Pinner = pinner
			prepared.primary, release, _ = pinner.Pin(context.Background())
			owed := uint64(2 + random.IntN(7)) // #nosec G115 -- bounded deterministic model position.
			owedVerified = owed - 1
			if _, err := prepared.h.pool.Exec(context.Background(), `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
created_head_time, to_block, next_block, status, created_at, updated_at
)
SELECT chain_id, 'backfill/model', 'backfill', filter_hash, filter, from_block, NULL,
created_head_time, $2, $3, 'active', created_at, updated_at
FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live'
ON CONFLICT (chain_id, stream) DO UPDATE SET next_block = EXCLUDED.next_block,
to_block = EXCLUDED.to_block, status = 'active'`, testChainID, blocks, owed); err != nil {
				t.Fatalf("seed %d set backfill owed: %v", seed, err)
			}
			runReconciliationPass(t, prepared, blocks)
			if _, err := prepared.h.pool.Exec(context.Background(), `DELETE FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'backfill/model'`, testChainID); err != nil {
				t.Fatal(err)
			}
		case 6:
			pinner := testkit.NewPinner(prepared.h.upstream, prepared.h.chain.Client())
			prepared.engine.deps.Pinner = pinner
			prepared.primary, release, _ = pinner.Pin(context.Background())
			log := trueLogs[random.IntN(len(trueLogs))]
			wrongHash := log.BlockHash
			wrongHash[0] ^= 0xFF
			if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE raw_logs SET block_hash = $4
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
				testChainID, log.BlockHash.Bytes(), log.LogIndex, wrongHash.Bytes()); err != nil {
				t.Fatal(err)
			}
			runReconciliationPass(t, prepared, blocks)
			var stillCanonical bool
			if err := prepared.h.pool.QueryRow(context.Background(), `SELECT canonical FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
				testChainID, wrongHash.Bytes(), log.LogIndex).Scan(&stillCanonical); err != nil {
				t.Fatalf("seed %d final block record was replaced: %v", seed, err)
			}
			if !stillCanonical {
				t.Fatalf("seed %d final block record was marked non-canonical", seed)
			}
			if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE raw_logs SET block_hash = $4
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
				testChainID, wrongHash.Bytes(), log.LogIndex, log.BlockHash.Bytes()); err != nil {
				t.Fatal(err)
			}
			if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET status = 'active', halt_kind = NULL, status_reason = NULL
WHERE chain_id = $1 AND stream = 'live'`, testChainID); err != nil {
				t.Fatal(err)
			}
		}
		release()

		stored, err := prepared.engine.readCanonicalLogs(
			context.Background(), prepared.h.pool, testFilter, core.BlockRange{From: 1, To: blocks},
		)
		if err != nil {
			t.Fatalf("seed %d read stored model: %v", seed, err)
		}
		for index := range trueLogs {
			header, _ := prepared.h.chain.HeaderAt(trueLogs[index].BlockNumber)
			trueLogs[index].BlockTime = header.Time
		}
		if diff := compareReconciliationLogs(stored, trueLogs); !diff.equal() {
			t.Fatalf("seed %d canonical model mismatch: missing=%d extra=%d", seed, len(diff.missing), len(diff.extra))
		}
		var verified *uint64
		if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
			t.Fatal(err)
		}
		switch mode {
		case 4, 6:
			if verified != nil {
				t.Fatalf("seed %d inconclusive range advanced verified to %v", seed, verified)
			}
		case 5:
			if verified == nil || *verified != owedVerified {
				t.Fatalf("seed %d verified = %v, want owed frontier %d", seed, verified, owedVerified)
			}
		default:
			if verified == nil || *verified != blocks {
				t.Fatalf("seed %d verified = %v, want %d", seed, verified, blocks)
			}
		}
	}
}

func TestReconciliationSingleProviderOnlyAddsMissingLogs(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, func(h *engineHarness) *testkit.Pinner {
		return testkit.NewPinner(h.upstream)
	})
	corruptReconciliationData(t, prepared, damageMissing)
	runReconciliationPass(t, prepared, 4)
	assertCanonicalLogsEqualChain(t, prepared)
	var outcome string
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if outcome != string(reconciliationRepaired) {
		t.Fatalf("single-provider outcome = %s, want repaired", outcome)
	}
}

func TestReconciliationSingleProviderCannotReplaceStoredLog(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, func(h *engineHarness) *testkit.Pinner {
		return testkit.NewPinner(h.upstream)
	})
	corruptReconciliationData(t, prepared, damageContent)
	lastChange := latestChangeID(t, prepared.h)
	runReconciliationPass(t, prepared, 4)
	var outcome string
	var verified *uint64
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
		t.Fatal(err)
	}
	if outcome != string(reconciliationInconclusive) || verified != nil {
		t.Fatalf("single-provider replacement outcome/verified = %s/%v, want inconclusive/nil", outcome, verified)
	}
	if changes := readChanges(t, prepared.h.pool, lastChange); len(changes) != 0 {
		t.Fatalf("single-provider replacement projected %d changes", len(changes))
	}
}

func TestReconciliationSingleProviderOmittedLogIsInconclusive(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, func(h *engineHarness) *testkit.Pinner {
		return testkit.NewPinner(h.upstream)
	})
	before, err := prepared.engine.readCanonicalLogs(
		context.Background(), prepared.h.pool, testFilter, core.BlockRange{From: 1, To: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	omitting := &changingReconciliationClient{
		ChainClient: prepared.h.upstream,
		change: func(logs []core.Log) []core.Log {
			return append([]core.Log(nil), logs[:len(logs)-1]...)
		},
	}
	replaceReconciliationPinner(t, &prepared, newReconciliationTestPinner(omitting))
	lastChange := latestChangeID(t, prepared.h)
	runReconciliationPass(t, prepared, 4)
	after, err := prepared.engine.readCanonicalLogs(
		context.Background(), prepared.h.pool, testFilter, core.BlockRange{From: 1, To: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	var outcome string
	var verified *uint64
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
		t.Fatal(err)
	}
	if outcome != string(reconciliationInconclusive) || verified != nil ||
		!compareReconciliationLogs(before, after).equal() {
		t.Fatalf("omitted log outcome/verified/unchanged = %s/%v/%v, want inconclusive/nil/true",
			outcome, verified, compareReconciliationLogs(before, after).equal())
	}
	if changes := readChanges(t, prepared.h.pool, lastChange); len(changes) != 0 {
		t.Fatalf("omitted log projected %d sink changes", len(changes))
	}
}

func TestReconciliationRejectsFilterChangedBeforeRepair(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	corruptReconciliationData(t, prepared, damageContent)
	prepared.h.upstream.OnCall(func(call testkit.Call) {
		if call.Method != testkit.MethodLogs {
			return
		}
		changed := testFilter.Fingerprint()
		changed[0] ^= 0xFF
		if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET filter_hash = $2 WHERE chain_id = $1 AND stream = 'live'`, testChainID, changed.Bytes()); err != nil {
			t.Errorf("change filter fingerprint: %v", err)
		}
	})
	lastChange := latestChangeID(t, prepared.h)
	worked, err := prepared.engine.reconcilePass(
		context.Background(), prepared.lease, testFilter, prepared.primary, 4,
	)
	if !worked || !errors.Is(err, ErrStaleFilter) {
		t.Fatalf("reconcile pass = worked %v err %v, want stale filter", worked, err)
	}
	if changes := readChanges(t, prepared.h.pool, lastChange); len(changes) != 0 {
		t.Fatalf("stale-filter pass projected %d changes", len(changes))
	}
	var runs int
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != 0 {
		t.Fatalf("stale-filter pass recorded %d runs", runs)
	}
}

type failOnceReconciliationSink struct {
	failed atomic.Bool
}

type projectionStateSink struct{}

func (projectionStateSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	if err := (databaseSink{}).Project(ctx, tx, change); err != nil {
		return err
	}
	for _, block := range change.Reverted {
		if _, err := tx.Exec(ctx, `DELETE FROM ingest_reconcile_projection
WHERE block_hash = $1`, block.Hash.Bytes()); err != nil {
			return err
		}
	}
	if change.Batch == nil {
		return nil
	}
	for _, log := range change.Batch.Logs {
		payload, err := json.Marshal(log)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO ingest_reconcile_projection (block_hash, log_index, payload)
VALUES ($1, $2, $3)
ON CONFLICT (block_hash, log_index) DO UPDATE SET payload = EXCLUDED.payload`,
			log.BlockHash.Bytes(), log.LogIndex, payload); err != nil {
			return err
		}
	}
	return nil
}

func (s *failOnceReconciliationSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	if change.Batch != nil && change.Batch.Source == core.SourceReconcile && !s.failed.Swap(true) {
		return errors.New("injected reconciliation projection failure")
	}
	return databaseSink{}.Project(ctx, tx, change)
}

func TestReconciliationFenceAndFailedRepairAreAtomic(t *testing.T) {
	t.Run("fenced", func(t *testing.T) {
		prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
		corruptReconciliationData(t, prepared, damageContent)
		if err := prepared.h.leases.Release(context.Background(), prepared.lease); err != nil {
			t.Fatal(err)
		}
		if _, err := prepared.h.leases.Acquire(
			context.Background(), "ingest/"+testChainID.String(), "replacement", 30*time.Second,
		); err != nil {
			t.Fatal(err)
		}
		worked, err := prepared.engine.reconcilePass(
			context.Background(), prepared.lease, testFilter, prepared.primary, 4,
		)
		if !worked || !errors.Is(err, core.ErrFenced) {
			t.Fatalf("fenced pass = worked %v err %v", worked, err)
		}
		var runs int
		if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs`).Scan(&runs); err != nil {
			t.Fatal(err)
		}
		if runs != 0 {
			t.Fatalf("fenced pass recorded %d runs", runs)
		}
	})

	t.Run("sink failure rolls back and retry repairs once", func(t *testing.T) {
		sink := &failOnceReconciliationSink{}
		prepared := prepareReconciliation(t, 4, 4, sink, honestPair)
		corruptReconciliationData(t, prepared, damageContent)
		lastChange := latestChangeID(t, prepared.h)
		worked, err := prepared.engine.reconcilePass(
			context.Background(), prepared.lease, testFilter, prepared.primary, 4,
		)
		if !worked || err == nil {
			t.Fatalf("failing pass = worked %v err %v", worked, err)
		}
		var runs, incidents int
		var verified *uint64
		if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs`).Scan(&runs); err != nil {
			t.Fatal(err)
		}
		if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = $1`, core.IncidentReconciliationMismatch).Scan(&incidents); err != nil {
			t.Fatal(err)
		}
		if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
			t.Fatal(err)
		}
		if runs != 0 || incidents != 0 || verified != nil || len(readChanges(t, prepared.h.pool, lastChange)) != 0 {
			t.Fatalf("partial failed repair: runs=%d incidents=%d verified=%v", runs, incidents, verified)
		}
		runReconciliationPass(t, prepared, 4)
		assertCanonicalLogsEqualChain(t, prepared)
		changes := readChanges(t, prepared.h.pool, lastChange)
		if len(changes) != 1 {
			t.Fatalf("successful retry projected %d changes, want one", len(changes))
		}
	})
}

func TestReconciliationFailureAtEveryDamageStepRollsBack(t *testing.T) {
	tests := []struct {
		name    string
		trigger string
		table   string
	}{
		{
			name:  "orphan stored logs",
			table: "raw_logs",
			trigger: `BEFORE UPDATE ON raw_logs
FOR EACH ROW WHEN (OLD.canonical AND NOT NEW.canonical)`,
		},
		{
			name:  "insert confirmed logs",
			table: "raw_logs",
			trigger: `BEFORE UPDATE ON raw_logs
FOR EACH ROW WHEN (NOT OLD.canonical AND NEW.canonical AND NEW.source = 'reconcile')`,
		},
		{
			name:    "record run",
			table:   "reconciliation_runs",
			trigger: `BEFORE INSERT ON reconciliation_runs FOR EACH ROW`,
		},
		{
			name:  "open incident",
			table: "incidents",
			trigger: `BEFORE INSERT ON incidents
FOR EACH ROW WHEN (NEW.kind = 'reconciliation_mismatch')`,
		},
		{
			name:  "advance verified",
			table: "chain_state",
			trigger: `BEFORE UPDATE ON chain_state
FOR EACH ROW WHEN (OLD.verified_number IS DISTINCT FROM NEW.verified_number)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
			corruptReconciliationData(t, prepared, damageContent)
			lastChange := latestChangeID(t, prepared.h)
			statement := fmt.Sprintf(`CREATE FUNCTION ingest_test_fail_repair() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'injected repair failure';
    RETURN NEW;
END
$$;
CREATE TRIGGER ingest_test_fail_repair %s
EXECUTE FUNCTION ingest_test_fail_repair()`, test.trigger)
			if _, err := prepared.h.pool.Exec(context.Background(), statement); err != nil {
				t.Fatalf("create %s trigger: %v", test.table, err)
			}
			worked, err := prepared.engine.reconcilePass(
				context.Background(), prepared.lease, testFilter, prepared.primary, 4,
			)
			if !worked || err == nil {
				t.Fatalf("injected pass = worked %v err %v", worked, err)
			}
			if _, err := prepared.h.pool.Exec(context.Background(), fmt.Sprintf(
				`DROP TRIGGER ingest_test_fail_repair ON %s; DROP FUNCTION ingest_test_fail_repair()`, test.table,
			)); err != nil {
				t.Fatalf("drop %s trigger: %v", test.table, err)
			}
			assertNoCommittedRepair(t, prepared, lastChange)
			runReconciliationPass(t, prepared, 4)
			assertCanonicalLogsEqualChain(t, prepared)
			if changes := readChanges(t, prepared.h.pool, lastChange); len(changes) != 1 {
				t.Fatalf("retry after %s failure projected %d changes, want one", test.name, len(changes))
			}
		})
	}
}

func assertNoCommittedRepair(t *testing.T, prepared preparedReconciliation, lastChange int64) {
	t.Helper()
	var runs, incidents int
	var verified *uint64
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reconciliation_runs`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = $1`, core.IncidentReconciliationMismatch).Scan(&incidents); err != nil {
		t.Fatal(err)
	}
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
		t.Fatal(err)
	}
	stored, err := prepared.engine.readCanonicalLogs(
		context.Background(), prepared.h.pool, testFilter, core.BlockRange{From: 1, To: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	want := prepared.h.chain.CanonicalLogs(testFilter, 1, 4)
	if diff := compareReconciliationLogs(stored, want); diff.equal() {
		t.Fatal("failed repair changed canonical logs")
	}
	if runs != 0 || incidents != 0 || verified != nil || len(readChanges(t, prepared.h.pool, lastChange)) != 0 {
		t.Fatalf("partial failed repair: runs=%d incidents=%d verified=%v", runs, incidents, verified)
	}
}

func TestReconciliationRepairProjectionEqualsFreshIngestion(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	if _, err := prepared.h.pool.Exec(context.Background(), `CREATE TABLE ingest_reconcile_projection (
block_hash BYTEA NOT NULL,
log_index INTEGER NOT NULL,
payload JSONB NOT NULL,
PRIMARY KEY (block_hash, log_index)
)`); err != nil {
		t.Fatal(err)
	}
	trueLogs := prepared.h.chain.CanonicalLogs(testFilter, 1, 4)
	tx, err := prepared.h.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := (projectionStateSink{}).Project(context.Background(), tx, core.Change{
		ChainID: testChainID,
		At:      prepared.h.clock.Now(),
		Batch: &core.LogBatch{
			ChainID: testChainID,
			Range:   core.BlockRange{From: 1, To: 4},
			Logs:    trueLogs,
			Source:  core.SourceLive,
		},
	}); err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatal(err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	prepared.engine.deps.Sink = projectionStateSink{}
	corruptReconciliationData(t, prepared,
		damageMissing, damageExtra, damageContent,
	)
	runReconciliationPass(t, prepared, 4)
	rows, err := prepared.h.pool.Query(context.Background(), `SELECT payload
FROM ingest_reconcile_projection ORDER BY (payload->>'BlockNumber')::bigint, (payload->>'LogIndex')::integer`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	projected := make([]core.Log, 0, len(trueLogs))
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			t.Fatal(err)
		}
		var log core.Log
		if err := json.Unmarshal(payload, &log); err != nil {
			t.Fatal(err)
		}
		projected = append(projected, log)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if diff := compareReconciliationLogs(projected, trueLogs); !diff.equal() {
		t.Fatalf("repaired projection differs from fresh ingestion: missing=%d extra=%d",
			len(diff.missing), len(diff.extra))
	}
}

func TestReconciliationComparisonIgnoresLogsOutsideCurrentFilter(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	otherAddress := testAddress
	otherAddress[0] = 1
	log := prepared.h.chain.CanonicalLogs(testFilter, 2, 2)[0]
	log.Address = otherAddress
	log.LogIndex = 9
	log.TxHash[0] ^= 1
	topicLog := prepared.h.chain.CanonicalLogs(testFilter, 3, 3)[0]
	topicLog.LogIndex = 10
	topicLog.TxIndex = 10
	topicLog.TxHash[0] ^= 2
	topicLog.Topics = []core.Hash{core.Hash{0xAA}}
	tx, err := prepared.h.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.engine.insertRawLogs(
		context.Background(), tx, []core.Log{log, topicLog}, prepared.h.clock.Now(),
	); err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatal(err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	runReconciliationPass(t, prepared, 4)
	var outcome string
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if outcome != string(reconciliationMatch) {
		t.Fatalf("out-of-filter log produced outcome %s", outcome)
	}
	var canonical int
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND canonical AND (
    (block_hash = $2 AND log_index = $3) OR (block_hash = $4 AND log_index = $5)
)`, testChainID, log.BlockHash.Bytes(), log.LogIndex, topicLog.BlockHash.Bytes(), topicLog.LogIndex).Scan(&canonical); err != nil {
		t.Fatal(err)
	}
	if canonical != 2 {
		t.Fatalf("canonical out-of-filter logs = %d, want 2", canonical)
	}
}

func TestReconciliationRepairRechecksFinalizedBoundInTransaction(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	corruptReconciliationData(t, prepared, damageContent)
	prepared.h.upstream.OnCall(func(call testkit.Call) {
		if call.Method != testkit.MethodLogs {
			return
		}
		if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE chain_state
SET finalized_number = 2 WHERE chain_id = $1`, testChainID); err != nil {
			t.Errorf("lower finalized bound: %v", err)
		}
	})
	lastChange := latestChangeID(t, prepared.h)
	worked, err := prepared.engine.reconcilePass(
		context.Background(), prepared.lease, testFilter, prepared.primary, 4,
	)
	if !worked || !errors.Is(err, errCycleRestart) {
		t.Fatalf("pass after finalized moved = worked %v err %v, want cycle restart", worked, err)
	}
	assertNoCommittedRepair(t, prepared, lastChange)
}

func TestReconciliationRepairRechecksVerifiedBoundInTransaction(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	corruptReconciliationData(t, prepared, damageContent)
	prepared.h.upstream.OnCall(func(call testkit.Call) {
		if call.Method != testkit.MethodLogs {
			return
		}
		if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE chain_state
SET verified_number = 1 WHERE chain_id = $1`, testChainID); err != nil {
			t.Errorf("advance verified bound: %v", err)
		}
	})
	lastChange := latestChangeID(t, prepared.h)
	worked, err := prepared.engine.reconcilePass(
		context.Background(), prepared.lease, testFilter, prepared.primary, 4,
	)
	if !worked || !errors.Is(err, errCycleRestart) {
		t.Fatalf("pass after verified moved = worked %v err %v, want cycle restart", worked, err)
	}
	if _, resetErr := prepared.h.pool.Exec(context.Background(), `UPDATE chain_state
SET verified_number = NULL WHERE chain_id = $1`, testChainID); resetErr != nil {
		t.Fatal(resetErr)
	}
	assertNoCommittedRepair(t, prepared, lastChange)
}

func TestReconciliationMetricsRecordOutcomesAndCounts(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	wantMissing, wantExtra := corruptReconciliationData(t, prepared, damageContent)
	runReconciliationPass(t, prepared, 4)
	families, err := prepared.h.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	values := make(map[string]float64)
	for _, family := range families {
		name := family.GetName()
		if name != "sentinel_reconcile_runs_total" && name != "sentinel_reconcile_logs_missing_total" &&
			name != "sentinel_reconcile_logs_extra_total" {
			continue
		}
		for _, metric := range family.Metric {
			if name == "sentinel_reconcile_runs_total" {
				outcome := ""
				for _, label := range metric.Label {
					if label.GetName() == "outcome" {
						outcome = label.GetValue()
					}
				}
				if outcome != string(reconciliationRepaired) {
					continue
				}
			}
			values[name] = metric.Counter.GetValue()
		}
	}
	if values["sentinel_reconcile_runs_total"] != 1 ||
		values["sentinel_reconcile_logs_missing_total"] != float64(wantMissing) ||
		values["sentinel_reconcile_logs_extra_total"] != float64(wantExtra) {
		t.Fatalf("reconciliation metrics = %v", values)
	}
}

func TestCompareReconciliationLogsTreatsContentAsMissingAndExtra(t *testing.T) {
	log := core.Log{ChainID: testChainID, BlockNumber: 1, BlockHash: testTopic, LogIndex: 2, Data: []byte{1}}
	changed := log
	changed.Data = []byte{2}
	diff := compareReconciliationLogs([]core.Log{log}, []core.Log{changed})
	if len(diff.missing) != 1 || len(diff.extra) != 1 ||
		!slices.Equal(diff.missing[0].Data, []byte{2}) || !slices.Equal(diff.extra[0].Data, []byte{1}) {
		t.Fatalf("content diff = missing %v extra %v", diff.missing, diff.extra)
	}
}
