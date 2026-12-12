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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	chainpkg "github.com/paulgs9988/ccip-sentinel/internal/chain"
	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	incidentpkg "github.com/paulgs9988/ccip-sentinel/internal/incident"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

const testChainID core.ChainID = 991337

var (
	testAddress = func() core.Address {
		var value core.Address
		value[19] = 0xA1
		return value
	}()
	testTopic = func() core.Hash {
		var value core.Hash
		value[31] = 0xB2
		return value
	}()
	testFilter = core.LogFilter{Addresses: []core.Address{testAddress}, Topic0: []core.Hash{testTopic}}
)

type databaseSink struct{}

func (databaseSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	payload, err := json.Marshal(change)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO ingest_test_changes (payload) VALUES ($1)`, payload)
	return err
}

type engineHarness struct {
	t        *testing.T
	pool     *pgxpool.Pool
	chain    *testkit.Chain
	upstream *testkit.Upstream
	pinner   *testkit.Pinner
	clock    *testkit.Clock
	leases   *coord.Leases
	window   *chainpkg.Store
	view     *chainpkg.View
	incident *incidentpkg.Store
	registry *prometheus.Registry
}

func newEngineHarness(t *testing.T) *engineHarness {
	t.Helper()
	pool := testkit.NewDB(t)
	testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID:       testChainID,
		Name:          "ingest-test",
		FinalityMode:  core.FinalityByDepth,
		FinalityDepth: 100,
		SafeTag:       false,
	})
	if _, err := pool.Exec(context.Background(), `CREATE TABLE ingest_test_changes (
id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
payload JSONB NOT NULL
)`); err != nil {
		t.Fatalf("create recording sink table: %v", err)
	}
	if _, err := pool.Exec(context.Background(), `CREATE FUNCTION ingest_test_notify_cursor() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('ingest_cursor_status', NEW.status || '/' || COALESCE(NEW.halt_kind, ''));
    RETURN NEW;
END
$$;
CREATE TRIGGER ingest_test_cursor_status
AFTER INSERT OR UPDATE ON ingest_cursors
FOR EACH ROW EXECUTE FUNCTION ingest_test_notify_cursor()`); err != nil {
		t.Fatalf("create cursor status notification: %v", err)
	}
	registry := prometheus.NewRegistry()
	clock := testkit.NewClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	window, err := chainpkg.NewStore(pool, registry)
	if err != nil {
		t.Fatalf("new block window: %v", err)
	}
	view, err := chainpkg.NewView(
		testChainID,
		core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 100},
		window,
		clock,
		chainpkg.Config{ChainName: "ingest-test"},
		registry,
	)
	if err != nil {
		t.Fatalf("new chain view: %v", err)
	}
	coordConfig := coord.DefaultConfig()
	leases, err := coord.NewLeases(pool, clock, coordConfig, registry)
	if err != nil {
		t.Fatalf("new leases: %v", err)
	}
	outbox := coord.NewOutbox(pool, clock, registry)
	incidents := incidentpkg.NewStore(pool, outbox, registry)
	chain := testkit.NewChain(t, testChainID, testkit.WithSeed(t.Name()))
	upstream := chain.Client()
	return &engineHarness{
		t:        t,
		pool:     pool,
		chain:    chain,
		upstream: upstream,
		pinner:   testkit.NewPinner(upstream),
		clock:    clock,
		leases:   leases,
		window:   window,
		view:     view,
		incident: incidents,
		registry: registry,
	}
}

func (h *engineHarness) newEngine(t *testing.T, sink core.LogSink, mutate func(*Config)) *Engine {
	return h.newEngineUsing(t, sink, h.pinner, mutate)
}

func (h *engineHarness) newEngineUsing(
	t *testing.T,
	sink core.LogSink,
	pinner core.Pinner,
	mutate func(*Config),
) *Engine {
	t.Helper()
	config := Config{
		ChainName:       "ingest-test",
		Start:           BlockStart(1),
		PollInterval:    time.Second,
		InitialSpan:     2,
		MaxSpan:         32,
		MaxLogsPerBatch: 100,
		LiveLagBlocks:   1,
		HeadStallAfter:  0,
		Rand:            rand.New(rand.NewPCG(1, 2)), //nolint:gosec // Deterministic scheduling in tests.
	}
	if mutate != nil {
		mutate(&config)
	}
	engine, err := NewEngine(testChainID, config, Dependencies{
		Pinner:    pinner,
		View:      h.view,
		Window:    h.window,
		Leases:    h.leases,
		Incidents: h.incident,
		Sink:      sink,
		Clock:     h.clock,
	}, h.pool, h.registry)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	return engine
}

func (h *engineHarness) acquire(t *testing.T, holder string) core.Lease {
	t.Helper()
	lease, err := h.leases.Acquire(context.Background(), "ingest/"+testChainID.String(), holder, 30*time.Second)
	if err != nil {
		t.Fatalf("acquire lease: %v", err)
	}
	return lease
}

func (h *engineHarness) useTagFinality(t *testing.T) {
	t.Helper()
	view, err := chainpkg.NewView(
		testChainID,
		core.FinalityPolicy{Mode: core.FinalityByTag},
		h.window,
		h.clock,
		chainpkg.Config{ChainName: "ingest-test"},
		h.registry,
	)
	if err != nil {
		t.Fatalf("new tag-finality view: %v", err)
	}
	h.view = view
}

func (h *engineHarness) useDepthFinality(t *testing.T, depth uint64) {
	t.Helper()
	view, err := chainpkg.NewView(
		testChainID,
		core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: depth},
		h.window,
		h.clock,
		chainpkg.Config{ChainName: "ingest-test"},
		h.registry,
	)
	if err != nil {
		t.Fatalf("new depth-finality view: %v", err)
	}
	h.chain.FinalizeBehind(depth)
	h.view = view
}

func runToWait(t *testing.T, engine *Engine, clock *testkit.Clock, lease core.Lease, filter core.LogFilter) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, filter) }()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	if err := clock.AwaitWaiters(waitCtx, 1); err != nil {
		cancel()
		t.Fatalf("await engine poll: %v", err)
	}
	return cancel, done
}

func stopRun(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context cancellation", err)
		}
	case <-waitCtx.Done():
		t.Fatal("Run did not join after cancellation")
	}
}

func driveUntilNext(
	t *testing.T,
	pool *pgxpool.Pool,
	clock *testkit.Clock,
	target uint64,
) {
	t.Helper()
	for attempt := 0; attempt < 100; attempt++ {
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := clock.AwaitWaiters(waitCtx, 1); err != nil {
			waitCancel()
			t.Fatalf("await engine while driving cursor: %v", err)
		}
		waitCancel()
		var next uint64
		err := pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&next)
		if err == nil && next == target {
			return
		}
		clock.Advance(time.Second)
	}
	t.Fatalf("cursor did not reach %d", target)
}

func mineLogs(chain *testkit.Chain, count int, dataPrefix byte) {
	for index := range count {
		chain.MineBlock(testkit.LogSpec{
			Address: testAddress,
			Topics:  []core.Hash{testTopic},
			Data:    []byte{dataPrefix, byte(index)}, // #nosec G115 -- bounded test fixture index.
		})
	}
}

func readChanges(t *testing.T, pool *pgxpool.Pool, afterID int64) []core.Change {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT payload FROM ingest_test_changes WHERE id > $1 ORDER BY id`, afterID)
	if err != nil {
		t.Fatalf("query sink changes: %v", err)
	}
	defer rows.Close()
	var changes []core.Change
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			t.Fatalf("scan sink change: %v", err)
		}
		var change core.Change
		if err := json.Unmarshal(payload, &change); err != nil {
			t.Fatalf("decode sink change: %v", err)
		}
		changes = append(changes, change)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read sink changes: %v", err)
	}
	return changes
}

func awaitCursorStatus(t *testing.T, h *engineHarness, status, haltKind string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	listener, err := h.pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire status listener: %v", err)
	}
	defer listener.Release()
	if _, err := listener.Exec(ctx, `LISTEN ingest_cursor_status`); err != nil {
		t.Fatalf("listen for cursor status: %v", err)
	}
	for {
		var gotStatus, gotHalt string
		err := h.pool.QueryRow(ctx, `SELECT status, COALESCE(halt_kind, '') FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&gotStatus, &gotHalt)
		if err == nil && gotStatus == status && gotHalt == haltKind {
			return
		}
		if _, err := listener.Conn().WaitForNotification(ctx); err != nil {
			t.Fatalf("cursor did not reach status %s/%s: %v", status, haltKind, err)
		}
	}
}

func TestLiveFollowsHead(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 5, 0x10)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "live-follows")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)

	var next uint64
	var from uint64
	if err := h.pool.QueryRow(context.Background(), `SELECT from_block, next_block
FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&from, &next); err != nil {
		t.Fatal(err)
	}
	if from != 1 || next != 6 {
		t.Fatalf("cursor = from %d next %d, want from 1 next 6", from, next)
	}
	var stored, distinct int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*), count(DISTINCT (block_hash, log_index))
FROM raw_logs WHERE chain_id = $1 AND canonical`, testChainID).Scan(&stored, &distinct); err != nil {
		t.Fatal(err)
	}
	if stored != 5 || distinct != 5 {
		t.Fatalf("stored logs = %d (%d identities), want 5", stored, distinct)
	}

	changes := readChanges(t, h.pool, 0)
	if len(changes) != 2 {
		t.Fatalf("sink changes = %d, want 2", len(changes))
	}
	wantFrom := uint64(1)
	logsSeen := 0
	for index, change := range changes {
		if change.Batch == nil || change.Advance == nil {
			t.Fatalf("change %d lacks batch or position: %+v", index, change)
		}
		if change.Batch.Range.From != wantFrom {
			t.Fatalf("change %d starts at %d, want %d", index, change.Batch.Range.From, wantFrom)
		}
		wantFrom = change.Batch.Range.To + 1
		logsSeen += len(change.Batch.Logs)
		if index == 0 {
			if change.Advance.PreviousHead != (core.BlockRef{}) ||
				change.Advance.PreviousFinalized != (core.BlockRef{}) ||
				!change.Advance.PreviousObservedAt.IsZero() {
				t.Fatalf("first position has a previous position: %+v", change.Advance)
			}
		} else {
			previous := changes[index-1].Advance
			if change.Advance.PreviousHead != previous.Head ||
				change.Advance.PreviousFinalized != previous.Finalized ||
				!change.Advance.PreviousObservedAt.Equal(previous.ObservedAt) {
				t.Fatalf("change %d previous position does not equal change %d", index, index-1)
			}
		}
	}
	if wantFrom != 6 || logsSeen != 5 {
		t.Fatalf("sink covered through %d with %d logs, want through 5 with 5 logs", wantFrom-1, logsSeen)
	}
}

func TestSpanAdapts(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name      string
		state     spanState
		attempted uint64
		wantSpan  uint64
		wantLimit uint64
	}{
		{name: "no success halves", state: spanState{span: 2000}, attempted: 2000, wantSpan: 1000, wantLimit: 1000},
		{name: "last good is ceiling", state: spanState{span: 108, good: 96}, attempted: 108, wantSpan: 96, wantLimit: 96},
		{name: "failover equal good halves", state: spanState{span: 100, good: 100}, attempted: 100, wantSpan: 50, wantLimit: 50},
		{name: "single block stays whole", state: spanState{span: 1}, attempted: 1, wantSpan: 1, wantLimit: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.state.failed(test.attempted, now, 10*time.Minute)
			if test.state.span != test.wantSpan || test.state.ceiling != test.wantLimit {
				t.Fatalf("state = span %d ceiling %d, want %d/%d",
					test.state.span, test.state.ceiling, test.wantSpan, test.wantLimit)
			}
		})
	}
	state := spanState{span: 8}
	state.succeeded(8, 100, true, now)
	if state.span != 9 || state.good != 8 {
		t.Fatalf("successful span = %+v, want span 9 good 8", state)
	}
	state = spanState{span: 1}
	state.succeeded(1, 100, true, now)
	if state.span != 2 {
		t.Fatalf("single successful block grows to %d, want 2", state.span)
	}

	t.Run("provider range limit", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 6, 0x80)
		h.upstream.MaxRange(2)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 8
			config.MaxSpan = 8
		})
		lease := h.acquire(t, "span-range")
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- engine.Run(ctx, lease, testFilter) }()
		driveUntilNext(t, h.pool, h.clock, 7)
		cancel()
		stopRun(t, func() {}, done)
		var spans []uint64
		for _, call := range h.upstream.Calls() {
			if call.Method == testkit.MethodLogs {
				spans = append(spans, call.To-call.From+1)
			}
		}
		if len(spans) < 3 || spans[0] != 6 || spans[1] != 3 || spans[2] > 2 {
			t.Fatalf("range-limit spans = %v", spans)
		}
	})

	t.Run("failover to lower limit", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 4, 0x81)
		lower := h.chain.Client()
		lower.MaxRange(2)
		h.pinner = testkit.NewPinner(h.upstream, lower)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 4
			config.MaxSpan = 8
		})
		lease := h.acquire(t, "span-failover")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		mineLogs(h.chain, 4, 0x82)
		h.pinner.Use(1)
		h.upstream.Fail(
			testkit.MethodLogs,
			core.E(core.KindUnsupported, "test", errors.New("provider stopped serving logs")),
			1,
		)
		h.clock.Advance(2 * time.Second)
		driveUntilNext(t, h.pool, h.clock, 9)
		stopRun(t, cancel, done)
		var spans []uint64
		for _, call := range lower.Calls() {
			if call.Method == testkit.MethodLogs {
				spans = append(spans, call.To-call.From+1)
			}
		}
		if len(spans) < 2 || spans[0] != 4 || spans[1] != 2 {
			t.Fatalf("lower-provider spans = %v, want first refusal 4 then 2", spans)
		}
	})

	t.Run("too many logs and one indivisible block", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 4, 0x83)
		h.chain.MineBlock(
			testkit.LogSpec{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{1}},
			testkit.LogSpec{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{2}},
			testkit.LogSpec{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{3}},
		)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 4
			config.MaxSpan = 4
			config.MaxLogsPerBatch = 2
		})
		lease := h.acquire(t, "span-logs")
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- engine.Run(ctx, lease, testFilter) }()
		driveUntilNext(t, h.pool, h.clock, 6)
		cancel()
		stopRun(t, func() {}, done)
		var blockLogs int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND block_number = 5 AND canonical`, testChainID).Scan(&blockLogs); err != nil {
			t.Fatal(err)
		}
		if blockLogs != 3 {
			t.Fatalf("single oversized block stored %d logs, want 3", blockLogs)
		}
	})

	t.Run("response limit", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 4, 0x84)
		h.upstream.MaxResults(1)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 4
			config.MaxSpan = 4
		})
		lease := h.acquire(t, "span-response")
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- engine.Run(ctx, lease, testFilter) }()
		driveUntilNext(t, h.pool, h.clock, 5)
		cancel()
		stopRun(t, func() {}, done)
		var spans []uint64
		for _, call := range h.upstream.Calls() {
			if call.Method == testkit.MethodLogs {
				spans = append(spans, call.To-call.From+1)
			}
		}
		if len(spans) < 3 || spans[0] != 4 || spans[1] != 2 || spans[2] != 1 {
			t.Fatalf("response-limit spans = %v", spans)
		}
	})

	t.Run("statement timeout", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 4, 0x85)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 4
			config.MaxSpan = 4
		})
		engine.deps.Window = &failureWindow{
			BlockWindowWriter: h.window,
			stage:             "position",
			failure:           &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"},
		}
		lease := h.acquire(t, "span-timeout")
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- engine.Run(ctx, lease, testFilter) }()
		driveUntilNext(t, h.pool, h.clock, 5)
		cancel()
		stopRun(t, func() {}, done)
		var spans []uint64
		for _, call := range h.upstream.Calls() {
			if call.Method == testkit.MethodLogs {
				spans = append(spans, call.To-call.From+1)
			}
		}
		if len(spans) < 2 || spans[0] != 4 || spans[1] != 2 {
			t.Fatalf("statement-timeout spans = %v", spans)
		}
	})
}

func TestReorgRollsBack(t *testing.T) {
	t.Run("depths one through twenty at head", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 25, 0x20)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 25
			config.MaxSpan = 32
		})
		lease := h.acquire(t, "reorg-depths")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		defer stopRun(t, cancel, done)

		for depth := 1; depth <= 20; depth++ {
			oldLogs := h.chain.CanonicalLogs(testFilter, 26-uint64(depth), 25)
			var lastID int64
			if err := h.pool.QueryRow(context.Background(), `SELECT COALESCE(max(id), 0) FROM ingest_test_changes`).Scan(&lastID); err != nil {
				t.Fatal(err)
			}
			replacements := make([][]testkit.LogSpec, depth)
			for index := range replacements {
				replacements[index] = []testkit.LogSpec{{
					Address: testAddress,
					Topics:  []core.Hash{testTopic},
					Data:    []byte{byte(depth), byte(index)}, // #nosec G115 -- depth and index are bounded by 20.
				}}
			}
			h.chain.Reorg(depth, replacements...)
			h.clock.Advance(2 * time.Second)
			waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
				waitCancel()
				t.Fatalf("depth %d: await poll: %v", depth, err)
			}
			waitCancel()

			for _, oldLog := range oldLogs {
				var canonical bool
				if err := h.pool.QueryRow(context.Background(), `SELECT canonical FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
					testChainID, oldLog.BlockHash.Bytes(), oldLog.LogIndex).Scan(&canonical); err != nil {
					t.Fatalf("depth %d: read old log: %v", depth, err)
				}
				if canonical {
					t.Fatalf("depth %d: old log at block %d is still canonical", depth, oldLog.BlockNumber)
				}
			}
			changes := readChanges(t, h.pool, lastID)
			if len(changes) < 2 || len(changes[0].Reverted) != depth || changes[0].Batch != nil {
				t.Fatalf("depth %d: first post-reorg change = %+v; changes=%d", depth, changes[0], len(changes))
			}
			applied := 0
			for _, change := range changes[1:] {
				if change.Batch != nil {
					applied += len(change.Batch.Logs)
				}
			}
			if applied != depth {
				t.Fatalf("depth %d: applied %d replacement logs", depth, applied)
			}
		}
	})

	t.Run("while behind", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 25, 0x30)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 25
			config.MaxSpan = 25
		})
		lease := h.acquire(t, "reorg-behind")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		defer stopRun(t, cancel, done)

		mineLogs(h.chain, 10, 0x31)
		var once sync.Once
		h.upstream.OnCall(func(call testkit.Call) {
			if call.Method != testkit.MethodLogs {
				return
			}
			once.Do(func() {
				replacements := make([][]testkit.LogSpec, 15)
				for index := range replacements {
					replacements[index] = []testkit.LogSpec{{
						Address: testAddress,
						Topics:  []core.Hash{testTopic},
						Data:    []byte{0x32, byte(index)}, // #nosec G115 -- index is bounded by 15.
					}}
				}
				h.chain.Reorg(15, replacements...)
			})
		})
		h.clock.Advance(2 * time.Second)
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer waitCancel()
		if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
			t.Fatalf("await post-reorg poll: %v", err)
		}
		driveUntilNext(t, h.pool, h.clock, 36)
		var reorgs int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs
WHERE chain_id = $1 AND depth >= 5`, testChainID).Scan(&reorgs); err != nil {
			t.Fatal(err)
		}
		if reorgs != 1 {
			t.Fatalf("recorded reorgs = %d, want 1", reorgs)
		}
	})

	t.Run("orphaned block becomes canonical again", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 6, 0x40)
		oldView := h.chain.Client()
		oldView.Freeze()
		h.pinner = testkit.NewPinner(h.upstream, oldView)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 6
			config.MaxSpan = 6
		})
		lease := h.acquire(t, "reorg-restored")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		original := h.chain.CanonicalLogs(testFilter, 5, 6)

		replacements := [][]testkit.LogSpec{
			{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x41, 0}}},
			{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x41, 1}}},
		}
		h.chain.Reorg(2, replacements...)
		h.clock.Advance(2 * time.Second)
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
			waitCancel()
			t.Fatal(err)
		}
		waitCancel()

		stopRun(t, cancel, done)
		if err := h.leases.Release(context.Background(), lease); err != nil {
			t.Fatal(err)
		}
		h.pinner.Use(1)
		engine = h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 6
			config.MaxSpan = 6
		})
		lease = h.acquire(t, "reorg-restored-old-view")
		cancel, done = runToWait(t, engine, h.clock, lease, testFilter)
		defer stopRun(t, cancel, done)
		for _, log := range original {
			var canonical bool
			if err := h.pool.QueryRow(context.Background(), `SELECT canonical FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
				testChainID, log.BlockHash.Bytes(), log.LogIndex).Scan(&canonical); err != nil {
				t.Fatal(err)
			}
			if !canonical {
				t.Fatalf("original block %d was not restored", log.BlockNumber)
			}
		}
	})
}

func TestSecondOpinion(t *testing.T) {
	t.Run("first provider is wrong", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useTagFinality(t)
		mineLogs(h.chain, 6, 0x50)
		h.chain.SetFinalized(6)
		confirming := h.chain.Client()
		confirming.Freeze()
		h.pinner = testkit.NewPinner(h.upstream, confirming)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 6
			config.MaxSpan = 6
		})
		lease := h.acquire(t, "second-opinion-good")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		defer stopRun(t, cancel, done)

		h.chain.ReorgFinalized(2,
			[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x51, 0}}},
			[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x51, 1}}},
		)
		h.clock.Advance(2 * time.Second)
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer waitCancel()
		if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
			t.Fatal(err)
		}
		if got := h.pinner.Distrusted(); len(got) != 1 || got[0] != 0 {
			t.Fatalf("distrusted providers = %v, want [0]", got)
		}
		var status string
		if err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if status != "active" {
			t.Fatalf("cursor status = %s, want active", status)
		}
		var violations int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs
WHERE chain_id = $1 AND beyond_finality`, testChainID).Scan(&violations); err != nil {
			t.Fatal(err)
		}
		if violations != 0 {
			t.Fatalf("recorded finality violations = %d, want zero", violations)
		}
	})

	t.Run("both providers contradict the record", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useTagFinality(t)
		mineLogs(h.chain, 6, 0x52)
		h.chain.SetFinalized(6)
		second := h.chain.Client()
		h.pinner = testkit.NewPinner(h.upstream, second)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 6
			config.MaxSpan = 6
		})
		lease := h.acquire(t, "second-opinion-bad")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		defer stopRun(t, cancel, done)
		var canonicalBefore, changesBefore int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND canonical`, testChainID).Scan(&canonicalBefore); err != nil {
			t.Fatal(err)
		}
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesBefore); err != nil {
			t.Fatal(err)
		}

		h.chain.ReorgFinalized(2,
			[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x53, 0}}},
			[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x53, 1}}},
		)
		h.clock.Advance(2 * time.Second)
		awaitCursorStatus(t, h, "halted", "finality_violation")

		var canonicalAfter, changesAfter, violations, incidents, next int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND canonical`, testChainID).Scan(&canonicalAfter); err != nil {
			t.Fatal(err)
		}
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesAfter); err != nil {
			t.Fatal(err)
		}
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs
WHERE chain_id = $1 AND beyond_finality`, testChainID).Scan(&violations); err != nil {
			t.Fatal(err)
		}
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = 'reorg_beyond_finality' AND resolved_at IS NULL`).Scan(&incidents); err != nil {
			t.Fatal(err)
		}
		if err := h.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&next); err != nil {
			t.Fatal(err)
		}
		if canonicalAfter != canonicalBefore || changesAfter != changesBefore || next != 7 {
			t.Fatalf("data changed: logs %d->%d changes %d->%d next=%d",
				canonicalBefore, canonicalAfter, changesBefore, changesAfter, next)
		}
		if violations != 1 || incidents != 1 {
			t.Fatalf("violations/incidents = %d/%d, want 1/1", violations, incidents)
		}
	})

	t.Run("behind opinion is skipped", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useTagFinality(t)
		mineLogs(h.chain, 3, 0x54)
		h.chain.SetFinalized(3)
		behind := h.chain.Client()
		behind.Freeze()
		mineLogs(h.chain, 3, 0x55)
		h.chain.SetFinalized(6)
		confirming := h.chain.Client()
		confirming.Freeze()
		h.pinner = testkit.NewPinner(h.upstream, behind, confirming)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 6
			config.MaxSpan = 6
		})
		lease := h.acquire(t, "second-opinion-behind")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		defer stopRun(t, cancel, done)

		h.chain.ReorgFinalized(2,
			[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x56, 0}}},
			[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x56, 1}}},
		)
		h.clock.Advance(2 * time.Second)
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer waitCancel()
		if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
			t.Fatal(err)
		}
		if got := h.pinner.Distrusted(); len(got) != 1 || got[0] != 0 {
			t.Fatalf("distrusted providers = %v, want [0]", got)
		}
		if h.pinner.PinsTaken() < 3 {
			t.Fatalf("pins taken = %d, want initial plus two opinions", h.pinner.PinsTaken())
		}
	})
}

func TestFencedEngineWritesNothing(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 3, 0x60)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "fenced-writer")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		t.Fatal(err)
	}
	waitCancel()

	transaction, err := h.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := h.leases.Revoke(context.Background(), transaction, lease.Name, h.clock.Now()); err != nil {
		_ = transaction.Rollback(context.Background())
		t.Fatal(err)
	}
	if err := transaction.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.chain.MineBlock(testkit.LogSpec{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x61}})
	h.clock.Advance(2 * time.Second)
	joinCtx, joinCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer joinCancel()
	select {
	case err := <-done:
		if !errors.Is(err, core.ErrFenced) {
			t.Fatalf("fenced Run returned %v, want ErrFenced", err)
		}
	case <-joinCtx.Done():
		t.Fatal("fenced Run did not return")
	}
	var next uint64
	var logs, changes int
	if err := h.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs WHERE chain_id = $1`, testChainID).Scan(&logs); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changes); err != nil {
		t.Fatal(err)
	}
	if next != 4 || logs != 3 || changes != 2 {
		t.Fatalf("state after fencing = next %d logs %d changes %d, want 4/3/2", next, logs, changes)
	}
}

func TestStaleFilterWritesNothing(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0x62)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "stale-filter")
	var replacementAddress core.Address
	replacementAddress[19] = 0xEE
	replacement := core.LogFilter{Addresses: []core.Address{replacementAddress}, Topic0: []core.Hash{testTopic}}.Normalize()
	replacementJSON, err := json.Marshal(replacement)
	if err != nil {
		t.Fatal(err)
	}
	callbackErr := make(chan error, 1)
	var once sync.Once
	h.upstream.OnCall(func(call testkit.Call) {
		if call.Method != testkit.MethodLogs {
			return
		}
		once.Do(func() {
			_, updateErr := h.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET filter_hash = $3, filter = $4
WHERE chain_id = $1 AND stream = $2`,
				testChainID, "live", replacement.Fingerprint().Bytes(), replacementJSON)
			callbackErr <- updateErr
		})
	})
	done := make(chan error, 1)
	go func() { done <- engine.Run(context.Background(), lease, testFilter) }()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrStaleFilter) {
			t.Fatalf("Run error = %v, want ErrStaleFilter", err)
		}
	case <-waitCtx.Done():
		t.Fatal("Run did not end after stale filter")
	}
	if err := <-callbackErr; err != nil {
		t.Fatalf("replace filter: %v", err)
	}
	var next uint64
	var logs, changes int
	if err := h.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs WHERE chain_id = $1`, testChainID).Scan(&logs); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changes); err != nil {
		t.Fatal(err)
	}
	if next != 1 || logs != 0 || changes != 0 {
		t.Fatalf("state after stale filter = next %d logs %d changes %d, want 1/0/0", next, logs, changes)
	}
}

type blockingSink struct {
	started chan struct{}
	once    sync.Once
}

func (s *blockingSink) Project(ctx context.Context, _ pgx.Tx, _ core.Change) error {
	s.once.Do(func() { close(s.started) })
	<-ctx.Done()
	return ctx.Err()
}

func TestRunJoins(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0x63)
	sink := &blockingSink{started: make(chan struct{})}
	engine := h.newEngine(t, sink, nil)
	lease := h.acquire(t, "run-joins")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	select {
	case <-sink.started:
	case <-waitCtx.Done():
		cancel()
		t.Fatal("sink was not called")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context cancellation", err)
		}
	case <-waitCtx.Done():
		t.Fatal("Run did not join the blocked sink")
	}
	var idleTransactions int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database() AND state = 'idle in transaction'`).Scan(&idleTransactions); err != nil {
		t.Fatal(err)
	}
	if idleTransactions != 0 {
		t.Fatalf("idle transactions after Run returned = %d", idleTransactions)
	}
	var next uint64
	var logs int
	if err := h.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs WHERE chain_id = $1`, testChainID).Scan(&logs); err != nil {
		t.Fatal(err)
	}
	if next != 1 || logs != 0 {
		t.Fatalf("state after blocked sink cancellation = next %d logs %d, want 1/0", next, logs)
	}
}

func TestHistoryMode(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 10, 0x70)
	h.chain.SetFinalized(5)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 2
		config.MaxSpan = 2
	})
	lease := h.acquire(t, "history-mode")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)

	var oldWindowBlocks int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM blocks
WHERE chain_id = $1 AND number <= 5`, testChainID).Scan(&oldWindowBlocks); err != nil {
		t.Fatal(err)
	}
	if oldWindowBlocks != 0 {
		t.Fatalf("window contains %d blocks at or below finality", oldWindowBlocks)
	}
	head := h.chain.Head()
	changes := readChanges(t, h.pool, 0)
	historyBatches := 0
	for _, change := range changes {
		if change.Batch == nil || change.Batch.Range.To > 5 {
			continue
		}
		historyBatches++
		if !change.Batch.FinalizedKnown || change.Batch.FinalizedNumber != 5 ||
			!change.Batch.HeadTime.Equal(head.Time) {
			t.Fatalf("history batch position = finalized %v/%d head time %s",
				change.Batch.FinalizedKnown, change.Batch.FinalizedNumber, change.Batch.HeadTime)
		}
	}
	if historyBatches != 3 {
		t.Fatalf("history batches = %d, want 3", historyBatches)
	}
}

func TestFilterChange(t *testing.T) {
	var secondAddress core.Address
	secondAddress[19] = 0xA2
	filterAB := core.LogFilter{
		Addresses: []core.Address{secondAddress, testAddress, secondAddress},
		Topic0:    []core.Hash{testTopic},
	}.Normalize()

	t.Run("only removals update the live cursor", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 4, 0x71)
		engine := h.newEngine(t, databaseSink{}, nil)
		lease := h.acquire(t, "filter-remove-one")
		cancel, done := runToWait(t, engine, h.clock, lease, filterAB)
		stopRun(t, cancel, done)
		if err := h.leases.Release(context.Background(), lease); err != nil {
			t.Fatal(err)
		}

		lease = h.acquire(t, "filter-remove-two")
		engine = h.newEngine(t, databaseSink{}, nil)
		cancel, done = runToWait(t, engine, h.clock, lease, testFilter)
		defer stopRun(t, cancel, done)
		var storedJSON []byte
		if err := h.pool.QueryRow(context.Background(), `SELECT filter FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&storedJSON); err != nil {
			t.Fatal(err)
		}
		var storedFilter core.LogFilter
		if err := json.Unmarshal(storedJSON, &storedFilter); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(storedFilter.Addresses, testFilter.Addresses) ||
			!slices.Equal(storedFilter.Topic0, testFilter.Topic0) {
			t.Fatalf("stored filter = %s, want %+v", storedJSON, testFilter)
		}
		var backfills int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill'`, testChainID).Scan(&backfills); err != nil {
			t.Fatal(err)
		}
		if backfills != 0 {
			t.Fatalf("removal created %d backfill streams", backfills)
		}
	})

	t.Run("addition creates segmented address-only backfills", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 4, 0x72)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) { config.BackfillSegment = 2 })
		lease := h.acquire(t, "filter-add-one")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		stopRun(t, cancel, done)
		if err := h.leases.Release(context.Background(), lease); err != nil {
			t.Fatal(err)
		}

		lease = h.acquire(t, "filter-add-two")
		engine = h.newEngine(t, databaseSink{}, func(config *Config) { config.BackfillSegment = 2 })
		cancel, done = runToWait(t, engine, h.clock, lease, filterAB)
		defer stopRun(t, cancel, done)
		rows, err := h.pool.Query(context.Background(), `SELECT filter, from_block, to_block, created_head_time
FROM ingest_cursors WHERE chain_id = $1 AND kind = 'backfill' ORDER BY from_block`, testChainID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var ranges []core.BlockRange
		for rows.Next() {
			var filterJSON []byte
			var from, to uint64
			var createdHead time.Time
			if err := rows.Scan(&filterJSON, &from, &to, &createdHead); err != nil {
				t.Fatal(err)
			}
			var stored core.LogFilter
			if err := json.Unmarshal(filterJSON, &stored); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(stored.Addresses, []core.Address{secondAddress}) || !slices.Equal(stored.Topic0, []core.Hash{testTopic}) {
				t.Fatalf("backfill filter = %+v, want only added address", stored)
			}
			if !createdHead.Equal(h.chain.Head().Time) {
				t.Fatalf("created head time = %s, want %s", createdHead, h.chain.Head().Time)
			}
			ranges = append(ranges, core.BlockRange{From: from, To: to})
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		wantRanges := []core.BlockRange{{From: 1, To: 2}, {From: 3, To: 4}}
		if !slices.Equal(ranges, wantRanges) {
			t.Fatalf("backfill ranges = %v, want %v", ranges, wantRanges)
		}
	})
}

type retryRecordingSink struct {
	databaseSink
	calls atomic.Int32
	mu    sync.Mutex
	seen  []core.LogRetry
}

func (s *retryRecordingSink) RetryLogs(_ context.Context, _ pgx.Tx, retry core.LogRetry) (bool, error) {
	call := s.calls.Add(1)
	s.mu.Lock()
	s.seen = append(s.seen, retry)
	s.mu.Unlock()
	return call == 1, nil
}

func TestRetriesQuarantinedLogsFirst(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 3, 0x73)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "retry-setup")
	cancel, setupDone := runToWait(t, engine, h.clock, lease, testFilter)
	stopRun(t, cancel, setupDone)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}

	sink := &retryRecordingSink{}
	var readBeforeRetry atomic.Bool
	h.upstream.OnCall(func(testkit.Call) {
		if sink.calls.Load() < 2 {
			readBeforeRetry.Store(true)
		}
	})
	engine = h.newEngine(t, sink, func(config *Config) { config.LogRetryLimit = 17 })
	lease = h.acquire(t, "retry-run")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	if readBeforeRetry.Load() {
		t.Fatal("the chain was read before RetryLogs reported nothing due")
	}
	if sink.calls.Load() != 2 {
		t.Fatalf("RetryLogs calls = %d, want 2", sink.calls.Load())
	}
	sink.mu.Lock()
	seen := slices.Clone(sink.seen)
	sink.mu.Unlock()
	for index, retry := range seen {
		if retry.ChainID != testChainID || retry.Limit != 17 || !retry.FinalizedKnown || retry.HeadTime.IsZero() {
			t.Fatalf("retry %d = %+v", index, retry)
		}
	}
}

type failThenSink struct {
	databaseSink
	remaining atomic.Int32
}

func (s *failThenSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	if s.remaining.Add(-1) >= 0 {
		return errors.New("injected projection failure")
	}
	return s.databaseSink.Project(ctx, tx, change)
}

func TestPoisonRangeHaltsAndResumes(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0x74)
	sink := &failThenSink{}
	sink.remaining.Store(2)
	engine := h.newEngine(t, sink, func(config *Config) {
		config.PoisonAttempts = 2
		config.HaltedRetryInterval = time.Second
	})
	lease := h.acquire(t, "poison-range")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		t.Fatal(err)
	}
	waitCancel()
	h.clock.Advance(time.Second)
	waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		t.Fatal(err)
	}
	waitCancel()
	awaitCursorStatus(t, h, "halted", "range_failed")
	var open int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = 'chain_halted' AND resolved_at IS NULL`).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open != 1 {
		t.Fatalf("open chain_halted incidents = %d, want 1", open)
	}

	h.clock.Advance(2 * time.Second)
	waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		t.Fatal(err)
	}
	waitCancel()
	awaitCursorStatus(t, h, "active", "")
	var resolved int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = 'chain_halted' AND resolved_at IS NOT NULL`).Scan(&resolved); err != nil {
		t.Fatal(err)
	}
	if resolved != 1 {
		t.Fatalf("resolved chain_halted incidents = %d, want 1", resolved)
	}
	cancel()
	joinCtx, joinCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer joinCancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v", err)
		}
	case <-joinCtx.Done():
		t.Fatal("Run did not stop")
	}
}

type unavailableThenPinner struct {
	delegate  core.Pinner
	mu        sync.Mutex
	remaining int
}

func (p *unavailableThenPinner) Pin(ctx context.Context) (core.ChainClient, func(), error) {
	p.mu.Lock()
	if p.remaining > 0 {
		p.remaining--
		p.mu.Unlock()
		return nil, nil, core.ErrNoProvider
	}
	p.mu.Unlock()
	return p.delegate.Pin(ctx)
}

func (p *unavailableThenPinner) PinOther(ctx context.Context, avoid ...core.ChainClient) (core.ChainClient, func(), error) {
	return p.delegate.PinOther(ctx, avoid...)
}

func (p *unavailableThenPinner) Distrust(client core.ChainClient, reason error) {
	p.delegate.Distrust(client, reason)
}

func TestProvidersDownDegradesAndRecovers(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 3, 0x75)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "providers-setup")
	cancel, setupDone := runToWait(t, engine, h.clock, lease, testFilter)
	stopRun(t, cancel, setupDone)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	h.chain.MineBlock(testkit.LogSpec{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x76}})
	flaky := &unavailableThenPinner{delegate: h.pinner, remaining: 2}
	engine = h.newEngineUsing(t, databaseSink{}, flaky, func(config *Config) {
		config.DegradedAfter = time.Millisecond
	})
	lease = h.acquire(t, "providers-recover")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		cancel()
		t.Fatal(err)
	}
	waitCancel()
	h.clock.Advance(time.Second)
	waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		cancel()
		t.Fatal(err)
	}
	waitCancel()
	var status string
	var open int
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&status); err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = 'all_providers_down' AND resolved_at IS NULL`).Scan(&open); err != nil {
		cancel()
		t.Fatal(err)
	}
	if status != string(core.ChainDegraded) || open != 1 {
		cancel()
		t.Fatalf("degraded state = %s with %d open incidents", status, open)
	}

	h.clock.Advance(time.Second)
	waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		cancel()
		t.Fatal(err)
	}
	waitCancel()
	var resolved int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = 'all_providers_down' AND resolved_at IS NOT NULL`).Scan(&resolved); err != nil {
		cancel()
		t.Fatal(err)
	}
	if resolved != 1 {
		cancel()
		t.Fatalf("resolved provider incidents = %d, want 1", resolved)
	}
	cancel()
	joinCtx, joinCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer joinCancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v", err)
		}
	case <-joinCtx.Done():
		t.Fatal("Run did not stop")
	}
}

func TestStaleObservationsReleasePin(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 5, 0x77)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "stale-setup")
	cancel, setupDone := runToWait(t, engine, h.clock, lease, testFilter)
	stopRun(t, cancel, setupDone)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	h.upstream.Lag(4)
	pinsBefore := h.pinner.PinsTaken()
	engine = h.newEngine(t, databaseSink{}, func(config *Config) {
		config.StaleObservations = 3
		config.DegradedAfter = time.Hour
	})
	lease = h.acquire(t, "stale-run")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx, lease, testFilter) }()
	for iteration := 0; iteration < 3; iteration++ {
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
			waitCancel()
			cancel()
			t.Fatal(err)
		}
		waitCancel()
		if iteration < 2 {
			h.clock.Advance(2 * time.Second)
		}
	}
	if got := h.pinner.PinsTaken() - pinsBefore; got != 1 {
		cancel()
		t.Fatalf("pins taken across three stale observations = %d, want one retained pin", got)
	}
	if active := h.pinner.PinsActive(); active != 0 {
		cancel()
		t.Fatalf("active pins after stale observations = %d, want 0", active)
	}
	cancel()
	joinCtx, joinCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer joinCancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v", err)
		}
	case <-joinCtx.Done():
		t.Fatal("Run did not stop")
	}
}

func TestInconsistentRangeIsNotStored(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 2, 0x78)
	oldView := h.chain.Client()
	oldView.Freeze()
	h.chain.Reorg(1, []testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x79}}})
	h.upstream.SplitReads(oldView)
	var once sync.Once
	h.upstream.OnCall(func(call testkit.Call) {
		if call.Method == testkit.MethodHeadersByNumbers {
			once.Do(func() { h.upstream.SplitReads(nil) })
		}
	})
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "inconsistent-range")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	driveUntilNext(t, h.pool, h.clock, 3)

	canonical := h.chain.CanonicalLogs(testFilter, 1, 2)
	var stored int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1`, testChainID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != len(canonical) {
		t.Fatalf("stored logs = %d, want %d canonical logs", stored, len(canonical))
	}
	for _, log := range canonical {
		var exists bool
		if err := h.pool.QueryRow(context.Background(), `SELECT EXISTS (
SELECT 1 FROM raw_logs WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3
)`, testChainID, log.BlockHash.Bytes(), log.LogIndex).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if !exists {
			t.Fatalf("canonical log at block %d was not stored", log.BlockNumber)
		}
	}

	t.Run("stored tip changes after the range read", func(t *testing.T) {
		h := newEngineHarness(t)
		mineLogs(h.chain, 5, 0x86)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 5
			config.MaxSpan = 5
		})
		lease := h.acquire(t, "tip-change-setup")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		stopRun(t, cancel, done)
		if err := h.leases.Release(context.Background(), lease); err != nil {
			t.Fatal(err)
		}
		mineLogs(h.chain, 5, 0x87)
		oldUnread := h.chain.CanonicalLogs(testFilter, 6, 10)
		var once sync.Once
		h.upstream.OnCall(func(call testkit.Call) {
			if call.Method != testkit.MethodLogs {
				return
			}
			once.Do(func() {
				replacements := make([][]testkit.LogSpec, 7)
				for index := range replacements {
					replacements[index] = []testkit.LogSpec{{
						Address: testAddress,
						Topics:  []core.Hash{testTopic},
						Data:    []byte{0x88, byte(index)}, // #nosec G115 -- bounded fixture index.
					}}
				}
				h.chain.Reorg(7, replacements...)
			})
		})
		engine = h.newEngine(t, databaseSink{}, func(config *Config) {
			config.InitialSpan = 5
			config.MaxSpan = 5
		})
		lease = h.acquire(t, "tip-change-run")
		cancel, done = runToWait(t, engine, h.clock, lease, testFilter)
		defer stopRun(t, cancel, done)
		for _, log := range oldUnread {
			var exists bool
			if err := h.pool.QueryRow(context.Background(), `SELECT EXISTS (
SELECT 1 FROM raw_logs WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3
)`, testChainID, log.BlockHash.Bytes(), log.LogIndex).Scan(&exists); err != nil {
				t.Fatal(err)
			}
			if exists {
				t.Fatalf("log from abandoned unread block %d was stored", log.BlockNumber)
			}
		}
	})
}

type failureWindow struct {
	core.BlockWindowWriter
	stage   string
	failure error
	failed  atomic.Bool
}

func (w *failureWindow) fail(stage string) error {
	if w.stage == stage && w.failed.CompareAndSwap(false, true) {
		if w.failure != nil {
			return w.failure
		}
		return errors.New("injected " + stage + " failure")
	}
	return nil
}

func (w *failureWindow) Append(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	headers []core.Header,
	at time.Time,
) error {
	if err := w.fail("append"); err != nil {
		return err
	}
	return w.BlockWindowWriter.Append(ctx, tx, chain, headers, at)
}

func (w *failureWindow) SetPosition(ctx context.Context, tx pgx.Tx, update core.PositionUpdate) error {
	if err := w.fail("position"); err != nil {
		return err
	}
	return w.BlockWindowWriter.SetPosition(ctx, tx, update)
}

func (w *failureWindow) Prune(
	ctx context.Context,
	tx pgx.Tx,
	chain core.ChainID,
	through uint64,
) (int64, error) {
	if err := w.fail("prune"); err != nil {
		return 0, err
	}
	return w.BlockWindowWriter.Prune(ctx, tx, chain, through)
}

type failureLeases struct {
	core.LeaseManager
	calls atomic.Int32
}

func (l *failureLeases) CheckFence(ctx context.Context, tx pgx.Tx, lease core.Lease) error {
	if l.calls.Add(1) == 3 {
		return errors.New("injected fence failure")
	}
	return l.LeaseManager.CheckFence(ctx, tx, lease)
}

func installFailureTrigger(t *testing.T, pool *pgxpool.Pool, stage string) {
	t.Helper()
	var statement string
	switch stage {
	case "raw_logs":
		statement = `CREATE SEQUENCE ingest_test_fail_seq;
CREATE FUNCTION ingest_test_fail_once() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF nextval('ingest_test_fail_seq') = 1 THEN
        RAISE EXCEPTION 'injected raw log failure';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER ingest_test_fail_raw BEFORE INSERT ON raw_logs
FOR EACH STATEMENT EXECUTE FUNCTION ingest_test_fail_once()`
	case "cursor":
		statement = `CREATE SEQUENCE ingest_test_fail_seq;
CREATE FUNCTION ingest_test_fail_once() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF nextval('ingest_test_fail_seq') = 1 THEN
        RAISE EXCEPTION 'injected cursor advance failure';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER ingest_test_fail_cursor BEFORE UPDATE ON ingest_cursors
FOR EACH ROW WHEN (OLD.next_block IS DISTINCT FROM NEW.next_block)
EXECUTE FUNCTION ingest_test_fail_once()`
	case "commit":
		statement = `CREATE SEQUENCE ingest_test_fail_seq;
CREATE FUNCTION ingest_test_fail_once() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF nextval('ingest_test_fail_seq') = 1 THEN
        RAISE EXCEPTION 'injected deferred commit failure';
    END IF;
    RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER ingest_test_fail_commit AFTER UPDATE ON ingest_cursors
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW WHEN (OLD.next_block IS DISTINCT FROM NEW.next_block)
EXECUTE FUNCTION ingest_test_fail_once()`
	default:
		t.Fatalf("unknown trigger stage %q", stage)
	}
	if _, err := pool.Exec(context.Background(), statement); err != nil {
		t.Fatalf("install %s trigger: %v", stage, err)
	}
}

func TestCrashBeforeCommitRereads(t *testing.T) {
	stages := []string{"fence", "append", "raw_logs", "position", "sink", "prune", "cursor", "commit"}
	for _, stage := range stages {
		t.Run(stage, func(t *testing.T) {
			h := newEngineHarness(t)
			mineLogs(h.chain, 2, 0x7A)
			var sink core.LogSink = databaseSink{}
			if stage == "sink" {
				failing := &failThenSink{}
				failing.remaining.Store(1)
				sink = failing
			}
			engine := h.newEngine(t, sink, nil)
			switch stage {
			case "fence":
				engine.deps.Leases = &failureLeases{LeaseManager: h.leases}
			case "append", "position", "prune":
				engine.deps.Window = &failureWindow{BlockWindowWriter: h.window, stage: stage}
			case "raw_logs", "cursor", "commit":
				installFailureTrigger(t, h.pool, stage)
			}
			lease := h.acquire(t, "crash-"+stage)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- engine.Run(ctx, lease, testFilter) }()

			waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
				waitCancel()
				cancel()
				t.Fatal(err)
			}
			waitCancel()
			assertIngestCounts(t, h.pool, 1, 0, 0, 0)

			h.clock.Advance(time.Second)
			waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
			if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
				waitCancel()
				cancel()
				t.Fatal(err)
			}
			waitCancel()
			assertIngestCounts(t, h.pool, 3, 2, 2, 1)
			cancel()
			joinCtx, joinCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer joinCancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Run error = %v", err)
				}
			case <-joinCtx.Done():
				t.Fatal("Run did not stop")
			}
		})
	}
}

func assertIngestCounts(t *testing.T, pool *pgxpool.Pool, next uint64, logs, blocks, changes int) {
	t.Helper()
	var gotNext uint64
	var gotLogs, gotBlocks, gotChanges int
	if err := pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&gotNext); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs WHERE chain_id = $1`, testChainID).Scan(&gotLogs); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM blocks WHERE chain_id = $1`, testChainID).Scan(&gotBlocks); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&gotChanges); err != nil {
		t.Fatal(err)
	}
	if gotNext != next || gotLogs != logs || gotBlocks != blocks || gotChanges != changes {
		t.Fatalf("state = next %d logs %d blocks %d changes %d, want %d/%d/%d/%d",
			gotNext, gotLogs, gotBlocks, gotChanges, next, logs, blocks, changes)
	}
}

func TestChangeCarriesThePosition(t *testing.T) {
	h := newEngineHarness(t)
	mineLogs(h.chain, 4, 0x7B)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "position-one")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}

	mineLogs(h.chain, 2, 0x7C)
	engine = h.newEngine(t, databaseSink{}, nil)
	lease = h.acquire(t, "position-two")
	cancel, done = runToWait(t, engine, h.clock, lease, testFilter)
	h.chain.Reorg(2,
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x7D, 0}}},
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0x7D, 1}}},
	)
	h.clock.Advance(2 * time.Second)
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
		waitCancel()
		cancel()
		t.Fatal(err)
	}
	waitCancel()
	stopRun(t, cancel, done)

	changes := readChanges(t, h.pool, 0)
	var previous *core.ChainAdvance
	positions := 0
	for index := range changes {
		advance := changes[index].Advance
		if advance == nil {
			continue
		}
		positions++
		if previous == nil {
			if advance.PreviousHead != (core.BlockRef{}) ||
				advance.PreviousFinalized != (core.BlockRef{}) ||
				!advance.PreviousObservedAt.IsZero() {
				t.Fatalf("first position has previous fields: %+v", advance)
			}
		} else if advance.PreviousHead != previous.Head ||
			advance.PreviousFinalized != previous.Finalized ||
			!advance.PreviousObservedAt.Equal(previous.ObservedAt) {
			t.Fatalf("position %d previous fields do not match the last recorded position", positions)
		}
		copy := *advance
		previous = &copy
	}
	if positions < 4 {
		t.Fatalf("recorded positions = %d, want at least four across restart and rollback", positions)
	}
}

func TestIngestionModel(t *testing.T) {
	const firstSeed = uint64(0xCC1F5EED)
	for offset := range 10 {
		seed := firstSeed + uint64(offset) // #nosec G115 -- ten deterministic cases.
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			runIngestionModel(t, seed, offset >= 5)
		})
	}
}

func runIngestionModel(t *testing.T, seed uint64, historyMode bool) {
	t.Helper()
	random := rand.New(rand.NewPCG(seed, seed^0x9E3779B97F4A7C15)) //nolint:gosec // Reproducible model script.
	h := newEngineHarness(t)
	mineLogs(h.chain, 5, 0x90)
	if historyMode {
		h.useTagFinality(t)
		h.chain.SetFinalized(2)
	}
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.InitialSpan = 3
		config.MaxSpan = 8
	})
	lease := h.acquire(t, fmt.Sprintf("model-%d-0", seed))
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	defer func() { stopRun(t, cancel, done) }()

	for step := 0; step < 30; step++ {
		head := h.chain.Head().Number
		if head > 1 && random.IntN(3) == 0 {
			maximumDepth := min(head, uint64(5))
			if historyMode {
				maximumDepth = min(maximumDepth, uint64(2))
			}
			depth := 1 + random.IntN(int(maximumDepth)) // #nosec G115 -- maximumDepth is at most five.
			replacements := make([][]testkit.LogSpec, depth)
			for index := range replacements {
				replacements[index] = []testkit.LogSpec{{
					Address: testAddress,
					Topics:  []core.Hash{testTopic},
					Data:    []byte{0x91, byte(step), byte(index)}, // #nosec G115 -- model bounds both values.
				}}
			}
			h.chain.Reorg(depth, replacements...)
		} else {
			count := 1 + random.IntN(3)
			mineLogs(h.chain, count, byte(0x92+step)) // #nosec G115 -- step is bounded by 30.
		}
		if historyMode {
			head = h.chain.Head().Number
			finalized := uint64(0)
			if head > 2 {
				finalized = head - 2
			}
			h.chain.SetFinalized(finalized)
		}
		if step%10 == 4 {
			h.upstream.Fail(
				testkit.MethodLogs,
				core.E(core.KindTransient, "model.logs", errors.New("injected provider fault")),
				1,
			)
		}
		h.clock.Advance(2 * time.Second)
		driveUntilNext(t, h.pool, h.clock, h.chain.Head().Number+1)
		assertCanonicalModel(t, h.pool, h.chain, seed, step)
		if step == 9 || step == 19 {
			stopRun(t, cancel, done)
			if err := h.leases.Release(context.Background(), lease); err != nil {
				t.Fatalf("seed %d step %d: release for restart: %v", seed, step, err)
			}
			engine = h.newEngine(t, databaseSink{}, func(config *Config) {
				config.InitialSpan = 3
				config.MaxSpan = 8
			})
			lease = h.acquire(t, fmt.Sprintf("model-%d-%d", seed, step+1))
			cancel, done = runToWait(t, engine, h.clock, lease, testFilter)
		}
	}

	changes := readChanges(t, h.pool, 0)
	net := make(map[core.LogID]int)
	logsByBlock := make(map[core.Hash]map[core.LogID]struct{})
	for _, change := range changes {
		for _, reverted := range change.Reverted {
			for id := range logsByBlock[reverted.Hash] {
				net[id]--
			}
		}
		if change.Batch == nil {
			continue
		}
		for _, log := range change.Batch.Logs {
			id := log.ID()
			net[id]++
			if logsByBlock[log.BlockHash] == nil {
				logsByBlock[log.BlockHash] = make(map[core.LogID]struct{})
			}
			logsByBlock[log.BlockHash][id] = struct{}{}
		}
	}
	canonical := h.chain.CanonicalLogs(testFilter, 1, h.chain.Head().Number)
	canonicalSet := make(map[core.LogID]struct{}, len(canonical))
	for _, log := range canonical {
		canonicalSet[log.ID()] = struct{}{}
	}
	for id, count := range net {
		_, isCanonical := canonicalSet[id]
		if isCanonical && count != 1 {
			t.Fatalf("seed %d: canonical log %+v has net application count %d", seed, id, count)
		}
		if !isCanonical && count != 0 {
			t.Fatalf("seed %d: orphaned log %+v has net application count %d", seed, id, count)
		}
	}

	if historyMode {
		stateBefore := captureStoredState(t, h)
		var changesBefore int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesBefore); err != nil {
			t.Fatalf("seed %d: changes before finality script: %v", seed, err)
		}
		replacements := make([][]testkit.LogSpec, 3)
		for index := range replacements {
			replacements[index] = []testkit.LogSpec{{
				Address: testAddress,
				Topics:  []core.Hash{testTopic},
				Data:    []byte{byte(seed), 0xF1, byte(index)}, // #nosec G115 -- deterministic fixture bytes.
			}}
		}
		h.chain.ReorgFinalized(3, replacements...)
		h.clock.Advance(2 * time.Second)
		awaitCursorStatus(t, h, "halted", "finality_violation")
		assertRunActive(t, done)
		stateAfter := captureStoredState(t, h)
		var changesAfter, incidents int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_changes`).Scan(&changesAfter); err != nil {
			t.Fatalf("seed %d: changes after finality script: %v", seed, err)
		}
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents
WHERE kind = 'reorg_beyond_finality' AND status = 'open'`).Scan(&incidents); err != nil {
			t.Fatalf("seed %d: finality incident: %v", seed, err)
		}
		if stateAfter != stateBefore || changesAfter != changesBefore || incidents != 1 {
			t.Fatalf("seed %d: finality script changed state %+v -> %+v, changes %d -> %d, incidents %d",
				seed, stateBefore, stateAfter, changesBefore, changesAfter, incidents)
		}
	}
}

func assertCanonicalModel(
	t *testing.T,
	pool *pgxpool.Pool,
	chain *testkit.Chain,
	seed uint64,
	step int,
) {
	t.Helper()
	wantLogs := chain.CanonicalLogs(testFilter, 1, chain.Head().Number)
	want := make(map[core.LogID]struct{}, len(wantLogs))
	for _, log := range wantLogs {
		want[log.ID()] = struct{}{}
	}
	rows, err := pool.Query(context.Background(), `SELECT block_hash, log_index FROM raw_logs
WHERE chain_id = $1 AND canonical`, testChainID)
	if err != nil {
		t.Fatalf("seed %d step %d: query canonical logs: %v", seed, step, err)
	}
	defer rows.Close()
	got := make(map[core.LogID]struct{})
	for rows.Next() {
		var hashBytes []byte
		var index uint32
		if err := rows.Scan(&hashBytes, &index); err != nil {
			t.Fatalf("seed %d step %d: scan canonical log: %v", seed, step, err)
		}
		hash, err := core.HashFromBytes(hashBytes)
		if err != nil {
			t.Fatalf("seed %d step %d: decode hash: %v", seed, step, err)
		}
		got[core.LogID{ChainID: testChainID, BlockHash: hash, LogIndex: index}] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("seed %d step %d: read canonical logs: %v", seed, step, err)
	}
	if len(got) != len(want) {
		t.Fatalf("seed %d step %d: canonical log count = %d, want %d", seed, step, len(got), len(want))
	}
	for id := range want {
		if _, ok := got[id]; !ok {
			t.Fatalf("seed %d step %d: canonical log %+v is missing", seed, step, id)
		}
	}
}
