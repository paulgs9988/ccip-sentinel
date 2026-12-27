package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

var secondTestAddress = func() core.Address {
	var value core.Address
	value[19] = 0xA2
	return value
}()

func filterWithSecondAddress() core.LogFilter {
	return core.LogFilter{
		Addresses: []core.Address{testAddress, secondTestAddress},
		Topic0:    []core.Hash{testTopic},
	}.Normalize()
}

func mineTwoAddressLogs(chain *testkit.Chain, count int, prefix byte) {
	for index := range count {
		chain.MineBlock(
			testkit.LogSpec{
				Address: testAddress,
				Topics:  []core.Hash{testTopic},
				Data:    []byte{prefix, byte(index), 1}, // #nosec G115 -- bounded fixture index.
			},
			testkit.LogSpec{
				Address: secondTestAddress,
				Topics:  []core.Hash{testTopic},
				Data:    []byte{prefix, byte(index), 2}, // #nosec G115 -- bounded fixture index.
			},
		)
	}
}

func awaitBackfillsComplete(t *testing.T, h *engineHarness) {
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
		var unfinished int
		if err := h.pool.QueryRow(ctx, `SELECT count(*) FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND status <> 'complete'`, testChainID).Scan(&unfinished); err != nil {
			t.Fatal(err)
		}
		if unfinished == 0 {
			return
		}
		if _, err := listener.Conn().WaitForNotification(ctx); err != nil {
			t.Fatalf("backfill streams did not complete: %v", err)
		}
	}
}

func awaitBackfillCursor(
	t *testing.T,
	h *engineHarness,
	stream string,
	wantNext uint64,
	wantStatus string,
) {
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
		var next uint64
		var status string
		err := h.pool.QueryRow(ctx, `SELECT next_block, status FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&next, &status)
		if err == nil && next == wantNext && status == wantStatus {
			return
		}
		if _, err := listener.Conn().WaitForNotification(ctx); err != nil {
			t.Fatalf("backfill %q did not reach %d/%s: %v", stream, wantNext, wantStatus, err)
		}
	}
}

func awaitLiveNext(t *testing.T, h *engineHarness, want uint64) {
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
		var next uint64
		err := h.pool.QueryRow(ctx, `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&next)
		if err == nil && next == want {
			return
		}
		if _, err := listener.Conn().WaitForNotification(ctx); err != nil {
			t.Fatalf("live cursor did not reach %d: %v", want, err)
		}
	}
}

func insertTestBackfill(
	t *testing.T,
	h *engineHarness,
	stream string,
	filter core.LogFilter,
	from uint64,
	to uint64,
) {
	t.Helper()
	filter = filter.Normalize()
	filterJSON, err := json.Marshal(filter)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.pool.Exec(context.Background(), `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
created_head_time, to_block, next_block, status, halt_kind, status_reason, created_at, updated_at
)
SELECT $1, $2, 'backfill', $3, $4, $5, NULL, head_time, $6, $5,
       'active', NULL, NULL, $7, $7
FROM chain_state WHERE chain_id = $1`,
		testChainID, stream, filter.Fingerprint().Bytes(), filterJSON, from, to, h.clock.Now())
	if err != nil {
		t.Fatal(err)
	}
}

func TestT1FilterAdditionBackfillsBelowLiveCursor(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineTwoAddressLogs(h.chain, 4, 0xD1)
	h.chain.SetFinalized(4)
	first := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.BackfillSegment = 100
	})
	lease := h.acquire(t, "t1-first")
	cancel, done := runToWait(t, first, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}

	// This block is current work for the live stream while blocks 1..4 are
	// historical work for the newly added address.
	mineTwoAddressLogs(h.chain, 1, 0xD2)
	h.chain.SetFinalized(5)
	lease = h.acquire(t, "t1-second")
	second := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.BackfillSegment = 100
		config.BackfillWorkers = 1
	})
	cancel, done = runToWait(t, second, h.clock, lease, filterWithSecondAddress())
	defer stopRun(t, cancel, done)
	awaitBackfillsComplete(t, h)

	var stored, distinct int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*), count(DISTINCT (block_hash, log_index))
FROM raw_logs
WHERE chain_id = $1 AND address = $2 AND block_number <= 4 AND canonical AND source = 'backfill'`,
		testChainID, secondTestAddress.Bytes()).Scan(&stored, &distinct); err != nil {
		t.Fatal(err)
	}
	if stored != 4 || distinct != 4 {
		t.Fatalf("historical added-address logs = %d/%d distinct, want 4/4", stored, distinct)
	}
	var liveCurrent int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND address = $2 AND block_number = 5 AND canonical AND source = 'live'`,
		testChainID, secondTestAddress.Bytes()).Scan(&liveCurrent); err != nil {
		t.Fatal(err)
	}
	if liveCurrent != 1 {
		t.Fatalf("current added-address logs from live stream = %d, want 1", liveCurrent)
	}
	var complete int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND status = 'complete'`, testChainID).Scan(&complete); err != nil {
		t.Fatal(err)
	}
	if complete != 1 {
		t.Fatalf("complete backfill streams = %d, want 1", complete)
	}
	backfillChanges := 0
	backfillLogs := 0
	for _, change := range readChanges(t, h.pool, 0) {
		if change.Batch == nil || change.Batch.Source != core.SourceBackfill {
			continue
		}
		backfillChanges++
		backfillLogs += len(change.Batch.Logs)
		if change.Advance != nil {
			t.Fatal("backfill change carried a chain position")
		}
		if !change.Batch.FinalizedKnown || change.Batch.FinalizedNumber > 5 || change.Batch.HeadTime.IsZero() {
			t.Fatalf("backfill batch position = known %v finalized %d head time %s",
				change.Batch.FinalizedKnown, change.Batch.FinalizedNumber, change.Batch.HeadTime)
		}
	}
	if backfillChanges == 0 || backfillLogs != 4 {
		t.Fatalf("backfill sink changes/logs = %d/%d, want nonzero/4", backfillChanges, backfillLogs)
	}
}

type rangeGateClient struct {
	core.ChainClient
	through uint64
	started chan core.BlockRange
	release chan struct{}
	active  atomic.Int32
	maximum atomic.Int32
	mu      sync.Mutex
	order   []core.BlockRange
}

func (c *rangeGateClient) Logs(
	ctx context.Context,
	filter core.LogFilter,
	from uint64,
	to uint64,
) ([]core.Log, core.Header, error) {
	if to <= c.through {
		blockRange := core.BlockRange{From: from, To: to}
		current := c.active.Add(1)
		for {
			old := c.maximum.Load()
			if current <= old || c.maximum.CompareAndSwap(old, current) {
				break
			}
		}
		c.mu.Lock()
		c.order = append(c.order, blockRange)
		c.mu.Unlock()
		select {
		case c.started <- blockRange:
		default:
		}
		select {
		case <-ctx.Done():
			c.active.Add(-1)
			return nil, core.Header{}, core.E(core.KindCanceled, "test.logs", ctx.Err())
		case <-c.release:
			c.active.Add(-1)
		}
	}
	return c.ChainClient.Logs(ctx, filter, from, to)
}

func (c *rangeGateClient) historyOrder() []core.BlockRange {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.order)
}

func TestT2LateStartSplitsBacklogNewestFirst(t *testing.T) {
	t.Run("at threshold stays live", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useTagFinality(t)
		mineLogs(h.chain, 2, 0xD3)
		h.chain.SetFinalized(2)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.BackfillSegment = 2
			config.InitialSpan = 2
			config.MaxSpan = 2
		})
		lease := h.acquire(t, "t2-threshold")
		cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
		defer stopRun(t, cancel, done)
		var streams int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill'`, testChainID).Scan(&streams); err != nil {
			t.Fatal(err)
		}
		if streams != 0 {
			t.Fatalf("backlog at threshold created %d segments, want 0", streams)
		}
	})

	t.Run("above threshold splits and prioritizes current data", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useDepthFinality(t, 1)
		mineLogs(h.chain, 4, 0xD4) // finalized 3, current 4
		gated := &rangeGateClient{
			ChainClient: h.upstream,
			through:     3,
			started:     make(chan core.BlockRange, 4),
			release:     make(chan struct{}),
		}
		engine := h.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: gated}, func(config *Config) {
			config.BackfillSegment = 2
			config.BackfillWorkers = 1
			config.InitialSpan = 2
			config.MaxSpan = 2
		})
		lease := h.acquire(t, "t2-split")
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- engine.Run(ctx, lease, testFilter) }()
		defer stopRun(t, cancel, done)

		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		select {
		case first := <-gated.started:
			if first != (core.BlockRange{From: 3, To: 3}) {
				waitCancel()
				t.Fatalf("first backfill read = %s, want [3,3]", first)
			}
		case <-waitCtx.Done():
			waitCancel()
			t.Fatal("newest backfill read did not start")
		}
		waitCancel()
		awaitLiveNext(t, h, 5)
		var current int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND block_number = 4 AND canonical AND source = 'live'`, testChainID).Scan(&current); err != nil {
			t.Fatal(err)
		}
		if current != 1 {
			t.Fatalf("current logs stored while history blocked = %d, want 1", current)
		}

		rows, err := h.pool.Query(context.Background(), `SELECT from_block, to_block FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' ORDER BY from_block`, testChainID)
		if err != nil {
			t.Fatal(err)
		}
		var ranges []core.BlockRange
		for rows.Next() {
			var value core.BlockRange
			if err := rows.Scan(&value.From, &value.To); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			ranges = append(ranges, value)
		}
		rows.Close()
		want := []core.BlockRange{{From: 1, To: 2}, {From: 3, To: 3}}
		if !slices.Equal(ranges, want) {
			t.Fatalf("backlog segments = %v, want %v", ranges, want)
		}
		var splitHeadTime, recordedHeadTime time.Time
		if err := h.pool.QueryRow(context.Background(), `SELECT min(created_head_time)
FROM ingest_cursors WHERE chain_id = $1 AND kind = 'backfill'`, testChainID).Scan(&splitHeadTime); err != nil {
			t.Fatal(err)
		}
		if err := h.pool.QueryRow(context.Background(), `SELECT head_time FROM chain_state
WHERE chain_id = $1`, testChainID).Scan(&recordedHeadTime); err != nil {
			t.Fatal(err)
		}
		if !splitHeadTime.Equal(recordedHeadTime) {
			t.Fatalf("split created head time = %s, want recorded head time %s", splitHeadTime, recordedHeadTime)
		}
		close(gated.release)
		awaitBackfillsComplete(t, h)
		if order := gated.historyOrder(); !slices.Equal(order, []core.BlockRange{
			{From: 3, To: 3}, {From: 1, To: 2},
		}) {
			t.Fatalf("backfill read order = %v, want newest first", order)
		}
	})
}

type netEffectSink struct{}

func (netEffectSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	for _, block := range change.Reverted {
		if _, err := tx.Exec(ctx, `DELETE FROM ingest_test_net WHERE block_hash = $1`, block.Hash.Bytes()); err != nil {
			return err
		}
	}
	if change.Batch == nil {
		return nil
	}
	for _, log := range change.Batch.Logs {
		topics := make([][]byte, len(log.Topics))
		for index := range log.Topics {
			topics[index] = log.Topics[index].Bytes()
		}
		if _, err := tx.Exec(ctx, `INSERT INTO ingest_test_net (
chain_id, block_number, block_hash, log_index, address, topics, data
) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING`,
			log.ChainID, log.BlockNumber, log.BlockHash.Bytes(), log.LogIndex,
			log.Address.Bytes(), topics, log.Data); err != nil {
			return err
		}
	}
	return nil
}

type modelFailureClient struct {
	core.ChainClient
	remaining atomic.Int32
	calls     atomic.Int32
	kind      core.ErrorKind
	called    chan struct{}
}

func (c *modelFailureClient) Logs(
	ctx context.Context,
	filter core.LogFilter,
	from uint64,
	to uint64,
) ([]core.Log, core.Header, error) {
	if len(filter.Addresses) == 1 && filter.Addresses[0] == secondTestAddress &&
		c.remaining.Add(-1) >= 0 {
		c.calls.Add(1)
		if c.called != nil {
			c.called <- struct{}{}
		}
		return nil, core.Header{}, core.Errorf(c.kind, "test.model.logs", "seeded read failure")
	}
	return c.ChainClient.Logs(ctx, filter, from, to)
}

type modelFailureSink struct {
	remaining atomic.Int32
	kind      core.ErrorKind
}

func (s *modelFailureSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	if change.Batch != nil && change.Batch.Source == core.SourceBackfill && s.remaining.Add(-1) >= 0 {
		return core.Errorf(s.kind, "test.model.write", "seeded write failure")
	}
	return netEffectSink{}.Project(ctx, tx, change)
}

func TestT3LiveAndBackfillOverlapIsIdempotent(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	if _, err := h.pool.Exec(context.Background(), `CREATE TABLE ingest_test_net (
chain_id BIGINT NOT NULL,
block_number BIGINT NOT NULL,
block_hash BYTEA NOT NULL,
log_index INTEGER NOT NULL,
address BYTEA NOT NULL,
topics BYTEA[] NOT NULL,
data BYTEA NOT NULL,
PRIMARY KEY (chain_id, block_hash, log_index)
)`); err != nil {
		t.Fatal(err)
	}
	mineLogs(h.chain, 1, 0xD5)
	h.chain.SetFinalized(1)
	first := h.newEngine(t, netEffectSink{}, nil)
	lease := h.acquire(t, "t3-first")
	cancel, done := runToWait(t, first, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	insertTestBackfill(t, h, "backfill/t3/1-1", testFilter, 1, 1)
	lease = h.acquire(t, "t3-second")
	second := h.newEngine(t, netEffectSink{}, func(config *Config) { config.BackfillWorkers = 1 })
	cancel, done = runToWait(t, second, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	awaitBackfillsComplete(t, h)
	var raw, net int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND canonical`, testChainID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_net`).Scan(&net); err != nil {
		t.Fatal(err)
	}
	if raw != 1 || net != 1 {
		t.Fatalf("overlap stored/applied = %d/%d, want 1/1", raw, net)
	}
}

func TestT4BackfillWorkerBoundAndFinalizedWait(t *testing.T) {
	t.Run("worker bound", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useDepthFinality(t, 1)
		mineLogs(h.chain, 7, 0xD6) // finalized 6, current 7
		gated := &rangeGateClient{
			ChainClient: h.upstream,
			through:     6,
			started:     make(chan core.BlockRange, 8),
			release:     make(chan struct{}),
		}
		engine := h.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: gated}, func(config *Config) {
			config.BackfillSegment = 2
			config.BackfillWorkers = 2
			config.InitialSpan = 2
			config.MaxSpan = 2
		})
		lease := h.acquire(t, "t4-bound")
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- engine.Run(ctx, lease, testFilter) }()
		defer stopRun(t, cancel, done)
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		for range 2 {
			select {
			case <-gated.started:
			case <-waitCtx.Done():
				waitCancel()
				t.Fatal("two backfill reads did not start")
			}
		}
		waitCancel()
		if got := gated.maximum.Load(); got != 2 {
			t.Fatalf("largest backfill reads in flight = %d, want 2", got)
		}
		var segments int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill'`, testChainID).Scan(&segments); err != nil {
			t.Fatal(err)
		}
		if segments != 3 {
			t.Fatalf("backlog segments = %d, want 3", segments)
		}
		close(gated.release)
		awaitBackfillsComplete(t, h)
	})

	t.Run("waits above finality", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useDepthFinality(t, 1)
		mineLogs(h.chain, 5, 0xD7) // finalized 4
		first := h.newEngine(t, databaseSink{}, nil)
		lease := h.acquire(t, "t4-wait-first")
		cancel, done := runToWait(t, first, h.clock, lease, testFilter)
		stopRun(t, cancel, done)
		if err := h.leases.Release(context.Background(), lease); err != nil {
			t.Fatal(err)
		}
		const stream = "backfill/t4/4-6"
		insertTestBackfill(t, h, stream, testFilter, 4, 6)
		const older = "backfill/t4/1-3"
		insertTestBackfill(t, h, older, testFilter, 1, 3)
		callsBefore := len(h.upstream.Calls())
		lease = h.acquire(t, "t4-wait-second")
		second := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.BackfillWorkers = 1
			config.InitialSpan = 8
		})
		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- second.Run(ctx, lease, testFilter) }()
		defer stopRun(t, cancel, runDone)
		awaitBackfillCursor(t, h, stream, 5, "active")
		awaitBackfillCursor(t, h, older, 4, "complete")
		for _, call := range h.upstream.Calls()[callsBefore:] {
			if call.Method == testkit.MethodLogs && (call.From > call.To || call.To > 4) {
				t.Fatalf("backfill requested non-final or inverted range [%d,%d] at finality 4", call.From, call.To)
			}
		}

		h.chain.Mine(2) // head 7, finalized 6
		advanceClockUntil(t, h.clock, func() bool {
			var recordedFinalized int64
			if err := h.pool.QueryRow(context.Background(), `SELECT COALESCE(finalized_number, -1) FROM chain_state
WHERE chain_id = $1`, testChainID).Scan(&recordedFinalized); err != nil {
				t.Fatal(err)
			}
			return recordedFinalized == 6
		}, "recorded finality to reach block 6")
		awaitBackfillCursor(t, h, stream, 7, "complete")
	})
}

type failingBackfillSink struct {
	databaseSink
	remaining atomic.Int32
	failed    chan struct{}
}

func (s *failingBackfillSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	if change.Batch != nil && change.Batch.Source == core.SourceBackfill && s.remaining.Add(-1) >= 0 {
		select {
		case s.failed <- struct{}{}:
		default:
		}
		return core.Errorf(core.KindUnknown, "test.backfill.write", "write failed")
	}
	return s.databaseSink.Project(ctx, tx, change)
}

type afterFirstBackfillGate struct {
	core.ChainClient
	started chan core.BlockRange
}

func (c *afterFirstBackfillGate) Logs(
	ctx context.Context,
	filter core.LogFilter,
	from uint64,
	to uint64,
) ([]core.Log, core.Header, error) {
	onlyAddedAddress := len(filter.Addresses) == 1 && filter.Addresses[0] == secondTestAddress
	if onlyAddedAddress && from >= 2 {
		select {
		case c.started <- core.BlockRange{From: from, To: to}:
		default:
		}
		<-ctx.Done()
		return nil, core.Header{}, core.E(core.KindCanceled, "test.backfill.logs", ctx.Err())
	}
	return c.ChainClient.Logs(ctx, filter, from, to)
}

func TestT5BackfillFailureHaltsAloneAndRestartsAtCursor(t *testing.T) {
	// The detailed failure-kind matrix is kept close to the policy function so
	// every provider and write classification is explicit.
	h := newEngineHarness(t)
	engine := h.newEngine(t, databaseSink{}, nil)
	for _, test := range []struct {
		name   string
		source cycleFailureSource
		kind   core.ErrorKind
		count  bool
	}{
		{"read transient", failureRangeRead, core.KindTransient, false},
		{"read rate limited", failureRangeRead, core.KindRateLimited, false},
		{"read canceled", failureRangeRead, core.KindCanceled, false},
		{"read not found", failureRangeRead, core.KindNotFound, false},
		{"read inconsistent", failureRangeRead, core.KindInconsistent, false},
		{"read unsupported", failureRangeRead, core.KindUnsupported, false},
		{"read range too large", failureRangeRead, core.KindRangeTooLarge, false},
		{"read response too large", failureRangeRead, core.KindResponseTooLarge, true},
		{"read invalid request", failureRangeRead, core.KindInvalidRequest, true},
		{"read fatal", failureRangeRead, core.KindFatal, true},
		{"read unknown", failureRangeRead, core.KindUnknown, true},
		{"write transient", failureRangeWrite, core.KindTransient, false},
		{"write rate limited", failureRangeWrite, core.KindRateLimited, false},
		{"write canceled", failureRangeWrite, core.KindCanceled, false},
		{"write range too large", failureRangeWrite, core.KindRangeTooLarge, true},
		{"write response too large", failureRangeWrite, core.KindResponseTooLarge, true},
		{"write not found", failureRangeWrite, core.KindNotFound, true},
		{"write unsupported", failureRangeWrite, core.KindUnsupported, true},
		{"write inconsistent", failureRangeWrite, core.KindInconsistent, true},
		{"write invalid request", failureRangeWrite, core.KindInvalidRequest, true},
		{"write fatal", failureRangeWrite, core.KindFatal, true},
		{"write unknown", failureRangeWrite, core.KindUnknown, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := core.Errorf(test.kind, "test", "failure")
			if got := engine.countsAgainstRange(test.source, err); got != test.count {
				t.Fatalf("countsAgainstRange = %v, want %v", got, test.count)
			}
		})
	}

	h.useTagFinality(t)
	mineTwoAddressLogs(h.chain, 3, 0xD8)
	h.chain.SetFinalized(3)
	first := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "t5-first")
	cancel, done := runToWait(t, first, h.clock, lease, testFilter)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	h.upstream.Fail(testkit.MethodLogs, core.Errorf(core.KindUnknown, "test.logs", "refused"), 2)
	lease = h.acquire(t, "t5-second")
	second := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.PoisonAttempts = 2
		config.HaltedRetryInterval = time.Second
		config.BackfillWorkers = 1
		config.BackfillSegment = 100
	})
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- second.Run(ctx, lease, filterWithSecondAddress()) }()
	defer stopRun(t, cancel, runDone)
	advanceClockUntil(t, h.clock, func() bool {
		var total, unfinished int
		err := h.pool.QueryRow(context.Background(), `SELECT count(*),
       count(*) FILTER (WHERE status <> 'complete')
FROM ingest_cursors WHERE chain_id = $1 AND kind = 'backfill'`, testChainID).Scan(&total, &unfinished)
		return err == nil && total > 0 && unfinished == 0
	}, "failed backfill to halt and recover")
	var chainStatus string
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM chain_state
WHERE chain_id = $1`, testChainID).Scan(&chainStatus); err != nil {
		t.Fatal(err)
	}
	if chainStatus == string(core.ChainHalted) {
		t.Fatal("a backfill failure halted the chain")
	}
	awaitBackfillsComplete(t, h)
	var historical int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND address = $2 AND block_number <= 3 AND canonical`,
		testChainID, secondTestAddress.Bytes()).Scan(&historical); err != nil {
		t.Fatal(err)
	}
	if historical != 3 {
		t.Fatalf("backfill after retry stored %d logs, want 3", historical)
	}

	t.Run("write failure halts only its stream and retries", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useTagFinality(t)
		mineTwoAddressLogs(h.chain, 2, 0xDA)
		h.chain.SetFinalized(2)
		setup := h.newEngine(t, databaseSink{}, nil)
		lease := h.acquire(t, "t5-write-setup")
		cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
		stopRun(t, cancel, done)
		if err := h.leases.Release(context.Background(), lease); err != nil {
			t.Fatal(err)
		}

		sink := &failingBackfillSink{failed: make(chan struct{}, 2)}
		sink.remaining.Store(1)
		const stream = "backfill/t5/write-failure"
		insertTestBackfill(t, h, stream, core.LogFilter{
			Addresses: []core.Address{secondTestAddress}, Topic0: []core.Hash{testTopic},
		}.Normalize(), 1, 2)
		engine := h.newEngine(t, sink, func(config *Config) {
			config.BackfillWorkers = 1
			config.PoisonAttempts = 1
			config.HaltedRetryInterval = time.Second
		})
		lease = h.acquire(t, "t5-write-run")
		cursor, err := engine.readBackfill(context.Background(), stream)
		if err != nil {
			t.Fatal(err)
		}
		if err := engine.runBackfillStream(context.Background(), lease, cursor); err != nil {
			t.Fatal(err)
		}
		var next uint64
		if err := h.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&next); err != nil {
			t.Fatal(err)
		}
		if next != 1 {
			t.Fatalf("failed write moved backfill cursor to %d", next)
		}
		awaitBackfillCursor(t, h, stream, 1, "halted")
		var chainStatus core.ChainStatus
		if err := h.pool.QueryRow(context.Background(), `SELECT status FROM chain_state
WHERE chain_id = $1`, testChainID).Scan(&chainStatus); err != nil {
			cancel()
			t.Fatal(err)
		}
		if chainStatus == core.ChainHalted {
			t.Fatal("backfill write failure halted the live chain")
		}
		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- engine.Run(ctx, lease, testFilter) }()
		advanceClockUntil(t, h.clock, func() bool {
			var status string
			err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&status)
			return err == nil && status == "complete"
		}, "halted backfill write to recover")
		awaitBackfillsComplete(t, h)
		cancel()
		stopRun(t, func() {}, runDone)
	})

	t.Run("restart continues at the committed cursor", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useTagFinality(t)
		mineTwoAddressLogs(h.chain, 4, 0xDB)
		h.chain.SetFinalized(4)
		setup := h.newEngine(t, databaseSink{}, nil)
		lease := h.acquire(t, "t5-restart-setup")
		cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
		stopRun(t, cancel, done)
		if err := h.leases.Release(context.Background(), lease); err != nil {
			t.Fatal(err)
		}

		gated := &afterFirstBackfillGate{ChainClient: h.upstream, started: make(chan core.BlockRange, 1)}
		first := h.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: gated}, func(config *Config) {
			config.BackfillWorkers = 1
			config.InitialSpan = 1
			config.MaxSpan = 1
		})
		lease = h.acquire(t, "t5-restart-first")
		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- first.Run(ctx, lease, filterWithSecondAddress()) }()
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		select {
		case blocked := <-gated.started:
			if blocked.From != 2 {
				waitCancel()
				cancel()
				t.Fatalf("blocked restart range = %s, want range beginning at 2", blocked)
			}
		case <-waitCtx.Done():
			waitCancel()
			cancel()
			t.Fatal("second backfill range did not start")
		}
		waitCancel()
		var stream string
		if err := h.pool.QueryRow(context.Background(), `SELECT stream FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill'`, testChainID).Scan(&stream); err != nil {
			cancel()
			t.Fatal(err)
		}
		awaitBackfillCursor(t, h, stream, 2, "active")
		cancel()
		stopRun(t, func() {}, runDone)
		if err := h.leases.Release(context.Background(), lease); err != nil {
			t.Fatal(err)
		}

		lease = h.acquire(t, "t5-restart-second")
		second := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.BackfillWorkers = 1
			config.InitialSpan = 1
			config.MaxSpan = 1
		})
		cancel, done = runToWait(t, second, h.clock, lease, filterWithSecondAddress())
		defer stopRun(t, cancel, done)
		awaitBackfillsComplete(t, h)
		var ranges []core.BlockRange
		for _, change := range readChanges(t, h.pool, 0) {
			if change.Batch != nil && change.Batch.Source == core.SourceBackfill {
				ranges = append(ranges, change.Batch.Range)
			}
		}
		wantRanges := []core.BlockRange{{From: 1, To: 1}, {From: 2, To: 2}, {From: 3, To: 3}, {From: 4, To: 4}}
		if !slices.Equal(ranges, wantRanges) {
			t.Fatalf("backfill ranges across restart = %v, want %v", ranges, wantRanges)
		}
	})

	t.Run("halted stream releases the only worker", func(t *testing.T) {
		h := newEngineHarness(t)
		h.useTagFinality(t)
		mineTwoAddressLogs(h.chain, 2, 0xDC)
		h.chain.SetFinalized(2)
		setup := h.newEngine(t, databaseSink{}, nil)
		lease := h.acquire(t, "t5-release-setup")
		cancel, done := runToWait(t, setup, h.clock, lease, testFilter)
		stopRun(t, cancel, done)
		if err := h.leases.Release(context.Background(), lease); err != nil {
			t.Fatal(err)
		}
		insertTestBackfill(t, h, "backfill/t5/older", core.LogFilter{
			Addresses: []core.Address{secondTestAddress}, Topic0: []core.Hash{testTopic},
		}, 1, 1)
		insertTestBackfill(t, h, "backfill/t5/newer", core.LogFilter{
			Addresses: []core.Address{secondTestAddress}, Topic0: []core.Hash{testTopic},
		}, 2, 2)
		h.upstream.Fail(testkit.MethodLogs, core.Errorf(core.KindUnknown, "test.logs", "refused"), 2)
		engine := h.newEngine(t, databaseSink{}, func(config *Config) {
			config.BackfillWorkers = 1
			config.PoisonAttempts = 2
			config.HaltedRetryInterval = time.Hour
		})
		lease = h.acquire(t, "t5-release-run")
		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- engine.Run(ctx, lease, testFilter) }()
		advanceClockUntil(t, h.clock, func() bool {
			var newerStatus, olderStatus string
			err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'backfill/t5/newer'`, testChainID).Scan(&newerStatus)
			if err != nil {
				return false
			}
			err = h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'backfill/t5/older'`, testChainID).Scan(&olderStatus)
			return err == nil && newerStatus == "halted" && olderStatus == "complete"
		}, "halted stream to release the only worker")
		awaitBackfillCursor(t, h, "backfill/t5/newer", 2, "halted")
		awaitBackfillCursor(t, h, "backfill/t5/older", 2, "complete")
		cancel()
		stopRun(t, func() {}, runDone)
	})
}

func TestT6BackfillFenceAndRunJoin(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineTwoAddressLogs(h.chain, 2, 0xD9)
	h.chain.SetFinalized(2)
	first := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "t6-first")
	cancel, done := runToWait(t, first, h.clock, lease, testFilter)
	stopRun(t, cancel, done)

	gated := &rangeGateClient{
		ChainClient: h.upstream,
		through:     2,
		started:     make(chan core.BlockRange, 2),
		release:     make(chan struct{}),
	}
	oldRun := h.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: gated}, func(config *Config) {
		config.BackfillWorkers = 1
		config.BackfillSegment = 100
	})
	oldCtx, oldCancel := context.WithCancel(context.Background())
	oldDone := make(chan error, 1)
	go func() { oldDone <- oldRun.Run(oldCtx, lease, filterWithSecondAddress()) }()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	select {
	case <-gated.started:
	case <-waitCtx.Done():
		waitCancel()
		t.Fatal("old backfill read did not start")
	}
	waitCancel()
	oldCancel()
	joinCtx, joinCancel := context.WithTimeout(context.Background(), 10*time.Second)
	select {
	case err := <-oldDone:
		if !errors.Is(err, context.Canceled) {
			joinCancel()
			t.Fatalf("old run error = %v", err)
		}
	case <-joinCtx.Done():
		joinCancel()
		t.Fatal("old run did not join its backfill worker")
	}
	joinCancel()
	close(gated.release)

	var third core.Address
	third[19] = 0xA3
	newFilter := core.LogFilter{
		Addresses: []core.Address{testAddress, secondTestAddress, third},
		Topic0:    []core.Hash{testTopic},
	}.Normalize()
	newRun := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.BackfillWorkers = 1
		config.BackfillSegment = 100
	})
	cancel, done = runToWait(t, newRun, h.clock, lease, newFilter)
	defer stopRun(t, cancel, done)
	awaitBackfillsComplete(t, h)
	var secondLogs int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND address = $2 AND canonical`, testChainID, secondTestAddress.Bytes()).Scan(&secondLogs); err != nil {
		t.Fatal(err)
	}
	if secondLogs != 2 {
		t.Fatalf("joined replacement run stored %d second-address logs, want 2", secondLogs)
	}

	t.Run("lease takeover while a backfill write is in flight", func(t *testing.T) {
		stale := prepareBackfillStreamChain(t, 2)
		filter := core.LogFilter{
			Addresses: []core.Address{secondTestAddress}, Topic0: []core.Hash{testTopic},
		}.Normalize()
		const stream = "backfill/t6/stale-write"
		insertTestBackfill(t, stale, stream, filter, 1, 2)
		gate := &rangeGateClient{
			ChainClient: stale.upstream,
			through:     2,
			started:     make(chan core.BlockRange, 1),
			release:     make(chan struct{}),
		}
		engine := stale.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: gate}, func(config *Config) {
			config.BackfillWorkers = 1
		})
		staleLease := stale.acquire(t, "t6-stale-write")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		runDone := make(chan error, 1)
		go func() { runDone <- engine.Run(ctx, staleLease, testFilter) }()
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		select {
		case <-gate.started:
		case <-waitCtx.Done():
			waitCancel()
			t.Fatal("stale worker did not finish its range read")
		}
		waitCancel()
		if err := store.InTx(context.Background(), stale.pool, func(tx pgx.Tx) error {
			return stale.leases.Revoke(context.Background(), tx, staleLease.Name, stale.clock.Now())
		}); err != nil {
			t.Fatal(err)
		}
		close(gate.release)
		waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
		defer waitCancel()
		select {
		case err := <-runDone:
			if !errors.Is(err, core.ErrFenced) {
				t.Fatalf("stale run write = %v, want fenced", err)
			}
		case <-waitCtx.Done():
			t.Fatal("stale worker did not fail its fence check")
		}
		var stored int
		var next uint64
		if err := stale.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND address = $2 AND canonical`, testChainID, secondTestAddress.Bytes()).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		if err := stale.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&next); err != nil {
			t.Fatal(err)
		}
		if stored != 0 || next != 1 {
			t.Fatalf("stale worker stored/next = %d/%d, want 0/1", stored, next)
		}
	})
}

func TestT7BackfillModelTwentyFiveSeeds(t *testing.T) {
	for seed := 0; seed < 25; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			h := newEngineHarness(t)
			h.useTagFinality(t)
			mineTwoAddressLogs(h.chain, 3+seed%4, byte(0xC0+seed)) // #nosec G115 -- seed is 0..24.
			h.chain.SetFinalized(h.chain.Head().Number)
			engine := h.newEngine(t, netEffectSink{}, func(config *Config) {
				config.BackfillSegment = uint64(1 + seed%3) // #nosec G115 -- seed is 0..24.
				config.BackfillWorkers = 1 + seed%3
			})
			if _, err := h.pool.Exec(context.Background(), `CREATE TABLE ingest_test_net (
chain_id BIGINT NOT NULL,
block_number BIGINT NOT NULL,
block_hash BYTEA NOT NULL,
log_index INTEGER NOT NULL,
address BYTEA NOT NULL,
topics BYTEA[] NOT NULL,
data BYTEA NOT NULL,
PRIMARY KEY (chain_id, block_hash, log_index)
)`); err != nil {
				t.Fatal(err)
			}
			lease := h.acquire(t, fmt.Sprintf("t7-first-%d", seed))
			cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
			stopRun(t, cancel, done)
			if err := h.leases.Release(context.Background(), lease); err != nil {
				t.Fatal(err)
			}
			mineTwoAddressLogs(h.chain, 1, byte(0xE0+seed)) // #nosec G115 -- seed is 0..24.
			h.chain.SetFinalized(h.chain.Head().Number)
			lease = h.acquire(t, fmt.Sprintf("t7-second-%d", seed))
			segment := uint64(1 + seed%3) // #nosec G115 -- seed is 0..24.
			workers := 1 + seed%3
			if seed%5 == 0 {
				gated := &afterFirstBackfillGate{
					ChainClient: h.upstream, started: make(chan core.BlockRange, 1),
				}
				engine = h.newEngineUsing(t, netEffectSink{}, &oneClientPinner{client: gated}, func(config *Config) {
					config.BackfillSegment = segment
					config.BackfillWorkers = 1
					config.InitialSpan = 1
					config.MaxSpan = 1
				})
				ctx, stop := context.WithCancel(context.Background())
				runDone := make(chan error, 1)
				go func() { runDone <- engine.Run(ctx, lease, filterWithSecondAddress()) }()
				waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
				select {
				case <-gated.started:
				case <-waitCtx.Done():
					waitCancel()
					stop()
					t.Fatalf("seed %d did not reach its cancellation point", seed)
				}
				waitCancel()
				stop()
				stopRun(t, func() {}, runDone)
				if err := h.leases.Release(context.Background(), lease); err != nil {
					t.Fatal(err)
				}
				lease = h.acquire(t, fmt.Sprintf("t7-restart-%d", seed))
				engine = h.newEngine(t, netEffectSink{}, func(config *Config) {
					config.BackfillSegment = segment
					config.BackfillWorkers = workers
				})
			} else {
				var sink core.LogSink = netEffectSink{}
				var pinner core.Pinner = &oneClientPinner{client: h.upstream}
				if seed%2 == 0 {
					kind := core.KindTransient
					if seed%4 == 2 {
						kind = core.KindUnknown
					}
					client := &modelFailureClient{ChainClient: h.upstream, kind: kind}
					client.remaining.Store(1)
					pinner = &oneClientPinner{client: client}
				} else {
					kind := core.KindRateLimited
					if seed%4 == 3 {
						kind = core.KindInvalidRequest
					}
					failing := &modelFailureSink{kind: kind}
					failing.remaining.Store(1)
					sink = failing
				}
				engine = h.newEngineUsing(t, sink, pinner, func(config *Config) {
					config.BackfillSegment = segment
					config.BackfillWorkers = workers
					config.PoisonAttempts = 3
				})
			}
			ctx, stop := context.WithCancel(context.Background())
			runDone := make(chan error, 1)
			go func() { runDone <- engine.Run(ctx, lease, filterWithSecondAddress()) }()
			advanceClockUntil(t, h.clock, func() bool {
				var unfinished int
				var next uint64
				err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND status <> 'complete'`, testChainID).Scan(&unfinished)
				if err != nil || unfinished != 0 {
					return false
				}
				err = h.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&next)
				return err == nil && next == h.chain.Head().Number+1
			}, fmt.Sprintf("seed %d ingestion to finish", seed))
			stop()
			stopRun(t, func() {}, runDone)

			if seed%6 == 1 {
				haltOperatorStream(t, h, "live", "finality_violation")
				rewindTo := h.chain.Head().Number - 2
				if err := resumeChainForTest(t, h, &rewindTo, h.upstream, netEffectSink{}); err != nil {
					t.Fatalf("seed %d rewind: %v", seed, err)
				}
				lease = h.acquire(t, fmt.Sprintf("t7-rewind-%d", seed))
				engine = h.newEngine(t, netEffectSink{}, func(config *Config) {
					config.BackfillSegment = segment
					config.BackfillWorkers = workers
				})
				cancel, done = runToWait(t, engine, h.clock, lease, filterWithSecondAddress())
				awaitBackfillsComplete(t, h)
				stopRun(t, cancel, done)
			}

			want := modelLogRows(h.chain.CanonicalLogs(
				filterWithSecondAddress(), 1, h.chain.Head().Number,
			))
			raw := queryModelLogRows(t, h, `SELECT chain_id, block_number, block_hash,
log_index, address, topics, data FROM raw_logs
WHERE chain_id = $1 AND canonical
ORDER BY block_number, block_hash, log_index`, testChainID)
			net := queryModelLogRows(t, h, `SELECT chain_id, block_number, block_hash,
log_index, address, topics, data FROM ingest_test_net
ORDER BY block_number, block_hash, log_index`)
			assertModelLogRows(t, seed, "raw canonical", raw, want)
			assertModelLogRows(t, seed, "sink", net, want)
		})
	}
}

func assertModelLogRows(t *testing.T, seed int, label string, got, want []modelLogRow) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("seed %d %s row count = %d, want %d", seed, label, len(got), len(want))
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("seed %d %s row %d = %#v, want %#v", seed, label, index, got[index], want[index])
		}
	}
}

type modelLogRow struct {
	chainID     core.ChainID
	blockNumber uint64
	blockHash   core.Hash
	logIndex    uint32
	address     core.Address
	topics      string
	data        string
}

func modelLogRows(logs []core.Log) []modelLogRow {
	rows := make([]modelLogRow, 0, len(logs))
	for _, log := range logs {
		var topics []byte
		for _, topic := range log.Topics {
			topics = append(topics, topic[:]...)
		}
		rows = append(rows, modelLogRow{
			chainID:     log.ChainID,
			blockNumber: log.BlockNumber,
			blockHash:   log.BlockHash,
			logIndex:    log.LogIndex,
			address:     log.Address,
			topics:      string(topics),
			data:        string(log.Data),
		})
	}
	return rows
}

func queryModelLogRows(t *testing.T, h *engineHarness, query string, args ...any) []modelLogRow {
	t.Helper()
	rows, err := h.pool.Query(context.Background(), query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	result := make([]modelLogRow, 0)
	for rows.Next() {
		var chainID, blockNumber int64
		var logIndex int32
		var blockHashBytes, addressBytes, data []byte
		var topicsBytes [][]byte
		if err := rows.Scan(
			&chainID, &blockNumber, &blockHashBytes, &logIndex, &addressBytes, &topicsBytes, &data,
		); err != nil {
			t.Fatal(err)
		}
		blockHash, err := core.HashFromBytes(blockHashBytes)
		if err != nil {
			t.Fatal(err)
		}
		address, err := core.AddressFromBytes(addressBytes)
		if err != nil {
			t.Fatal(err)
		}
		var topics []byte
		for _, topic := range topicsBytes {
			topics = append(topics, topic...)
		}
		result = append(result, modelLogRow{
			chainID:     core.ChainID(chainID), // #nosec G115 -- the seeded chain ID is positive.
			blockNumber: uint64(blockNumber),   // #nosec G115 -- schema check guarantees non-negative block numbers.
			blockHash:   blockHash,
			logIndex:    uint32(logIndex), // #nosec G115 -- schema check guarantees non-negative log indexes.
			address:     address,
			topics:      string(topics),
			data:        string(data),
		})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestT11RunGaugesAreRemovedAndCountersRemain(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 1, 0xFA)
	h.chain.SetFinalized(1)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "t11-first")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	for _, name := range []string{
		"sentinel_ingest_next_block",
		"sentinel_ingest_lag_blocks",
		"sentinel_ingest_lag_seconds",
		"sentinel_ingest_range_span_blocks",
		"sentinel_ingest_backfill_blocks_remaining",
	} {
		if !metricHasChain(t, h.registry, name) {
			t.Fatalf("running engine has no %s sample", name)
		}
	}
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		"sentinel_ingest_next_block",
		"sentinel_ingest_lag_blocks",
		"sentinel_ingest_lag_seconds",
		"sentinel_ingest_range_span_blocks",
		"sentinel_ingest_backfill_blocks_remaining",
	} {
		if metricHasChain(t, h.registry, name) {
			t.Fatalf("ended engine retained %s sample", name)
		}
	}
	if !metricHasChain(t, h.registry, "sentinel_ingest_batches_total") {
		t.Fatal("ended engine removed ingestion counter samples")
	}

	lease = h.acquire(t, "t11-second")
	engine = h.newEngine(t, databaseSink{}, nil)
	cancel, done = runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	if !metricHasChain(t, h.registry, "sentinel_ingest_next_block") {
		t.Fatal("new engine run did not restore gauge samples")
	}
}

func metricHasChain(t *testing.T, registry *prometheus.Registry, name string) bool {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "chain" && label.GetValue() == "ingest-test" {
					return true
				}
			}
		}
	}
	return false
}
