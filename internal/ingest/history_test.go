package ingest

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

func TestRequestHistoryCreatesFencedFinalizedStreams(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 5, 0xA9)
	h.chain.SetFinalized(5)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.Start = BlockStart(3)
		config.BackfillSegment = 2
		config.BackfillWorkers = 1
	})
	lease := h.acquire(t, "history-request")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	awaitLiveNext(t, h, 6)
	stopRun(t, cancel, done)

	if err := engine.RequestHistory(
		context.Background(), lease, core.BlockRange{From: 3, To: 4},
	); core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("request covered live history = %v, want invalid request", err)
	}
	if err := engine.RequestHistory(
		context.Background(), lease, core.BlockRange{From: 6, To: 6},
	); core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("request above finality = %v, want invalid request", err)
	}
	if err := engine.RequestHistory(
		context.Background(), lease, core.BlockRange{From: 1, To: 2},
	); err != nil {
		t.Fatal(err)
	}
	if err := engine.RequestHistory(
		context.Background(), lease, core.BlockRange{From: 2, To: 2},
	); core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("request overlapping scheduled history = %v, want invalid request", err)
	}

	cancel, done = runToWait(t, engine, h.clock, lease, testFilter)
	awaitBackfillsComplete(t, h)
	stopRun(t, cancel, done)
	var stored int
	var createdHeadTime, wantHeadTime any
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND canonical AND block_number BETWEEN 1 AND 2`, testChainID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != 2 {
		t.Fatalf("operator history stored %d logs, want 2", stored)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT created_head_time FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill'`, testChainID).Scan(&createdHeadTime); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT head_time FROM chain_state
WHERE chain_id = $1`, testChainID).Scan(&wantHeadTime); err != nil {
		t.Fatal(err)
	}
	if createdHeadTime != wantHeadTime {
		t.Fatalf("history created head time = %v, want %v", createdHeadTime, wantHeadTime)
	}

	// Coverage recorded under an older filter does not cover the same range
	// for the current filter.
	cancel, done = runToWait(t, engine, h.clock, lease, filterWithSecondAddress())
	awaitBackfillsComplete(t, h)
	stopRun(t, cancel, done)
	if err := engine.RequestHistory(
		context.Background(), lease, core.BlockRange{From: 1, To: 2},
	); err != nil {
		t.Fatalf("request under a different current filter: %v", err)
	}
	var historicalFilters int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(DISTINCT filter_hash)
FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND from_block = 1 AND to_block = 2`,
		testChainID).Scan(&historicalFilters); err != nil {
		t.Fatal(err)
	}
	if historicalFilters != 2 {
		t.Fatalf("history range filter fingerprints = %d, want 2", historicalFilters)
	}

	if err := store.InTx(context.Background(), h.pool, func(tx pgx.Tx) error {
		return h.leases.Revoke(
			context.Background(), tx, "ingest/"+testChainID.String(), h.clock.Now(),
		)
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.RequestHistory(
		context.Background(), lease, core.BlockRange{From: 0, To: 0},
	); !errors.Is(err, core.ErrFenced) {
		t.Fatalf("history request after revocation = %v, want fenced", err)
	}
}
