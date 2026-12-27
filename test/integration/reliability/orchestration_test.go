//go:build integration

package reliability_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit/rpcserver"
	"github.com/paulgs9988/ccip-sentinel/test/integration/harness"
)

type databaseBlocker struct {
	tx   pgx.Tx
	once sync.Once
}

func blockRawLogWrites(t *testing.T, h *harness.Harness) (*databaseBlocker, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	tx, err := h.DB.Begin(ctx)
	if err != nil {
		t.Fatalf("begin raw-log blocker: %v", err)
	}
	blocker := &databaseBlocker{tx: tx}
	t.Cleanup(func() { blocker.release() })
	if _, err := tx.Exec(ctx, `LOCK TABLE raw_logs IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		blocker.release()
		t.Fatalf("lock raw_logs: %v", err)
	}
	var pid int
	if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		blocker.release()
		t.Fatalf("read blocker backend pid: %v", err)
	}
	return blocker, pid
}

func lockLeaseForShare(t *testing.T, h *harness.Harness, name string) (*databaseBlocker, leaseRecord) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	tx, err := h.DB.Begin(ctx)
	if err != nil {
		t.Fatalf("begin lease blocker: %v", err)
	}
	blocker := &databaseBlocker{tx: tx}
	t.Cleanup(func() { blocker.release() })
	var record leaseRecord
	if err := tx.QueryRow(ctx, `SELECT holder, fencing_token FROM leases WHERE name = $1 FOR SHARE`, name).
		Scan(&record.holder, &record.token); err != nil {
		blocker.release()
		t.Fatalf("lock lease %s for share: %v", name, err)
	}
	return blocker, record
}

func (b *databaseBlocker) release() {
	b.once.Do(func() { _ = b.tx.Rollback(context.Background()) })
}

func waitForRawLogTableLock(t *testing.T, h *harness.Harness, blockerPID int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	var count int
	var queryErr error
	for {
		queryErr = h.DB.QueryRow(ctx, `SELECT count(*)
FROM pg_locks l
JOIN pg_class c ON c.oid = l.relation
JOIN pg_stat_activity a ON a.pid = l.pid
WHERE l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND c.relname = 'raw_logs' AND NOT l.granted AND l.pid <> $1
  AND a.wait_event_type = 'Lock'`, blockerPID).Scan(&count)
		if queryErr == nil && count > 0 {
			return
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for service backend blocked on raw_logs: count=%d query=%v wait=%v", count, queryErr, err)
		}
	}
}

func waitForCursor(t *testing.T, h *harness.Harness, chain core.ChainID, accept func(uint64) bool) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	var next uint64
	var queryErr error
	for {
		queryErr = h.DB.QueryRow(ctx, `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'live'`, chain).Scan(&next)
		if queryErr == nil && accept(next) {
			return next
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for chain %d cursor: next=%d query=%v wait=%v", chain, next, queryErr, err)
		}
	}
}

func waitForLogRequest(t *testing.T, server *rpcserver.Server, accept func(logRange) bool) rpcserver.Request {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		for _, request := range server.Requests() {
			item, ok := requestLogRange(request)
			if ok && accept(item) {
				return request
			}
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for eth_getLogs request: %v; requests=%v", err, requestedLogRanges(server))
		}
	}
}

func mineWhileStoppedAndAssertResume(t *testing.T, h *harness.Harness, mine func()) {
	t.Helper()
	expected := map[core.ChainID]uint64{
		h.Source.ID:      storedNextOrZero(t, h, h.Source.ID),
		h.Destination.ID: storedNextOrZero(t, h, h.Destination.ID),
	}
	h.Source.RPC.Reset()
	h.Destination.RPC.Reset()
	mine()
	startAndReady(t, h)
	for _, chain := range []harness.ScriptedChain{h.Source, h.Destination} {
		request := waitForLogRequest(t, chain.RPC, func(logRange) bool { return true })
		item, ok := requestLogRange(request)
		if !ok {
			t.Fatalf("first %s log request is malformed: %s", chain.Name, request.Params)
		}
		if item.from != expected[chain.ID] {
			t.Fatalf("first %s log request starts at %d, want stored next_block %d", chain.Name, item.from, expected[chain.ID])
		}
	}
}

func storedNextOrZero(t *testing.T, h *harness.Harness, chain core.ChainID) uint64 {
	t.Helper()
	var next uint64
	err := h.DB.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'live'`, chain).Scan(&next)
	if err == nil {
		return next
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return 0
	}
	t.Fatalf("read stored next_block for chain %d: %v", chain, err)
	return 0
}

func assertRawLogIdentity(t *testing.T, h *harness.Harness, log core.Log, canonical bool) {
	t.Helper()
	var gotCount int
	var gotCanonical *bool
	if err := h.DB.QueryRow(context.Background(), `SELECT count(*), bool_and(canonical)
FROM raw_logs WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
		log.ChainID, log.BlockHash[:], log.LogIndex).Scan(&gotCount, &gotCanonical); err != nil {
		t.Fatalf("query raw log identity: %v", err)
	}
	if gotCount != 1 || gotCanonical == nil || *gotCanonical != canonical {
		t.Fatalf("raw log %d/%s/%d = count %d canonical %v, want count %d canonical %t",
			log.ChainID, log.BlockHash, log.LogIndex, gotCount, gotCanonical, 1, canonical)
	}
}

func assertRawLogAbsent(t *testing.T, h *harness.Harness, log core.Log) {
	t.Helper()
	var count int
	if err := h.DB.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
		log.ChainID, log.BlockHash[:], log.LogIndex).Scan(&count); err != nil {
		t.Fatalf("query absent raw log: %v", err)
	}
	if count != 0 {
		t.Fatalf("abandoned-fork raw log %d/%s/%d count = %d, want 0",
			log.ChainID, log.BlockHash, log.LogIndex, count)
	}
}

func rawLogState(ctx context.Context, h *harness.Harness, log core.Log) (int, *bool, error) {
	var count int
	var canonical *bool
	err := h.DB.QueryRow(ctx, `SELECT count(*), bool_and(canonical) FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
		log.ChainID, log.BlockHash[:], log.LogIndex).Scan(&count, &canonical)
	return count, canonical, err
}

func cursorValue(ctx context.Context, h *harness.Harness, chain core.ChainID) (uint64, error) {
	var next uint64
	err := h.DB.QueryRow(ctx, `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'live'`, chain).Scan(&next)
	return next, err
}

func assertChainNotHalted(t *testing.T, h *harness.Harness, chain core.ChainID) {
	t.Helper()
	var status, haltKind string
	if err := h.DB.QueryRow(context.Background(), `SELECT status, COALESCE(halt_kind, '')
FROM ingest_cursors WHERE chain_id = $1 AND kind = 'live'`, chain).Scan(&status, &haltKind); err != nil {
		t.Fatalf("read chain %d halt status: %v", chain, err)
	}
	if status == "halted" || haltKind != "" {
		t.Fatalf("chain %d is halted: status=%s kind=%s", chain, status, haltKind)
	}
}

func waitForRawLogCanonical(t *testing.T, h *harness.Harness, log core.Log, canonical bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		var count int
		var gotCanonical *bool
		queryErr := h.DB.QueryRow(ctx, `SELECT count(*), bool_and(canonical)
FROM raw_logs WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
			log.ChainID, log.BlockHash[:], log.LogIndex).Scan(&count, &gotCanonical)
		if queryErr == nil && count == 1 && gotCanonical != nil && *gotCanonical == canonical {
			return
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for raw log %d/%s/%d canonical=%t: count=%d canonical=%v query=%v wait=%v",
				log.ChainID, log.BlockHash, log.LogIndex, canonical, count, gotCanonical, queryErr, err)
		}
	}
}

func waitForRawLogCanonicalOrRangeHalt(t *testing.T, h *harness.Harness, log core.Log) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		var count int
		var canonical *bool
		logErr := h.DB.QueryRow(ctx, `SELECT count(*), bool_and(canonical)
FROM raw_logs WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
			log.ChainID, log.BlockHash[:], log.LogIndex).Scan(&count, &canonical)
		if logErr == nil && count == 1 && canonical != nil && *canonical {
			return
		}
		var status, haltKind string
		cursorErr := h.DB.QueryRow(ctx, `SELECT status, COALESCE(halt_kind, '') FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'live'`, log.ChainID).Scan(&status, &haltKind)
		if cursorErr == nil && status == "halted" && haltKind == "range_failed" {
			return
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for restored raw log or range halt: count=%d canonical=%v log_query=%v status=%s halt=%s cursor_query=%v wait=%v",
				count, canonical, logErr, status, haltKind, cursorErr, err)
		}
	}
}

func requireOneLeaseRowPerChain(t *testing.T, h *harness.Harness) map[string]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		rows, err := h.DB.Query(ctx, `SELECT name, holder FROM leases
WHERE name IN ('ingest/71001', 'ingest/71002') ORDER BY name`)
		if err != nil {
			t.Fatalf("query ingest leases: %v", err)
		}
		holders := make(map[string]string)
		for rows.Next() {
			var name, holder string
			if err := rows.Scan(&name, &holder); err != nil {
				rows.Close()
				t.Fatalf("scan ingest lease: %v", err)
			}
			if _, exists := holders[name]; exists {
				rows.Close()
				t.Fatalf("chain lease %s has more than one holder row", name)
			}
			holders[name] = holder
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			t.Fatalf("iterate ingest leases: %v", rowsErr)
		}
		if len(holders) == 2 {
			return holders
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for both ingest lease rows: last=%v wait=%v", holders, err)
		}
	}
}
