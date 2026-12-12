package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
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

func prepareReconciliation(
	t *testing.T,
	blocks, finalized uint64,
	sink core.LogSink,
	pinner func(*engineHarness) *testkit.Pinner,
) preparedReconciliation {
	t.Helper()
	h := newEngineHarness(t)
	mineLogs(h.chain, int(blocks), 0xD0) // #nosec G115 -- test cases use small fixture ranges.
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
		wantTo    uint64
	}{
		{name: "span", blocks: 6, finalized: 6, span: 2, next: 7, wantTo: 2},
		{name: "finalized", blocks: 6, finalized: 3, span: 6, next: 7, wantTo: 3},
		{name: "live cursor", blocks: 6, finalized: 6, span: 6, next: 4, wantTo: 3},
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
	if calls := countMethodCalls(other.Calls(), testkit.MethodLogs); calls != 0 {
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
	if runs != 1 || countMethodCalls(other.Calls(), testkit.MethodLogs) != 1 {
		t.Fatalf("reconciliation after interval runs/reads = %d/%d, want 1/1",
			runs, countMethodCalls(other.Calls(), testkit.MethodLogs))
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

func countMethodCalls(calls []testkit.Call, method testkit.Method) int {
	count := 0
	for _, call := range calls {
		if call.Method == method {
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
		{name: "block hash", damages: []storeDamage{damageHash}},
		{name: "combined", damages: []storeDamage{
			damageMissing, damageExtra, damageContent, damageHash,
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

func TestReconciliationSeededModel(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, honestPair)
	random := rand.New(rand.NewPCG(0xC0FFEE, 0x51A7)) //nolint:gosec // Deterministic property cases.
	for iteration := range 20 {
		if _, err := prepared.h.pool.Exec(context.Background(), `UPDATE chain_state
SET verified_number = NULL WHERE chain_id = $1`, testChainID); err != nil {
			t.Fatal(err)
		}
		damages := make([]storeDamage, 0, 3)
		if random.Uint64N(2) == 0 {
			damages = append(damages, damageMissing)
		}
		if random.Uint64N(2) == 0 {
			damages = append(damages, damageExtra)
		}
		if random.Uint64N(2) == 0 {
			damages = append(damages, damageContent)
		}
		if len(damages) == 0 {
			damages = append(damages, damageContent)
		}
		corruptReconciliationData(t, prepared, damages...)
		runReconciliationPass(t, prepared, 4)
		assertCanonicalLogsEqualChain(t, prepared)
		var verified uint64
		if err := prepared.h.pool.QueryRow(context.Background(), `SELECT verified_number
FROM chain_state WHERE chain_id = $1`, testChainID).Scan(&verified); err != nil {
			t.Fatal(err)
		}
		if verified != 4 {
			t.Fatalf("iteration %d verified = %d, want 4", iteration, verified)
		}
	}
}

func TestReconciliationSingleProviderConfirmsRepair(t *testing.T) {
	prepared := prepareReconciliation(t, 4, 4, databaseSink{}, func(h *engineHarness) *testkit.Pinner {
		return testkit.NewPinner(h.upstream)
	})
	corruptReconciliationData(t, prepared, damageContent)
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
		damageMissing, damageExtra, damageContent, damageHash,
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
	runReconciliationPass(t, prepared, 4)
	var outcome string
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT outcome
FROM reconciliation_runs ORDER BY id DESC LIMIT 1`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if outcome != string(reconciliationMatch) {
		t.Fatalf("out-of-filter log produced outcome %s", outcome)
	}
	var canonical bool
	if err := prepared.h.pool.QueryRow(context.Background(), `SELECT canonical FROM raw_logs
WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
		testChainID, log.BlockHash.Bytes(), log.LogIndex).Scan(&canonical); err != nil {
		t.Fatal(err)
	}
	if !canonical {
		t.Fatal("out-of-filter log was marked non-canonical")
	}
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
