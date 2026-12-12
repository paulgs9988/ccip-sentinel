package lifecycle

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type recordingIncidents struct{}

func (recordingIncidents) Open(context.Context, pgx.Tx, core.Incident) (int64, bool, error) {
	return 1, true, nil
}

type capturedIncidents struct {
	mu       sync.Mutex
	opened   []core.Incident
	resolved int
}

func (c *capturedIncidents) Open(_ context.Context, _ pgx.Tx, incident core.Incident) (int64, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opened = append(c.opened, incident)
	return 1, true, nil
}

func (c *capturedIncidents) Resolve(context.Context, pgx.Tx, core.IncidentKind, string, core.IncidentResolution, time.Time) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resolved++
	return true, nil
}

func (recordingIncidents) Resolve(context.Context, pgx.Tx, core.IncidentKind, string, core.IncidentResolution, time.Time) (bool, error) {
	return true, nil
}

func TestProjectStoresSendAndExecutionAndIsIdempotent(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 1, Selector: 101, Name: "source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 2, Selector: 202, Name: "dest"})
	cfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(1), OffRamp: testAddress(2)}
	history, err := synth.GenerateHistory(7, synth.HistoryConfig{Config: cfg, Version: core.Version20, IncludeSuccess: true})
	if err != nil {
		t.Fatal(err)
	}
	history.Send.Log.BlockTime = time.Date(2025, 12, 31, 23, 59, 0, 0, time.UTC)
	for i := range history.Executions {
		history.Executions[i].Log.BlockTime = history.Send.Log.BlockTime.Add(time.Duration(i+1) * time.Minute)
	}
	projector, err := New(Config{}, []Chain{
		{ID: source.ChainID, Selector: source.Selector, Name: source.Name},
		{ID: dest.ChainID, Selector: dest.Selector, Name: dest.Name},
	}, pool, recordingIncidents{}, core.SystemClock{}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, item := range []struct {
		chain core.ChainID
		log   core.Log
	}{{source.ChainID, history.Send.Log}, {dest.ChainID, history.Executions[0].Log}} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		change := core.Change{ChainID: item.chain, At: at,
			Batch: &core.LogBatch{ChainID: item.chain, Logs: []core.Log{item.log}, Source: core.SourceLive}}
		if err := projector.Project(ctx, tx, change); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		at = at.Add(time.Second)
	}
	var state core.MessageState
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT state, attempts FROM messages`).Scan(&state, &attempts); err != nil {
		t.Fatal(err)
	}
	if state != core.StateExecuted || attempts != 1 {
		t.Fatalf("summary = (%s, %d), want (executed, 1)", state, attempts)
	}

	var before time.Time
	if err := pool.QueryRow(ctx, `SELECT updated_at FROM messages`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	change := core.Change{ChainID: dest.ChainID, At: at,
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{history.Executions[0].Log}, Source: core.SourceLive}}
	if err := projector.Project(ctx, tx, change); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var after time.Time
	if err := pool.QueryRow(ctx, `SELECT updated_at FROM messages`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if !after.Equal(before) {
		t.Fatalf("repeated change moved updated_at from %s to %s", before, after)
	}
}

func TestProjectRecordsFinalityAndWitnessedReadinessAtAdvance(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 11, Selector: 111, Name: "source-facts"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 12, Selector: 222, Name: "dest-facts"})
	history, err := synth.GenerateHistory(17, synth.HistoryConfig{Config: synth.Config{
		SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(11), OffRamp: testAddress(12),
	}, Version: core.Version16})
	if err != nil {
		t.Fatal(err)
	}
	blockTime := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	history.Send.Log.BlockNumber = 10
	history.Send.Log.BlockTime = blockTime
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	at := blockTime.Add(time.Minute)
	change := core.Change{ChainID: source.ChainID, At: at,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive},
		Advance: &core.ChainAdvance{ChainID: source.ChainID, ObservedAt: at,
			Head: core.BlockRef{Number: 12, Hash: foldHash(12)}, HeadTime: blockTime.Add(2 * time.Minute),
			Finalized:          core.BlockRef{Number: 10, Hash: foldHash(10)},
			PreviousHead:       core.BlockRef{Number: 11, Hash: foldHash(11)},
			PreviousFinalized:  core.BlockRef{Number: 9, Hash: foldHash(9)},
			PreviousObservedAt: at.Add(-10 * time.Second)},
	}
	projectChange(t, pool, projector, change)
	var final, ready, witnessed bool
	var readyBy string
	var readyBlock int64
	var readyHead, readyObserved time.Time
	if err := pool.QueryRow(context.Background(), `
SELECT final, ready, ready_by, ready_block_number, ready_head_time, ready_observed_at, ready_witnessed
FROM message_sends`).Scan(&final, &ready, &readyBy, &readyBlock, &readyHead, &readyObserved, &witnessed); err != nil {
		t.Fatal(err)
	}
	if !final || !ready || readyBy != "finalized" || readyBlock != 10 || !readyHead.Equal(change.Advance.HeadTime) ||
		!readyObserved.Equal(at) || !witnessed {
		t.Fatalf("facts = final=%v ready=%v by=%s block=%d head=%s observed=%s witnessed=%v",
			final, ready, readyBy, readyBlock, readyHead, readyObserved, witnessed)
	}
}

func TestProjectBatchFinalityAdvanceLeftoversAndRestoredRowsStartFresh(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 13, Selector: 133, Name: "source-boundaries"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 14, Selector: 144, Name: "dest-boundaries"})
	cfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(13), OffRamp: testAddress(14)}
	first, err := synth.GenerateHistory(130, synth.HistoryConfig{Config: cfg, Version: core.Version16})
	if err != nil {
		t.Fatal(err)
	}
	second, err := synth.GenerateHistory(131, synth.HistoryConfig{Config: cfg, Version: core.Version16})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC)
	first.Send.Log.BlockNumber, first.Send.Log.LogIndex, first.Send.Log.BlockTime = 10, 0, base
	second.Send.Log.BlockNumber, second.Send.Log.LogIndex, second.Send.Log.BlockTime = 11, 1, base.Add(time.Second)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{AdvanceBatch: 1})
	at := base.Add(time.Minute)
	advance := core.ChainAdvance{ChainID: source.ChainID, ObservedAt: at,
		Head: core.BlockRef{Number: 12, Hash: foldHash(12)}, HeadTime: base.Add(time.Minute),
		Finalized:         core.BlockRef{Number: 11, Hash: foldHash(11)},
		PreviousHead:      core.BlockRef{Number: 11, Hash: foldHash(11)},
		PreviousFinalized: core.BlockRef{Number: 9, Hash: foldHash(9)}, PreviousObservedAt: at.Add(-30 * time.Second)}
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: at,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{first.Send.Log, second.Send.Log}, Source: core.SourceLive}, Advance: &advance})
	var ready int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM message_sends WHERE ready`).Scan(&ready); err != nil {
		t.Fatal(err)
	}
	if ready != 1 {
		t.Fatalf("ready after bounded advance = %d, want 1", ready)
	}
	next := advance
	next.ObservedAt, next.PreviousObservedAt = at.Add(time.Second), at
	next.PreviousHead, next.PreviousFinalized = advance.Head, advance.Finalized
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: at.Add(time.Second), Advance: &next})
	var witnessed []bool
	rows, err := pool.Query(context.Background(), `SELECT ready_witnessed FROM message_sends ORDER BY block_number`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var value bool
		if err := rows.Scan(&value); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		witnessed = append(witnessed, value)
	}
	rows.Close()
	if len(witnessed) != 2 || !witnessed[0] || witnessed[1] {
		t.Fatalf("witnessed facts = %v, want [true false]", witnessed)
	}
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: at.Add(2 * time.Second),
		Reverted: []core.BlockRef{{Number: first.Send.Log.BlockNumber, Hash: first.Send.Log.BlockHash}},
		Batch:    &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{first.Send.Log}, Source: core.SourceLive}})
	var final, restoredReady, restoredWitnessed bool
	if err := pool.QueryRow(context.Background(), `SELECT final, ready, ready_witnessed FROM message_sends WHERE block_hash=$1`, first.Send.Log.BlockHash.Bytes()).Scan(&final, &restoredReady, &restoredWitnessed); err != nil {
		t.Fatal(err)
	}
	if final || restoredReady || restoredWitnessed {
		t.Fatalf("restored facts = final %v ready %v witnessed %v", final, restoredReady, restoredWitnessed)
	}

	third, err := synth.GenerateHistory(132, synth.HistoryConfig{Config: cfg, Version: core.Version16})
	if err != nil {
		t.Fatal(err)
	}
	third.Send.Log.BlockNumber, third.Send.Log.LogIndex, third.Send.Log.BlockTime = 20, 2, base.Add(2*time.Second)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: at.Add(3 * time.Second),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{third.Send.Log}, Source: core.SourceBackfill,
			FinalizedKnown: true, FinalizedNumber: 20, HeadTime: base.Add(3 * time.Minute)}})
	if err := pool.QueryRow(context.Background(), `SELECT final, ready, ready_witnessed FROM message_sends WHERE block_hash=$1`, third.Send.Log.BlockHash.Bytes()).Scan(&final, &restoredReady, &restoredWitnessed); err != nil {
		t.Fatal(err)
	}
	if !final || !restoredReady || restoredWitnessed {
		t.Fatalf("batch-only facts = final %v ready %v witnessed %v", final, restoredReady, restoredWitnessed)
	}
}

func TestProjectReadinessConditionsAtBoundaryValues(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 15, Selector: 155, Name: "source-readiness"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 16, Selector: 166, Name: "dest-readiness"})
	cfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(15), OffRamp: testAddress(16)}
	finalized, err := synth.GenerateHistory(150, synth.HistoryConfig{Config: cfg, Version: core.Version16})
	if err != nil {
		t.Fatal(err)
	}
	safe := generatedFinalityHistory(t, cfg, core.RequestSafe, 151)
	depth := generatedFinalityHistory(t, cfg, core.RequestDepth, 200)
	depthValue := depth.Send.Event.(ccip.Send).RequestedFinality.Depth
	base := time.Date(2026, 2, 3, 0, 0, 0, 0, time.UTC)
	finalized.Send.Log.BlockNumber, finalized.Send.Log.LogIndex, finalized.Send.Log.BlockTime = 10, 0, base
	safe.Send.Log.BlockNumber, safe.Send.Log.LogIndex, safe.Send.Log.BlockTime = 20, 1, base.Add(time.Second)
	depth.Send.Log.BlockNumber, depth.Send.Log.LogIndex, depth.Send.Log.BlockTime = 30, 2, base.Add(2*time.Second)
	head := uint64(30) + uint64(depthValue)
	at := base.Add(time.Minute)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	currentSafe := core.BlockRef{Number: 20, Hash: foldHash(20)}
	previousSafe := core.BlockRef{Number: 19, Hash: foldHash(19)}
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: at,
		Batch: &core.LogBatch{ChainID: source.ChainID,
			Logs: []core.Log{finalized.Send.Log, safe.Send.Log, depth.Send.Log}, Source: core.SourceLive},
		Advance: &core.ChainAdvance{ChainID: source.ChainID, ObservedAt: at,
			Head: core.BlockRef{Number: head, Hash: foldHash(30)}, HeadTime: base.Add(2 * time.Minute), Safe: &currentSafe,
			Finalized:    core.BlockRef{Number: 10, Hash: foldHash(10)},
			PreviousHead: core.BlockRef{Number: head - 1, Hash: foldHash(29)}, PreviousSafe: &previousSafe,
			PreviousFinalized: core.BlockRef{Number: 9, Hash: foldHash(9)}, PreviousObservedAt: at.Add(-30 * time.Second)}})
	// #nosec G115 -- head is a small synthetic block number plus a uint16 depth.
	depthReadyBlock := int64(head)

	tests := []struct {
		name       string
		id         core.Hash
		readyBy    string
		readyBlock int64
		final      bool
	}{
		{name: "finalized", id: finalized.Send.Event.(ccip.Send).MessageID, readyBy: "finalized", readyBlock: 10, final: true},
		{name: "safe", id: safe.Send.Event.(ccip.Send).MessageID, readyBy: "safe", readyBlock: 20},
		{name: "depth", id: depth.Send.Event.(ccip.Send).MessageID, readyBy: "depth", readyBlock: depthReadyBlock},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var ready, final, witnessed bool
			var readyBy string
			var readyBlock int64
			if err := pool.QueryRow(context.Background(), `
SELECT ready, final, ready_by, ready_block_number, ready_witnessed
FROM message_sends WHERE message_id=$1`, test.id.Bytes()).Scan(&ready, &final, &readyBy, &readyBlock, &witnessed); err != nil {
				t.Fatal(err)
			}
			if !ready || final != test.final || readyBy != test.readyBy || readyBlock != test.readyBlock || !witnessed {
				t.Fatalf("ready=%v final=%v by=%s block=%d witnessed=%v", ready, final, readyBy, readyBlock, witnessed)
			}
		})
	}

	missingSafe := generatedFinalityHistory(t, cfg, core.RequestSafe, 300)
	missingSafe.Send.Log.BlockNumber, missingSafe.Send.Log.LogIndex, missingSafe.Send.Log.BlockTime = 40, 3, base.Add(3*time.Second)
	missingAt := at.Add(time.Minute)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: missingAt,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{missingSafe.Send.Log}, Source: core.SourceLive},
		Advance: &core.ChainAdvance{ChainID: source.ChainID, ObservedAt: missingAt,
			Head: core.BlockRef{Number: 42, Hash: foldHash(42)}, HeadTime: base.Add(3 * time.Minute),
			Finalized:         core.BlockRef{Number: 40, Hash: foldHash(40)},
			PreviousHead:      core.BlockRef{Number: 41, Hash: foldHash(41)},
			PreviousFinalized: core.BlockRef{Number: 39, Hash: foldHash(39)}, PreviousObservedAt: missingAt.Add(-time.Second)}})
	var readyBy string
	if err := pool.QueryRow(context.Background(), `SELECT ready_by FROM message_sends WHERE message_id=$1`,
		missingSafe.Send.Event.(ccip.Send).MessageID.Bytes()).Scan(&readyBy); err != nil {
		t.Fatal(err)
	}
	if readyBy != "finalized" {
		t.Fatalf("safe request without safe tag became ready by %s", readyBy)
	}
}

func TestProjectReorganizedSequenceRequiresFinality(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 17, Selector: 177, Name: "source-reorg-ready"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 18, Selector: 188, Name: "dest-reorg-ready"})
	cfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(17), OffRamp: testAddress(18)}
	history := generatedFinalityHistory(t, cfg, core.RequestSafe, 400)
	base := time.Date(2026, 2, 4, 0, 0, 0, 0, time.UTC)
	orphan := history.Send.Log
	orphan.BlockNumber, orphan.LogIndex, orphan.BlockTime, orphan.BlockHash = 50, 0, base, foldHash(50)
	restored := history.Send.Log
	restored.BlockNumber, restored.LogIndex, restored.BlockTime, restored.BlockHash = 51, 1, base.Add(time.Second), foldHash(51)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{orphan}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(2 * time.Minute),
		Reverted: []core.BlockRef{{Number: orphan.BlockNumber, Hash: orphan.BlockHash}}})
	safe := core.BlockRef{Number: 51, Hash: foldHash(61)}
	at := base.Add(3 * time.Minute)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: at,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{restored}, Source: core.SourceLive},
		Advance: &core.ChainAdvance{ChainID: source.ChainID, ObservedAt: at,
			Head: core.BlockRef{Number: 52, Hash: foldHash(52)}, HeadTime: base.Add(4 * time.Minute), Safe: &safe,
			Finalized:    core.BlockRef{Number: 50, Hash: foldHash(60)},
			PreviousHead: core.BlockRef{Number: 51, Hash: foldHash(51)}, PreviousSafe: &safe,
			PreviousFinalized: core.BlockRef{Number: 50, Hash: foldHash(60)}, PreviousObservedAt: at.Add(-time.Second)}})
	var ready bool
	var readyBy string
	if err := pool.QueryRow(context.Background(), `SELECT ready FROM message_sends WHERE canonical`).Scan(&ready); err != nil {
		t.Fatal(err)
	}
	if ready {
		t.Fatal("safe condition made a reorganized sequence ready before finality")
	}
	next := core.ChainAdvance{ChainID: source.ChainID, ObservedAt: at.Add(time.Second),
		Head: core.BlockRef{Number: 53, Hash: foldHash(53)}, HeadTime: base.Add(5 * time.Minute), Safe: &safe,
		Finalized:    core.BlockRef{Number: 51, Hash: foldHash(62)},
		PreviousHead: core.BlockRef{Number: 52, Hash: foldHash(52)}, PreviousSafe: &safe,
		PreviousFinalized: core.BlockRef{Number: 50, Hash: foldHash(60)}, PreviousObservedAt: at}
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: at.Add(time.Second), Advance: &next})
	var witnessed bool
	if err := pool.QueryRow(context.Background(), `SELECT ready, ready_by, ready_witnessed FROM message_sends WHERE canonical`).Scan(&ready, &readyBy, &witnessed); err != nil {
		t.Fatal(err)
	}
	if !ready || readyBy != "finalized" || !witnessed {
		t.Fatalf("final reorganized sequence ready=%v by=%s witnessed=%v", ready, readyBy, witnessed)
	}
}

func TestProjectAssociatesCommitRegardlessOfArrivalOrder(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 21, Selector: 211, Name: "source-commit"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 22, Selector: 222, Name: "dest-commit"})
	history, err := synth.GenerateHistory(23, synth.HistoryConfig{Config: synth.Config{
		SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(21), OffRamp: testAddress(22),
	}, Version: core.Version16, IncludeCommit: true})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	history.Send.Log.BlockTime, history.Send.Log.LogIndex = base, 0
	history.Commit.Log.BlockTime = base.Add(time.Minute)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(2 * time.Minute),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{history.Commit.Log}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(3 * time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	var state core.MessageState
	var commitHash []byte
	if err := pool.QueryRow(context.Background(), `SELECT state, commit_block_hash FROM messages`).Scan(&state, &commitHash); err != nil {
		t.Fatal(err)
	}
	if state != core.StateCommitted || len(commitHash) != 32 {
		t.Fatalf("summary = state %s commit hash bytes %d", state, len(commitHash))
	}
}

func TestProjectQuarantinesBadLogAndContinuesThenRevertClearsIt(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 31, Selector: 311, Name: "source-quarantine"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 32, Selector: 322, Name: "dest-quarantine"})
	cfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(31), OffRamp: testAddress(32)}
	badHistory, err := synth.GenerateHistory(31, synth.HistoryConfig{Config: cfg, Version: core.Version20, IncludeSuccess: true})
	if err != nil {
		t.Fatal(err)
	}
	goodHistory, err := synth.GenerateHistory(32, synth.HistoryConfig{Config: cfg, Version: core.Version20, IncludeSuccess: true})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	bad := badHistory.Executions[0].Log
	bad.BlockTime, bad.BlockNumber, bad.LogIndex, bad.TxIndex, bad.Data = base, 10, 0, 0, []byte{}
	good := goodHistory.Executions[0].Log
	good.BlockTime, good.BlockNumber, good.LogIndex, good.TxIndex = base.Add(time.Second), 11, 1, 1
	insertRawLogs(t, pool, []core.Log{bad, good}, base)
	incidents := &capturedIncidents{}
	projector := testProjectorWithIncidents(t, pool, []testkit.ChainSeed{source, dest}, Config{}, incidents)
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{bad, good}, Source: core.SourceLive}})
	var failures, executions, summaries int
	if err := pool.QueryRow(context.Background(), `SELECT
 (SELECT count(*) FROM decode_failures),
 (SELECT count(*) FROM message_executions),
 (SELECT count(*) FROM messages)`).Scan(&failures, &executions, &summaries); err != nil {
		t.Fatal(err)
	}
	if failures != 1 || executions != 1 || summaries != 1 {
		t.Fatalf("counts = failures %d executions %d summaries %d", failures, executions, summaries)
	}
	if len(incidents.opened) != 1 || incidents.opened[0].Kind != core.IncidentDecodeFailures {
		t.Fatalf("incidents opened = %#v", incidents.opened)
	}
	if _, err := pool.Exec(context.Background(), `UPDATE raw_logs SET canonical=FALSE, orphaned_at=$1 WHERE block_hash=$2`, base.Add(2*time.Minute), bad.BlockHash.Bytes()); err != nil {
		t.Fatal(err)
	}
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(2 * time.Minute),
		Reverted: []core.BlockRef{{Number: bad.BlockNumber, Hash: bad.BlockHash}}})
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM decode_failures`).Scan(&failures); err != nil {
		t.Fatal(err)
	}
	if failures != 0 || incidents.resolved != 1 {
		t.Fatalf("after revert failures=%d resolved=%d", failures, incidents.resolved)
	}
}

func TestRetryLogsProjectsFixedLogHonorsLimitAndReportsMore(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 41, Selector: 411, Name: "source-retry"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 42, Selector: 422, Name: "dest-retry"})
	cfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(41), OffRamp: testAddress(42)}
	first, err := synth.GenerateHistory(41, synth.HistoryConfig{Config: cfg, Version: core.Version20, IncludeSuccess: true})
	if err != nil {
		t.Fatal(err)
	}
	second, err := synth.GenerateHistory(42, synth.HistoryConfig{Config: cfg, Version: core.Version20, IncludeSuccess: true})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	validData := append([]byte(nil), first.Executions[0].Log.Data...)
	logs := []core.Log{first.Executions[0].Log, second.Executions[0].Log}
	for i := range logs {
		logs[i].BlockTime, logs[i].BlockNumber, logs[i].LogIndex, logs[i].TxIndex, logs[i].Data = base.Add(time.Duration(i)*time.Second), uint64(20+i), uint32(i), uint32(i), []byte{}
	}
	insertRawLogs(t, pool, logs, base)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: logs, Source: core.SourceLive}})
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	marked, err := RequestRetry(ctx, tx, dest.ChainID)
	if err != nil || marked != 2 {
		_ = tx.Rollback(ctx)
		t.Fatalf("RequestRetry = (%d, %v), want (2, nil)", marked, err)
	}
	more, err := projector.RetryLogs(ctx, tx, core.LogRetry{ChainID: dest.ChainID, At: base.Add(2 * time.Minute), Limit: 1})
	if err != nil || !more {
		_ = tx.Rollback(ctx)
		t.Fatalf("first RetryLogs = (%v, %v), want (true, nil)", more, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE raw_logs SET data=$1 WHERE block_hash=$2 AND log_index=$3`, validData, logs[1].BlockHash.Bytes(), logs[1].LogIndex); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	more, err = projector.RetryLogs(ctx, tx, core.LogRetry{ChainID: dest.ChainID, At: base.Add(3 * time.Minute), Limit: 1,
		FinalizedKnown: true, FinalizedNumber: logs[1].BlockNumber, HeadTime: base.Add(3 * time.Minute)})
	if err != nil || more {
		_ = tx.Rollback(ctx)
		t.Fatalf("second RetryLogs = (%v, %v), want (false, nil)", more, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var failures, executions, finalExecutions int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM decode_failures),
 (SELECT count(*) FROM message_executions),
 (SELECT count(*) FROM message_executions WHERE final)`).Scan(&failures, &executions, &finalExecutions); err != nil {
		t.Fatal(err)
	}
	if failures != 1 || executions != 1 || finalExecutions != 1 {
		t.Fatalf("after retry failures=%d executions=%d final=%d", failures, executions, finalExecutions)
	}
}

func TestProjectQuarantinesSelectorMismatchAndWideRoot(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 51, Selector: 511, Name: "source-refusal"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 52, Selector: 522, Name: "dest-refusal"})
	wrongCfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: 999, DestinationSelector: dest.Selector, OnRamp: testAddress(51), OffRamp: testAddress(52)}
	wrong, err := synth.GenerateHistory(51, synth.HistoryConfig{Config: wrongCfg, Version: core.Version20})
	if err != nil {
		t.Fatal(err)
	}
	rootCfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector, OnRamp: testAddress(51), OffRamp: testAddress(52)}
	rootHistory, err := synth.GenerateHistory(52, synth.HistoryConfig{Config: rootCfg, Version: core.Version16, IncludeCommit: true})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	wrong.Send.Log.BlockTime = base
	wrong.Send.Log.TxIndex = 0
	wide := rootHistory.Commit.Log
	wide.BlockTime, wide.TxIndex = base, 0
	widenCommitRoot(t, &wide, DefaultConfig().MaxRootSpan+1)
	insertRawLogs(t, pool, []core.Log{wrong.Send.Log, wide}, base)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{wrong.Send.Log}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(2 * time.Minute),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{wide}, Source: core.SourceLive}})
	rows, err := pool.Query(context.Background(), `SELECT reason FROM decode_failures ORDER BY reason`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var reasons []string
	for rows.Next() {
		var reason string
		if err := rows.Scan(&reason); err != nil {
			t.Fatal(err)
		}
		reasons = append(reasons, reason)
	}
	if len(reasons) != 2 || reasons[0] != "chain_selector" || reasons[1] != "root_span" {
		t.Fatalf("quarantine reasons = %v", reasons)
	}
}

func TestPruneOrphanedDeletesLastRowAndSummary(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 61, Selector: 611, Name: "source-prune"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 62, Selector: 622, Name: "dest-prune"})
	history, err := synth.GenerateHistory(61, synth.HistoryConfig{Config: synth.Config{
		SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(61), OffRamp: testAddress(62),
	}, Version: core.Version20})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	history.Send.Log.BlockTime, history.Send.Log.LogIndex = base, 0
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(2 * time.Minute),
		Reverted: []core.BlockRef{{Number: history.Send.Log.BlockNumber, Hash: history.Send.Log.BlockHash}}})
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := projector.PruneOrphaned(ctx, tx, base.Add(4*time.Minute), base.Add(3*time.Minute), 1)
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if deleted != 1 {
		_ = tx.Rollback(ctx)
		t.Fatalf("deleted = %d, want 1", deleted)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var sends, summaries int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM message_sends), (SELECT count(*) FROM messages)`).Scan(&sends, &summaries); err != nil {
		t.Fatal(err)
	}
	if sends != 0 || summaries != 0 {
		t.Fatalf("after prune sends=%d summaries=%d", sends, summaries)
	}
}

func TestPruneOrphanedSkipsLockedRows(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 63, Selector: 633, Name: "source-prune-lock"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 64, Selector: 644, Name: "dest-prune-lock"})
	history, err := synth.GenerateHistory(63, synth.HistoryConfig{Config: synth.Config{
		SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(63), OffRamp: testAddress(64),
	}, Version: core.Version20})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 7, 2, 0, 0, 0, 0, time.UTC)
	history.Send.Log.BlockTime, history.Send.Log.LogIndex = base, 0
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(2 * time.Minute),
		Reverted: []core.BlockRef{{Number: history.Send.Log.BlockNumber, Hash: history.Send.Log.BlockHash}}})
	ctx := context.Background()
	locker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = locker.Rollback(ctx) }()
	if _, err := locker.Exec(ctx, `SELECT 1 FROM message_sends FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	pruner, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := projector.PruneOrphaned(ctx, pruner, base.Add(4*time.Minute), base.Add(3*time.Minute), 1)
	if err != nil {
		_ = pruner.Rollback(ctx)
		t.Fatal(err)
	}
	if deleted != 0 {
		_ = pruner.Rollback(ctx)
		t.Fatalf("deleted locked rows = %d, want 0", deleted)
	}
	if err := pruner.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPruneOrphanedHonorsLimitAndOrderThenClearsReorged(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 65, Selector: 655, Name: "source-prune-order"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 66, Selector: 666, Name: "dest-prune-order"})
	cfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(65), OffRamp: testAddress(66)}
	first, err := synth.GenerateHistory(65, synth.HistoryConfig{Config: cfg, Version: core.Version20})
	if err != nil {
		t.Fatal(err)
	}
	second, err := synth.GenerateHistory(66, synth.HistoryConfig{Config: cfg, Version: core.Version20})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 7, 3, 0, 0, 0, 0, time.UTC)
	first.Send.Log.BlockNumber, first.Send.Log.LogIndex, first.Send.Log.BlockTime = 5, 0, base
	fork := first.Send.Log
	fork.BlockNumber, fork.LogIndex, fork.BlockHash, fork.BlockTime = 6, 1, foldHash(106), base.Add(time.Second)
	second.Send.Log.BlockNumber, second.Send.Log.LogIndex, second.Send.Log.BlockTime = 4, 0, base
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{second.Send.Log, first.Send.Log, fork}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(2 * time.Minute),
		Reverted: []core.BlockRef{{Number: second.Send.Log.BlockNumber, Hash: second.Send.Log.BlockHash}, {Number: fork.BlockNumber, Hash: fork.BlockHash}}})
	ctx := context.Background()
	prune := func(want int) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		deleted, err := projector.PruneOrphaned(ctx, tx, base.Add(4*time.Minute), base.Add(3*time.Minute), 1)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		if deleted != want {
			_ = tx.Rollback(ctx)
			t.Fatalf("deleted = %d, want %d", deleted, want)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	prune(1)
	var remainingBlock int64
	if err := pool.QueryRow(ctx, `SELECT block_number FROM message_sends WHERE NOT canonical`).Scan(&remainingBlock); err != nil {
		t.Fatal(err)
	}
	if remainingBlock != 6 {
		t.Fatalf("remaining orphan block = %d, want 6", remainingBlock)
	}
	var reorged bool
	if err := pool.QueryRow(ctx, `SELECT reorged FROM messages`).Scan(&reorged); err != nil {
		t.Fatal(err)
	}
	if !reorged {
		t.Fatal("summary lost reorged before its orphan row was pruned")
	}
	prune(1)
	if err := pool.QueryRow(ctx, `SELECT reorged FROM messages`).Scan(&reorged); err != nil {
		t.Fatal(err)
	}
	if reorged {
		t.Fatal("summary kept reorged after its orphan row was pruned")
	}
}

func TestProjectConcurrentChainsAndCommitLaneLockDoNotDeadlock(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 71, Selector: 711, Name: "source-concurrent"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 72, Selector: 722, Name: "dest-concurrent"})
	history, err := synth.GenerateHistory(71, synth.HistoryConfig{Config: synth.Config{
		SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(71), OffRamp: testAddress(72),
	}, Version: core.Version16, IncludeCommit: true, IncludeSuccess: true})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	history.Send.Log.BlockTime, history.Send.Log.LogIndex = base, 0
	history.Commit.Log.BlockTime, history.Commit.Log.LogIndex = base.Add(time.Minute), 0
	history.Executions[0].Log.BlockTime, history.Executions[0].Log.LogIndex = base.Add(2*time.Minute), 1
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	ctx := t.Context()
	start := make(chan struct{})
	errs := make(chan error, 2)
	projectMany := func(chain core.ChainID, logs []core.Log, offset time.Duration) {
		<-start
		for i := range 20 {
			tx, err := pool.Begin(ctx)
			if err != nil {
				errs <- err
				return
			}
			change := core.Change{ChainID: chain, At: base.Add(offset + time.Duration(i)*time.Second),
				Batch: &core.LogBatch{ChainID: chain, Logs: logs, Source: core.SourceLive}}
			if err := projector.Project(ctx, tx, change); err != nil {
				_ = tx.Rollback(context.WithoutCancel(ctx))
				errs <- err
				return
			}
			if err := tx.Commit(ctx); err != nil {
				errs <- err
				return
			}
		}
		errs <- nil
	}
	go projectMany(source.ChainID, []core.Log{history.Send.Log}, 10*time.Minute)
	go projectMany(dest.ChainID, []core.Log{history.Commit.Log, history.Executions[0].Log}, 20*time.Minute)
	close(start)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	var state core.MessageState
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT state, attempts FROM messages`).Scan(&state, &attempts); err != nil {
		t.Fatal(err)
	}
	if state != core.StateExecuted || attempts != 1 {
		t.Fatalf("concurrent summary = (%s,%d), want (executed,1)", state, attempts)
	}
}

func TestProjectAnnouncesChangedSummariesOncePerLaneAfterCommit(t *testing.T) {
	pool, databaseURL := testkit.NewDBURL(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 81, Selector: 811, Name: "source-notify"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 82, Selector: 822, Name: "dest-notify"})
	cfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(81), OffRamp: testAddress(82)}
	first, err := synth.GenerateHistory(81, synth.HistoryConfig{Config: cfg, Version: core.Version20})
	if err != nil {
		t.Fatal(err)
	}
	second, err := synth.GenerateHistory(82, synth.HistoryConfig{Config: cfg, Version: core.Version20})
	if err != nil {
		t.Fatal(err)
	}
	third, err := synth.GenerateHistory(83, synth.HistoryConfig{Config: cfg, Version: core.Version20})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	first.Send.Log.BlockTime, first.Send.Log.LogIndex = base, 0
	second.Send.Log.BlockTime, second.Send.Log.LogIndex = base.Add(time.Second), 1
	third.Send.Log.BlockTime, third.Send.Log.LogIndex = base.Add(2*time.Second), 2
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
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{first.Send.Log, second.Send.Log}, Source: core.SourceLive}})
	notifications := notificationsBeforeMarker(t, listener, pool, "initial summaries")
	if len(notifications) != 1 {
		t.Fatalf("initial notifications = %d, want 1", len(notifications))
	}
	var hint core.Hint
	if err := json.Unmarshal([]byte(notifications[0]), &hint); err != nil {
		t.Fatal(err)
	}
	if hint.Topic != core.HintMessages || hint.Source != source.Selector.String() ||
		hint.Dest != dest.Selector.String() || hint.Count != 2 || len(hint.IDs) != 2 {
		t.Fatalf("notification hint = %#v", hint)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := projector.Project(ctx, tx, core.Change{ChainID: source.ChainID, At: base.Add(2 * time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{first.Send.Log}, Source: core.SourceLive}}); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := notificationsBeforeMarker(t, listener, pool, "unchanged summary"); len(got) != 0 {
		t.Fatalf("unchanged summary produced %d notifications", len(got))
	}

	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := projector.Project(ctx, tx, core.Change{ChainID: source.ChainID, At: base.Add(3 * time.Minute),
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{third.Send.Log}, Source: core.SourceLive}}); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := notificationsBeforeMarker(t, listener, pool, "rolled back summary"); len(got) != 0 {
		t.Fatalf("rolled-back summary produced %d notifications", len(got))
	}
}

func testAddress(last byte) core.Address {
	var address core.Address
	address[len(address)-1] = last
	return address
}

func generatedFinalityHistory(t *testing.T, cfg synth.Config, mode core.RequestedFinalityMode, firstSeed uint64) synth.History {
	t.Helper()
	for seed := firstSeed; seed < firstSeed+10_000; seed++ {
		history, err := synth.GenerateHistory(seed, synth.HistoryConfig{Config: cfg, Version: core.Version20})
		if err != nil {
			t.Fatal(err)
		}
		if history.Send.Event.(ccip.Send).RequestedFinality.Mode == mode {
			return history
		}
	}
	t.Fatalf("no %s synthetic finality found", mode)
	return synth.History{}
}

func newTestProjector(t *testing.T, pool *pgxpool.Pool, seeds []testkit.ChainSeed, cfg Config) *Projector {
	t.Helper()
	chains := make([]Chain, len(seeds))
	for i, seed := range seeds {
		chains[i] = Chain{ID: seed.ChainID, Selector: seed.Selector, Name: seed.Name}
	}
	projector, err := New(cfg, chains, pool, recordingIncidents{}, core.SystemClock{}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	return projector
}

func testProjectorWithIncidents(t *testing.T, pool *pgxpool.Pool, seeds []testkit.ChainSeed, cfg Config, incidents core.IncidentStore) *Projector {
	t.Helper()
	chains := make([]Chain, len(seeds))
	for i, seed := range seeds {
		chains[i] = Chain{ID: seed.ChainID, Selector: seed.Selector, Name: seed.Name}
	}
	projector, err := New(cfg, chains, pool, incidents, core.SystemClock{}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	return projector
}

type dbBeginner interface {
	Begin(context.Context) (pgx.Tx, error)
}

func projectChange(t *testing.T, db dbBeginner, projector *Projector, change core.Change) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := projector.Project(ctx, tx, change); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

type dbExecer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func insertRawLogs(t *testing.T, db dbExecer, logs []core.Log, at time.Time) {
	t.Helper()
	for _, log := range logs {
		topics := make([][]byte, len(log.Topics))
		for i, topic := range log.Topics {
			topics[i] = topic.Bytes()
		}
		var topic0 any
		if len(log.Topics) > 0 {
			topic0 = log.Topics[0].Bytes()
		}
		if _, err := db.Exec(context.Background(), `
INSERT INTO raw_logs (chain_id, block_hash, log_index, block_number, block_time, tx_hash,
 tx_index, address, topic0, topics, data, canonical, source, ingested_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,TRUE,$12,$13)`,
			log.ChainID, log.BlockHash.Bytes(), log.LogIndex, log.BlockNumber, log.BlockTime,
			log.TxHash.Bytes(), log.TxIndex, log.Address.Bytes(), topic0, topics, log.Data, core.SourceLive, at); err != nil {
			t.Fatal(err)
		}
	}
}

func widenCommitRoot(t *testing.T, log *core.Log, span uint64) {
	t.Helper()
	event, err := ccip.Decode(*log)
	if err != nil {
		t.Fatal(err)
	}
	report := event.(ccip.CommitReport)
	min := report.Roots[0].MinSequence
	word := make([]byte, 32)
	binary.BigEndian.PutUint64(word[24:], min)
	found := false
	for offset := 0; offset+64 <= len(log.Data); offset += 32 {
		if bytes.Equal(log.Data[offset:offset+32], word) && bytes.Equal(log.Data[offset+32:offset+64], word) {
			binary.BigEndian.PutUint64(log.Data[offset+56:offset+64], min+span-1)
			found = true
			break
		}
	}
	if !found {
		t.Fatal("commit root sequence words not found")
	}
}
