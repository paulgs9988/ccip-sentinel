package lifecycle

import (
	"context"
	rand "math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type modelAction struct {
	chain core.ChainID
	log   core.Log
}

func TestProjectRandomHistoriesMatchIndependentOracleAfterEveryStep(t *testing.T) {
	const historySeed = uint64(0x5eed2214)
	const orderSeed = uint64(0x0dd3cc1f)
	t.Logf("history seed=%d order seed=%d", historySeed, orderSeed)
	pool := testkit.NewDB(t)
	seeds := seedModelChains(t, pool)
	projector := newTestProjector(t, pool, seeds, Config{})
	actions, ordered := modelHistories(t, historySeed, seeds)
	// #nosec G404 -- deterministic test ordering is intentionally seed-driven.
	random := rand.New(rand.NewPCG(orderSeed, orderSeed^0x9e3779b97f4a7c15))
	random.Shuffle(len(actions), func(i, j int) { actions[i], actions[j] = actions[j], actions[i] })
	for i := 0; i < 5; i++ {
		actions = append(actions, actions[random.IntN(len(actions))])
	}
	base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	deliveries := modelBatches(actions)
	for i, delivery := range deliveries {
		logs := make([]core.Log, len(delivery))
		for j := range delivery {
			logs[j] = delivery[j].log
		}
		projectChange(t, pool, projector, core.Change{ChainID: delivery[0].chain, At: base.Add(time.Duration(i) * time.Second),
			Batch: &core.LogBatch{ChainID: delivery[0].chain, Logs: logs, Source: core.SourceLive}})
		assertStoredMatchesOracle(t, pool)
	}
	modelRetry(t, pool, projector, seeds, base.Add(time.Hour))
	assertStoredMatchesOracle(t, pool)
	modelOverlappingRoot(t, pool, projector, ordered, base.Add(2*time.Hour))
	assertStoredMatchesOracle(t, pool)
	moved := modelMovedSend(t, pool, projector, ordered, base.Add(3*time.Hour))
	assertStoredMatchesOracle(t, pool)
	for i, action := range []modelAction{ordered[0], ordered[len(ordered)/2], ordered[len(ordered)-1]} {
		at := base.Add(4*time.Hour + time.Duration(i*2)*time.Second)
		projectChange(t, pool, projector, core.Change{ChainID: action.chain, At: at,
			Reverted: []core.BlockRef{{Number: action.log.BlockNumber, Hash: action.log.BlockHash}}})
		assertStoredMatchesOracle(t, pool)
		projectChange(t, pool, projector, core.Change{ChainID: action.chain, At: at.Add(time.Second),
			Batch: &core.LogBatch{ChainID: action.chain, Logs: []core.Log{action.log}, Source: core.SourceLive}})
		assertStoredMatchesOracle(t, pool)
	}
	modelAdvanceAll(t, pool, projector, seeds, base.Add(5*time.Hour))
	assertStoredMatchesOracle(t, pool)
	modelPrune(t, pool, projector, moved.orphanedAt, base.Add(6*time.Hour))
	assertStoredMatchesOracle(t, pool)
	want := oracleStoredDatabase(t, pool)

	orderedPool := testkit.NewDB(t)
	orderedSeeds := seedModelChains(t, orderedPool)
	orderedProjector := newTestProjector(t, orderedPool, orderedSeeds, Config{})
	for i, action := range ordered {
		projectChange(t, orderedPool, orderedProjector, core.Change{ChainID: action.chain,
			At:    base.Add(time.Duration(i) * time.Second),
			Batch: &core.LogBatch{ChainID: action.chain, Logs: []core.Log{action.log}, Source: core.SourceLive}})
	}
	modelRetry(t, orderedPool, orderedProjector, orderedSeeds, base.Add(time.Hour))
	modelOverlappingRoot(t, orderedPool, orderedProjector, ordered, base.Add(2*time.Hour))
	orderedMoved := modelMovedSend(t, orderedPool, orderedProjector, ordered, base.Add(3*time.Hour))
	for i, action := range []modelAction{ordered[0], ordered[len(ordered)/2], ordered[len(ordered)-1]} {
		at := base.Add(4*time.Hour + time.Duration(i*2)*time.Second)
		projectChange(t, orderedPool, orderedProjector, core.Change{ChainID: action.chain, At: at,
			Reverted: []core.BlockRef{{Number: action.log.BlockNumber, Hash: action.log.BlockHash}}})
		projectChange(t, orderedPool, orderedProjector, core.Change{ChainID: action.chain, At: at.Add(time.Second),
			Batch: &core.LogBatch{ChainID: action.chain, Logs: []core.Log{action.log}, Source: core.SourceLive}})
	}
	modelAdvanceAll(t, orderedPool, orderedProjector, orderedSeeds, base.Add(5*time.Hour))
	modelPrune(t, orderedPool, orderedProjector, orderedMoved.orphanedAt, base.Add(6*time.Hour))
	assertStoredMatchesOracle(t, orderedPool)
	got := oracleStoredDatabase(t, orderedPool)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("random/repeated/reorganized final summaries differ from ordered summaries\nrandom: %#v\nordered: %#v", want, got)
	}
}

func modelBatches(actions []modelAction) [][]modelAction {
	remaining := append([]modelAction(nil), actions...)
	result := make([][]modelAction, 0, len(actions))
	for len(remaining) > 0 {
		chain := remaining[0].chain
		batch := []modelAction{remaining[0]}
		remaining = remaining[1:]
		for index := 0; index < len(remaining) && len(batch) < 3; {
			if remaining[index].chain != chain {
				index++
				continue
			}
			batch = append(batch, remaining[index])
			remaining = slices.Delete(remaining, index, index+1)
		}
		result = append(result, batch)
	}
	return result
}

type modelMove struct {
	orphanedAt time.Time
}

func modelMovedSend(t *testing.T, pool *pgxpool.Pool, projector *Projector, ordered []modelAction, at time.Time) modelMove {
	t.Helper()
	excluded := map[core.LogID]bool{
		ordered[0].log.ID():              true,
		ordered[len(ordered)/2].log.ID(): true,
		ordered[len(ordered)-1].log.ID(): true,
	}
	var selected modelAction
	for _, action := range ordered {
		if excluded[action.log.ID()] {
			continue
		}
		event, err := ccip.Decode(action.log)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := event.(ccip.Send); ok {
			selected = action
			break
		}
	}
	if selected.chain == 0 {
		t.Fatal("model history has no movable send")
	}
	projectChange(t, pool, projector, core.Change{ChainID: selected.chain, At: at,
		Reverted: []core.BlockRef{{Number: selected.log.BlockNumber, Hash: selected.log.BlockHash}}})
	moved := selected.log
	moved.BlockNumber += 50_000
	moved.BlockTime = moved.BlockTime.Add(time.Hour)
	moved.BlockHash[0] ^= 0xff
	projectChange(t, pool, projector, core.Change{ChainID: selected.chain, At: at.Add(time.Second),
		Batch: &core.LogBatch{ChainID: selected.chain, Logs: []core.Log{moved}, Source: core.SourceLive}})
	return modelMove{orphanedAt: at}
}

func modelOverlappingRoot(t *testing.T, pool *pgxpool.Pool, projector *Projector, ordered []modelAction, at time.Time) {
	t.Helper()
	var selected modelAction
	for _, action := range ordered {
		event, err := ccip.Decode(action.log)
		if err != nil {
			t.Fatal(err)
		}
		if report, ok := event.(ccip.CommitReport); ok && len(report.Roots) > 0 {
			selected = action
			break
		}
	}
	if selected.chain == 0 {
		t.Fatal("model history has no commit root")
	}
	overlap := selected.log
	overlap.BlockNumber += 60_000
	overlap.BlockTime = overlap.BlockTime.Add(2 * time.Hour)
	overlap.BlockHash[0] ^= 0x7f
	overlap.TxHash[0] ^= 0x3f
	projectChange(t, pool, projector, core.Change{ChainID: selected.chain, At: at,
		Batch: &core.LogBatch{ChainID: selected.chain, Logs: []core.Log{overlap}, Source: core.SourceLive}})
}

func modelRetry(t *testing.T, pool *pgxpool.Pool, projector *Projector, chains []testkit.ChainSeed, at time.Time) {
	t.Helper()
	history, err := synth.GenerateHistory(0xfeed2207, synth.HistoryConfig{Config: synth.Config{
		SourceChain: chains[0].ChainID, DestinationChain: chains[1].ChainID,
		SourceSelector: chains[0].Selector, DestinationSelector: chains[1].Selector,
		OnRamp: testAddress(91), OffRamp: testAddress(92),
	}, Version: core.Version20, IncludeSuccess: true})
	if err != nil {
		t.Fatal(err)
	}
	valid := history.Executions[0].Log
	valid.BlockNumber, valid.LogIndex, valid.TxIndex, valid.BlockTime = 70_000, 0, 0, at.Add(-time.Minute)
	bad := valid
	bad.Data = []byte{}
	insertRawLogs(t, pool, []core.Log{bad}, at)
	projectChange(t, pool, projector, core.Change{ChainID: chains[1].ChainID, At: at,
		Batch: &core.LogBatch{ChainID: chains[1].ChainID, Logs: []core.Log{bad}, Source: core.SourceLive}})
	if _, err := pool.Exec(context.Background(), `UPDATE raw_logs SET data=$1 WHERE chain_id=$2 AND block_hash=$3 AND log_index=$4`,
		valid.Data, valid.ChainID, valid.BlockHash.Bytes(), valid.LogIndex); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	marked, err := RequestRetry(ctx, tx, chains[1].ChainID)
	if err != nil || marked != 1 {
		_ = tx.Rollback(ctx)
		t.Fatalf("model RequestRetry = (%d,%v), want (1,nil)", marked, err)
	}
	more, err := projector.RetryLogs(ctx, tx, core.LogRetry{ChainID: chains[1].ChainID, At: at.Add(time.Second), Limit: 10,
		FinalizedKnown: true, FinalizedNumber: valid.BlockNumber, HeadTime: at})
	if err != nil || more {
		_ = tx.Rollback(ctx)
		t.Fatalf("model RetryLogs = (%v,%v), want (false,nil)", more, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func modelAdvanceAll(t *testing.T, pool *pgxpool.Pool, projector *Projector, chains []testkit.ChainSeed, at time.Time) {
	t.Helper()
	for i, chain := range chains {
		observed := at.Add(time.Duration(i) * time.Second)
		advance := core.ChainAdvance{ChainID: chain.ChainID, ObservedAt: observed,
			Head: core.BlockRef{Number: 1_000_000, Hash: foldHash(byte(140 + i))}, HeadTime: observed,
			Finalized:          core.BlockRef{Number: 1_000_000, Hash: foldHash(byte(150 + i))},
			PreviousHead:       core.BlockRef{Number: 0, Hash: foldHash(byte(160 + i))},
			PreviousFinalized:  core.BlockRef{Number: 0, Hash: foldHash(byte(170 + i))},
			PreviousObservedAt: observed.Add(-time.Second),
		}
		projectChange(t, pool, projector, core.Change{ChainID: chain.ChainID, At: observed, Advance: &advance})
	}
}

func modelPrune(t *testing.T, pool *pgxpool.Pool, projector *Projector, orphanedAt, now time.Time) {
	t.Helper()
	ctx := context.Background()
	for range 10 {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		deleted, err := projector.PruneOrphaned(ctx, tx, now, orphanedAt.Add(time.Nanosecond), 2)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if deleted < 2 {
			return
		}
	}
	t.Fatal("model prune did not drain within ten bounded calls")
}

func oracleStoredDatabase(t *testing.T, db interface {
	Begin(context.Context) (pgx.Tx, error)
}) map[core.Hash]Summary {
	t.Helper()
	ctx := context.Background()
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	ids := oracleMessageIDs(t, tx)
	result := make(map[core.Hash]Summary, len(ids))
	for _, id := range ids {
		result[id] = oracleStoredSummary(t, tx, id)
	}
	return result
}

func seedModelChains(t *testing.T, pool *pgxpool.Pool) []testkit.ChainSeed {
	t.Helper()
	values := []testkit.ChainSeed{
		{ChainID: 91, Selector: 911, Name: "model-a"},
		{ChainID: 92, Selector: 922, Name: "model-b"},
		{ChainID: 93, Selector: 933, Name: "model-c"},
		{ChainID: 94, Selector: 944, Name: "model-d"},
	}
	for i := range values {
		values[i] = testkit.SeedChain(t, pool, values[i])
	}
	return values
}

func modelHistories(t *testing.T, seed uint64, chains []testkit.ChainSeed) ([]modelAction, []modelAction) {
	t.Helper()
	configs := []synth.Config{
		{SourceChain: chains[0].ChainID, DestinationChain: chains[1].ChainID, SourceSelector: chains[0].Selector, DestinationSelector: chains[1].Selector, OnRamp: testAddress(91), OffRamp: testAddress(92)},
		{SourceChain: chains[0].ChainID, DestinationChain: chains[2].ChainID, SourceSelector: chains[0].Selector, DestinationSelector: chains[2].Selector, OnRamp: testAddress(91), OffRamp: testAddress(93)},
		{SourceChain: chains[3].ChainID, DestinationChain: chains[1].ChainID, SourceSelector: chains[3].Selector, DestinationSelector: chains[1].Selector, OnRamp: testAddress(94), OffRamp: testAddress(92)},
	}
	base := time.Date(2026, 9, 30, 0, 0, 0, 0, time.UTC)
	all := make([]modelAction, 0)
	ordered := make([]modelAction, 0)
	position := uint64(100)
	currentSeed := seed
	for i := range 9 {
		version := core.Version20
		if i%2 == 0 {
			version = core.Version16
		}
		history, err := synth.GenerateHistory(currentSeed, synth.HistoryConfig{Config: configs[i%len(configs)],
			Version: version, IncludeCommit: version == core.Version16,
			IncludeFailure: i%3 != 0, IncludeSuccess: true})
		if err != nil {
			t.Fatal(err)
		}
		currentSeed++
		stage := make([]modelAction, 0, 4)
		history.Send.Log.BlockNumber, history.Send.Log.LogIndex, history.Send.Log.TxIndex = position, 0, 0
		history.Send.Log.BlockTime = base.Add(time.Duration(position) * time.Second)
		stage = append(stage, modelAction{chain: history.Send.Log.ChainID, log: history.Send.Log})
		position++
		if history.Commit != nil {
			history.Commit.Log.BlockNumber, history.Commit.Log.LogIndex, history.Commit.Log.TxIndex = position, 0, 0
			history.Commit.Log.BlockTime = base.Add(time.Duration(position) * time.Second)
			stage = append(stage, modelAction{chain: history.Commit.Log.ChainID, log: history.Commit.Log})
			position++
		}
		for j := range history.Executions {
			// #nosec G115 -- a generated history contains at most two executions.
			index := uint32(j)
			history.Executions[j].Log.BlockNumber, history.Executions[j].Log.LogIndex = position, index
			history.Executions[j].Log.TxIndex = index
			history.Executions[j].Log.BlockTime = base.Add(time.Duration(position) * time.Second)
			stage = append(stage, modelAction{chain: history.Executions[j].Log.ChainID, log: history.Executions[j].Log})
			position++
		}
		all = append(all, stage...)
		ordered = append(ordered, stage...)
	}
	return all, ordered
}
