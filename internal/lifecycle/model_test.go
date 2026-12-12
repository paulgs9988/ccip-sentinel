package lifecycle

import (
	"bytes"
	"context"
	rand "math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type modelAction struct {
	chain core.ChainID
	log   core.Log
}

func TestProjectRandomHistoriesMatchFoldAfterEveryStep(t *testing.T) {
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
	for i, action := range actions {
		projectChange(t, pool, projector, core.Change{ChainID: action.chain, At: base.Add(time.Duration(i) * time.Second),
			Batch: &core.LogBatch{ChainID: action.chain, Logs: []core.Log{action.log}, Source: core.SourceLive}})
		assertStoredMatchesFold(t, pool)
	}

	for i, action := range []modelAction{ordered[0], ordered[len(ordered)/2], ordered[len(ordered)-1]} {
		at := base.Add(time.Duration(len(actions)+i*2) * time.Second)
		projectChange(t, pool, projector, core.Change{ChainID: action.chain, At: at,
			Reverted: []core.BlockRef{{Number: action.log.BlockNumber, Hash: action.log.BlockHash}}})
		assertStoredMatchesFold(t, pool)
		projectChange(t, pool, projector, core.Change{ChainID: action.chain, At: at.Add(time.Second),
			Batch: &core.LogBatch{ChainID: action.chain, Logs: []core.Log{action.log}, Source: core.SourceLive}})
		assertStoredMatchesFold(t, pool)
	}
	want := foldedDatabase(t, pool)

	orderedPool := testkit.NewDB(t)
	orderedSeeds := seedModelChains(t, orderedPool)
	orderedProjector := newTestProjector(t, orderedPool, orderedSeeds, Config{})
	for i, action := range ordered {
		projectChange(t, orderedPool, orderedProjector, core.Change{ChainID: action.chain,
			At:    base.Add(time.Duration(i) * time.Second),
			Batch: &core.LogBatch{ChainID: action.chain, Logs: []core.Log{action.log}, Source: core.SourceLive}})
	}
	got := foldedDatabase(t, orderedPool)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("random/repeated/restored final fold differs from ordered fold\nrandom: %#v\nordered: %#v", want, got)
	}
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

func assertStoredMatchesFold(t *testing.T, db interface {
	Begin(context.Context) (pgx.Tx, error)
}) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	ids := databaseMessageIDs(t, tx)
	groups, err := loadRows(ctx, tx, ids)
	if err != nil {
		t.Fatal(err)
	}
	var storedCount int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM messages`).Scan(&storedCount); err != nil {
		t.Fatal(err)
	}
	if storedCount != len(ids) {
		t.Fatalf("messages count = %d, event ids = %d", storedCount, len(ids))
	}
	for _, id := range ids {
		want, ok := Fold(groups[id])
		if !ok {
			t.Fatalf("events for %s did not fold", id)
		}
		var state core.MessageState
		var version core.MessageVersion
		var sourceText, destText string
		var sequence *int64
		var sendHash, commitHash, execHash []byte
		var sourceFinal, sourceReady, readyWitnessed, commitFinal, execFinal, reorged bool
		var execSuccess *bool
		var attempts, failed int
		var anomalies []string
		var ordering time.Time
		err := tx.QueryRow(ctx, `
SELECT state, version, source_selector::text, dest_selector::text, sequence_number,
       send_block_hash, commit_block_hash, exec_block_hash,
       source_final, source_ready, source_ready_witnessed, commit_final,
       exec_success, exec_final, attempts, failed_attempts, reorged, anomalies, ordering_time
FROM messages WHERE message_id=$1`, id.Bytes()).Scan(&state, &version, &sourceText, &destText, &sequence,
			&sendHash, &commitHash, &execHash, &sourceFinal, &sourceReady, &readyWitnessed, &commitFinal,
			&execSuccess, &execFinal, &attempts, &failed, &reorged, &anomalies, &ordering)
		if err != nil {
			t.Fatal(err)
		}
		wantAnomalies := anomalyStrings(want.Anomalies)
		if state != want.State || version != want.Version || sourceText != want.SourceSelector.String() ||
			destText != want.DestSelector.String() || !equalSequence(sequence, want.SequenceNumber) ||
			!equalEventHash(sendHash, want.SendChainID, want.SendBlockHash) ||
			!equalEventHash(commitHash, want.CommitChainID, want.CommitBlockHash) ||
			!equalEventHash(execHash, want.ExecChainID, want.ExecBlockHash) ||
			sourceFinal != want.SourceFinal || sourceReady != want.SourceReady ||
			readyWitnessed != want.SourceReadyWitnessed || commitFinal != want.CommitFinal ||
			!equalBool(execSuccess, want.ExecSuccess) || execFinal != want.ExecFinal ||
			attempts != want.Attempts || failed != want.FailedAttempts || reorged != want.Reorged ||
			!slices.Equal(anomalies, wantAnomalies) || !ordering.Equal(want.OrderingTime) {
			t.Fatalf("stored summary for %s does not equal fold\nstored state=%s version=%s lane=%s-%s attempts=%d failed=%d reorged=%v anomalies=%v\nfold=%#v",
				id, state, version, sourceText, destText, attempts, failed, reorged, anomalies, want)
		}
	}
}

func foldedDatabase(t *testing.T, db interface {
	Begin(context.Context) (pgx.Tx, error)
}) map[core.Hash]Summary {
	t.Helper()
	ctx := context.Background()
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	ids := databaseMessageIDs(t, tx)
	groups, err := loadRows(ctx, tx, ids)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[core.Hash]Summary, len(ids))
	for _, id := range ids {
		summary, ok := Fold(groups[id])
		if !ok {
			t.Fatalf("events for %s did not fold", id)
		}
		result[id] = summary
	}
	return result
}

func databaseMessageIDs(t *testing.T, tx pgx.Tx) []core.Hash {
	t.Helper()
	rows, err := tx.Query(context.Background(), `
SELECT message_id FROM (
    SELECT message_id FROM message_sends
    UNION SELECT message_id FROM message_executions
) events ORDER BY message_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []core.Hash
	for rows.Next() {
		var value []byte
		if err := rows.Scan(&value); err != nil {
			t.Fatal(err)
		}
		id, err := hashFromDB(value)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

func equalSequence(stored *int64, want *uint64) bool {
	if stored == nil || want == nil {
		return stored == nil && want == nil
	}
	// #nosec G115 -- the negative case is rejected before conversion.
	return *stored >= 0 && uint64(*stored) == *want
}

func equalEventHash(stored []byte, chain core.ChainID, want core.Hash) bool {
	if chain == 0 {
		return stored == nil
	}
	return bytes.Equal(stored, want[:])
}

func equalBool(a, b *bool) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}
