package testkit

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestChainDeterministicHashesAndParents(t *testing.T) {
	start := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	one := NewChain(t, 111, WithSeed("same"), WithGenesisTime(start), WithBlockTime(2*time.Second))
	two := NewChain(t, 111, WithSeed("same"), WithGenesisTime(start), WithBlockTime(2*time.Second))
	spec := sampleLogSpec(1)
	one.Mine(2)
	two.Mine(2)
	one.MineBlock(spec)
	two.MineBlock(spec)
	one.Reorg(2, []LogSpec{sampleLogSpec(2)}, nil, []LogSpec{sampleLogSpec(3)})
	two.Reorg(2, []LogSpec{sampleLogSpec(2)}, nil, []LogSpec{sampleLogSpec(3)})
	if one.Head() != two.Head() {
		t.Fatalf("same script heads differ: %s != %s", one.Head().Hash, two.Head().Hash)
	}
	for number := uint64(0); number <= one.Head().Number; number++ {
		a, _ := one.HeaderAt(number)
		b, _ := two.HeaderAt(number)
		if a != b {
			t.Fatalf("block %d differs", number)
		}
		if number > 0 {
			parent, _ := one.HeaderAt(number - 1)
			if a.ParentHash != parent.Hash {
				t.Fatalf("block %d parent = %s, want %s", number, a.ParentHash, parent.Hash)
			}
		}
		wantTime := start.Add(time.Duration(number) * 2 * time.Second)
		if !a.Time.Equal(wantTime) {
			t.Fatalf("block %d time = %s, want %s", number, a.Time, wantTime)
		}
	}
}

func TestChainReorgChangesForkOnly(t *testing.T) {
	chain := NewChain(t, 1, WithSeed(7))
	chain.Mine(5)
	old := headers(chain)
	chain.Reorg(3, nil, nil, nil, nil)
	for number := uint64(0); number <= 2; number++ {
		got, _ := chain.HeaderAt(number)
		if got.Hash != old[number].Hash {
			t.Fatalf("hash below fork changed at %d", number)
		}
	}
	for number := uint64(3); number <= 5; number++ {
		got, _ := chain.HeaderAt(number)
		if got.Hash == old[number].Hash {
			t.Fatalf("replacement hash unchanged at %d", number)
		}
		parent, _ := chain.HeaderAt(number - 1)
		if got.ParentHash != parent.Hash {
			t.Fatalf("replacement parent mismatch at %d", number)
		}
	}
	if chain.Head().Number != 6 {
		t.Fatalf("head after longer replacement = %d", chain.Head().Number)
	}
	chain.Reorg(4)
	if chain.Head().Number != 2 {
		t.Fatalf("head after empty replacement = %d", chain.Head().Number)
	}
}

func TestChainCanRestoreCapturedForkWithOriginalIdentities(t *testing.T) {
	chain := NewChain(t, 17, WithSeed("restore"))
	address := sampleAddress(4)
	wantHeader, wantLogs := chain.MineBlock(LogSpec{Address: address, Data: []byte("original"), Tx: "original"})
	snapshot := chain.SnapshotFork()
	chain.Reorg(1, []LogSpec{{Address: address, Data: []byte("replacement"), Tx: "replacement"}})
	restored := chain.RestoreFork(snapshot)
	gotLogs := chain.CanonicalLogs(core.LogFilter{Addresses: []core.Address{address}}, 1, 1)
	if len(restored) != 1 || restored[0].Hash != wantHeader.Hash || len(gotLogs) != 1 ||
		gotLogs[0].BlockHash != wantLogs[0].BlockHash || gotLogs[0].TxHash != wantLogs[0].TxHash {
		t.Fatalf("restored headers/logs = %+v/%+v, want original %+v/%+v", restored, gotLogs, wantHeader, wantLogs)
	}
}

func TestChainRestoreForkKeepsFinalityOnCommonBranch(t *testing.T) {
	chain := NewChain(t, 17, WithSeed("restore-finality"))
	chain.Mine(6)
	chain.SetFinalized(2)
	snapshot := chain.SnapshotFork()
	chain.SetFinalized(5)
	chain.Reorg(1)

	restored := chain.RestoreFork(snapshot)
	if len(restored) != 1 || restored[0].Number != 6 {
		t.Fatalf("restored headers = %+v, want block 6", restored)
	}
	finalized, err := chain.Client().HeaderByTag(context.Background(), core.TagFinalized)
	if err != nil || finalized.Number != 5 {
		t.Fatalf("finalized after restoring fork = %+v, %v; want block 5", finalized, err)
	}
	safe, err := chain.Client().HeaderByTag(context.Background(), core.TagSafe)
	if err != nil || safe.Number != 5 {
		t.Fatalf("safe after restoring fork = %+v, %v; want block 5", safe, err)
	}
}

func TestChainLogAndTransactionIndices(t *testing.T) {
	chain := NewChain(t, 9)
	header, logs := chain.MineBlock(sampleLogSpec(1), sampleLogSpec(2), sampleLogSpec(3))
	if len(logs) != 3 {
		t.Fatalf("logs = %d", len(logs))
	}
	client := chain.Client()
	for i, log := range logs {
		if log.BlockHash != header.Hash || log.BlockNumber != header.Number || log.LogIndex != uint32(i) || log.TxIndex != uint32(i) {
			t.Fatalf("log %d has inconsistent position: %+v", i, log)
		}
		tx, err := client.TransactionByHash(context.Background(), log.TxHash)
		if err != nil {
			t.Fatal(err)
		}
		if tx.Hash != log.TxHash || tx.BlockHash != header.Hash || tx.BlockNumber != header.Number || tx.Index != uint32(i) {
			t.Fatalf("transaction %d has inconsistent position: %+v", i, tx)
		}
	}
}

func TestChainFinalizeBehind(t *testing.T) {
	chain := NewChain(t, 1)
	chain.Mine(2)
	chain.SetSafe(1)
	chain.FinalizeBehind(2)
	chain.Mine(3)
	finalized, err := chain.Client().HeaderByTag(context.Background(), core.TagFinalized)
	if err != nil || finalized.Number != 3 {
		t.Fatalf("finalized = %+v, %v", finalized, err)
	}
	safe, err := chain.Client().HeaderByTag(context.Background(), core.TagSafe)
	if err != nil || safe.Number != 3 {
		t.Fatalf("safe did not rise when finalized passed it: %+v, %v", safe, err)
	}
	chain.Reorg(2)
	chain.Mine(1)
	finalized, err = chain.Client().HeaderByTag(context.Background(), core.TagFinalized)
	if err != nil || finalized.Number != 3 {
		t.Fatalf("finalized after tip reorg = %+v, %v", finalized, err)
	}
}

func TestUpstreamViewsAndTags(t *testing.T) {
	chain := NewChain(t, 44)
	chain.Mine(4)
	chain.SetFinalized(2)
	chain.SetSafe(3)
	u := chain.Client()
	u.Lag(2)
	latest, err := u.HeaderByTag(context.Background(), core.TagLatest)
	if err != nil || latest.Number != 2 {
		t.Fatalf("lagged latest = %+v, %v", latest, err)
	}
	safe, _ := u.HeaderByTag(context.Background(), core.TagSafe)
	if safe.Number != 1 {
		t.Fatalf("lagged safe = %d", safe.Number)
	}
	finalized, _ := u.HeaderByTag(context.Background(), core.TagFinalized)
	if finalized.Number != 0 {
		t.Fatalf("lagged finalized = %d", finalized.Number)
	}
	u.Lag(0)
	u.Freeze()
	frozen := chain.Head()
	chain.Reorg(2, nil, nil)
	got, err := u.HeaderByNumber(context.Background(), frozen.Number)
	if err != nil || got.Hash != frozen.Hash {
		t.Fatalf("frozen header = %+v, %v", got, err)
	}
	u.Thaw()
	got, err = u.HeaderByNumber(context.Background(), frozen.Number)
	if err != nil || got.Hash == frozen.Hash {
		t.Fatalf("thawed header did not change: %+v, %v", got, err)
	}
	u.DisableTag(core.TagSafe)
	_, err = u.HeaderByTag(context.Background(), core.TagSafe)
	assertCoreError(t, err, core.KindUnsupported, MethodHeaderByTag, 44)
}

func TestLogsAvailableUsesSplitViewAndMaxResults(t *testing.T) {
	chain := NewChain(t, 1)
	address := sampleAddress(1)
	chain.MineBlock(LogSpec{Address: address, Data: []byte("old")}, LogSpec{Address: address, Data: []byte("old-extra")})
	old := chain.Client()
	old.Freeze()
	chain.Reorg(1, []LogSpec{{Address: address, Data: []byte("new")}})
	live := chain.Client()
	live.SplitReads(old)
	filter := core.LogFilter{Addresses: []core.Address{address}}
	logs, err := live.LogsAvailable(filter, 1, 9)
	if err != nil || len(logs) != 2 || string(logs[0].Data) != "old" {
		t.Fatalf("LogsAvailable split result = %+v, %v", logs, err)
	}
	live.MaxResults(1)
	if _, err := live.LogsAvailable(filter, 1, 9); core.KindOf(err) != core.KindResponseTooLarge {
		t.Fatalf("split LogsAvailable MaxResults error = %v", err)
	}
	live.SplitReads(nil)
	if logs, err := live.LogsAvailable(filter, 1, 9); err != nil || len(logs) != 1 || string(logs[0].Data) != "new" {
		t.Fatalf("live LogsAvailable result = %+v, %v", logs, err)
	}
}

func BenchmarkUpstreamHeaderByHash100K(b *testing.B) {
	chain := NewChain(b, 1)
	chain.Mine(100_000)
	upstream := chain.Client()
	hash := chain.Head().Hash
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, ok := upstream.HeaderByHash(hash); !ok {
			b.Fatal("head not found")
		}
	}
}

func TestUpstreamHeaderByHashUsesCurrentView(t *testing.T) {
	chain := NewChain(t, 1)
	header := chain.Mine(2)[1]
	upstream := chain.Client()

	got, ok := upstream.HeaderByHash(header.Hash)
	if !ok || got != header {
		t.Fatalf("HeaderByHash() = (%+v, %v), want (%+v, true)", got, ok, header)
	}
	if _, ok := upstream.HeaderByHash(core.Hash{1}); ok {
		t.Fatal("HeaderByHash() found an unknown hash")
	}
	upstream.Freeze()
	replacement := chain.Reorg(1, nil)[0]
	if got, ok := upstream.HeaderByHash(header.Hash); !ok || got != header {
		t.Fatalf("frozen HeaderByHash() = (%+v, %v), want (%+v, true)", got, ok, header)
	}
	if _, ok := upstream.HeaderByHash(replacement.Hash); ok {
		t.Fatal("frozen HeaderByHash() found a block mined after the freeze")
	}
	upstream.Lag(1)
	if _, ok := upstream.HeaderByHash(header.Hash); ok {
		t.Fatal("lagged HeaderByHash() found a hidden header")
	}
	upstream.Lag(0)
	upstream.Thaw()
	if _, ok := upstream.HeaderByHash(header.Hash); ok {
		t.Fatal("thawed HeaderByHash found a reorganised-away header")
	}
	tip := chain.Mine(1)[0]
	upstream.Lag(1)
	if _, ok := upstream.HeaderByHash(tip.Hash); ok {
		t.Fatal("lagged live HeaderByHash() found a hidden header")
	}
	upstream.Lag(0)
	if got, ok := upstream.HeaderByHash(tip.Hash); !ok || got != tip {
		t.Fatalf("live HeaderByHash() = (%+v, %v), want (%+v, true)", got, ok, tip)
	}
	if calls := upstream.Calls(); len(calls) != 0 {
		t.Fatalf("HeaderByHash recorded %d calls, want none", len(calls))
	}
}

func TestUpstreamLogsLimitsAndErrors(t *testing.T) {
	chain := NewChain(t, 55)
	address := sampleAddress(1)
	topic := sampleHash(2)
	chain.MineBlock(LogSpec{Address: address, Topics: []core.Hash{topic}})
	chain.MineBlock(LogSpec{Address: address, Topics: []core.Hash{topic}}, LogSpec{Address: sampleAddress(2)})
	u := chain.Client()
	filter := core.LogFilter{Addresses: []core.Address{address}, Topic0: []core.Hash{topic}}

	logs, anchor, err := u.Logs(context.Background(), filter, 0, 2)
	if err != nil || len(logs) != 2 || anchor.Number != 2 {
		t.Fatalf("Logs = %d, anchor %+v, %v", len(logs), anchor, err)
	}
	for _, log := range logs {
		if !log.BlockTime.IsZero() {
			t.Fatalf("BlockTime was populated: %s", log.BlockTime)
		}
	}
	_, _, err = u.Logs(context.Background(), filter, 2, 1)
	assertCoreError(t, err, core.KindInvalidRequest, MethodLogs, 55)
	_, _, err = u.Logs(context.Background(), filter, 0, 3)
	assertCoreError(t, err, core.KindNotFound, MethodLogs, 55)
	u.MaxRange(2)
	_, _, err = u.Logs(context.Background(), filter, 0, 2)
	assertCoreError(t, err, core.KindRangeTooLarge, MethodLogs, 55)
	u.MaxRange(100)
	u.MaxResults(1)
	_, _, err = u.Logs(context.Background(), filter, 0, 2)
	assertCoreError(t, err, core.KindResponseTooLarge, MethodLogs, 55)
	_, err = u.HeadersByNumbers(context.Background(), []uint64{0, 99})
	assertCoreError(t, err, core.KindNotFound, MethodHeadersByNumbers, 55)
}

func TestUpstreamLimitsHookAndSplitCanBeRemoved(t *testing.T) {
	chain := NewChain(t, 56)
	address := sampleAddress(1)
	filter := core.LogFilter{Addresses: []core.Address{address}}
	chain.MineBlock(LogSpec{Address: address, Data: []byte("old")})
	stale := chain.Client()
	stale.Freeze()
	chain.Reorg(1, []LogSpec{{Address: address, Data: []byte("new")}, {Address: address, Data: []byte("more")}})
	chain.MineBlock(LogSpec{Address: address})
	u := chain.Client()
	ctx := context.Background()

	u.MaxRange(1)
	_, _, err := u.Logs(ctx, filter, 1, 2)
	assertCoreError(t, err, core.KindRangeTooLarge, MethodLogs, 56)
	u.MaxRange(0)
	u.MaxResults(1)
	_, _, err = u.Logs(ctx, filter, 1, 2)
	assertCoreError(t, err, core.KindResponseTooLarge, MethodLogs, 56)
	u.MaxResults(0)
	if logs, _, err := u.Logs(ctx, filter, 1, 2); err != nil || len(logs) != 3 {
		t.Fatalf("Logs after the limits were removed = %d logs, %v", len(logs), err)
	}

	hooks := 0
	u.OnCall(func(Call) { hooks++ })
	if _, err := u.HeaderByNumber(ctx, 1); err != nil {
		t.Fatal(err)
	}
	u.OnCall(nil)
	if _, err := u.HeaderByNumber(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if hooks != 1 {
		t.Fatalf("callback ran %d times, want once: it was removed before the second call", hooks)
	}

	u.SplitReads(stale)
	split, anchor, err := u.Logs(ctx, filter, 1, 1)
	if err != nil || len(split) != 1 || split[0].BlockHash == anchor.Hash {
		t.Fatalf("split Logs = %+v, anchor %+v, %v", split, anchor, err)
	}
	u.SplitReads(nil)
	own, anchor, err := u.Logs(ctx, filter, 1, 1)
	if err != nil || len(own) != 2 || own[0].BlockHash != anchor.Hash {
		t.Fatalf("Logs after the split ended = %+v, anchor %+v, %v", own, anchor, err)
	}
}

func TestUpstreamSplitReadsCombinesForks(t *testing.T) {
	chain := NewChain(t, 66)
	address := sampleAddress(1)
	filter := core.LogFilter{Addresses: []core.Address{address}}
	oldHeader, oldLogs := chain.MineBlock(LogSpec{Address: address, Data: []byte("old")})
	old := chain.Client()
	old.Freeze()
	chain.Reorg(1, []LogSpec{{Address: address, Data: []byte("new")}})
	live := chain.Client()
	live.SplitReads(old)
	logs, anchor, err := live.Logs(context.Background(), filter, 1, 1)
	if err != nil || len(logs) != 1 {
		t.Fatalf("split Logs = %+v, %+v, %v", logs, anchor, err)
	}
	if logs[0].BlockHash != oldLogs[0].BlockHash || anchor.Hash == oldHeader.Hash || logs[0].BlockHash == anchor.Hash {
		t.Fatalf("split read did not combine forks: log %s anchor %s", logs[0].BlockHash, anchor.Hash)
	}
}

func TestUpstreamOnCallReorgBetweenReads(t *testing.T) {
	chain := NewChain(t, 77)
	address := sampleAddress(1)
	filter := core.LogFilter{Addresses: []core.Address{address}}
	oldHeader, _ := chain.MineBlock(LogSpec{Address: address})
	u := chain.Client()
	u.OnCall(func(call Call) {
		if call.Method == MethodHeadersByNumbers {
			chain.Reorg(1, []LogSpec{{Address: address, Data: []byte("replacement")}})
		}
	})
	logs, _, err := u.Logs(context.Background(), filter, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	headers, err := u.HeadersByNumbers(context.Background(), []uint64{1})
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 1 || logs[0].BlockHash != oldHeader.Hash || headers[0].Hash == oldHeader.Hash {
		t.Fatalf("reorg not visible between calls: logs %+v headers %+v", logs, headers)
	}
}

func TestUpstreamFailureCallsTransactionsAndContractCalls(t *testing.T) {
	chain := NewChain(t, 88)
	to := sampleAddress(8)
	spec := sampleLogSpec(1)
	spec.To = &to
	header, logs := chain.MineBlock(spec)
	u := chain.Client()
	u.Fail(MethodHeaderByNumber, errors.New("broken"), 2)
	for range 2 {
		_, err := u.HeaderByNumber(context.Background(), 1)
		assertCoreError(t, err, core.KindUnknown, MethodHeaderByNumber, 88)
	}
	if _, err := u.HeaderByNumber(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	tx, err := u.TransactionByHash(context.Background(), logs[0].TxHash)
	if err != nil || tx.To == nil || *tx.To != to {
		t.Fatalf("transaction = %+v, %v", tx, err)
	}
	chain.HandleCall(to, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
		if at.Number != 1 {
			t.Fatalf("call block = %d", at.Number)
		}
		return append(data, 1), nil
	})
	result, err := u.Call(context.Background(), to, []byte{4}, header.Ref())
	if err != nil || !reflect.DeepEqual(result, []byte{4, 1}) {
		t.Fatalf("Call = %v, %v", result, err)
	}
	result, err = u.Call(context.Background(), sampleAddress(9), nil, header.Ref())
	if err != nil || len(result) != 0 {
		t.Fatalf("unhandled Call = %v, %v", result, err)
	}
	calls := u.Calls()
	if len(calls) != 6 {
		t.Fatalf("recorded calls = %d", len(calls))
	}
}

func TestPinnerSelectionAndCounts(t *testing.T) {
	one := NewChain(t, 1).Client()
	twoChain := NewChain(t, 2)
	twoChain.Mine(1)
	two := twoChain.Client()
	pinner := NewPinner(one, two)
	pinner.Use(1)
	client, release, err := pinner.Pin(context.Background())
	if err != nil || client.ChainID() != 2 || pinner.PinsTaken() != 1 || pinner.PinsActive() != 1 {
		t.Fatalf("pin = %v, counts %d/%d", err, pinner.PinsTaken(), pinner.PinsActive())
	}
	release()
	release()
	if pinner.PinsActive() != 0 || pinner.PinsTaken() != 1 {
		t.Fatalf("released counts = %d/%d", pinner.PinsTaken(), pinner.PinsActive())
	}
	head, err := pinner.HeaderByTag(context.Background(), core.TagLatest)
	if err != nil || head.Number != 1 {
		t.Fatalf("delegated head = %+v, %v", head, err)
	}
}

func TestChainGroupsLabelledTransactionsAcrossReorg(t *testing.T) {
	chain := NewChain(t, 91, WithSeed("transactions"))
	chain.Mine(1)
	one := sampleLogSpec(1)
	one.Tx = "shared"
	two := one
	two.Address = sampleAddress(2)
	two.Data = []byte{2}
	unlabelled := sampleLogSpec(3)
	oldHeader, oldLogs := chain.MineBlock(unlabelled, one, two)
	if oldLogs[1].TxHash != oldLogs[2].TxHash || oldLogs[1].TxIndex != 1 || oldLogs[2].TxIndex != 1 {
		t.Fatalf("labelled log positions = %+v %+v", oldLogs[1], oldLogs[2])
	}
	if oldLogs[0].TxIndex != 0 || oldLogs[0].TxHash == oldLogs[1].TxHash {
		t.Fatalf("unlabelled log position = %+v", oldLogs[0])
	}
	oldView := chain.Client()
	oldView.Freeze()
	chain.Reorg(1, nil, []LogSpec{one, two, unlabelled})
	newHeader := chain.Head()
	newLogs := chain.CanonicalLogs(core.LogFilter{Addresses: []core.Address{one.Address, two.Address, unlabelled.Address}}, newHeader.Number, newHeader.Number)
	if len(newLogs) != 3 || newLogs[0].TxHash != oldLogs[1].TxHash || newHeader.Number == oldHeader.Number || newHeader.Hash == oldHeader.Hash {
		t.Fatalf("replacement transaction/logs = %+v", newLogs)
	}
	oldTx, err := oldView.TransactionByHash(context.Background(), oldLogs[1].TxHash)
	if err != nil || oldTx.BlockHash != oldHeader.Hash {
		t.Fatalf("old inclusion = %+v, %v", oldTx, err)
	}
	newTx, err := chain.Client().TransactionByHash(context.Background(), oldLogs[1].TxHash)
	if err != nil || newTx.BlockHash != newHeader.Hash || newTx.BlockNumber != newHeader.Number || newTx.Index != 0 {
		t.Fatalf("new inclusion = %+v, %v", newTx, err)
	}
	if newLogs[2].TxHash == oldLogs[0].TxHash {
		t.Fatal("unlabelled transaction kept its hash after moving")
	}
}

func TestChainRejectsRepeatedCanonicalTransactionLabel(t *testing.T) {
	recorder := newRecordingTB(t)
	chain := NewChain(recorder, 99)
	spec := sampleLogSpec(1)
	spec.Tx = "only-once"
	chain.MineBlock(spec)
	head := chain.Head()
	got, logs := chain.MineBlock(spec)
	testErrors, _, _ := recorder.counts()
	if testErrors != 1 || got != (core.Header{}) || logs != nil || chain.Head() != head {
		t.Fatalf("duplicate label result: errors=%d header=%+v logs=%v head=%+v", testErrors, got, logs, chain.Head())
	}
}

func TestChainFinalityInvariantsAndExplicitViolation(t *testing.T) {
	recorder := newRecordingTB(t)
	guarded := NewChain(recorder, 92)
	guarded.Mine(5)
	guarded.SetFinalized(3)
	guardedHead := guarded.Head()
	if replacements := guarded.Reorg(3, nil); replacements != nil {
		t.Fatalf("guarded Reorg returned replacements: %+v", replacements)
	}
	testErrors, _, _ := recorder.counts()
	if testErrors != 1 || guarded.Head() != guardedHead {
		t.Fatalf("guarded Reorg errors=%d head=%+v", testErrors, guarded.Head())
	}

	chain := NewChain(t, 92)
	chain.Mine(5)
	chain.SetFinalized(3)
	chain.SetSafe(4)
	oldFinalized, _ := chain.HeaderAt(3)
	chain.ReorgFinalized(3, nil, nil, nil)
	newFinalized, err := chain.Client().HeaderByTag(context.Background(), core.TagFinalized)
	if err != nil || newFinalized.Number != 3 || newFinalized.Hash == oldFinalized.Hash {
		t.Fatalf("explicit finalized reorg = %+v, %v", newFinalized, err)
	}
	safe, _ := chain.Client().HeaderByTag(context.Background(), core.TagSafe)
	if safe.Number < newFinalized.Number || safe.Number > chain.Head().Number {
		t.Fatalf("tags violate finalized <= safe <= head: %d <= %d <= %d", newFinalized.Number, safe.Number, chain.Head().Number)
	}
	chain.ReorgFinalized(4, nil)
	newFinalized, _ = chain.Client().HeaderByTag(context.Background(), core.TagFinalized)
	safe, _ = chain.Client().HeaderByTag(context.Background(), core.TagSafe)
	if newFinalized.Number != chain.Head().Number || safe.Number != chain.Head().Number {
		t.Fatalf("short finality violation tags = finalized %d safe %d head %d", newFinalized.Number, safe.Number, chain.Head().Number)
	}
}

func TestBlockTimestampChangesHash(t *testing.T) {
	one := NewChain(t, 93, WithGenesisTime(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)))
	two := NewChain(t, 93, WithGenesisTime(time.Date(2025, 1, 1, 0, 0, 1, 0, time.UTC)))
	if one.Head().Hash == two.Head().Hash {
		t.Fatal("different genesis timestamps produced the same hash")
	}
}

func TestChainSnapshotReusesImmutableBlockStorage(t *testing.T) {
	chain := NewChain(t, 97)
	chain.Mine(100)
	view := chain.snapshot()
	if &view.blocks[0] != &chain.blocks[0] {
		t.Fatal("snapshot copied the chain")
	}
	originalTip := view.blocks[len(view.blocks)-1].header
	chain.Reorg(1, nil)
	if view.blocks[len(view.blocks)-1].header != originalTip {
		t.Fatal("reorganization mutated an existing snapshot")
	}
}

func TestUpstreamCanceledContextConsumesNothing(t *testing.T) {
	chain := NewChain(t, 94)
	chain.Mine(1)
	u := chain.Client()
	hooks := 0
	u.OnCall(func(Call) { hooks++ })
	u.Fail(MethodHeaderByNumber, errors.New("scripted"), 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := u.HeaderByNumber(ctx, 1)
	assertCoreError(t, err, core.KindCanceled, MethodHeaderByNumber, 94)
	if hooks != 0 || len(u.Calls()) != 0 {
		t.Fatalf("canceled call consumed hook/history: hooks=%d calls=%d", hooks, len(u.Calls()))
	}
	_, err = u.HeaderByNumber(context.Background(), 1)
	assertCoreError(t, err, core.KindUnknown, MethodHeaderByNumber, 94)
	if hooks != 1 || len(u.Calls()) != 1 {
		t.Fatalf("live call did not consume script: hooks=%d calls=%d", hooks, len(u.Calls()))
	}
}

func TestUpstreamViewDoesNotInventFinality(t *testing.T) {
	chain := NewChain(t, 98)
	chain.Mine(3)
	chain.SetFinalized(2)
	u := chain.Client()
	snapshot := chain.snapshot()
	snapshot.blocks = snapshot.blocks[:2]
	u.frozen = &snapshot
	view := u.view()
	if view.finalized != 2 || view.safe != 2 || sliceHeight(view.blocks) != 1 {
		t.Fatalf("view rewrote tags: finalized=%d safe=%d head=%d", view.finalized, view.safe, sliceHeight(view.blocks))
	}
}

func TestPinnerOtherDistrustAndNoProvider(t *testing.T) {
	one := NewChain(t, 95).Client()
	two := NewChain(t, 95).Client()
	pinner := NewPinner(one, two)
	pinner.Use(1)
	selected, releaseSelected, err := pinner.Pin(context.Background())
	if err != nil || selected != two {
		t.Fatalf("selected pin = %T, %v", selected, err)
	}
	other, releaseOther, err := pinner.PinOther(context.Background(), selected)
	if err != nil || other != one {
		t.Fatalf("other pin = %T, %v", other, err)
	}
	if _, _, err := pinner.PinOther(context.Background(), selected, other); !errors.Is(err, core.ErrNoProvider) {
		t.Fatalf("fully avoided PinOther error = %v", err)
	}
	pinner.Distrust(selected, errors.New("contradiction"))
	if got := pinner.Distrusted(); !reflect.DeepEqual(got, []int{1}) {
		t.Fatalf("distrusted = %v", got)
	}
	releaseSelected()
	releaseOther()
	usable, releaseUsable, err := pinner.Pin(context.Background())
	if err != nil || usable != one {
		t.Fatalf("fallback pin = %T, %v", usable, err)
	}
	pinner.Distrust(usable, errors.New("second contradiction"))
	releaseUsable()
	if got := pinner.Distrusted(); !reflect.DeepEqual(got, []int{1, 0}) {
		t.Fatalf("distrusted order = %v", got)
	}
	if _, _, err := pinner.Pin(context.Background()); !errors.Is(err, core.ErrNoProvider) {
		t.Fatalf("all-distrusted Pin error = %v", err)
	}
	if _, _, err := pinner.PinOther(context.Background()); !errors.Is(err, core.ErrNoProvider) {
		t.Fatalf("all-distrusted PinOther error = %v", err)
	}
	if pinner.PinsTaken() != 3 || pinner.PinsActive() != 0 {
		t.Fatalf("pin counts = %d/%d", pinner.PinsTaken(), pinner.PinsActive())
	}
}

func TestConfigurationValidation(t *testing.T) {
	if _, err := encodeSeed([]byte("not supported")); err == nil {
		t.Fatal("WithSeed accepted a non-string, non-integer seed")
	}
	methods := []Method{MethodHeaderByNumber, MethodHeaderByTag, MethodHeadersByNumbers, MethodLogs, MethodTransactionByHash, MethodCall}
	for _, method := range methods {
		if !validMethod(method) {
			t.Fatalf("method %q was not recognized", method)
		}
	}
}

func TestUpstreamScriptingRejectsBadArguments(t *testing.T) {
	recorder := newRecordingTB(t)
	u := NewChain(recorder, 100).Client()
	u.Fail(MethodChainID, errors.New("cannot return it"), 1)
	u.Fail(MethodLogs, nil, 1)
	u.Fail(MethodLogs, errors.New("unused"), 0)
	u.Fail(Method("Unknown"), errors.New("unused"), 1)
	u.MaxResults(-1)
	u.DisableTag(core.BlockTag("unknown"))
	testErrors, _, _ := recorder.counts()
	if testErrors != 6 {
		t.Fatalf("bad scripts reported %d test errors, want 6", testErrors)
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.maxRange != 0 || u.maxResults != 0 || len(u.disabled) != 0 || u.split != nil || u.hook != nil || len(u.failures) != 0 {
		t.Fatal("a rejected script changed upstream state")
	}
}

func TestMethodNamesMatchChainClient(t *testing.T) {
	want := []Method{"ChainID", "HeaderByNumber", "HeaderByTag", "HeadersByNumbers", "Logs", "TransactionByHash", "Call"}
	got := []Method{MethodChainID, MethodHeaderByNumber, MethodHeaderByTag, MethodHeadersByNumbers, MethodLogs, MethodTransactionByHash, MethodCall}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("method names = %v", got)
	}
}

func TestPinnerCanceledContextsAreClassified(t *testing.T) {
	pinner := NewPinner(NewChain(t, 101).Client())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, test := range []struct {
		op  string
		pin func() error
	}{
		{op: "Pin", pin: func() error { _, _, err := pinner.Pin(ctx); return err }},
		{op: "PinOther", pin: func() error { _, _, err := pinner.PinOther(ctx); return err }},
	} {
		err := test.pin()
		var got *core.Error
		if !errors.As(err, &got) || got.Kind != core.KindCanceled || got.Op != test.op || got.ChainID != 101 || !errors.Is(err, context.Canceled) {
			t.Fatalf("%s error = %+v", test.op, err)
		}
	}
}

func TestChainMiningTransactionIndexWorkIsLinear(t *testing.T) {
	const blocks = 20_000
	chain := NewChain(t, 102)
	spec := sampleLogSpec(1)
	for range blocks {
		chain.MineBlock(spec)
	}
	appends, rebuildCopies := chain.transactions.work()
	if appends != blocks || rebuildCopies != 0 {
		t.Fatalf("transaction index work: appends=%d rebuild-copies=%d", appends, rebuildCopies)
	}
}

func BenchmarkChainMineBlocksWithLogs(b *testing.B) {
	chain := NewChain(b, 103)
	spec := sampleLogSpec(1)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		chain.MineBlock(spec)
	}
}

func BenchmarkUpstreamHeaderOnLongChain(b *testing.B) {
	chain := NewChain(b, 96)
	chain.Mine(100_000)
	upstream := chain.Client()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := upstream.HeaderByNumber(ctx, 100_000); err != nil {
			b.Fatal(err)
		}
	}
}

func assertCoreError(t *testing.T, err error, kind core.ErrorKind, method Method, chainID core.ChainID) {
	t.Helper()
	var got *core.Error
	if !errors.As(err, &got) {
		t.Fatalf("error %v is not *core.Error", err)
	}
	if got.Kind != kind || got.Op != string(method) || got.ChainID != chainID {
		t.Fatalf("error = %+v, want kind=%s op=%s chain=%d", got, kind, method, chainID)
	}
}

func sampleAddress(value byte) core.Address {
	var address core.Address
	address[len(address)-1] = value
	return address
}

func sampleHash(value byte) core.Hash {
	var hash core.Hash
	hash[len(hash)-1] = value
	return hash
}

func sampleLogSpec(value byte) LogSpec {
	to := sampleAddress(value + 10)
	return LogSpec{
		Address: sampleAddress(value), Topics: []core.Hash{sampleHash(value)}, Data: []byte{value},
		From: sampleAddress(value + 20), To: &to, Input: []byte{value + 30},
	}
}

func headers(chain *Chain) []core.Header {
	result := make([]core.Header, chain.Head().Number+1)
	for number := range result {
		result[number], _ = chain.HeaderAt(uint64(number))
	}
	return result
}
