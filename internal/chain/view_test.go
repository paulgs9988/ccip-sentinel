package chain

import (
	"context"
	"fmt"
	"math/rand/v2" //nolint:depguard // The deterministic model requires an explicitly seeded pseudo-random source.
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestFinalizedHeightAppliesTagDepthAndGenesisFloor(t *testing.T) {
	tests := []struct {
		name   string
		policy core.FinalityPolicy
		head   uint64
		tagged uint64
		want   uint64
	}{
		{name: "tag", policy: core.FinalityPolicy{Mode: core.FinalityByTag}, head: 20, tagged: 12, want: 12},
		{name: "tag offset", policy: core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: 3}, head: 20, tagged: 12, want: 9},
		{name: "tag offset before genesis", policy: core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: 30}, head: 20, tagged: 12, want: 0},
		{name: "depth", policy: core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 4}, head: 20, tagged: 0, want: 16},
		{name: "depth before genesis", policy: core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 30}, head: 20, tagged: 0, want: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := finalizedHeight(test.policy, test.head, test.tagged)
			if err != nil || got != test.want {
				t.Fatalf("finalizedHeight() = (%d, %v), want (%d, nil)", got, err, test.want)
			}
		})
	}
}

func TestViewConfigUsesDocumentedWalkBatchDefault(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	if f.view.config.WalkBatchSize != DefaultWalkBatchSize {
		t.Fatalf("walk batch size = %d, want default %d", f.view.config.WalkBatchSize, DefaultWalkBatchSize)
	}
	if err := (Config{ChainName: "test", WalkBatchSize: -1}).Validate(); core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("negative batch validation = %v, want KindInvalidRequest", err)
	}
}

func TestViewFirstObservationOnEmptyWindow(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	f.chain.Mine(6)
	f.chain.SetFinalized(3)
	observation := requireObservation(t, f.view, f.chain.Client())
	if observation.Tip != nil || observation.Reorg != nil ||
		observation.Head != f.chain.Head() || observation.Finalized.Number != 3 ||
		!observation.ObservedAt.Equal(f.clock.Now()) {
		t.Fatalf("first observation = %#v", observation)
	}
}

func TestViewTagPolicyUsesFinalizedTag(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	f.chain.Mine(9)
	f.chain.SetFinalized(4)
	observation := requireObservation(t, f.view, f.chain.Client())
	want, _ := f.chain.HeaderAt(4)
	if !headerEqual(observation.Finalized, want) {
		t.Fatalf("finalized = %#v, want %#v", observation.Finalized, want)
	}
}

func TestViewTagPolicyWithOffsetReadsOffsetBlock(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: 2})
	f.chain.Mine(9)
	f.chain.SetFinalized(6)
	client := f.chain.Client()
	observation := requireObservation(t, f.view, client)
	want, _ := f.chain.HeaderAt(4)
	if !headerEqual(observation.Finalized, want) {
		t.Fatalf("finalized = %#v, want %#v", observation.Finalized, want)
	}
	if countMethod(client.Calls(), testkit.MethodHeaderByNumber) != 1 {
		t.Fatalf("offset finality calls = %#v", client.Calls())
	}
}

func TestViewDepthPolicyReadsHeadMinusDepth(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 3})
	f.chain.Mine(9)
	client := f.chain.Client()
	observation := requireObservation(t, f.view, client)
	want, _ := f.chain.HeaderAt(6)
	if !headerEqual(observation.Finalized, want) {
		t.Fatalf("finalized = %#v, want %#v", observation.Finalized, want)
	}
	if countMethod(client.Calls(), testkit.MethodHeaderByNumber) != 1 {
		t.Fatalf("depth finality calls = %#v", client.Calls())
	}
}

func TestViewChainShorterThanDepthFinalizesGenesis(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 20})
	f.chain.Mine(3)
	observation := requireObservation(t, f.view, f.chain.Client())
	genesis, _ := f.chain.HeaderAt(0)
	if !headerEqual(observation.Finalized, genesis) {
		t.Fatalf("finalized = %#v, want genesis %#v", observation.Finalized, genesis)
	}
}

func TestViewRaisesHeadWhenFinalizedOrSafeIsAboveReportedHead(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true})
	f.chain.Mine(10)
	f.chain.SetFinalized(8)
	f.chain.SetSafe(9)
	client := f.chain.Client()
	client.OnCall(func(call testkit.Call) {
		switch {
		case call.Method == testkit.MethodHeaderByTag && call.Tag == core.TagLatest:
			client.Lag(5)
		case call.Method == testkit.MethodHeaderByTag:
			client.Lag(0)
		}
	})
	observation := requireObservation(t, f.view, client)
	want, _ := f.chain.HeaderAt(9)
	if observation.Head.Ref() != want.Ref() {
		t.Fatalf("head = %v, want highest reported block %v", observation.Head.Ref(), want.Ref())
	}
}

func TestViewRaisesSafeWhenItIsBelowFinalized(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true})
	f.chain.Mine(10)
	f.chain.SetFinalized(8)
	f.chain.SetSafe(9)
	client := f.chain.Client()
	client.OnCall(func(call testkit.Call) {
		if call.Method == testkit.MethodHeaderByTag && call.Tag == core.TagSafe {
			client.Lag(5)
		} else {
			client.Lag(0)
		}
	})
	observation := requireObservation(t, f.view, client)
	if observation.Safe == nil || *observation.Safe != observation.Finalized.Ref() {
		t.Fatalf("safe = %v, finalized = %v", observation.Safe, observation.Finalized.Ref())
	}
}

func TestViewOmitsSafeWhenUpstreamRefusesSafeTag(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true})
	f.chain.Mine(4)
	client := f.chain.Client()
	client.DisableTag(core.TagSafe)
	observation := requireObservation(t, f.view, client)
	if observation.Safe != nil {
		t.Fatalf("safe = %v, want nil", observation.Safe)
	}
}

func TestViewLaggingUpstreamKeepsNewerRecordedFinalizedBlock(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(8)
	recordPosition(t, f, headers[10], headers[5], nil)
	client := f.chain.Client()
	client.Lag(5)
	observation := requireObservation(t, f.view, client)
	if observation.Finalized.Ref() != headers[5].Ref() || !observation.Finalized.Time.Equal(headers[5].Time) {
		t.Fatalf("finalized = %#v, want recorded %#v", observation.Finalized, headers[5])
	}
}

func TestViewNoReorganisationWhenStoredTipMatches(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 7)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[7], headers[2], nil)
	appendWindow(t, f, headers[4], headers[7])
	observation := requireObservation(t, f.view, f.chain.Client())
	if observation.Reorg != nil || observation.Tip == nil || *observation.Tip != headers[7].Ref() {
		t.Fatalf("observation = %#v", observation)
	}
}

func TestViewDetectsReorganisationOfDepthOne(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 6)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[6], headers[2], nil)
	appendWindow(t, f, headers[4], headers[5], headers[6])
	f.chain.Reorg(1, nil)
	observation := requireObservation(t, f.view, f.chain.Client())
	assertReorg(t, observation.Reorg, headers[5].Ref(), []core.BlockRef{headers[6].Ref()}, 1)
}

func TestViewDetectsDeepReorganisationOverSparseWindowWithUpperBoundDepth(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[3], headers[6], headers[10])
	f.chain.Reorg(5, emptyBlocks(5)...)
	observation := requireObservation(t, f.view, f.chain.Client())
	assertReorg(t, observation.Reorg, headers[3].Ref(), []core.BlockRef{headers[6].Ref(), headers[10].Ref()}, 7)
	if observation.Reorg.OldTip != headers[10].Ref() || observation.Reorg.NewHead != f.chain.Head().Ref() {
		t.Fatalf("reorg endpoints = %#v", observation.Reorg)
	}
}

func TestViewUsesRecordedFinalizedBlockWhenNothingInWindowSurvives(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 8)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[8], headers[2], nil)
	appendWindow(t, f, headers[5], headers[8])
	f.chain.Reorg(6, emptyBlocks(6)...)
	observation := requireObservation(t, f.view, f.chain.Client())
	assertReorg(t, observation.Reorg, headers[2].Ref(), []core.BlockRef{headers[5].Ref(), headers[8].Ref()}, 6)
}

func TestViewDetectsFinalizedBlockReplacementWithNonEmptyWindow(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 8)
	f.chain.SetFinalized(5)
	recordPosition(t, f, headers[8], headers[5], nil)
	appendWindow(t, f, headers[7], headers[8])
	f.chain.ReorgFinalized(4, emptyBlocks(4)...)
	observation := requireObservation(t, f.view, f.chain.Client())
	if observation.Reorg == nil || !observation.Reorg.BeyondFinality ||
		observation.Reorg.OldTip != headers[8].Ref() {
		t.Fatalf("finality reorg = %#v", observation.Reorg)
	}
}

func TestViewDetectsFinalizedBlockReplacementWithEmptyWindow(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 8)
	f.chain.SetFinalized(5)
	recordPosition(t, f, headers[8], headers[5], nil)
	f.chain.ReorgFinalized(4, emptyBlocks(4)...)
	observation := requireObservation(t, f.view, f.chain.Client())
	if observation.Reorg == nil || !observation.Reorg.BeyondFinality ||
		observation.Reorg.OldTip != headers[5].Ref() || len(observation.Reorg.Orphaned) == 0 {
		t.Fatalf("finality reorg = %#v", observation.Reorg)
	}
}

func TestViewUpstreamBehindStoredTipThatAgreesIsStaleWithoutReorg(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[6], headers[8])
	client := f.chain.Client()
	client.Lag(3)
	observation := requireObservation(t, f.view, client)
	if observation.Head.Number != 7 || observation.Reorg != nil {
		t.Fatalf("stale observation = %#v", observation)
	}
}

func TestViewUpstreamBehindWithNoStoredBlockAtOrBelowHeadIsStaleWithoutGuessing(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[8], headers[10])
	client := f.chain.Client()
	client.Lag(5)
	observation := requireObservation(t, f.view, client)
	if observation.Head.Number != 5 || observation.Reorg != nil {
		t.Fatalf("stale observation = %#v", observation)
	}
	if countMethod(client.Calls(), testkit.MethodHeaderByNumber) != 0 {
		t.Fatalf("unexpected block comparison calls: %#v", client.Calls())
	}
}

func TestViewUpstreamBehindStoredTipThatDisagreesDetectsReorg(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[6], headers[8])
	f.chain.Reorg(5, emptyBlocks(5)...)
	client := f.chain.Client()
	client.Lag(3)
	observation := requireObservation(t, f.view, client)
	assertReorg(t, observation.Reorg, headers[2].Ref(), []core.BlockRef{headers[6].Ref(), headers[8].Ref()}, 6)
}

func TestViewUpstreamBehindRecordedFinalizedBlockDoesNotAskForIt(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(6)
	recordPosition(t, f, headers[10], headers[6], nil)
	appendWindow(t, f, headers[8], headers[10])
	client := f.chain.Client()
	client.Lag(5)
	observation := requireObservation(t, f.view, client)
	if observation.Head.Number != 5 || observation.Finalized.Ref() != headers[6].Ref() || observation.Reorg != nil {
		t.Fatalf("behind-finalized observation = %#v", observation)
	}
	if countMethod(client.Calls(), testkit.MethodHeaderByNumber) != 0 {
		t.Fatalf("asked for an unavailable finalized block: %#v", client.Calls())
	}
}

func TestViewWalkLongerThanThreeBatchesUsesOneUpstreamCallPerBatch(t *testing.T) {
	f := newViewFixtureWithConfig(t, core.FinalityPolicy{Mode: core.FinalityByTag}, Config{
		ChainName: "test-chain", WalkBatchSize: 2,
	})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[0], nil)
	appendWindow(t, f, headers[1:]...)
	f.chain.Reorg(10, emptyBlocks(10)...)
	client := f.chain.Client()
	observation := requireObservation(t, f.view, client)
	assertReorg(t, observation.Reorg, headers[0].Ref(), blockRefs(headers[1:]), 10)
	if got := countMethod(client.Calls(), testkit.MethodHeadersByNumbers); got != 5 {
		t.Fatalf("batch calls = %d, want 5; calls = %#v", got, client.Calls())
	}
}

func TestViewSteadyStateUsesOnlyHeadFinalizedSafeAndTipReads(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true})
	headers := mineHeaders(f.chain, 6)
	f.chain.SetFinalized(2)
	f.chain.SetSafe(4)
	recordPosition(t, f, headers[6], headers[2], blockRefPointer(headers[4].Ref()))
	appendWindow(t, f, headers[4], headers[6])
	client := f.chain.Client()
	requireObservation(t, f.view, client)
	calls := client.Calls()
	if len(calls) != 4 {
		t.Fatalf("steady-state calls = %d, want 4: %#v", len(calls), calls)
	}
	want := []testkit.Method{
		testkit.MethodHeaderByTag, testkit.MethodHeaderByTag,
		testkit.MethodHeaderByTag, testkit.MethodHeaderByNumber,
	}
	for i := range want {
		if calls[i].Method != want[i] {
			t.Fatalf("call %d = %s, want %s", i, calls[i].Method, want[i])
		}
	}
}

func TestViewChainChangingBetweenCallsReturnsErrorOrFactsTrueWhenRead(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 6)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[6], headers[2], nil)
	appendWindow(t, f, headers[5], headers[6])
	client := f.chain.Client()
	changed := false
	client.OnCall(func(call testkit.Call) {
		if !changed && call.Method == testkit.MethodHeaderByNumber && call.Number == 6 {
			changed = true
			f.chain.Reorg(1, nil)
		}
	})
	observation, err := f.view.Observe(context.Background(), client)
	if err != nil {
		return
	}
	if observation.Reorg == nil || observation.Reorg.Ancestor != headers[5].Ref() ||
		observation.Reorg.OldTip != headers[6].Ref() || observation.Head.Ref() != headers[6].Ref() {
		t.Fatalf("mixed-call observation states facts not seen on a call: %#v", observation)
	}
}

func TestViewUpstreamErrorsPassThroughWithTheirKinds(t *testing.T) {
	tests := []struct {
		name   string
		policy core.FinalityPolicy
		method testkit.Method
		kind   core.ErrorKind
	}{
		{name: "head rate limit", policy: core.FinalityPolicy{Mode: core.FinalityByTag}, method: testkit.MethodHeaderByTag, kind: core.KindRateLimited},
		{name: "depth final not found", policy: core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 2}, method: testkit.MethodHeaderByNumber, kind: core.KindNotFound},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newViewFixture(t, test.policy)
			f.chain.Mine(5)
			client := f.chain.Client()
			upstreamErr := core.Errorf(test.kind, "scripted", "failure")
			client.Fail(test.method, upstreamErr, 1)
			_, err := f.view.Observe(context.Background(), client)
			if core.KindOf(err) != test.kind {
				t.Fatalf("Observe() error = %v (%s), want original %s", err, core.KindOf(err), test.kind)
			}
		})
	}
}

func TestViewErrorsWhenNoWindowBlockMatchesAndNoFinalizedBlockIsRecorded(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 4)
	appendWindow(t, f, headers[3], headers[4])
	f.chain.Reorg(2, emptyBlocks(2)...)
	_, err := f.view.Observe(context.Background(), f.chain.Client())
	if core.KindOf(err) != core.KindInconsistent {
		t.Fatalf("Observe() error = %v, want KindInconsistent", err)
	}
}

func TestViewObserveLeavesBlocksAndChainStateUntouched(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 7)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[7], headers[2], nil)
	appendWindow(t, f, headers[4], headers[7])
	f.chain.Reorg(2, emptyBlocks(2)...)
	beforeBlocks := tableJSON(t, f.pool, `SELECT * FROM blocks WHERE chain_id=$1 ORDER BY number, hash`, f.chainID)
	beforeState := tableJSON(t, f.pool, `SELECT * FROM chain_state WHERE chain_id=$1`, f.chainID)
	requireObservation(t, f.view, f.chain.Client())
	afterBlocks := tableJSON(t, f.pool, `SELECT * FROM blocks WHERE chain_id=$1 ORDER BY number, hash`, f.chainID)
	afterState := tableJSON(t, f.pool, `SELECT * FROM chain_state WHERE chain_id=$1`, f.chainID)
	if beforeBlocks != afterBlocks || beforeState != afterState {
		t.Fatalf("Observe changed rows\nblocks before=%s\nblocks after=%s\nstate before=%s\nstate after=%s",
			beforeBlocks, afterBlocks, beforeState, afterState)
	}
}

func TestViewMetricsUseConfiguredChainNameAndRecordReorgAndFinalityViolation(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 444})
	store, err := NewStore(pool, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	registry := prometheus.NewRegistry()
	clock := testkit.NewClock(storeTestTime)
	view, err := NewView(seed.ChainID, core.FinalityPolicy{Mode: core.FinalityByTag}, store, clock,
		Config{ChainName: "configured-chain"}, registry)
	if err != nil {
		t.Fatalf("NewView(): %v", err)
	}
	chain := testkit.NewChain(t, seed.ChainID)
	headers := mineHeaders(chain, 6)
	chain.SetFinalized(4)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: seed.ChainID, ObservedAt: storeTestTime, Head: headers[6], Finalized: headers[4],
		})
	})
	chain.ReorgFinalized(3, emptyBlocks(3)...)
	observation := requireObservation(t, view, chain.Client())
	if observation.Reorg == nil || !observation.Reorg.BeyondFinality {
		t.Fatalf("observation = %#v, want finality violation", observation)
	}

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather(): %v", err)
	}
	expected := map[string]bool{
		"sentinel_chain_observations_total":        false,
		"sentinel_chain_reorgs_total":              false,
		"sentinel_chain_reorg_depth_blocks":        false,
		"sentinel_chain_finality_violations_total": false,
	}
	for _, family := range families {
		if _, ok := expected[family.GetName()]; !ok {
			continue
		}
		expected[family.GetName()] = true
		if len(family.Metric) != 1 || metricLabel(family.Metric[0].Label, "chain") != "configured-chain" {
			t.Fatalf("metric %s labels = %#v", family.GetName(), family.Metric)
		}
		if family.GetName() == "sentinel_chain_observations_total" &&
			metricLabel(family.Metric[0].Label, "outcome") != "reorg" {
			t.Fatalf("observation metric = %#v, want outcome reorg", family.Metric[0])
		}
	}
	for name, found := range expected {
		if !found {
			t.Errorf("metric %s was not gathered", name)
		}
	}
}

func TestViewModelRandomMiningReorgLagFreezeAndFinalityPreservesWindowInvariants(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			f := newViewFixtureWithConfig(t, core.FinalityPolicy{Mode: core.FinalityByTag}, Config{
				ChainName: "model-chain", WalkBatchSize: 5,
			})
			rng := rand.New(rand.NewPCG(seed, seed*7919)) // #nosec G404 -- deterministic model randomness is deliberately reproducible.
			client := f.chain.Client()
			finalized := uint64(0)
			frozen := false
			lag := uint64(0)
			mined, reorganized, lagged, frozenSteps, finalityAdvanced := 0, 0, 0, 0, 0

			for step := range 300 {
				mining := 1 + rng.IntN(3)
				f.chain.Mine(mining)
				mined += mining

				if step%53 == 10 && !frozen {
					client.Freeze()
					frozen = true
				}
				if step%53 == 15 && frozen {
					client.Thaw()
					frozen = false
				}
				if frozen {
					frozenSteps++
				}

				didReorg := false
				head := f.chain.Head().Number
				if !frozen && step%11 == 7 && head > finalized {
					available := head - finalized
					maxDepth := min(available, 8)
					depth := 1 + rng.Uint64N(maxDepth)
					depthInt := int(depth) // #nosec G115 -- depth is bounded to at most eight above.
					f.chain.Reorg(depthInt, emptyBlocks(depthInt)...)
					reorganized++
					didReorg = true
				}

				head = f.chain.Head().Number
				if !frozen && step%13 == 4 && finalized < head {
					advance := 1 + rng.Uint64N(min(head-finalized, 5))
					finalized += advance
					f.chain.SetFinalized(finalized)
					finalityAdvanced++
				}

				switch {
				case didReorg:
					lag = 0
				case step%7 == 3:
					lag = 1 + rng.Uint64N(5)
					lagged++
				default:
					lag = 0
				}
				client.Lag(lag)

				beforeBlocks := tableJSON(t, f.pool, `SELECT * FROM blocks WHERE chain_id=$1 ORDER BY number, hash`, f.chainID)
				beforeState := tableJSON(t, f.pool, `SELECT * FROM chain_state WHERE chain_id=$1`, f.chainID)
				observation, err := f.view.Observe(context.Background(), client)
				if err != nil {
					t.Fatalf("step %d Observe(): %v", step, err)
				}
				if observation.Reorg != nil && observation.Reorg.BeyondFinality {
					t.Fatalf("step %d crossed finalized block: %#v", step, observation.Reorg)
				}
				afterObserveBlocks := tableJSON(t, f.pool, `SELECT * FROM blocks WHERE chain_id=$1 ORDER BY number, hash`, f.chainID)
				afterObserveState := tableJSON(t, f.pool, `SELECT * FROM chain_state WHERE chain_id=$1`, f.chainID)
				if beforeBlocks != afterObserveBlocks || beforeState != afterObserveState {
					t.Fatalf("step %d Observe changed stored rows", step)
				}

				applyModelObservation(t, f, client, observation)
				assertModelWindow(t, f, client, lag, observation.Finalized.Number, step)
				f.clock.Advance(time.Second)
			}

			if mined == 0 || reorganized == 0 || lagged == 0 || frozenSteps == 0 || finalityAdvanced == 0 {
				t.Fatalf("model coverage mined=%d reorgs=%d lagged=%d frozen=%d finalized=%d",
					mined, reorganized, lagged, frozenSteps, finalityAdvanced)
			}
		})
	}
}

func applyModelObservation(t *testing.T, f viewFixture, client *testkit.Upstream, observation core.Observation) {
	t.Helper()
	start := observation.Finalized.Number + 1
	if observation.Reorg != nil {
		start = max(start, observation.Reorg.Ancestor.Number+1)
	} else if observation.Tip != nil {
		start = max(start, observation.Tip.Number+1)
	}
	var appendHeaders []core.Header
	if observation.Head.Number >= start && (observation.Tip == nil || observation.Head.Number >= observation.Tip.Number || observation.Reorg != nil) {
		numbers := make([]uint64, observation.Head.Number-start+1)
		for i := range numbers {
			numbers[i] = start + uint64(i) // #nosec G115 -- the slice length is derived from this bounded range.
		}
		var err error
		appendHeaders, err = client.HeadersByNumbers(context.Background(), numbers)
		if err != nil {
			t.Fatalf("read model range %d..%d: %v", start, observation.Head.Number, err)
		}
	}
	requireTx(t, f.pool, func(tx pgx.Tx) error {
		if observation.Reorg != nil {
			if _, err := f.store.Orphan(context.Background(), tx, f.chainID,
				observation.Reorg.Ancestor.Number, observation.ObservedAt); err != nil {
				return err
			}
		}
		if err := f.store.Append(context.Background(), tx, f.chainID, appendHeaders, observation.ObservedAt); err != nil {
			return err
		}
		if err := f.store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: f.chainID, ObservedAt: observation.ObservedAt,
			Head: observation.Head, Safe: observation.Safe, Finalized: observation.Finalized,
		}); err != nil {
			return err
		}
		_, err := f.store.Prune(context.Background(), tx, f.chainID, observation.Finalized.Number)
		return err
	})
}

func assertModelWindow(
	t *testing.T,
	f viewFixture,
	client *testkit.Upstream,
	lag uint64,
	finalized uint64,
	step int,
) {
	t.Helper()
	client.Lag(0)
	defer client.Lag(lag)
	headers := canonicalHeaders(t, f.pool, f.chainID)
	var previous uint64
	for i, stored := range headers {
		if i > 0 && stored.Number <= previous {
			t.Fatalf("step %d canonical heights are not unique and ascending: %#v", step, headers)
		}
		if stored.Number <= finalized {
			t.Fatalf("step %d retained canonical block %d at or below finalized %d", step, stored.Number, finalized)
		}
		upstream, err := client.HeaderByNumber(context.Background(), stored.Number)
		if err != nil {
			t.Fatalf("step %d pinned upstream lacks stored block %d: %v", step, stored.Number, err)
		}
		if upstream.Hash != stored.Hash {
			t.Fatalf("step %d stored block %d is not a subsequence of pinned upstream", step, stored.Number)
		}
		previous = stored.Number
	}
	duplicates := countRows(t, f.pool, `SELECT count(*) FROM (
SELECT number FROM blocks WHERE chain_id=$1 AND canonical GROUP BY number HAVING count(*) > 1
) duplicates`, f.chainID)
	if duplicates != 0 {
		t.Fatalf("step %d has %d duplicate canonical heights", step, duplicates)
	}
}

type viewFixture struct {
	pool    *pgxpool.Pool
	store   *Store
	chainID core.ChainID
	chain   *testkit.Chain
	clock   *testkit.Clock
	view    *View
}

func newViewFixture(t *testing.T, policy core.FinalityPolicy) viewFixture {
	t.Helper()
	return newViewFixtureWithConfig(t, policy, Config{ChainName: "test-chain"})
}

func newViewFixtureWithConfig(t *testing.T, policy core.FinalityPolicy, cfg Config) viewFixture {
	t.Helper()
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 333})
	store, err := NewStore(pool, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	clock := testkit.NewClock(storeTestTime)
	view, err := NewView(seed.ChainID, policy, store, clock, cfg, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("NewView(): %v", err)
	}
	return viewFixture{
		pool: pool, store: store, chainID: seed.ChainID,
		chain: testkit.NewChain(t, seed.ChainID), clock: clock, view: view,
	}
}

func mineHeaders(chain *testkit.Chain, height int) []core.Header {
	headers := make([]core.Header, 1, height+1)
	headers[0], _ = chain.HeaderAt(0)
	return append(headers, chain.Mine(height)...)
}

func recordPosition(t *testing.T, f viewFixture, head, finalized core.Header, safe *core.BlockRef) {
	t.Helper()
	requireTx(t, f.pool, func(tx pgx.Tx) error {
		return f.store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: f.chainID, ObservedAt: storeTestTime,
			Head: head, Safe: safe, Finalized: finalized,
		})
	})
}

func appendWindow(t *testing.T, f viewFixture, headers ...core.Header) {
	t.Helper()
	requireTx(t, f.pool, func(tx pgx.Tx) error {
		return f.store.Append(context.Background(), tx, f.chainID, headers, storeTestTime)
	})
}

func requireObservation(t *testing.T, view *View, client core.ChainClient) core.Observation {
	t.Helper()
	observation, err := view.Observe(context.Background(), client)
	if err != nil {
		t.Fatalf("Observe(): %v", err)
	}
	return observation
}

func emptyBlocks(count int) [][]testkit.LogSpec {
	return make([][]testkit.LogSpec, count)
}

func blockRefs(headers []core.Header) []core.BlockRef {
	result := make([]core.BlockRef, len(headers))
	for i := range headers {
		result[i] = headers[i].Ref()
	}
	return result
}

func blockRefPointer(ref core.BlockRef) *core.BlockRef { return &ref }

func assertReorg(
	t *testing.T,
	reorg *core.Reorg,
	ancestor core.BlockRef,
	orphaned []core.BlockRef,
	depth uint64,
) {
	t.Helper()
	if reorg == nil {
		t.Fatal("Reorg is nil")
	}
	if reorg.Ancestor != ancestor || !slices.Equal(reorg.Orphaned, orphaned) ||
		reorg.Depth() != depth || reorg.BeyondFinality {
		t.Fatalf("reorg = %#v, want ancestor=%v orphaned=%v depth=%d beyond=false",
			reorg, ancestor, orphaned, depth)
	}
}

func countMethod(calls []testkit.Call, method testkit.Method) int {
	count := 0
	for _, call := range calls {
		if call.Method == method {
			count++
		}
	}
	return count
}

func metricLabel(labels []*dto.LabelPair, name string) string {
	for _, label := range labels {
		if label.GetName() == name {
			return label.GetValue()
		}
	}
	return ""
}

func tableJSON(t *testing.T, pool *pgxpool.Pool, query string, args ...any) string {
	t.Helper()
	wrapped := fmt.Sprintf("SELECT COALESCE(jsonb_agg(to_jsonb(q)), '[]'::jsonb)::text FROM (%s) q", query)
	var result string
	if err := pool.QueryRow(context.Background(), wrapped, args...).Scan(&result); err != nil {
		t.Fatalf("snapshot table: %v", err)
	}
	return result
}
