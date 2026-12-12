package chain

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type modelCoverage struct {
	mined              int
	randomReorgs       int
	behindReorgs       int
	behindObservations int
	shorterReorgs      int
	fallbacksToR       int
	emptyWindows       int
	sparseWindows      int
	depthObservations  int
	safeObservations   int
	finalityViolations int
	finalitySameTag    int
	finalityRecorded   int
	finalityFallback   int
	violationsStored   int
	violationsEmpty    int
	headRaisedFinal    int
	headRaisedSafe     int
	safeRaised         int
	staleNoComparison  int
	staleMatchAbove    int
	staleMatchBelow    int
	lagged             int
	frozen             int
	contradictions     int
}

func (c modelCoverage) String() string {
	return fmt.Sprintf("mined=%d random_reorgs=%d behind=%d behind_reorgs=%d shorter=%d fallback_R=%d empty=%d sparse=%d depth=%d safe=%d violations=%d(tag=%d recorded=%d fallback=%d stored=%d empty=%d) stale_finality=%d/%d/%d head_raised_final=%d head_raised_safe=%d safe_raised=%d lagged=%d frozen=%d contradictions=%d",
		c.mined, c.randomReorgs, c.behindObservations, c.behindReorgs, c.shorterReorgs,
		c.fallbacksToR, c.emptyWindows, c.sparseWindows, c.depthObservations,
		c.safeObservations, c.finalityViolations, c.finalitySameTag, c.finalityRecorded,
		c.finalityFallback, c.violationsStored, c.violationsEmpty, c.staleNoComparison,
		c.staleMatchAbove, c.staleMatchBelow, c.headRaisedFinal,
		c.headRaisedSafe, c.safeRaised, c.lagged, c.frozen, c.contradictions)
}

func (c *modelCoverage) add(other modelCoverage) {
	c.mined += other.mined
	c.randomReorgs += other.randomReorgs
	c.behindReorgs += other.behindReorgs
	c.behindObservations += other.behindObservations
	c.shorterReorgs += other.shorterReorgs
	c.fallbacksToR += other.fallbacksToR
	c.emptyWindows += other.emptyWindows
	c.sparseWindows += other.sparseWindows
	c.depthObservations += other.depthObservations
	c.safeObservations += other.safeObservations
	c.finalityViolations += other.finalityViolations
	c.finalitySameTag += other.finalitySameTag
	c.finalityRecorded += other.finalityRecorded
	c.finalityFallback += other.finalityFallback
	c.violationsStored += other.violationsStored
	c.violationsEmpty += other.violationsEmpty
	c.headRaisedFinal += other.headRaisedFinal
	c.headRaisedSafe += other.headRaisedSafe
	c.safeRaised += other.safeRaised
	c.staleNoComparison += other.staleNoComparison
	c.staleMatchAbove += other.staleMatchAbove
	c.staleMatchBelow += other.staleMatchBelow
	c.lagged += other.lagged
	c.frozen += other.frozen
	c.contradictions += other.contradictions
}

func TestViewModelOracleCoversSparseLaggedShorterDepthSafeAndFinalityCases(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		coverage := runModelSeed(t, seed, core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true})
		coverage.add(runModelSeed(t, seed+10_000, core.FinalityPolicy{
			Mode: core.FinalityByDepth, Depth: 4, SafeTag: true,
		}))
		coverage.add(runModelFinalityCases(t, seed))
		coverage.add(runModelStaleFinalityCases(t, seed))
		assertModelCoverage(t, seed, coverage)
		t.Logf("seed %d coverage: %s", seed, coverage.String())
	}
}

func assertModelCoverage(t *testing.T, seed uint64, coverage modelCoverage) {
	t.Helper()
	checks := []struct {
		name  string
		count int
	}{
		{"mining", coverage.mined}, {"random reorganisation", coverage.randomReorgs},
		{"observation from behind", coverage.behindObservations},
		{"reorganisation while behind", coverage.behindReorgs},
		{"shorter reorganisation", coverage.shorterReorgs}, {"fallback to R", coverage.fallbacksToR},
		{"empty window", coverage.emptyWindows}, {"sparse window", coverage.sparseWindows},
		{"depth mode", coverage.depthObservations}, {"safe comparison", coverage.safeObservations},
		{"same-height tag violation", coverage.finalitySameTag},
		{"recorded-block read violation", coverage.finalityRecorded},
		{"walk fallback violation", coverage.finalityFallback},
		{"violation with stored blocks", coverage.violationsStored},
		{"violation with empty window", coverage.violationsEmpty},
		{"stale finality without a comparable block", coverage.staleNoComparison},
		{"stale finality above a match", coverage.staleMatchAbove},
		{"stale finality below a match", coverage.staleMatchBelow},
		{"head raised to final", coverage.headRaisedFinal},
		{"head raised to safe", coverage.headRaisedSafe}, {"safe raised to final", coverage.safeRaised},
		{"lagging upstream", coverage.lagged}, {"frozen upstream", coverage.frozen},
		{"contradicting finalized tag", coverage.contradictions},
	}
	var missing []string
	for _, check := range checks {
		if check.count == 0 {
			missing = append(missing, check.name)
		}
	}
	if len(missing) > 0 {
		t.Fatalf("seed %d missed required cases %v; counts: %s", seed, missing, coverage.String())
	}
}

func runModelSeed(t *testing.T, seed uint64, policy core.FinalityPolicy) modelCoverage {
	t.Helper()
	f := newViewFixtureWithConfig(t, policy, Config{ChainName: "model-chain", WalkBatchSize: 7})
	client := f.chain.Client()
	rng := rand.New(rand.NewPCG(seed, seed*7919)) // #nosec G404 -- reproducible model seed.
	coverage := modelCoverage{}
	frozen := false
	lag := uint64(0)

	for step := range 300 {
		mined := 1 + rng.IntN(3)
		f.chain.Mine(mined)
		coverage.mined += mined

		if step%61 == 12 && !frozen {
			client.Freeze()
			frozen = true
		}
		if step%61 == 17 && frozen {
			client.Thaw()
			frozen = false
		}
		if frozen {
			coverage.frozen++
		}

		position, positionKnown, err := f.store.Position(context.Background(), f.chainID)
		if err != nil {
			t.Fatalf("seed %d step %d read position (%s): %v", seed, step, coverage.String(), err)
		}
		protected := uint64(0)
		if positionKnown && position.FinalizedKnown {
			protected = position.Finalized.Number
			f.chain.SetFinalized(protected)
		}

		forcedBehind := step == 70
		forcedShorter := step == 130
		forcedFallback := step == 190
		didReorg := false
		if !frozen && (forcedBehind || forcedShorter || forcedFallback || step%23 == 9) {
			head := f.chain.Head().Number
			available := head - min(head, protected)
			if available > 0 {
				depth := 1 + rng.Uint64N(min(available, 6))
				replacements := int(depth) // #nosec G115 -- depth is at most six.
				switch {
				case forcedBehind:
					stored := canonicalHeaders(t, f.pool, f.chainID)
					depth = min(available, 4)
					if len(stored) >= 2 && head >= stored[len(stored)-2].Number {
						depth = min(available, head-stored[len(stored)-2].Number+1)
					}
					replacements = int(depth) // #nosec G115 -- depth is at most four.
				case forcedShorter:
					depth = min(available, 6)
					replacements = max(1, int(depth)-3)
				case forcedFallback:
					depth = available
					replacements = int(depth) // #nosec G115 -- model height remains bounded.
				}
				f.chain.Reorg(int(depth), emptyBlocks(replacements)...)
				didReorg = true
				coverage.randomReorgs++
				if forcedShorter {
					coverage.shorterReorgs++
				}
			}
		}

		if policy.Mode == core.FinalityByTag {
			head := f.chain.Head().Number
			if step%9 == 4 && head > protected {
				advance := 1 + rng.Uint64N(min(head-protected, 4))
				f.chain.SetFinalized(protected + advance)
				if policy.SafeTag {
					f.chain.SetSafe(min(head, protected+advance+1))
				}
			}
		}

		switch {
		case forcedBehind && didReorg:
			stored := canonicalHeaders(t, f.pool, f.chainID)
			head := f.chain.Head().Number
			if len(stored) >= 2 && head >= stored[len(stored)-2].Number {
				lag = head - stored[len(stored)-2].Number
			} else {
				lag = min(head, 4)
			}
		case forcedShorter, forcedFallback, didReorg:
			lag = 0
		case step%8 == 3:
			lag = 1 + rng.Uint64N(3)
			coverage.lagged++
		default:
			lag = 0
		}
		client.Lag(lag)

		storedBefore := canonicalHeaders(t, f.pool, f.chainID)
		if len(storedBefore) == 0 {
			coverage.emptyWindows++
		}
		if isSparse(storedBefore) {
			coverage.sparseWindows++
		}
		if policy.Mode == core.FinalityByDepth {
			coverage.depthObservations++
		}
		if policy.SafeTag {
			coverage.safeObservations++
		}

		observationClient := modelObservationClient(t, client, step)
		observationClient = generatedContradictoryFinalizedClient(t, observationClient, storedBefore, policy, step)
		truth := captureModelTruth(t, f, observationClient, policy)
		if truth.latest.Number < truth.reportedFinalized.Number {
			coverage.headRaisedFinal++
		}
		if truth.safe != nil && truth.safe.Number > max(truth.latest.Number, truth.reportedFinalized.Number) {
			coverage.headRaisedSafe++
		}
		if truth.safe != nil && truth.safe.Number < truth.monotonicFinalized.Number {
			coverage.safeRaised++
		}
		beforeBlocks := tableJSON(t, f.pool, `SELECT * FROM blocks WHERE chain_id=$1 ORDER BY number, hash`, f.chainID)
		beforeState := tableJSON(t, f.pool, `SELECT * FROM chain_state WHERE chain_id=$1`, f.chainID)
		observation, err := f.view.Observe(context.Background(), observationClient)
		if truth.inconsistent {
			if core.KindOf(err) != core.KindInconsistent {
				t.Fatalf("seed %d step %d Observe error = %v, want KindInconsistent (%s)", seed, step, err, coverage.String())
			}
			coverage.contradictions++
			afterBlocks := tableJSON(t, f.pool, `SELECT * FROM blocks WHERE chain_id=$1 ORDER BY number, hash`, f.chainID)
			afterState := tableJSON(t, f.pool, `SELECT * FROM chain_state WHERE chain_id=$1`, f.chainID)
			if beforeBlocks != afterBlocks || beforeState != afterState {
				t.Fatalf("seed %d step %d refused observation wrote rows (%s)", seed, step, coverage.String())
			}
			f.clock.Advance(time.Second)
			continue
		}
		if err != nil {
			t.Fatalf("seed %d step %d Observe (%s): %v", seed, step, coverage.String(), err)
		}
		assertModelTruth(t, seed, step, coverage, truth, observation)
		behind := observation.Tip != nil && observation.Head.Number < observation.Tip.Number
		if behind {
			coverage.behindObservations++
		}
		if behind && observation.Reorg != nil {
			coverage.behindReorgs++
		}
		if forcedFallback && observation.Reorg != nil && !observation.Reorg.BeyondFinality &&
			truth.recorded != nil && observation.Reorg.Ancestor == truth.recorded.Ref() {
			coverage.fallbacksToR++
		}
		afterBlocks := tableJSON(t, f.pool, `SELECT * FROM blocks WHERE chain_id=$1 ORDER BY number, hash`, f.chainID)
		afterState := tableJSON(t, f.pool, `SELECT * FROM chain_state WHERE chain_id=$1`, f.chainID)
		if beforeBlocks != afterBlocks || beforeState != afterState {
			t.Fatalf("seed %d step %d Observe wrote rows (%s)", seed, step, coverage.String())
		}

		if (observation.Reorg == nil || !observation.Reorg.BeyondFinality) && (!behind || observation.Reorg != nil) {
			applySparseModelObservation(t, f, client, observation, step)
		}
		assertModelWindow(t, f, client, observation.Head.Number, seed, step, coverage)
		f.clock.Advance(time.Second)
	}
	return coverage
}

type modelTruth struct {
	latest             core.Header
	reportedFinalized  core.Header
	taggedFinalized    *core.Header
	monotonicFinalized core.Header
	finalized          core.Header
	safe               *core.Header
	expectedSafe       *core.BlockRef
	head               core.Header
	tip                *core.BlockRef
	recorded           *core.Header
	stored             []core.Header
	served             map[uint64]core.Header
	matched            *core.BlockRef
	reorg              *core.Reorg
	inconsistent       bool
}

func generatedContradictoryFinalizedClient(
	t *testing.T,
	client core.ChainClient,
	stored []core.Header,
	policy core.FinalityPolicy,
	step int,
) core.ChainClient {
	t.Helper()
	if policy.Mode != core.FinalityByTag || step%47 != 17 || len(stored) == 0 {
		return client
	}
	ctx := context.Background()
	latest, err := client.HeaderByTag(ctx, core.TagLatest)
	if err != nil {
		t.Fatalf("prepare generated finalized contradiction: latest: %v", err)
	}
	var safe *core.Header
	if policy.SafeTag {
		header, safeErr := client.HeaderByTag(ctx, core.TagSafe)
		if safeErr != nil {
			t.Fatalf("prepare generated finalized contradiction: safe: %v", safeErr)
		}
		safe = &header
	}
	for _, candidate := range stored {
		if candidate.Number > latest.Number || candidate.Number == latest.Number ||
			(safe != nil && candidate.Number == safe.Number) {
			continue
		}
		served, readErr := client.HeaderByNumber(ctx, candidate.Number)
		if readErr != nil || served.Hash != candidate.Hash {
			continue
		}
		contradictory := candidate
		contradictory.Hash[0] ^= 0xff
		return &overriddenClient{ChainClient: client, byTag: func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
			if tag == core.TagFinalized {
				return contradictory, nil
			}
			return client.HeaderByTag(ctx, tag)
		}}
	}
	return client
}

func modelObservationClient(t *testing.T, client *testkit.Upstream, step int) core.ChainClient {
	t.Helper()
	if step != 40 && step != 80 && step != 120 {
		return client
	}
	ctx := context.Background()
	latest, err := client.HeaderByTag(ctx, core.TagLatest)
	if err != nil {
		t.Fatalf("prepare model tag override: %v", err)
	}
	finalized, err := client.HeaderByTag(ctx, core.TagFinalized)
	if err != nil {
		t.Fatalf("prepare model finalized override: %v", err)
	}
	return &overriddenClient{ChainClient: client, byTag: func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
		switch {
		case step == 40 && tag == core.TagLatest && finalized.Number > 0:
			return client.HeaderByNumber(ctx, finalized.Number-1)
		case step == 40 && tag == core.TagSafe:
			return client.HeaderByNumber(ctx, 0)
		case step == 80 && tag == core.TagLatest && latest.Number > 0:
			return client.HeaderByNumber(ctx, latest.Number-1)
		case step == 80 && tag == core.TagSafe:
			return latest, nil
		case step == 120 && tag == core.TagSafe:
			return client.HeaderByNumber(ctx, 0)
		default:
			return client.HeaderByTag(ctx, tag)
		}
	}}
}

func captureModelTruth(
	t *testing.T,
	f viewFixture,
	client core.ChainClient,
	policy core.FinalityPolicy,
) modelTruth {
	t.Helper()
	ctx := context.Background()
	latest, err := client.HeaderByTag(ctx, core.TagLatest)
	if err != nil {
		t.Fatalf("truth latest: %v", err)
	}
	reported := core.Header{}
	var taggedFinalized *core.Header
	if policy.Mode == core.FinalityByTag {
		tagged, tagErr := client.HeaderByTag(ctx, core.TagFinalized)
		if tagErr != nil {
			t.Fatalf("truth finalized tag: %v", tagErr)
		}
		target := subtractFloor(tagged.Number, policy.TagOffset)
		if target == tagged.Number {
			reported = tagged
		} else {
			reported, err = client.HeaderByNumber(ctx, target)
		}
		taggedFinalized = &tagged
	} else {
		reported, err = client.HeaderByNumber(ctx, subtractFloor(latest.Number, policy.Depth))
	}
	if err != nil {
		t.Fatalf("truth finalized block: %v", err)
	}
	var safe *core.Header
	if policy.SafeTag {
		value, safeErr := client.HeaderByTag(ctx, core.TagSafe)
		if safeErr != nil {
			t.Fatalf("truth safe tag: %v", safeErr)
		}
		safe = &value
	}
	head := latest
	if reported.Number > head.Number {
		head = reported
	}
	if safe != nil && safe.Number > head.Number {
		head = *safe
	}

	position, positionKnown, err := f.store.Position(ctx, f.chainID)
	if err != nil {
		t.Fatalf("truth position: %v", err)
	}
	truth := modelTruth{
		latest: latest, reportedFinalized: reported, monotonicFinalized: reported,
		finalized: reported, safe: safe, head: head,
		stored: canonicalHeaders(t, f.pool, f.chainID), served: make(map[uint64]core.Header),
	}
	truth.taggedFinalized = taggedFinalized
	if positionKnown && position.FinalizedKnown {
		recorded := core.Header{Number: position.Finalized.Number, Hash: position.Finalized.Hash, Time: position.FinalizedTime}
		truth.recorded = &recorded
		if recorded.Number > truth.monotonicFinalized.Number {
			truth.monotonicFinalized = recorded
			truth.finalized = recorded
		}
	}
	if safe != nil {
		expected := safe.Ref()
		if expected.Number < truth.monotonicFinalized.Number {
			expected = truth.monotonicFinalized.Ref()
		}
		truth.expectedSafe = &expected
	}
	if len(truth.stored) > 0 {
		tip := truth.stored[len(truth.stored)-1].Ref()
		truth.tip = &tip
	}
	for _, header := range truth.stored {
		if header.Number > head.Number {
			continue
		}
		served, readErr := client.HeaderByNumber(ctx, header.Number)
		if readErr != nil {
			t.Fatalf("truth stored block %d: %v", header.Number, readErr)
		}
		truth.served[header.Number] = served
	}
	if truth.recorded != nil && head.Number >= truth.recorded.Number {
		served, readErr := client.HeaderByNumber(ctx, truth.recorded.Number)
		if readErr != nil {
			t.Fatalf("truth recorded block %d: %v", truth.recorded.Number, readErr)
		}
		truth.served[truth.recorded.Number] = served
		if served.Hash != truth.recorded.Hash {
			truth.reorg = truth.beyondReorg(f)
			if truth.tip != nil && head.Number < truth.tip.Number {
				truth.finalized = *truth.recorded
			}
			return truth
		}
	}

	comparison := -1
	for i := len(truth.stored) - 1; i >= 0; i-- {
		if truth.stored[i].Number <= head.Number {
			comparison = i
			break
		}
	}
	if comparison >= 0 {
		contradicts := func(bound int) bool {
			answers := []core.Header{truth.reportedFinalized}
			if truth.taggedFinalized != nil &&
				(truth.taggedFinalized.Number != truth.reportedFinalized.Number || truth.taggedFinalized.Hash != truth.reportedFinalized.Hash) {
				answers = append(answers, *truth.taggedFinalized)
			}
			for _, answer := range answers {
				for i := 0; i <= bound; i++ {
					if truth.stored[i].Number == answer.Number && truth.stored[i].Hash != answer.Hash {
						return true
					}
				}
			}
			return false
		}
		candidate := truth.stored[comparison]
		if truth.served[candidate.Number].Hash == candidate.Hash {
			matched := candidate.Ref()
			truth.matched = &matched
			if contradicts(comparison) {
				truth.inconsistent = true
				return truth
			}
		} else {
			ancestor := -1
			for i := comparison - 1; i >= 0; i-- {
				if truth.served[truth.stored[i].Number].Hash == truth.stored[i].Hash {
					ancestor = i
					break
				}
			}
			switch {
			case ancestor >= 0:
				matched := truth.stored[ancestor].Ref()
				truth.matched = &matched
				if contradicts(ancestor) {
					truth.inconsistent = true
					return truth
				}
			case truth.recorded != nil:
				matched := truth.recorded.Ref()
				truth.matched = &matched
			default:
				t.Fatal("truth found no stored ancestor and no recorded finalized block")
			}
			truth.reorg = truth.ordinaryReorg(f)
		}
	}
	behind := truth.tip != nil && head.Number < truth.tip.Number
	if behind && truth.recorded != nil &&
		(truth.matched == nil || reported.Number > truth.matched.Number) {
		truth.finalized = *truth.recorded
	}
	return truth
}

func TestViewModelOracleChecksFinalizedContradictionOnlyAtStoredHeightAfterMatch(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[8], headers[10])
	base := f.chain.Client()

	for _, tc := range []struct {
		name         string
		height       int
		inconsistent bool
	}{
		{name: "stored height", height: 8, inconsistent: true},
		{name: "unstored height", height: 9, inconsistent: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			contradictory := headers[tc.height]
			contradictory.Hash[0] ^= 0xff
			client := &overriddenClient{ChainClient: base}
			client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
				if tag == core.TagFinalized {
					return contradictory, nil
				}
				return base.HeaderByTag(ctx, tag)
			}

			truth := captureModelTruth(t, f, client, core.FinalityPolicy{Mode: core.FinalityByTag})
			if truth.inconsistent != tc.inconsistent {
				t.Fatalf("model inconsistent = %v, want %v", truth.inconsistent, tc.inconsistent)
			}
			_, err := f.view.Observe(context.Background(), client)
			if tc.inconsistent && core.KindOf(err) != core.KindInconsistent {
				t.Fatalf("Observe() error = %v, want KindInconsistent", err)
			}
			if !tc.inconsistent && err != nil {
				t.Fatalf("Observe() error = %v, model accepts finalized height without a stored block", err)
			}
		})
	}
}

func (truth modelTruth) ordinaryReorg(f viewFixture) *core.Reorg {
	orphaned := make([]core.BlockRef, 0, len(truth.stored))
	for _, header := range truth.stored {
		if header.Number > truth.matched.Number {
			orphaned = append(orphaned, header.Ref())
		}
	}
	return &core.Reorg{
		ChainID: f.chainID, DetectedAt: f.clock.Now(), Ancestor: *truth.matched,
		Orphaned: orphaned, OldTip: truth.stored[len(truth.stored)-1].Ref(), NewHead: truth.head.Ref(),
	}
}

func (truth modelTruth) beyondReorg(f viewFixture) *core.Reorg {
	orphaned := []core.BlockRef{truth.recorded.Ref()}
	for _, header := range truth.stored {
		if header.Ref() != truth.recorded.Ref() {
			orphaned = append(orphaned, header.Ref())
		}
	}
	oldTip := truth.recorded.Ref()
	if len(truth.stored) > 0 {
		oldTip = truth.stored[len(truth.stored)-1].Ref()
	}
	return &core.Reorg{
		ChainID: f.chainID, DetectedAt: f.clock.Now(), Orphaned: orphaned,
		OldTip: oldTip, NewHead: truth.head.Ref(), BeyondFinality: true,
	}
}

func assertModelTruth(
	t *testing.T,
	seed uint64,
	step int,
	coverage modelCoverage,
	truth modelTruth,
	observation core.Observation,
) {
	t.Helper()
	prefix := fmt.Sprintf("seed %d step %d (%s)", seed, step, coverage.String())
	if observation.Head != truth.head || observation.Finalized != truth.finalized ||
		!sameBlockRefPointer(observation.Safe, truth.expectedSafe) || !sameBlockRefPointer(observation.Tip, truth.tip) {
		t.Fatalf("%s observation position differs from scripted truth: got head=%v final=%v safe=%v tip=%v; want head=%v final=%v safe=%v tip=%v",
			prefix, observation.Head.Ref(), observation.Finalized.Ref(), observation.Safe, observation.Tip,
			truth.head.Ref(), truth.finalized.Ref(), truth.expectedSafe, truth.tip)
	}
	if !sameModelReorg(observation.Reorg, truth.reorg) {
		t.Fatalf("%s reorg = %#v, scripted truth %#v", prefix, observation.Reorg, truth.reorg)
	}
	if truth.recorded != nil && observation.Head.Number >= truth.recorded.Number {
		served := truth.served[truth.recorded.Number]
		replaced := served.Hash != truth.recorded.Hash
		if replaced != (observation.Reorg != nil && observation.Reorg.BeyondFinality) {
			t.Fatalf("%s recorded finalized replacement=%v but reorg=%#v", prefix, replaced, observation.Reorg)
		}
	}
	if observation.Reorg != nil {
		return
	}
	for _, stored := range truth.stored {
		if stored.Number <= observation.Head.Number && truth.served[stored.Number].Hash != stored.Hash {
			t.Fatalf("%s no reorg although stored block %d is not on the served chain", prefix, stored.Number)
		}
	}
	behind := truth.tip != nil && observation.Head.Number < truth.tip.Number
	if behind && truth.recorded != nil && observation.Finalized.Ref() != truth.recorded.Ref() && len(truth.stored) > 0 {
		if truth.matched == nil || observation.Finalized.Number > truth.matched.Number {
			t.Fatalf("%s finalized block %d is not known to precede a matched stored block (R=%v matched=%v head=%d tip=%v stored=%v)",
				prefix, observation.Finalized.Number, truth.recorded.Ref(), truth.matched, observation.Head.Number,
				truth.tip, blockRefs(truth.stored))
		}
	}
}

func sameBlockRefPointer(a, b *core.BlockRef) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func sameModelReorg(a, b *core.Reorg) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.ChainID == b.ChainID && a.DetectedAt.Equal(b.DetectedAt) && a.Ancestor == b.Ancestor &&
		slices.Equal(a.Orphaned, b.Orphaned) && a.OldTip == b.OldTip && a.NewHead == b.NewHead &&
		a.BeyondFinality == b.BeyondFinality
}

func runModelFinalityCases(t *testing.T, seed uint64) modelCoverage {
	t.Helper()
	coverage := modelCoverage{}
	for _, withStored := range []bool{false, true} {
		chain := testkit.NewChain(t, core.ChainID(800+seed))
		headers := mineHeaders(chain, 6)
		window := newModelWindow(headers[2], nil)
		if withStored {
			window.headers = []core.Header{headers[4], headers[6]}
		}
		chain.ReorgFinalized(5, emptyBlocks(5)...)
		chain.SetFinalized(2)
		assertModelBeyondFinality(t, chain, window)
		coverage.finalitySameTag++
		coverage.finalityViolations++
		if withStored {
			coverage.violationsStored++
		} else {
			coverage.violationsEmpty++
		}
	}
	for _, behindStored := range []bool{false, true} {
		chain := testkit.NewChain(t, core.ChainID(900+seed))
		headers := mineHeaders(chain, 6)
		window := newModelWindow(headers[4], nil)
		if behindStored {
			window.headers = []core.Header{headers[5], headers[6]}
		}
		chain.ReorgFinalized(3, emptyBlocks(3)...)
		chain.SetFinalized(2)
		client := chain.Client()
		if behindStored {
			client.Lag(2)
		}
		assertModelBeyondFinalityWithClient(t, chain, window, client)
		coverage.finalityRecorded++
		coverage.finalityViolations++
		if behindStored {
			coverage.violationsStored++
		} else {
			coverage.violationsEmpty++
		}
	}
	chain := testkit.NewChain(t, core.ChainID(1000+seed))
	headers := mineHeaders(chain, 6)
	window := newModelWindow(headers[2], []core.Header{headers[4], headers[6]})
	chain.ReorgFinalized(5, emptyBlocks(5)...)
	chain.SetFinalized(3)
	assertModelBeyondFinality(t, chain, window)
	coverage.finalityFallback++
	coverage.finalityViolations++
	coverage.violationsStored++
	return coverage
}

func runModelStaleFinalityCases(t *testing.T, seed uint64) modelCoverage {
	t.Helper()
	coverage := modelCoverage{}

	chain := testkit.NewChain(t, core.ChainID(1100+seed))
	headers := mineHeaders(chain, 10)
	window := newModelWindow(headers[2], []core.Header{headers[9], headers[10]})
	chain.Reorg(8, emptyBlocks(5)...)
	chain.SetFinalized(5)
	observation := observeModelWindow(t, chain.Client(), window)
	assertModelRecordedFinalized(t, observation, headers[2])
	coverage.staleNoComparison++

	chain = testkit.NewChain(t, core.ChainID(1200+seed))
	headers = mineHeaders(chain, 10)
	window = newModelWindow(headers[2], []core.Header{headers[4], headers[9], headers[10]})
	chain.Reorg(6, emptyBlocks(3)...)
	chain.SetFinalized(6)
	observation = observeModelWindow(t, chain.Client(), window)
	assertModelRecordedFinalized(t, observation, headers[2])
	coverage.staleMatchAbove++

	chain = testkit.NewChain(t, core.ChainID(1300+seed))
	headers = mineHeaders(chain, 10)
	window = newModelWindow(headers[2], []core.Header{headers[4], headers[9], headers[10]})
	chain.SetFinalized(6)
	client := chain.Client()
	client.Lag(3)
	observation = observeModelWindow(t, client, window)
	if observation.Reorg != nil || observation.Finalized != headers[3] {
		t.Fatalf("stale matched observation = %#v, want upstream finalized header %#v", observation, headers[3])
	}
	coverage.staleMatchBelow++
	return coverage
}

func assertModelRecordedFinalized(t *testing.T, observation core.Observation, recorded core.Header) {
	t.Helper()
	if observation.Reorg != nil || observation.Finalized.Ref() != recorded.Ref() || observation.Finalized.Time != recorded.Time {
		t.Fatalf("stale observation = %#v, want recorded finalized block %v at %v",
			observation, recorded.Ref(), recorded.Time)
	}
}

func observeModelWindow(t *testing.T, client core.ChainClient, window *modelWindow) core.Observation {
	t.Helper()
	view, err := NewView(client.ChainID(), core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true}, window,
		testkit.NewClock(storeTestTime), Config{ChainName: "model-stale"}, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("NewView(): %v", err)
	}
	observation, err := view.Observe(context.Background(), client)
	if err != nil {
		t.Fatalf("Observe stale case: %v", err)
	}
	return observation
}

type modelWindow struct {
	position core.ChainPosition
	headers  []core.Header
}

func newModelWindow(recorded core.Header, headers []core.Header) *modelWindow {
	return &modelWindow{
		position: core.ChainPosition{
			ChainID: 1, FinalizedKnown: true, Finalized: recorded.Ref(),
			FinalizedTime: recorded.Time, FinalizedObservedAt: storeTestTime,
		},
		headers: slices.Clone(headers),
	}
}

func (w *modelWindow) Tip(context.Context, core.ChainID) (core.Header, bool, error) {
	if len(w.headers) == 0 {
		return core.Header{}, false, nil
	}
	return w.headers[len(w.headers)-1], true, nil
}

func (w *modelWindow) Position(context.Context, core.ChainID) (core.ChainPosition, bool, error) {
	return w.position, true, nil
}

func (w *modelWindow) Descending(
	_ context.Context,
	_ core.ChainID,
	below uint64,
	limit int,
) ([]core.Header, error) {
	result := make([]core.Header, 0, min(limit, len(w.headers)))
	for i := len(w.headers) - 1; i >= 0 && len(result) < limit; i-- {
		if w.headers[i].Number < below {
			result = append(result, w.headers[i])
		}
	}
	return result, nil
}

func assertModelBeyondFinality(t *testing.T, chain *testkit.Chain, window *modelWindow) {
	t.Helper()
	assertModelBeyondFinalityWithClient(t, chain, window, chain.Client())
}

func assertModelBeyondFinalityWithClient(
	t *testing.T,
	_ *testkit.Chain,
	window *modelWindow,
	client core.ChainClient,
) {
	t.Helper()
	view, err := NewView(client.ChainID(), core.FinalityPolicy{Mode: core.FinalityByTag}, window,
		testkit.NewClock(storeTestTime), Config{ChainName: "model-finality"}, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("NewView(): %v", err)
	}
	observation, err := view.Observe(context.Background(), client)
	if err != nil {
		t.Fatalf("Observe finality case: %v", err)
	}
	if observation.Reorg == nil || !observation.Reorg.BeyondFinality {
		t.Fatalf("finality case observation = %#v, want BeyondFinality", observation)
	}
	// docs/spec/ARCHITECTURE.md section 6.3: no ancestor, the recorded
	// finalized block followed by every stored block, and the stored tip, or
	// the recorded block when nothing is stored, as the old tip.
	latest, err := client.HeaderByTag(context.Background(), core.TagLatest)
	if err != nil {
		t.Fatalf("finality case latest: %v", err)
	}
	want := core.Reorg{
		ChainID: client.ChainID(), DetectedAt: storeTestTime,
		Orphaned: append([]core.BlockRef{window.position.Finalized}, blockRefs(window.headers)...),
		OldTip:   window.position.Finalized, NewHead: latest.Ref(), BeyondFinality: true,
	}
	if len(window.headers) > 0 {
		want.OldTip = window.headers[len(window.headers)-1].Ref()
	}
	if !sameModelReorg(observation.Reorg, &want) {
		t.Fatalf("finality case reorg = %#v, want %#v", observation.Reorg, want)
	}
}

func applySparseModelObservation(
	t *testing.T,
	f viewFixture,
	client *testkit.Upstream,
	observation core.Observation,
	step int,
) {
	t.Helper()
	start := observation.Finalized.Number + 1
	if observation.Reorg != nil {
		start = max(start, observation.Reorg.Ancestor.Number+1)
	} else if observation.Tip != nil {
		start = max(start, observation.Tip.Number+1)
	}
	var appendHeaders []core.Header
	if observation.Head.Number >= start &&
		(observation.Tip == nil || observation.Head.Number >= observation.Tip.Number || observation.Reorg != nil) {
		var numbers []uint64
		for number := start; number <= observation.Head.Number; number++ {
			if number == observation.Head.Number || (number+uint64(step))%3 == 0 { // #nosec G115 -- step is non-negative.
				numbers = append(numbers, number)
			}
			if number == ^uint64(0) {
				break
			}
		}
		var err error
		appendHeaders, err = client.HeadersByNumbers(context.Background(), numbers)
		if err != nil {
			t.Fatalf("read sparse model range: %v", err)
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
	visibleHead uint64,
	seed uint64,
	step int,
	coverage modelCoverage,
) {
	t.Helper()
	headers := canonicalHeaders(t, f.pool, f.chainID)
	position, known, err := f.store.Position(context.Background(), f.chainID)
	if err != nil {
		t.Fatalf("seed %d step %d read applied position (%s): %v", seed, step, coverage.String(), err)
	}
	finalized := uint64(0)
	if known && position.FinalizedKnown {
		finalized = position.Finalized.Number
	}
	var previous uint64
	for i, stored := range headers {
		if i > 0 && stored.Number <= previous {
			t.Fatalf("seed %d step %d canonical heights not ascending (%s): %#v", seed, step, coverage.String(), headers)
		}
		if stored.Number <= finalized {
			t.Fatalf("seed %d step %d retained block %d through final %d (%s)",
				seed, step, stored.Number, finalized, coverage.String())
		}
		if stored.Number > visibleHead {
			previous = stored.Number
			continue
		}
		upstream, err := client.HeaderByNumber(context.Background(), stored.Number)
		if err != nil {
			t.Fatalf("seed %d step %d pinned upstream lacks %d (%s): %v",
				seed, step, stored.Number, coverage.String(), err)
		}
		if upstream.Hash != stored.Hash {
			t.Fatalf("seed %d step %d stored block %d is off pinned chain (%s)",
				seed, step, stored.Number, coverage.String())
		}
		previous = stored.Number
	}
	duplicates := countRows(t, f.pool, `SELECT count(*) FROM (
SELECT number FROM blocks WHERE chain_id=$1 AND canonical GROUP BY number HAVING count(*) > 1
) duplicates`, f.chainID)
	if duplicates != 0 {
		t.Fatalf("seed %d step %d duplicate canonical heights=%d (%s)", seed, step, duplicates, coverage.String())
	}
}

func isSparse(headers []core.Header) bool {
	for i := 1; i < len(headers); i++ {
		if headers[i].Number > headers[i-1].Number+1 {
			return true
		}
	}
	return false
}
