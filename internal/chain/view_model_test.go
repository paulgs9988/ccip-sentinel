package chain

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type modelCoverage struct {
	mined              int
	randomReorgs       int
	behindReorgs       int
	shorterReorgs      int
	fallbacksToR       int
	emptyWindows       int
	sparseWindows      int
	depthObservations  int
	safeObservations   int
	finalityViolations int
	lagged             int
	frozen             int
}

func (c modelCoverage) String() string {
	return fmt.Sprintf("mined=%d random_reorgs=%d behind_reorgs=%d shorter_reorgs=%d fallbacks_R=%d empty=%d sparse=%d depth=%d safe=%d finality_violations=%d lagged=%d frozen=%d",
		c.mined, c.randomReorgs, c.behindReorgs, c.shorterReorgs, c.fallbacksToR,
		c.emptyWindows, c.sparseWindows, c.depthObservations, c.safeObservations,
		c.finalityViolations, c.lagged, c.frozen)
}

func (c *modelCoverage) add(other modelCoverage) {
	c.mined += other.mined
	c.randomReorgs += other.randomReorgs
	c.behindReorgs += other.behindReorgs
	c.shorterReorgs += other.shorterReorgs
	c.fallbacksToR += other.fallbacksToR
	c.emptyWindows += other.emptyWindows
	c.sparseWindows += other.sparseWindows
	c.depthObservations += other.depthObservations
	c.safeObservations += other.safeObservations
	c.finalityViolations += other.finalityViolations
	c.lagged += other.lagged
	c.frozen += other.frozen
}

type modelPrediction struct {
	head      core.Header
	finalized core.Header
	reorg     *core.Reorg
	recorded  *core.Header
}

func TestViewModelOracleCoversSparseLaggedShorterDepthSafeAndFinalityCases(t *testing.T) {
	var total modelCoverage
	for seed := uint64(1); seed <= 5; seed++ {
		coverage := runModelSeed(t, seed)
		total.add(coverage)
	}
	missing := make([]string, 0)
	checks := []struct {
		name  string
		count int
	}{
		{"mining", total.mined},
		{"random reorganisation", total.randomReorgs},
		{"reorganisation while behind", total.behindReorgs},
		{"shorter reorganisation", total.shorterReorgs},
		{"fallback to R", total.fallbacksToR},
		{"empty window", total.emptyWindows},
		{"sparse window", total.sparseWindows},
		{"depth mode", total.depthObservations},
		{"safe tag", total.safeObservations},
		{"finality violation", total.finalityViolations},
		{"lagging upstream", total.lagged},
		{"frozen upstream", total.frozen},
	}
	for _, check := range checks {
		if check.count == 0 {
			missing = append(missing, check.name)
		}
	}
	if len(missing) > 0 {
		t.Fatalf("model missed required cases %v; totals: %s", missing, total.String())
	}
}

func runModelSeed(t *testing.T, seed uint64) modelCoverage {
	t.Helper()
	policy := core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true}
	if seed%2 == 0 {
		policy = core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 4}
	}
	f := newViewFixtureWithConfig(t, policy, Config{ChainName: "model-chain", WalkBatchSize: 7})
	client := f.chain.Client()
	rng := rand.New(rand.NewPCG(seed, seed*7919)) // #nosec G404 -- reproducible model seed.
	coverage := modelCoverage{}
	frozen := false
	lag := uint64(0)

	for step := range 300 {
		forcedFinalityViolation := policy.Mode == core.FinalityByTag && step == 299
		if !forcedFinalityViolation {
			mined := 1 + rng.IntN(3)
			f.chain.Mine(mined)
			coverage.mined += mined
		}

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
		if forcedFinalityViolation {
			client.Thaw()
			frozen = false
			client.Lag(0)
			lag = 0
			head := f.chain.Head().Number
			if protected > 0 && head >= protected {
				depth := int(head - protected + 1) // #nosec G115 -- bounded by the in-memory model chain.
				f.chain.ReorgFinalized(depth, emptyBlocks(depth)...)
			}
		} else if !frozen && (forcedBehind || forcedShorter || forcedFallback || step%23 == 9) {
			head := f.chain.Head().Number
			available := head - min(head, protected)
			if available > 0 {
				depth := 1 + rng.Uint64N(min(available, 6))
				replacements := int(depth) // #nosec G115 -- depth is at most six.
				switch {
				case forcedBehind:
					depth = min(available, 4)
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

		if policy.Mode == core.FinalityByTag && !forcedFinalityViolation {
			head := f.chain.Head().Number
			if step == 298 {
				client.Thaw()
				frozen = false
				client.Lag(0)
				lag = 0
				f.chain.SetFinalized(head)
				f.chain.SetSafe(head)
			} else if step%9 == 4 && head > protected {
				advance := 1 + rng.Uint64N(min(head-protected, 4))
				f.chain.SetFinalized(protected + advance)
				if policy.SafeTag {
					f.chain.SetSafe(min(head, protected+advance+1))
				}
			}
		}

		if !forcedFinalityViolation && step != 298 {
			switch {
			case forcedBehind && didReorg:
				lag = 1
				coverage.behindReorgs++
			case forcedShorter, forcedFallback, didReorg:
				lag = 0
			case step%8 == 3:
				lag = 1 + rng.Uint64N(3)
				coverage.lagged++
			default:
				lag = 0
			}
			client.Lag(lag)
		}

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

		prediction := modelOracle(t, f, client, policy)
		beforeBlocks := tableJSON(t, f.pool, `SELECT * FROM blocks WHERE chain_id=$1 ORDER BY number, hash`, f.chainID)
		beforeState := tableJSON(t, f.pool, `SELECT * FROM chain_state WHERE chain_id=$1`, f.chainID)
		observation, err := f.view.Observe(context.Background(), client)
		if err != nil {
			t.Fatalf("seed %d step %d Observe (%s): %v", seed, step, coverage.String(), err)
		}
		assertModelPrediction(t, seed, step, coverage, prediction, observation)
		if forcedBehind && didReorg && observation.Reorg == nil {
			t.Fatalf("seed %d step %d generated a behind reorganisation but did not observe it (%s)",
				seed, step, coverage.String())
		}
		if observation.Reorg != nil && observation.Reorg.BeyondFinality {
			coverage.finalityViolations++
		}
		if forcedFallback && observation.Reorg != nil && !observation.Reorg.BeyondFinality &&
			prediction.recorded != nil && observation.Reorg.Ancestor == prediction.recorded.Ref() {
			coverage.fallbacksToR++
		}
		afterBlocks := tableJSON(t, f.pool, `SELECT * FROM blocks WHERE chain_id=$1 ORDER BY number, hash`, f.chainID)
		afterState := tableJSON(t, f.pool, `SELECT * FROM chain_state WHERE chain_id=$1`, f.chainID)
		if beforeBlocks != afterBlocks || beforeState != afterState {
			t.Fatalf("seed %d step %d Observe wrote rows (%s)", seed, step, coverage.String())
		}

		if observation.Reorg == nil || !observation.Reorg.BeyondFinality {
			applySparseModelObservation(t, f, client, observation, step)
		}
		assertModelWindow(t, f, client, lag, observation.Finalized.Number, seed, step, coverage)
		f.clock.Advance(time.Second)
	}
	return coverage
}

func modelOracle(
	t *testing.T,
	f viewFixture,
	client *testkit.Upstream,
	policy core.FinalityPolicy,
) modelPrediction {
	t.Helper()
	ctx := context.Background()
	head, err := client.HeaderByTag(ctx, core.TagLatest)
	if err != nil {
		t.Fatalf("model oracle latest: %v", err)
	}
	reported := core.Header{}
	if policy.Mode == core.FinalityByTag {
		tagged, tagErr := client.HeaderByTag(ctx, core.TagFinalized)
		if tagErr != nil {
			t.Fatalf("model oracle finalized tag: %v", tagErr)
		}
		target := modelFloor(tagged.Number, policy.TagOffset)
		if target == tagged.Number {
			reported = tagged
		} else {
			reported, err = client.HeaderByNumber(ctx, target)
		}
	} else {
		reported, err = client.HeaderByNumber(ctx, modelFloor(head.Number, policy.Depth))
	}
	if err != nil {
		t.Fatalf("model oracle finalized block: %v", err)
	}
	var safe *core.Header
	if policy.SafeTag {
		value, safeErr := client.HeaderByTag(ctx, core.TagSafe)
		if safeErr != nil {
			t.Fatalf("model oracle safe tag: %v", safeErr)
		}
		safe = &value
	}
	head = modelHigher(head, reported)
	if safe != nil {
		head = modelHigher(head, *safe)
	}

	position, positionKnown, err := f.store.Position(ctx, f.chainID)
	if err != nil {
		t.Fatalf("model oracle position: %v", err)
	}
	prediction := modelPrediction{head: head, finalized: reported}
	if positionKnown && position.FinalizedKnown {
		recorded := core.Header{Number: position.Finalized.Number, Hash: position.Finalized.Hash, Time: position.FinalizedTime}
		prediction.recorded = &recorded
		if reported.Number < recorded.Number {
			prediction.finalized = recorded
		}
	}

	stored := canonicalHeaders(t, f.pool, f.chainID)
	comparison := -1
	for i := len(stored) - 1; i >= 0; i-- {
		if stored[i].Number <= head.Number {
			comparison = i
			break
		}
	}
	if prediction.recorded != nil {
		if reported.Number == prediction.recorded.Number && reported.Hash != prediction.recorded.Hash {
			prediction.reorg = modelBeyondReorg(f, prediction, stored)
			return prediction
		}
		if comparison < 0 && head.Number >= prediction.recorded.Number {
			atR, readErr := client.HeaderByNumber(ctx, prediction.recorded.Number)
			if readErr != nil {
				t.Fatalf("model oracle R: %v", readErr)
			}
			if atR.Hash != prediction.recorded.Hash {
				prediction.reorg = modelBeyondReorg(f, prediction, stored)
				return prediction
			}
		}
	}
	if len(stored) == 0 || comparison < 0 {
		return prediction
	}
	atComparison, err := client.HeaderByNumber(ctx, stored[comparison].Number)
	if err != nil {
		t.Fatalf("model oracle comparison: %v", err)
	}
	if atComparison.Hash == stored[comparison].Hash {
		return prediction
	}
	for i := comparison - 1; i >= 0; i-- {
		upstream, readErr := client.HeaderByNumber(ctx, stored[i].Number)
		if readErr != nil {
			t.Fatalf("model oracle walk: %v", readErr)
		}
		if upstream.Hash == stored[i].Hash {
			prediction.reorg = modelOrdinaryReorg(f, prediction, stored[i].Ref(), stored[i+1:])
			return prediction
		}
	}
	if prediction.recorded == nil {
		t.Fatal("model generated a non-empty window without recorded finality")
	}
	if reported.Number != prediction.recorded.Number {
		atR, readErr := client.HeaderByNumber(ctx, prediction.recorded.Number)
		if readErr != nil {
			t.Fatalf("model oracle fallback R: %v", readErr)
		}
		if atR.Hash != prediction.recorded.Hash {
			prediction.reorg = modelBeyondReorg(f, prediction, stored)
			return prediction
		}
	}
	prediction.reorg = modelOrdinaryReorg(f, prediction, prediction.recorded.Ref(), stored)
	return prediction
}

func modelHigher(a, b core.Header) core.Header {
	if b.Number > a.Number {
		return b
	}
	return a
}

func modelFloor(value, amount uint64) uint64 {
	if amount > value {
		return 0
	}
	return value - amount
}

func modelOrdinaryReorg(
	f viewFixture,
	prediction modelPrediction,
	ancestor core.BlockRef,
	orphaned []core.Header,
) *core.Reorg {
	refs := blockRefs(orphaned)
	return &core.Reorg{
		ChainID: f.chainID, DetectedAt: f.clock.Now(), Ancestor: ancestor,
		Orphaned: refs, OldTip: modelOldTip(prediction, orphaned), NewHead: prediction.head.Ref(),
	}
}

func modelBeyondReorg(f viewFixture, prediction modelPrediction, stored []core.Header) *core.Reorg {
	orphaned := []core.BlockRef{prediction.recorded.Ref()}
	for _, header := range stored {
		if header.Ref() != prediction.recorded.Ref() {
			orphaned = append(orphaned, header.Ref())
		}
	}
	oldTip := prediction.recorded.Ref()
	if len(stored) > 0 {
		oldTip = stored[len(stored)-1].Ref()
	}
	return &core.Reorg{
		ChainID: f.chainID, DetectedAt: f.clock.Now(), Orphaned: orphaned,
		OldTip: oldTip, NewHead: prediction.head.Ref(), BeyondFinality: true,
	}
}

func modelOldTip(prediction modelPrediction, orphaned []core.Header) core.BlockRef {
	if len(orphaned) > 0 {
		return orphaned[len(orphaned)-1].Ref()
	}
	return prediction.recorded.Ref()
}

func assertModelPrediction(
	t *testing.T,
	seed uint64,
	step int,
	coverage modelCoverage,
	prediction modelPrediction,
	observation core.Observation,
) {
	t.Helper()
	prefix := fmt.Sprintf("seed %d step %d (%s)", seed, step, coverage.String())
	if observation.Head != prediction.head {
		t.Fatalf("%s head = %#v, oracle %#v", prefix, observation.Head, prediction.head)
	}
	if observation.Finalized != prediction.finalized {
		t.Fatalf("%s finalized = %#v, oracle %#v", prefix, observation.Finalized, prediction.finalized)
	}
	if (observation.Reorg == nil) != (prediction.reorg == nil) {
		t.Fatalf("%s reorg = %#v, oracle %#v", prefix, observation.Reorg, prediction.reorg)
	}
	if observation.Reorg == nil {
		return
	}
	got, want := observation.Reorg, prediction.reorg
	if got.ChainID != want.ChainID || got.DetectedAt != want.DetectedAt || got.Ancestor != want.Ancestor ||
		!slices.Equal(got.Orphaned, want.Orphaned) || got.OldTip != want.OldTip ||
		got.NewHead != want.NewHead || got.BeyondFinality != want.BeyondFinality {
		t.Fatalf("%s reorg = %#v, oracle %#v", prefix, got, want)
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
	lag uint64,
	finalized uint64,
	seed uint64,
	step int,
	coverage modelCoverage,
) {
	t.Helper()
	client.Lag(0)
	defer client.Lag(lag)
	headers := canonicalHeaders(t, f.pool, f.chainID)
	var previous uint64
	for i, stored := range headers {
		if i > 0 && stored.Number <= previous {
			t.Fatalf("seed %d step %d canonical heights not ascending (%s): %#v", seed, step, coverage.String(), headers)
		}
		if stored.Number <= finalized {
			t.Fatalf("seed %d step %d retained block %d through final %d (%s)",
				seed, step, stored.Number, finalized, coverage.String())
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
