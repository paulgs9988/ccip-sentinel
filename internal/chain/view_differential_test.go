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

// A differential test of View.Observe against docs/spec/ARCHITECTURE.md
// section 6.3. A scripted chain is mined, reorganised (also onto shorter forks
// that carry the finalized block with them) and, once per run, made to replace
// the recorded finalized block. A sparse window follows it the way the live
// cycle does (sections 7.2 to 7.4), through an upstream that lags at random.
//
// Each observation is compared with two things worked out apart from View: the
// result of applying the steps of section 6.3 to the rows of the window and to
// what the upstream answers by number, and the block tree of the scripted
// chain, which says which block descends from which.

const (
	differentialSeeds = 12
	differentialSteps = 460
)

type differentialExpectation struct {
	head      core.BlockRef
	finalized core.BlockRef
	safe      *core.BlockRef
	tip       *core.BlockRef
	reorg     *core.Reorg
	// behind is true when the head is below the stored tip (step 5).
	behind bool
	// bound is the stored block that matched, or the ancestor of a
	// reorganisation; nil when nothing above the recorded block was compared.
	bound *core.BlockRef
	// reported is the upstream's finalized block before any rule is applied.
	reported core.BlockRef
	// restricted says that step 5 replaced a higher finalized block of the
	// upstream by the recorded one.
	restricted bool
	// safeRaised says that the safe block was below the finalized block.
	safeRaised bool
	// inconsistent is the post-match contradiction in the paragraph after
	// step 7: the finalized tag names another hash at a stored height.
	inconsistent bool
}

type differentialOracle struct {
	t      *testing.T
	f      viewFixture
	policy core.FinalityPolicy
	client core.ChainClient
}

func (o differentialOracle) at(number uint64) (core.Header, bool) {
	header, err := o.client.HeaderByNumber(context.Background(), number)
	if err != nil {
		if core.KindOf(err) != core.KindNotFound {
			o.t.Fatalf("oracle read of block %d: %v", number, err)
		}
		return core.Header{}, false
	}
	return header, true
}

func (o differentialOracle) tag(tag core.BlockTag) core.Header {
	header, err := o.client.HeaderByTag(context.Background(), tag)
	if err != nil {
		o.t.Fatalf("oracle read of tag %s: %v", tag, err)
	}
	return header
}

// reportedFinalized is section 6.1: the tagged block less the offset, or the
// head less the depth, floored at the genesis block.
func (o differentialOracle) reportedFinalized(head core.Header) (core.Header, *core.Header) {
	target := uint64(0)
	var taggedFinalized *core.Header
	if o.policy.Mode == core.FinalityByTag {
		tagged := o.tag(core.TagFinalized)
		taggedFinalized = &tagged
		if o.policy.TagOffset == 0 {
			return tagged, taggedFinalized
		}
		if tagged.Number > o.policy.TagOffset {
			target = tagged.Number - o.policy.TagOffset
		}
	} else if head.Number > o.policy.Depth {
		target = head.Number - o.policy.Depth
	}
	header, ok := o.at(target)
	if !ok {
		o.t.Fatalf("oracle: upstream has no block %d", target)
	}
	return header, taggedFinalized
}

// expect applies the steps of section 6.3 to the stored rows and to the
// upstream's answers.
func (o differentialOracle) expect(
	position core.ChainPosition,
	positionKnown bool,
	stored []core.Header,
) differentialExpectation {
	head := o.tag(core.TagLatest)
	reported, tagged := o.reportedFinalized(head)
	var safe *core.Header
	if o.policy.SafeTag {
		header := o.tag(core.TagSafe)
		safe = &header
	}
	// Step 1: the highest of the three answers is the head.
	if reported.Number > head.Number {
		head = reported
	}
	if safe != nil && safe.Number > head.Number {
		head = *safe
	}
	// Step 2: the finalized block never moves backwards.
	recorded := position.Finalized
	recordedKnown := positionKnown && position.FinalizedKnown
	finalized := reported.Ref()
	if recordedKnown && reported.Number < recorded.Number {
		finalized = recorded
	}
	result := differentialExpectation{head: head.Ref(), finalized: finalized, reported: reported.Ref()}
	if safe != nil {
		ref := safe.Ref()
		if ref.Number < finalized.Number {
			ref = finalized
			result.safeRaised = true
		}
		result.safe = &ref
	}
	var tip core.Header
	if len(stored) > 0 {
		tip = stored[len(stored)-1]
		ref := tip.Ref()
		result.tip = &ref
	}
	result.behind = len(stored) > 0 && head.Number < tip.Number

	// Step 5, last rule: from behind, the upstream's finalized block stands
	// only at or below the stored block that matched.
	fromBehind := func(bound *core.BlockRef) {
		result.bound = bound
		if !result.behind || !recordedKnown {
			return
		}
		if bound == nil || reported.Number > bound.Number {
			result.restricted = result.finalized != recorded
			result.finalized = recorded
		}
	}
	// The paragraph after step 7: no ancestor, the recorded block followed by
	// every stored block, the stored tip or the recorded block as the old tip.
	beyond := func() *core.Reorg {
		orphaned := []core.BlockRef{recorded}
		oldTip := recorded
		for _, header := range stored {
			if header.Ref() != recorded {
				orphaned = append(orphaned, header.Ref())
			}
		}
		if len(stored) > 0 {
			oldTip = tip.Ref()
		}
		return &core.Reorg{
			ChainID: o.f.chainID, Orphaned: orphaned, OldTip: oldTip, NewHead: head.Ref(), BeyondFinality: true,
		}
	}
	recordedMatches := func() bool {
		header, ok := o.at(recorded.Number)
		if !ok {
			o.t.Fatalf("oracle: upstream cannot be asked for recorded finalized block %d", recorded.Number)
		}
		return header.Hash == recorded.Hash
	}
	contradicts := func(bound int) bool {
		answers := []core.Header{reported}
		if tagged != nil && (tagged.Number != reported.Number || tagged.Hash != reported.Hash) {
			answers = append(answers, *tagged)
		}
		for _, answer := range answers {
			for i := 0; i <= bound; i++ {
				if stored[i].Number == answer.Number && stored[i].Hash != answer.Hash {
					return true
				}
			}
		}
		return false
	}

	// Step 3.
	if recordedKnown {
		if reported.Number == recorded.Number && reported.Hash != recorded.Hash {
			result.reorg = beyond()
			return result
		}
		nothingAtOrBelowHead := len(stored) == 0 || stored[0].Number > head.Number
		if nothingAtOrBelowHead && head.Number >= recorded.Number && !recordedMatches() {
			result.reorg = beyond()
			return result
		}
	}
	// Step 4.
	if len(stored) == 0 {
		return result
	}
	// Steps 5 and 6: the block to compare.
	comparison := len(stored) - 1
	if result.behind {
		comparison = -1
		for i := len(stored) - 1; i >= 0; i-- {
			if stored[i].Number <= head.Number {
				comparison = i
				break
			}
		}
		if comparison < 0 {
			fromBehind(nil)
			return result
		}
	}
	if upstream, ok := o.at(stored[comparison].Number); ok && upstream.Hash == stored[comparison].Hash {
		matched := stored[comparison].Ref()
		fromBehind(&matched)
		result.inconsistent = contradicts(comparison)
		return result
	}
	// Step 7.
	for i := comparison - 1; i >= 0; i-- {
		if upstream, ok := o.at(stored[i].Number); ok && upstream.Hash == stored[i].Hash {
			ancestor := stored[i].Ref()
			result.reorg = &core.Reorg{
				ChainID: o.f.chainID, Ancestor: ancestor, Orphaned: blockRefs(stored[i+1:]),
				OldTip: tip.Ref(), NewHead: head.Ref(),
			}
			fromBehind(&ancestor)
			result.inconsistent = contradicts(i)
			return result
		}
	}
	if !recordedKnown {
		o.t.Fatalf("oracle: stored blocks without a recorded finalized block")
	}
	if !recordedMatches() {
		result.reorg = beyond()
		return result
	}
	result.reorg = &core.Reorg{
		ChainID: o.f.chainID, Ancestor: recorded, Orphaned: blockRefs(stored), OldTip: tip.Ref(), NewHead: head.Ref(),
	}
	fromBehind(&recorded)
	return result
}

func TestViewDifferentialOracleRejectsFinalizedContradictionAfterMatch(t *testing.T) {
	for _, behind := range []bool{false, true} {
		name := "not_behind"
		if behind {
			name = "behind"
		}
		t.Run(name, func(t *testing.T) {
			f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
			headers := mineHeaders(f.chain, 10)
			recordPosition(t, f, headers[10], headers[2], nil)
			appendWindow(t, f, headers[8], headers[10])
			base := f.chain.Client()
			contradictory := headers[8]
			contradictory.Hash[0] ^= 0xff
			client := &overriddenClient{ChainClient: base}
			client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
				switch tag {
				case core.TagLatest:
					if behind {
						return headers[9], nil
					}
				case core.TagFinalized:
					return contradictory, nil
				case core.TagSafe:
				}
				return base.HeaderByTag(ctx, tag)
			}

			position, known, err := f.store.Position(context.Background(), f.chainID)
			if err != nil {
				t.Fatalf("Position(): %v", err)
			}
			stored := canonicalHeaders(t, f.pool, f.chainID)
			oracle := differentialOracle{t: t, f: f, policy: core.FinalityPolicy{Mode: core.FinalityByTag}, client: client}
			if want := oracle.expect(position, known, stored); !want.inconsistent {
				t.Fatal("differential oracle accepted contradictory finalized tag at a matched stored height")
			}
			assertObserveKind(t, f.view, client, core.KindInconsistent)
		})
	}
}

// blockTree holds every block the scripted chain ever had, by hash.
type blockTree map[core.Hash]core.Header

func (tree blockTree) record(t *testing.T, chain *testkit.Chain) {
	t.Helper()
	for number := chain.Head().Number; ; number-- {
		header, ok := chain.HeaderAt(number)
		if !ok {
			t.Fatalf("scripted chain has no block %d", number)
		}
		if _, known := tree[header.Hash]; known {
			return
		}
		tree[header.Hash] = header
		if number == 0 {
			return
		}
	}
}

// oneChain reports whether one block is the other or an ancestor of it.
func (tree blockTree) oneChain(a, b core.BlockRef) bool {
	if a.Number > b.Number {
		a, b = b, a
	}
	header, ok := tree[b.Hash]
	for ok && header.Number > a.Number {
		header, ok = tree[header.ParentHash]
	}
	return ok && header.Ref() == a
}

func describeDifferentialReorg(reorg *core.Reorg) string {
	if reorg == nil {
		return "none"
	}
	numbers := make([]uint64, len(reorg.Orphaned))
	for i := range reorg.Orphaned {
		numbers[i] = reorg.Orphaned[i].Number
	}
	return fmt.Sprintf("{ancestor=%d orphaned=%v oldTip=%d newHead=%d beyond=%v}",
		reorg.Ancestor.Number, numbers, reorg.OldTip.Number, reorg.NewHead.Number, reorg.BeyondFinality)
}

func sameDifferentialReorg(a, b *core.Reorg) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.ChainID == b.ChainID && a.Ancestor == b.Ancestor && slices.Equal(a.Orphaned, b.Orphaned) &&
		a.OldTip == b.OldTip && a.NewHead == b.NewHead && a.BeyondFinality == b.BeyondFinality
}

// differentialCount converts a small generator value. Every caller passes a
// number of blocks bounded by the height of the scripted chain.
func differentialCount(value uint64) int {
	return int(value) // #nosec G115 -- bounded by the height of the scripted chain.
}

type differentialTotals struct {
	observations, emptyWindow, headBelowRecorded, safeRaised int
	stale, reorgs, reorgsToRecorded, beyond                  int
	inconsistent                                             int

	// Observations from behind, by what was compared (step 5).
	behindNothingCompared, behindNothingComparedRestricted     int
	behindMatched, behindMatchedMoved, behindMatchedRestricted int
	behindReorg, behindReorgMoved, behindReorgRestricted       int
	// A restriction that kept out a finalized block from another fork.
	restrictedOffTheStoredChain int

	// Reorganisations beyond finality, by how they were found (step 3 and 7).
	beyondBySameHeight, beyondByRecordedRead, beyondByWalk          int
	beyondWithStoredBlocks, beyondWithEmptyWindow, beyondFromBehind int
}

func (totals differentialTotals) missing() []string {
	checks := []struct {
		name  string
		count int
	}{
		{"empty window", totals.emptyWindow},
		{"head below the recorded finalized block", totals.headBelowRecorded},
		{"safe block raised", totals.safeRaised},
		{"stale observation", totals.stale},
		{"reorganisation", totals.reorgs},
		{"reorganisation back to the recorded finalized block", totals.reorgsToRecorded},
		{"behind every stored block", totals.behindNothingCompared},
		{"behind every stored block, finalized block kept", totals.behindNothingComparedRestricted},
		{"behind with a matching stored block", totals.behindMatched},
		{"behind with a matching stored block, finalized block moved", totals.behindMatchedMoved},
		{"behind with a matching stored block, finalized block kept", totals.behindMatchedRestricted},
		{"reorganisation found from behind", totals.behindReorg},
		{"reorganisation found from behind, finalized block moved", totals.behindReorgMoved},
		{"reorganisation found from behind, finalized block kept", totals.behindReorgRestricted},
		{"finalized block of another fork kept out", totals.restrictedOffTheStoredChain},
		{"replacement reported by the finalized block itself", totals.beyondBySameHeight},
		{"replacement found by reading the recorded height", totals.beyondByRecordedRead},
		{"replacement found by the walk", totals.beyondByWalk},
		{"replacement with stored blocks", totals.beyondWithStoredBlocks},
		{"replacement with an empty window", totals.beyondWithEmptyWindow},
		{"replacement seen from behind", totals.beyondFromBehind},
		{"contradicting finalized tag", totals.inconsistent},
	}
	var missing []string
	for _, check := range checks {
		if check.count == 0 {
			missing = append(missing, check.name)
		}
	}
	return missing
}

func TestViewObservationsAgreeWithSpecificationAndScriptedChain(t *testing.T) {
	policies := []core.FinalityPolicy{
		{Mode: core.FinalityByTag},
		{Mode: core.FinalityByTag, SafeTag: true},
		{Mode: core.FinalityByTag, TagOffset: 2},
		{Mode: core.FinalityByDepth, Depth: 6, SafeTag: true},
	}
	var totals differentialTotals
	seedsRun := 0
	for seed := uint64(1); seed <= differentialSeeds; seed++ {
		policy := policies[(seed/3)%uint64(len(policies))]
		name := fmt.Sprintf("seed_%d_%s_offset_%d_safe_%v", seed, policy.Mode, policy.TagOffset, policy.SafeTag)
		t.Run(name, func(t *testing.T) {
			seedsRun++
			runDifferentialSeed(t, seed, policy, &totals)
		})
	}
	// The situations below are spread over the seeds, so they are required
	// only of a complete run, not of one seed selected with -run.
	if t.Failed() || seedsRun < differentialSeeds {
		return
	}
	if missing := totals.missing(); len(missing) > 0 {
		t.Fatalf("the runs never reached %v; totals %+v", missing, totals)
	}
	t.Logf("totals: %+v", totals)
}

func runDifferentialSeed(t *testing.T, seed uint64, policy core.FinalityPolicy, totals *differentialTotals) {
	t.Helper()
	f := newViewFixtureWithConfig(t, policy, Config{ChainName: "differential", WalkBatchSize: 3})
	rng := rand.New(rand.NewPCG(seed, seed*104729)) // #nosec G404 -- reproducible generator seed.
	client := f.chain.Client()
	oracle := differentialOracle{t: t, f: f, policy: policy, client: client}
	ctx := context.Background()
	tree := blockTree{}
	if policy.Mode == core.FinalityByDepth {
		f.chain.FinalizeBehind(policy.Depth)
	}
	// The scripted chain's own finalized height, read through an upstream
	// that never lags.
	chainFinalized := func() uint64 {
		header, err := f.chain.Client().HeaderByTag(ctx, core.TagFinalized)
		if err != nil {
			t.Fatalf("read the chain's finalized block: %v", err)
		}
		return header.Number
	}
	readPosition := func() (core.ChainPosition, bool) {
		position, known, err := f.store.Position(ctx, f.chainID)
		if err != nil {
			t.Fatalf("read position: %v", err)
		}
		return position, known
	}
	reorganise := func(depth, replacement uint64, finalized bool) {
		blocks := emptyBlocks(differentialCount(replacement))
		if finalized {
			f.chain.ReorgFinalized(differentialCount(depth), blocks...)
		} else {
			f.chain.Reorg(differentialCount(depth), blocks...)
		}
		tree.record(t, f.chain)
	}

	cursor := uint64(0)
	cursorSet := false
	// The replacement of the recorded finalized block comes in one of three
	// ways: (0) while the window follows the head, (1) with an empty window,
	// (2) seen through an upstream that is behind every stored block.
	violationKind := seed % 3
	violationStep := 150 + rng.IntN(150)
	violationSince := -1

	for step := range differentialSteps {
		f.chain.Mine(rng.IntN(4))
		tree.record(t, f.chain)
		head, final := f.chain.Head().Number, chainFinalized()
		if rng.IntN(100) < 12 && head > final {
			depth := 1 + rng.Uint64N(min(head-final, 12))
			replacement := depth + rng.Uint64N(5)
			replacement -= min(replacement, 2)
			reorganise(depth, replacement, false)
		}

		// A fork onto a shorter chain. Often the finalized block moves onto
		// that fork: the upstream is then behind the window on another chain.
		head, final = f.chain.Head().Number, chainFinalized()
		forkedShorter := false
		if rng.IntN(100) < 7 && head >= final+2 {
			depth := 2 + rng.Uint64N(min(head-final, 12)-1)
			replacement := 1 + rng.Uint64N(depth-1)
			switch rng.IntN(4) {
			case 0: // Everything above the finalized block, down to one or two blocks.
				depth = head - final
				replacement = 1 + rng.Uint64N(2)
			case 1: // A single block in place of several.
				replacement = 1
			}
			replacement = min(replacement, depth-1)
			reorganise(depth, replacement, false)
			forkedShorter = true
			if newHead := f.chain.Head().Number; policy.Mode == core.FinalityByTag && rng.IntN(100) < 70 && newHead > final {
				f.chain.SetFinalized(final + 1 + rng.Uint64N(newHead-final))
			}
		}

		head, final = f.chain.Head().Number, chainFinalized()
		if policy.Mode == core.FinalityByTag && rng.IntN(100) < 12 && final < head {
			f.chain.SetFinalized(final + 1 + rng.Uint64N(min(head-final, 4)))
		}
		if policy.SafeTag && policy.Mode == core.FinalityByTag && rng.IntN(100) < 20 {
			head, final = f.chain.Head().Number, chainFinalized()
			f.chain.SetSafe(final + rng.Uint64N(head-final+1))
		}

		forcedLag, lagForced := uint64(0), false
		if step+1 == violationStep && violationKind == 1 && policy.Mode == core.FinalityByTag && policy.TagOffset == 0 {
			// Everything up to the head becomes final, which empties the window.
			f.chain.SetFinalized(f.chain.Head().Number)
			forcedLag, lagForced = 0, true
		}
		if step == violationStep && policy.Mode == core.FinalityByTag {
			head = f.chain.Head().Number
			position, positionKnown := readPosition()
			storedNow := canonicalHeaders(t, f.pool, f.chainID)
			recorded := position.Finalized.Number
			if positionKnown && position.FinalizedKnown && recorded >= 2 && head >= recorded {
				depth := head - recorded + 1 + rng.Uint64N(2)
				reorganise(depth, depth+rng.Uint64N(3), true)
				newHead := f.chain.Head().Number
				switch {
				case violationKind == 1 && len(storedNow) == 0:
					f.chain.SetFinalized(recorded - 1 - rng.Uint64N(2))
					forcedLag, lagForced = rng.Uint64N(newHead-recorded+1), true
				case violationKind == 2 && len(storedNow) > 0 && storedNow[0].Number > recorded:
					f.chain.SetFinalized(recorded - 1 - rng.Uint64N(2))
					visibleHead := recorded + rng.Uint64N(storedNow[0].Number-recorded)
					forcedLag, lagForced = newHead-visibleHead, true
				case seed%2 == 0 && policy.TagOffset == 0:
					// The finalized tag itself now names another block at the recorded height.
					f.chain.SetFinalized(recorded)
					forcedLag, lagForced = 0, true
				case rng.IntN(2) == 0:
					f.chain.SetFinalized(recorded - 1 - rng.Uint64N(2))
				default:
					f.chain.SetFinalized(min(newHead, recorded+1+rng.Uint64N(2)))
				}
			}
		}
		lag := uint64(0)
		if rng.IntN(100) < 30 && !forkedShorter {
			lag = 1 + rng.Uint64N(7)
		}
		if lagForced {
			lag = forcedLag
		}
		client.Lag(lag)

		position, positionKnown := readPosition()
		recordedKnown := positionKnown && position.FinalizedKnown
		stored := canonicalHeaders(t, f.pool, f.chainID)
		observationClient := generatedContradictoryFinalizedClient(t, client, stored, policy, step)
		oracle.client = observationClient
		want := oracle.expect(position, positionKnown, stored)
		observation, err := f.view.Observe(ctx, observationClient)
		if want.inconsistent {
			if core.KindOf(err) != core.KindInconsistent {
				t.Fatalf("step %d (lag %d): Observe() error = %v, want KindInconsistent", step, lag, err)
			}
			totals.inconsistent++
			f.clock.Advance(time.Second)
			continue
		}
		if err != nil {
			t.Fatalf("step %d (lag %d): Observe(): %v", step, lag, err)
		}
		totals.observations++
		beyond := observation.Reorg != nil && observation.Reorg.BeyondFinality
		behind := len(stored) > 0 && observation.Head.Number < stored[len(stored)-1].Number

		// The rules of section 6.3. The finalized block of an observation that
		// reports a reorganisation beyond finality from behind is left to the
		// directed tests.
		sameFinalized := observation.Finalized.Ref() == want.finalized || (beyond && behind)
		sameSafe := (observation.Safe == nil) == (want.safe == nil) && (want.safe == nil || *observation.Safe == *want.safe)
		sameTip := (observation.Tip == nil) == (want.tip == nil) && (want.tip == nil || *observation.Tip == *want.tip)
		if observation.Head.Ref() != want.head || !sameFinalized || !sameSafe || !sameTip ||
			!sameDifferentialReorg(observation.Reorg, want.reorg) {
			t.Fatalf("step %d (lag %d): observation differs from section 6.3\n got: head=%d finalized=%v safe=%v tip=%v reorg=%s\nwant: head=%d finalized=%v safe=%v tip=%v reorg=%s\n(behind=%v compared=%v upstream finalized=%v recorded=%v)",
				step, lag, observation.Head.Number, observation.Finalized.Ref(), observation.Safe, observation.Tip,
				describeDifferentialReorg(observation.Reorg), want.head.Number, want.finalized, want.safe, want.tip,
				describeDifferentialReorg(want.reorg), want.behind, want.bound, want.reported, position.Finalized)
		}
		if recordedKnown && observation.Finalized.Ref() == position.Finalized &&
			!observation.Finalized.Time.Equal(position.FinalizedTime) {
			t.Fatalf("step %d: recorded finalized block returned with time %v, recorded time is %v",
				step, observation.Finalized.Time, position.FinalizedTime)
		}

		// The scripted chain. Unless the observation reports a reorganisation
		// beyond finality, or an ordinary one seen from the front (whose
		// orphaned blocks are about to leave), its finalized block and every
		// stored block lie on one chain.
		if !beyond && (observation.Reorg == nil || behind) {
			for _, header := range stored {
				if !tree.oneChain(observation.Finalized.Ref(), header.Ref()) {
					t.Fatalf("step %d (lag %d): finalized block %d of the observation and stored block %d are not on one chain (behind=%v reorg=%s recorded=%d)",
						step, lag, observation.Finalized.Number, header.Number, behind,
						describeDifferentialReorg(observation.Reorg), position.Finalized.Number)
				}
			}
		}
		// Section 6.3, last paragraph: with the head at or above the recorded
		// finalized block, a replacement of that block is reported.
		if recordedKnown && observation.Head.Number >= position.Finalized.Number {
			served, ok := oracle.at(position.Finalized.Number)
			if ok && served.Hash != position.Finalized.Hash && !beyond {
				t.Fatalf("step %d (lag %d): the upstream serves another block at the recorded finalized height %d and the observation reports %s",
					step, lag, position.Finalized.Number, describeDifferentialReorg(observation.Reorg))
			}
		}
		// Is the recorded finalized block still on the scripted chain?
		replaced := false
		if recordedKnown {
			truth, ok := f.chain.HeaderAt(position.Finalized.Number)
			replaced = ok && truth.Hash != position.Finalized.Hash
		}
		if replaced && violationSince < 0 {
			violationSince = step
		}
		if beyond && !replaced {
			t.Fatalf("step %d: reorganisation beyond finality although the recorded finalized block is on the chain", step)
		}

		countDifferentialPaths(totals, tree, want, observation, position, recordedKnown, stored)

		// Apply the observation the way the live cycle does.
		switch {
		case beyond:
			// Section 7.4: nothing is changed.
			return
		case observation.Reorg != nil:
			// Section 7.4: orphan above the ancestor and move the cursor back.
			requireTx(t, f.pool, func(tx pgx.Tx) error {
				orphaned, err := f.store.Orphan(ctx, tx, f.chainID, observation.Reorg.Ancestor.Number, observation.ObservedAt)
				if err == nil && !slices.Equal(orphaned, observation.Reorg.Orphaned) {
					return fmt.Errorf("Orphan returned %v, the observation listed %v", orphaned, observation.Reorg.Orphaned)
				}
				return err
			})
			cursor = observation.Reorg.Ancestor.Number + 1
		case behind:
			// Section 7.2 step 2: nothing is written from a stale observation.
		default:
			if !cursorSet {
				cursor = observation.Finalized.Number + 1
				cursorSet = true
			}
			// Section 7.3: a sparse range up to the head, the position, the prune.
			var appended []core.Header
			for number := cursor; number <= observation.Head.Number; number++ {
				if number <= observation.Finalized.Number {
					continue
				}
				if number == observation.Head.Number || rng.IntN(100) < 30 {
					header, ok := oracle.at(number)
					if !ok {
						t.Fatalf("step %d: range read of block %d failed", step, number)
					}
					appended = append(appended, header)
				}
			}
			if replaced && observation.Finalized.Number > position.Finalized.Number {
				t.Fatalf("step %d: the recorded finalized block %d was replaced, yet the observation moves the finalized block to %d",
					step, position.Finalized.Number, observation.Finalized.Number)
			}
			requireTx(t, f.pool, func(tx pgx.Tx) error {
				if err := f.store.Append(ctx, tx, f.chainID, appended, observation.ObservedAt); err != nil {
					return fmt.Errorf("append: %w", err)
				}
				if err := f.store.SetPosition(ctx, tx, core.PositionUpdate{
					ChainID: f.chainID, ObservedAt: observation.ObservedAt,
					Head: observation.Head, Safe: observation.Safe, Finalized: observation.Finalized,
				}); err != nil {
					return fmt.Errorf("set position: %w", err)
				}
				_, err := f.store.Prune(ctx, tx, f.chainID, observation.Finalized.Number)
				return err
			})
			cursor = max(cursor, observation.Head.Number+1)
		}

		// What is stored now is below the cursor, on the upstream's chain where
		// the upstream can be asked, and descends from the recorded finalized
		// block (section 7.2 step 6).
		after, afterKnown := readPosition()
		for _, header := range canonicalHeaders(t, f.pool, f.chainID) {
			if header.Number >= cursor {
				t.Fatalf("step %d: stored block %d is not below the cursor %d", step, header.Number, cursor)
			}
			if upstream, ok := oracle.at(header.Number); ok && upstream.Hash != header.Hash && !replaced {
				t.Fatalf("step %d: stored block %d is not on the upstream's chain", step, header.Number)
			}
			if afterKnown && after.FinalizedKnown && !tree.oneChain(after.Finalized, header.Ref()) {
				t.Fatalf("step %d: stored block %d does not descend from the recorded finalized block %d",
					step, header.Number, after.Finalized.Number)
			}
		}
		if violationSince >= 0 && step-violationSince > 60 {
			t.Fatalf("step %d: the replacement of the recorded finalized block at step %d was never reported", step, violationSince)
		}
		f.clock.Advance(time.Second)
	}
}

func countDifferentialPaths(
	totals *differentialTotals,
	tree blockTree,
	want differentialExpectation,
	observation core.Observation,
	position core.ChainPosition,
	recordedKnown bool,
	stored []core.Header,
) {
	beyond := observation.Reorg != nil && observation.Reorg.BeyondFinality
	if len(stored) == 0 {
		totals.emptyWindow++
	}
	if recordedKnown && observation.Head.Number < position.Finalized.Number {
		totals.headBelowRecorded++
	}
	if want.safeRaised {
		totals.safeRaised++
	}
	switch {
	case beyond:
		totals.beyond++
		if len(stored) > 0 {
			totals.beyondWithStoredBlocks++
		} else {
			totals.beyondWithEmptyWindow++
		}
		if want.behind {
			totals.beyondFromBehind++
		}
		switch {
		case want.reported.Number == position.Finalized.Number:
			totals.beyondBySameHeight++
		case len(stored) == 0 || stored[0].Number > observation.Head.Number:
			totals.beyondByRecordedRead++
		default:
			totals.beyondByWalk++
		}
		return
	case observation.Reorg != nil:
		totals.reorgs++
		if recordedKnown && observation.Reorg.Ancestor == position.Finalized {
			totals.reorgsToRecorded++
		}
	case want.behind:
		totals.stale++
	}
	if !want.behind {
		return
	}
	moved := recordedKnown && observation.Finalized.Ref() == want.reported && want.reported.Number > position.Finalized.Number
	if want.restricted {
		for _, header := range stored {
			if !tree.oneChain(want.reported, header.Ref()) {
				totals.restrictedOffTheStoredChain++
				break
			}
		}
	}
	switch {
	case observation.Reorg != nil:
		totals.behindReorg++
		if moved {
			totals.behindReorgMoved++
		}
		if want.restricted {
			totals.behindReorgRestricted++
		}
	case want.bound == nil:
		totals.behindNothingCompared++
		if want.restricted {
			totals.behindNothingComparedRestricted++
		}
	default:
		totals.behindMatched++
		if moved {
			totals.behindMatchedMoved++
		}
		if want.restricted {
			totals.behindMatchedRestricted++
		}
	}
}
