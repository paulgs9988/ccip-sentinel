package chain

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestViewChecksRecordedFinalizedWhenUpstreamIsBehindEveryStoredBlock(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[9], headers[10])
	f.chain.ReorgFinalized(9, emptyBlocks(6)...)
	f.chain.SetFinalized(5)

	observation := requireObservation(t, f.view, f.chain.Client())
	assertBeyondFinality(t, observation.Reorg, headers[2].Ref(),
		[]core.BlockRef{headers[2].Ref(), headers[9].Ref(), headers[10].Ref()}, headers[10].Ref(), 9)
}

func TestViewChecksRecordedFinalizedWithEmptyWindowWhenReportedFinalizedIsOlder(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(6)
	recordPosition(t, f, headers[10], headers[6], nil)
	f.chain.ReorgFinalized(7, emptyBlocks(9)...)
	f.chain.SetFinalized(3)

	observation := requireObservation(t, f.view, f.chain.Client())
	assertBeyondFinality(t, observation.Reorg, headers[6].Ref(),
		[]core.BlockRef{headers[6].Ref()}, headers[6].Ref(), 1)
}

func TestViewDoesNotReadRecordedFinalizedWhenUpstreamHeadIsBelowIt(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(6)
	recordPosition(t, f, headers[10], headers[6], nil)
	client := f.chain.Client()
	client.Lag(5)
	observation := requireObservation(t, f.view, client)
	if observation.Reorg != nil || observation.Finalized.Ref() != headers[6].Ref() {
		t.Fatalf("observation = %#v, want recorded finalized block to stand", observation)
	}
	if got := countHeaderByNumberCalls(client.Calls()); got != 0 {
		t.Fatalf("HeaderByNumber calls = %d, want zero below R: %#v", got, client.Calls())
	}
}

func TestViewReadsRecordedFinalizedOnceAndAcceptsTheSameHash(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 7)
	f.chain.SetFinalized(5)
	recordPosition(t, f, headers[7], headers[2], nil)
	client := f.chain.Client()
	observation := requireObservation(t, f.view, client)
	if observation.Reorg != nil {
		t.Fatalf("unexpected reorg: %#v", observation.Reorg)
	}
	if got := countHeaderByNumberCalls(client.Calls()); got != 1 {
		t.Fatalf("HeaderByNumber calls = %d, want one R comparison: %#v", got, client.Calls())
	}
}

func TestViewBehindEveryStoredBlockKeepsRecordedFinalizedUntilTheForkCanBeCompared(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[9], headers[10])
	f.chain.Reorg(8, emptyBlocks(5)...)
	f.chain.SetFinalized(5)

	behind := requireObservation(t, f.view, f.chain.Client())
	if behind.Reorg != nil || behind.Finalized.Ref() != headers[2].Ref() || behind.Finalized.Time != headers[2].Time {
		t.Fatalf("behind observation = %#v, want no reorg and recorded finalized header %#v", behind, headers[2])
	}

	f.chain.Mine(5)
	caughtUp := requireObservation(t, f.view, f.chain.Client())
	assertReorg(t, caughtUp.Reorg, headers[2].Ref(), []core.BlockRef{headers[9].Ref(), headers[10].Ref()}, 8)
}

func TestViewBehindWithMatchingStoredBlockKeepsRecordedFinalizedAboveTheMatch(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[4], headers[9], headers[10])
	f.chain.Reorg(6, emptyBlocks(3)...)
	f.chain.SetFinalized(6)

	observation := requireObservation(t, f.view, f.chain.Client())
	if observation.Reorg != nil || observation.Finalized.Ref() != headers[2].Ref() || observation.Finalized.Time != headers[2].Time {
		t.Fatalf("observation = %#v, want no reorg and recorded finalized header %#v", observation, headers[2])
	}
}

func TestViewBehindReturnsUpstreamFinalizedAtOrBelowTheMatchingStoredBlock(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[4], headers[9], headers[10])
	// Lag subtracts from tag heights as well as latest, so finalized 6 is
	// reported as block 3 alongside the visible head at 7.
	f.chain.SetFinalized(6)
	client := f.chain.Client()
	client.Lag(3)

	observation := requireObservation(t, f.view, client)
	if observation.Reorg != nil || observation.Finalized != headers[3] {
		t.Fatalf("observation = %#v, want finalized header %#v", observation, headers[3])
	}
}

func TestViewBehindReturnsUpstreamFinalizedUpToTheHeightOfTheMatchingStoredBlock(t *testing.T) {
	// docs/spec/ARCHITECTURE.md section 6.3 step 5: the upstream's finalized
	// block stands "at or below the stored block that matched". Block 4 is
	// stored and matches, so its own height is the boundary.
	cases := []struct {
		name          string
		chainFinal    uint64
		wantFinalized int
	}{
		{name: "at the matched height", chainFinal: 7, wantFinalized: 4},
		{name: "one above the matched height", chainFinal: 8, wantFinalized: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
			headers := mineHeaders(f.chain, 10)
			recordPosition(t, f, headers[10], headers[2], nil)
			appendWindow(t, f, headers[4], headers[9], headers[10])
			// Lag subtracts from tag heights as well as latest: the upstream
			// reports head 7 and a finalized block three below the chain's.
			f.chain.SetFinalized(tc.chainFinal)
			client := f.chain.Client()
			client.Lag(3)

			observation := requireObservation(t, f.view, client)
			want := headers[tc.wantFinalized]
			if observation.Reorg != nil || observation.Finalized.Ref() != want.Ref() ||
				observation.Finalized.Time != want.Time {
				t.Fatalf("observation = %#v, want no reorg and finalized header %#v", observation, want)
			}
		})
	}
}

func TestViewReorgFoundFromBehindReturnsUpstreamFinalizedOnlyUpToTheAncestor(t *testing.T) {
	// Blocks 4, 6, 9 and 10 are stored. The upstream forked at 5 and its head
	// is 7', so block 6 is compared and differs and block 4 is the ancestor.
	// Above block 4 the upstream is on another fork (section 6.3 step 5).
	cases := []struct {
		name          string
		chainFinal    uint64
		wantFinalized int
	}{
		{name: "below the ancestor", chainFinal: 3, wantFinalized: 3},
		{name: "at the ancestor", chainFinal: 4, wantFinalized: 4},
		{name: "between the ancestor and the compared block", chainFinal: 5, wantFinalized: 2},
		{name: "above the compared block", chainFinal: 7, wantFinalized: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
			headers := mineHeaders(f.chain, 10)
			recordPosition(t, f, headers[10], headers[2], nil)
			appendWindow(t, f, headers[4], headers[6], headers[9], headers[10])
			f.chain.Reorg(6, emptyBlocks(3)...)
			f.chain.SetFinalized(tc.chainFinal)

			observation := requireObservation(t, f.view, f.chain.Client())
			assertReorg(t, observation.Reorg, headers[4].Ref(),
				[]core.BlockRef{headers[6].Ref(), headers[9].Ref(), headers[10].Ref()}, 6)
			want := headers[tc.wantFinalized]
			if observation.Finalized.Ref() != want.Ref() || observation.Finalized.Time != want.Time {
				t.Fatalf("finalized = %#v, want %#v", observation.Finalized, want)
			}
		})
	}
}

func TestViewReorgFoundFromBehindWithoutStoredAncestorKeepsRecordedFinalized(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[6], headers[9], headers[10])
	f.chain.Reorg(8, emptyBlocks(5)...)
	f.chain.SetFinalized(5)

	observation := requireObservation(t, f.view, f.chain.Client())
	assertReorg(t, observation.Reorg, headers[2].Ref(),
		[]core.BlockRef{headers[6].Ref(), headers[9].Ref(), headers[10].Ref()}, 8)
	if observation.Finalized.Ref() != headers[2].Ref() || observation.Finalized.Time != headers[2].Time {
		t.Fatalf("finalized = %#v, want recorded finalized header %#v", observation.Finalized, headers[2])
	}
}

func TestViewReorgBeyondFinalityFoundFromBehindKeepsRecordedFinalized(t *testing.T) {
	// docs/spec/ARCHITECTURE.md section 6.3 step 5: an observation from
	// behind carries the upstream's finalized block only at or below a stored
	// block that matched. Here the recorded finalized block was replaced and
	// nothing matched.
	cases := []struct {
		name       string
		stored     []int
		chainFinal uint64
	}{
		{name: "replacement reported by the finalized tag", stored: []int{9, 10}, chainFinal: 2},
		{name: "replacement found by reading the recorded height", stored: []int{9, 10}, chainFinal: 5},
		{name: "replacement found after no stored block matched", stored: []int{6, 9, 10}, chainFinal: 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
			headers := mineHeaders(f.chain, 10)
			recordPosition(t, f, headers[10], headers[2], nil)
			window := make([]core.Header, 0, len(tc.stored))
			orphaned := []core.BlockRef{headers[2].Ref()}
			for _, number := range tc.stored {
				window = append(window, headers[number])
				orphaned = append(orphaned, headers[number].Ref())
			}
			appendWindow(t, f, window...)
			f.chain.ReorgFinalized(9, emptyBlocks(6)...)
			f.chain.SetFinalized(tc.chainFinal)

			observation := requireObservation(t, f.view, f.chain.Client())
			assertBeyondFinality(t, observation.Reorg, headers[2].Ref(), orphaned, headers[10].Ref(), 9)
			if observation.Finalized.Ref() != headers[2].Ref() || observation.Finalized.Time != headers[2].Time {
				t.Fatalf("finalized = %#v, want recorded finalized header %#v", observation.Finalized, headers[2])
			}
		})
	}
}

func TestViewNotBehindReturnsUpstreamFinalizedAboveTheStoredTip(t *testing.T) {
	// Section 6.3 step 5 restricts an observation from behind only. At or
	// above the stored tip the upstream's finalized block stands.
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 14)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[9], headers[10])
	f.chain.SetFinalized(12)

	observation := requireObservation(t, f.view, f.chain.Client())
	if observation.Reorg != nil || observation.Finalized != headers[12] {
		t.Fatalf("observation = %#v, want no reorg and finalized header %#v", observation, headers[12])
	}
}

func TestViewRejectsFinalizedTagThatContradictsStoredBlockAfterMatch(t *testing.T) {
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

			assertObserveKind(t, f.view, client, core.KindInconsistent)
		})
	}
}

func TestViewAcceptsContradictoryFinalizedTagAtHeightWithoutStoredBlock(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[8], headers[10])
	base := f.chain.Client()
	contradictory := headers[9]
	contradictory.Hash[0] ^= 0xff
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
		if tag == core.TagFinalized {
			return contradictory, nil
		}
		return base.HeaderByTag(ctx, tag)
	}

	observation := requireObservation(t, f.view, client)
	if observation.Reorg != nil || observation.Finalized != contradictory {
		t.Fatalf("observation = %#v, want contradictory finalized tag accepted because height 9 is not stored", observation)
	}
}

func TestViewRejectsFinalizedContradictionBelowStepSevenAncestor(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[5], headers[8], headers[10])
	f.chain.Reorg(1, emptyBlocks(1)...)
	base := f.chain.Client()
	contradictory := headers[5]
	contradictory.Hash[0] ^= 0xff
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
		if tag == core.TagFinalized {
			return contradictory, nil
		}
		return base.HeaderByTag(ctx, tag)
	}

	assertObserveKind(t, f.view, client, core.KindInconsistent)
}

func TestViewReorganizationThatBecameFinalRemainsOrdinary(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[8], headers[10])
	f.chain.Reorg(3, emptyBlocks(3)...)
	f.chain.SetFinalized(8)

	observation := requireObservation(t, f.view, f.chain.Client())
	assertReorg(t, observation.Reorg, headers[2].Ref(),
		[]core.BlockRef{headers[8].Ref(), headers[10].Ref()}, 8)
	if observation.Reorg.BeyondFinality {
		t.Fatalf("reorganization = %#v, want ordinary reorganization", observation.Reorg)
	}
}

func TestViewRejectsContradictoryFinalizedTagHeaderWithOffset(t *testing.T) {
	policy := core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: 2}
	f := newViewFixture(t, policy)
	headers := mineHeaders(f.chain, 100)
	recordPosition(t, f, headers[100], headers[2], nil)
	appendWindow(t, f, headers[100])
	base := f.chain.Client()
	contradictory := headers[100]
	contradictory.Hash[0] ^= 0xff
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
		if tag == core.TagFinalized {
			return contradictory, nil
		}
		return base.HeaderByTag(ctx, tag)
	}

	assertObserveKind(t, f.view, client, core.KindInconsistent)
}

func TestViewFindsFinalizedContradictionNearBottomOfLargeWindowWithOneLookup(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 200)
	recordPosition(t, f, headers[200], headers[2], nil)
	appendWindow(t, f, headers[3:]...)
	base := f.chain.Client()
	contradictory := headers[10]
	contradictory.Hash[0] ^= 0xff
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
		if tag == core.TagFinalized {
			return contradictory, nil
		}
		return base.HeaderByTag(ctx, tag)
	}
	window := &trackingDescendingWindow{BlockWindow: f.store}
	f.view.window = window

	assertObserveKind(t, f.view, client, core.KindInconsistent)
	if !slices.Equal(window.calls, []descendingCall{{below: 11, limit: 1}}) {
		t.Fatalf("Descending calls = %#v, want one exact-height lookup", window.calls)
	}
}

func TestViewRejectsStoredFinalizedContradictionUnderDepthPolicy(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 2})
	headers := mineHeaders(f.chain, 10)
	recordPosition(t, f, headers[10], headers[2], nil)
	appendWindow(t, f, headers[8], headers[10])
	base := f.chain.Client()
	contradictory := headers[8]
	contradictory.Hash[0] ^= 0xff
	client := &overriddenClient{ChainClient: base}
	client.byNumber = func(ctx context.Context, number uint64) (core.Header, error) {
		if number == 8 {
			return contradictory, nil
		}
		return base.HeaderByNumber(ctx, number)
	}

	assertObserveKind(t, f.view, client, core.KindInconsistent)
}

func TestViewReportsFinalReorganizationBeyondFinalityBeforePostMatchCheck(t *testing.T) {
	t.Run("step_3_same_height", func(t *testing.T) {
		f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
		headers := mineHeaders(f.chain, 10)
		recordPosition(t, f, headers[10], headers[2], nil)
		appendWindow(t, f, headers[8], headers[10])
		f.chain.ReorgFinalized(9, emptyBlocks(9)...)
		f.chain.SetFinalized(2)

		observation := requireObservation(t, f.view, f.chain.Client())
		assertBeyondFinality(t, observation.Reorg, headers[2].Ref(),
			[]core.BlockRef{headers[2].Ref(), headers[8].Ref(), headers[10].Ref()}, headers[10].Ref(), 9)
	})
	t.Run("step_7_fallback", func(t *testing.T) {
		f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
		headers := mineHeaders(f.chain, 10)
		recordPosition(t, f, headers[10], headers[2], nil)
		appendWindow(t, f, headers[8], headers[10])
		f.chain.ReorgFinalized(9, emptyBlocks(9)...)
		f.chain.SetFinalized(4)

		observation := requireObservation(t, f.view, f.chain.Client())
		assertBeyondFinality(t, observation.Reorg, headers[2].Ref(),
			[]core.BlockRef{headers[2].Ref(), headers[8].Ref(), headers[10].Ref()}, headers[10].Ref(), 9)
	})
}

func TestViewChecksRecordedFinalizedWhenHeadIsExactlyAtItsHeight(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 5)
	recordPosition(t, f, headers[5], headers[2], nil)
	f.chain.ReorgFinalized(4, emptyBlocks(1)...)
	f.chain.SetFinalized(0)

	observation := requireObservation(t, f.view, f.chain.Client())
	assertBeyondFinality(t, observation.Reorg, headers[2].Ref(), []core.BlockRef{headers[2].Ref()}, headers[2].Ref(), 1)
}

func TestViewRaisesHeadToFinalizedWithoutSafeTagHelp(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(8)
	base := f.chain.Client()
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
		if tag == core.TagLatest {
			return headers[5], nil
		}
		return base.HeaderByTag(ctx, tag)
	}
	observation := requireObservation(t, f.view, client)
	if observation.Head.Ref() != headers[8].Ref() {
		t.Fatalf("head = %v, want finalized block %v", observation.Head.Ref(), headers[8].Ref())
	}
}

func TestViewRaisesSafeToNewerRecordedFinalizedBlock(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true})
	headers := mineHeaders(f.chain, 10)
	f.chain.SetFinalized(8)
	f.chain.SetSafe(8)
	recordPosition(t, f, headers[10], headers[8], nil)
	client := f.chain.Client()
	client.Lag(5)
	observation := requireObservation(t, f.view, client)
	if observation.Safe == nil || *observation.Safe != headers[8].Ref() {
		t.Fatalf("safe = %v, want recorded finalized %v", observation.Safe, headers[8].Ref())
	}
}

func TestViewReturnsSafeTagErrorsOtherThanUnsupported(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true})
	f.chain.Mine(4)
	base := f.chain.Client()
	want := core.Errorf(core.KindRateLimited, "safe", "try later")
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
		if tag == core.TagSafe {
			return core.Header{}, want
		}
		return base.HeaderByTag(ctx, tag)
	}
	_, err := f.view.Observe(context.Background(), client)
	if !errors.Is(err, want) || core.KindOf(err) != core.KindRateLimited {
		t.Fatalf("Observe() error = %v, want safe-tag rate limit", err)
	}
}

func TestViewRejectsAHeaderReturnedAtTheWrongRequestedHeight(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 2})
	headers := mineHeaders(f.chain, 6)
	base := f.chain.Client()
	client := &overriddenClient{ChainClient: base}
	client.byNumber = func(context.Context, uint64) (core.Header, error) {
		return headers[5], nil
	}
	_, err := f.view.Observe(context.Background(), client)
	if core.KindOf(err) != core.KindInconsistent {
		t.Fatalf("Observe() error = %v, want KindInconsistent", err)
	}
}

func TestViewRejectsLatestAndFinalizedWithDifferentHashesAtOneHeight(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 5)
	base := f.chain.Client()
	changed := headers[5]
	changed.Hash[0] ^= 0xff
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(_ context.Context, tag core.BlockTag) (core.Header, error) {
		if tag == core.TagFinalized {
			return changed, nil
		}
		return headers[5], nil
	}
	_, err := f.view.Observe(context.Background(), client)
	if core.KindOf(err) != core.KindInconsistent {
		t.Fatalf("Observe() error = %v, want KindInconsistent", err)
	}
}

func TestViewRejectsSafeAndFinalizedWithDifferentHashesAtOneHeight(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true})
	headers := mineHeaders(f.chain, 6)
	base := f.chain.Client()
	changed := headers[5]
	changed.Hash[0] ^= 0xff
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(_ context.Context, tag core.BlockTag) (core.Header, error) {
		switch tag {
		case core.TagLatest:
			return headers[6], nil
		case core.TagFinalized:
			return headers[5], nil
		case core.TagSafe:
			return changed, nil
		default:
			return core.Header{}, core.Errorf(core.KindInvalidRequest, "test", "unexpected tag")
		}
	}
	_, err := f.view.Observe(context.Background(), client)
	if core.KindOf(err) != core.KindInconsistent {
		t.Fatalf("Observe() error = %v, want KindInconsistent", err)
	}
}

func TestViewRejectsZeroHashesFromTagNumberAndBatchReads(t *testing.T) {
	t.Run("tag", func(t *testing.T) {
		f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
		f.chain.Mine(3)
		base := f.chain.Client()
		client := &overriddenClient{ChainClient: base}
		client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
			header, err := base.HeaderByTag(ctx, tag)
			if tag == core.TagLatest {
				header.Hash = core.Hash{}
			}
			return header, err
		}
		assertObserveKind(t, f.view, client, core.KindInconsistent)
	})
	t.Run("number", func(t *testing.T) {
		f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 1})
		f.chain.Mine(3)
		base := f.chain.Client()
		client := &overriddenClient{ChainClient: base}
		client.byNumber = func(ctx context.Context, number uint64) (core.Header, error) {
			header, err := base.HeaderByNumber(ctx, number)
			header.Hash = core.Hash{}
			return header, err
		}
		assertObserveKind(t, f.view, client, core.KindInconsistent)
	})
	t.Run("batch", func(t *testing.T) {
		f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
		headers := mineHeaders(f.chain, 5)
		recordPosition(t, f, headers[5], headers[0], nil)
		appendWindow(t, f, headers[3], headers[4], headers[5])
		f.chain.Reorg(2, emptyBlocks(2)...)
		base := f.chain.Client()
		client := &overriddenClient{ChainClient: base}
		client.byNumbers = func(ctx context.Context, numbers []uint64) ([]core.Header, error) {
			result, err := base.HeadersByNumbers(ctx, numbers)
			if len(result) > 0 {
				result[0].Hash = core.Hash{}
			}
			return result, err
		}
		assertObserveKind(t, f.view, client, core.KindInconsistent)
	})
}

func TestViewRejectsAWalkBatchHeaderAtTheWrongHeight(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 5)
	recordPosition(t, f, headers[5], headers[0], nil)
	appendWindow(t, f, headers[3], headers[4], headers[5])
	f.chain.Reorg(2, emptyBlocks(2)...)
	base := f.chain.Client()
	client := &overriddenClient{ChainClient: base}
	client.byNumbers = func(ctx context.Context, numbers []uint64) ([]core.Header, error) {
		result, err := base.HeadersByNumbers(ctx, numbers)
		if err != nil || len(result) == 0 {
			return result, err
		}
		result[0], err = base.HeaderByNumber(ctx, numbers[0]-1)
		return result, err
	}
	assertObserveKind(t, f.view, client, core.KindInconsistent)
}

func TestViewRejectsZeroHashFromTheSafeTagRead(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true})
	f.chain.Mine(5)
	f.chain.SetFinalized(2)
	f.chain.SetSafe(4)
	base := f.chain.Client()
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
		header, err := base.HeaderByTag(ctx, tag)
		if tag == core.TagSafe {
			header.Hash = core.Hash{}
		}
		return header, err
	}
	assertObserveKind(t, f.view, client, core.KindInconsistent)
}

func TestViewRejectsZeroHashFromTheFinalizedTagRead(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	f.chain.Mine(5)
	f.chain.SetFinalized(2)
	base := f.chain.Client()
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(ctx context.Context, tag core.BlockTag) (core.Header, error) {
		header, err := base.HeaderByTag(ctx, tag)
		if tag == core.TagFinalized {
			header.Hash = core.Hash{}
		}
		return header, err
	}
	assertObserveKind(t, f.view, client, core.KindInconsistent)
}

func TestViewValidatesTheRecordedFinalizedComparisonHeader(t *testing.T) {
	for _, variant := range []string{"wrong number", "zero hash"} {
		t.Run(variant, func(t *testing.T) {
			f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
			headers := mineHeaders(f.chain, 6)
			f.chain.SetFinalized(4)
			recordPosition(t, f, headers[6], headers[2], nil)
			base := f.chain.Client()
			client := &overriddenClient{ChainClient: base}
			client.byNumber = invalidHeaderAt(base, 2, variant)
			assertObserveKind(t, f.view, client, core.KindInconsistent)
		})
	}
}

func TestViewValidatesTheStoredComparisonHeader(t *testing.T) {
	for _, variant := range []string{"wrong number", "zero hash"} {
		t.Run(variant, func(t *testing.T) {
			f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
			headers := mineHeaders(f.chain, 6)
			f.chain.SetFinalized(2)
			recordPosition(t, f, headers[6], headers[2], nil)
			appendWindow(t, f, headers[5])
			base := f.chain.Client()
			client := &overriddenClient{ChainClient: base}
			client.byNumber = invalidHeaderAt(base, 5, variant)
			assertObserveKind(t, f.view, client, core.KindInconsistent)
		})
	}
}

func TestViewValidatesTheFallbackRecordedFinalizedHeader(t *testing.T) {
	for _, variant := range []string{"wrong number", "zero hash"} {
		t.Run(variant, func(t *testing.T) {
			f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
			headers := mineHeaders(f.chain, 8)
			recordPosition(t, f, headers[8], headers[2], nil)
			appendWindow(t, f, headers[6], headers[8])
			f.chain.Reorg(6, emptyBlocks(6)...)
			f.chain.SetFinalized(4)
			base := f.chain.Client()
			client := &overriddenClient{ChainClient: base}
			client.byNumber = invalidHeaderAt(base, 2, variant)
			assertObserveKind(t, f.view, client, core.KindInconsistent)
		})
	}
}

func invalidHeaderAt(
	base core.ChainClient,
	target uint64,
	variant string,
) func(context.Context, uint64) (core.Header, error) {
	return func(ctx context.Context, number uint64) (core.Header, error) {
		header, err := base.HeaderByNumber(ctx, number)
		if err != nil || number != target {
			return header, err
		}
		switch variant {
		case "wrong number":
			return base.HeaderByNumber(ctx, number+1)
		case "zero hash":
			header.Hash = core.Hash{}
		}
		return header, nil
	}
}

func TestViewRejectsClientForAnotherChain(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	f.chain.Mine(2)
	other := testkit.NewChain(t, f.chainID+1).Client()
	assertObserveKind(t, f.view, other, core.KindInvalidRequest)
}

func TestViewFallbackToRecordedFinalizedDetectsItsReplacement(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 8)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[8], headers[2], nil)
	appendWindow(t, f, headers[5], headers[8])
	f.chain.ReorgFinalized(7, emptyBlocks(7)...)
	f.chain.SetFinalized(4)
	observation := requireObservation(t, f.view, f.chain.Client())
	assertBeyondFinality(t, observation.Reorg, headers[2].Ref(),
		[]core.BlockRef{headers[2].Ref(), headers[5].Ref(), headers[8].Ref()}, headers[8].Ref(), 7)
}

func TestViewBehindTipComparesStoredBlockAtHeadHeight(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 8)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[8], headers[2], nil)
	appendWindow(t, f, headers[6], headers[8])
	client := f.chain.Client()
	client.Lag(2)
	observation := requireObservation(t, f.view, client)
	if observation.Reorg != nil {
		t.Fatalf("unexpected reorg: %#v", observation.Reorg)
	}
	found := false
	for _, call := range client.Calls() {
		if call.Method == testkit.MethodHeaderByNumber && call.Number == 6 {
			found = true
		}
	}
	if !found {
		t.Fatalf("block at head height was not compared: %#v", client.Calls())
	}
}

func TestViewStopsWhenStoredWindowDoesNotDescendStrictly(t *testing.T) {
	f := newViewFixture(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 6)
	f.chain.SetFinalized(1)
	recordPosition(t, f, headers[6], headers[1], nil)
	appendWindow(t, f, headers[3], headers[4], headers[5], headers[6])
	f.chain.Reorg(2, emptyBlocks(2)...)
	f.view.window = &badDescendingWindow{BlockWindow: f.store, bad: []core.Header{headers[3], headers[4]}}
	assertObserveKind(t, f.view, f.chain.Client(), core.KindInconsistent)
}

func TestViewStoredThroughUsesOneWindowQuery(t *testing.T) {
	headers := mineHeaders(testkit.NewChain(t, 919), 10)
	window := &recordingDescendingWindow{headers: []core.Header{headers[8], headers[6], headers[4]}}
	view := &View{chain: 919, window: window}
	got, err := view.storedThrough(context.Background(), headers[10], 6)
	if err != nil {
		t.Fatalf("storedThrough(): %v", err)
	}
	if want := []core.Header{headers[10], headers[8], headers[6]}; !slices.Equal(got, want) {
		t.Fatalf("storedThrough() = %#v, want %#v", got, want)
	}
	wantCalls := []descendingCall{{below: 10, limit: 4}}
	if !slices.Equal(window.calls, wantCalls) {
		t.Fatalf("Descending calls = %#v, want one query %#v", window.calls, wantCalls)
	}
}

func TestViewStoredThroughRejectsAWindowAnswerThatDoesNotDescend(t *testing.T) {
	headers := mineHeaders(testkit.NewChain(t, 920), 10)
	window := &recordingDescendingWindow{headers: []core.Header{headers[6], headers[8]}}
	view := &View{chain: 920, window: window}
	got, err := view.storedThrough(context.Background(), headers[10], 6)
	if core.KindOf(err) != core.KindInconsistent {
		t.Fatalf("storedThrough() = %#v, %v; want %s", got, err, core.KindInconsistent)
	}
}

func TestViewMetricsReportStaleOutcome(t *testing.T) {
	f, registry := newViewFixtureWithRegistry(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 7)
	f.chain.SetFinalized(2)
	recordPosition(t, f, headers[7], headers[2], nil)
	appendWindow(t, f, headers[5], headers[7])
	client := f.chain.Client()
	client.Lag(2)
	requireObservation(t, f.view, client)
	assertObservationOutcome(t, registry, "stale", 1)
}

func TestViewMetricsReportInconsistentSeparatelyFromError(t *testing.T) {
	f, registry := newViewFixtureWithRegistry(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 4)
	base := f.chain.Client()
	changed := headers[4]
	changed.Hash[0] ^= 0xff
	client := &overriddenClient{ChainClient: base}
	client.byTag = func(_ context.Context, tag core.BlockTag) (core.Header, error) {
		if tag == core.TagFinalized {
			return changed, nil
		}
		return headers[4], nil
	}
	assertObserveKind(t, f.view, client, core.KindInconsistent)
	assertObservationOutcome(t, registry, "inconsistent", 1)
	assertObservationOutcome(t, registry, "error", 0)
}

func TestViewMetricsDoNotCountCanceledObservations(t *testing.T) {
	f, registry := newViewFixtureWithRegistry(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := f.view.Observe(ctx, f.chain.Client())
	if core.KindOf(err) != core.KindCanceled {
		t.Fatalf("Observe() error = %v, want KindCanceled", err)
	}
	families, gatherErr := registry.Gather()
	if gatherErr != nil {
		t.Fatalf("Gather(): %v", gatherErr)
	}
	for _, family := range families {
		if family.GetName() == "sentinel_chain_observations_total" {
			t.Fatalf("canceled observation was counted: %#v", family)
		}
	}
}

func TestViewMetricsDepthHistogramIncludesOnlyOrdinaryReorganisations(t *testing.T) {
	f, registry := newViewFixtureWithRegistry(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	headers := mineHeaders(f.chain, 5)
	f.chain.SetFinalized(1)
	recordPosition(t, f, headers[5], headers[1], nil)
	appendWindow(t, f, headers[3], headers[4], headers[5])
	f.chain.Reorg(1, nil)
	requireObservation(t, f.view, f.chain.Client())
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather(): %v", err)
	}
	family := metricFamiliesByName(families)["sentinel_chain_reorg_depth_blocks"]
	if family == nil || len(family.Metric) != 1 || family.Metric[0].GetHistogram().GetSampleCount() != 1 {
		t.Fatalf("ordinary reorg depth metric = %#v", family)
	}
}

func TestViewMetricsHelpSaysReorgAndFinalityCountersCountObservationDetections(t *testing.T) {
	f, registry := newViewFixtureWithRegistry(t, core.FinalityPolicy{Mode: core.FinalityByTag})
	f.view.metrics.reorgs.WithLabelValues("test-chain").Add(0)
	f.view.metrics.finalityViolations.WithLabelValues("test-chain").Add(0)
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather(): %v", err)
	}
	byName := metricFamiliesByName(families)
	for _, name := range []string{"sentinel_chain_reorgs_total", "sentinel_chain_finality_violations_total"} {
		family := byName[name]
		if family == nil {
			t.Fatalf("%s metric family is missing", name)
		}
		if !containsObservationDetection(family.GetHelp()) {
			t.Fatalf("%s help = %q, want observation detections", name, family.GetHelp())
		}
	}
}

func containsObservationDetection(help string) bool {
	return help == "Chain reorganisation detections by observations." ||
		help == "Finality-violation detections by observations."
}

func newViewFixtureWithRegistry(t *testing.T, policy core.FinalityPolicy) (viewFixture, *prometheus.Registry) {
	t.Helper()
	f := newViewFixture(t, policy)
	registry := prometheus.NewRegistry()
	metrics, err := newViewMetrics(registry)
	if err != nil {
		t.Fatalf("newViewMetrics(): %v", err)
	}
	f.view.metrics = metrics
	return f, registry
}

func assertObservationOutcome(t *testing.T, registry *prometheus.Registry, outcome string, want float64) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather(): %v", err)
	}
	for _, family := range families {
		if family.GetName() != "sentinel_chain_observations_total" {
			continue
		}
		for _, metric := range family.Metric {
			if metricLabel(metric.Label, "outcome") == outcome {
				if metric.GetCounter().GetValue() != want {
					t.Fatalf("outcome %s = %v, want %v", outcome, metric.GetCounter().GetValue(), want)
				}
				return
			}
		}
	}
	if want != 0 {
		t.Fatalf("outcome %s not found", outcome)
	}
}

func assertBeyondFinality(
	t *testing.T,
	reorg *core.Reorg,
	recorded core.BlockRef,
	orphaned []core.BlockRef,
	oldTip core.BlockRef,
	depth uint64,
) {
	t.Helper()
	if reorg == nil || !reorg.BeyondFinality || reorg.Ancestor != (core.BlockRef{}) ||
		!slices.Equal(reorg.Orphaned, orphaned) || reorg.Orphaned[0] != recorded ||
		reorg.OldTip != oldTip || reorg.Depth() != depth {
		t.Fatalf("beyond-finality reorg = %#v, want R=%v orphaned=%v oldTip=%v depth=%d",
			reorg, recorded, orphaned, oldTip, depth)
	}
}

func assertObserveKind(t *testing.T, view *View, client core.ChainClient, want core.ErrorKind) {
	t.Helper()
	_, err := view.Observe(context.Background(), client)
	if core.KindOf(err) != want {
		t.Fatalf("Observe() error = %v (%s), want %s", err, core.KindOf(err), want)
	}
}

type overriddenClient struct {
	core.ChainClient
	chainID   *core.ChainID
	byNumber  func(context.Context, uint64) (core.Header, error)
	byTag     func(context.Context, core.BlockTag) (core.Header, error)
	byNumbers func(context.Context, []uint64) ([]core.Header, error)
}

func (c *overriddenClient) ChainID() core.ChainID {
	if c.chainID != nil {
		return *c.chainID
	}
	return c.ChainClient.ChainID()
}

func (c *overriddenClient) HeaderByNumber(ctx context.Context, number uint64) (core.Header, error) {
	if c.byNumber != nil {
		return c.byNumber(ctx, number)
	}
	return c.ChainClient.HeaderByNumber(ctx, number)
}

func (c *overriddenClient) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	if c.byTag != nil {
		return c.byTag(ctx, tag)
	}
	return c.ChainClient.HeaderByTag(ctx, tag)
}

func (c *overriddenClient) HeadersByNumbers(ctx context.Context, numbers []uint64) ([]core.Header, error) {
	if c.byNumbers != nil {
		return c.byNumbers(ctx, numbers)
	}
	return c.ChainClient.HeadersByNumbers(ctx, numbers)
}

type badDescendingWindow struct {
	core.BlockWindow
	bad   []core.Header
	calls int
}

type descendingCall struct {
	below uint64
	limit int
}

type recordingDescendingWindow struct {
	headers []core.Header
	calls   []descendingCall
}

type trackingDescendingWindow struct {
	core.BlockWindow
	calls []descendingCall
}

func (w *trackingDescendingWindow) Descending(
	ctx context.Context,
	chain core.ChainID,
	below uint64,
	limit int,
) ([]core.Header, error) {
	w.calls = append(w.calls, descendingCall{below: below, limit: limit})
	return w.BlockWindow.Descending(ctx, chain, below, limit)
}

func (w *recordingDescendingWindow) Tip(context.Context, core.ChainID) (core.Header, bool, error) {
	return core.Header{}, false, nil
}

func (w *recordingDescendingWindow) Position(context.Context, core.ChainID) (core.ChainPosition, bool, error) {
	return core.ChainPosition{}, false, nil
}

func (w *recordingDescendingWindow) Descending(
	_ context.Context,
	_ core.ChainID,
	below uint64,
	limit int,
) ([]core.Header, error) {
	w.calls = append(w.calls, descendingCall{below: below, limit: limit})
	result := make([]core.Header, 0, min(limit, len(w.headers)))
	for _, header := range w.headers {
		if header.Number < below {
			result = append(result, header)
			if len(result) == limit {
				break
			}
		}
	}
	return result, nil
}

func (w *badDescendingWindow) Descending(
	ctx context.Context,
	chain core.ChainID,
	below uint64,
	limit int,
) ([]core.Header, error) {
	w.calls++
	if w.calls == 2 {
		return slices.Clone(w.bad), nil
	}
	return w.BlockWindow.Descending(ctx, chain, below, limit)
}

var _ core.ChainClient = (*overriddenClient)(nil)
var _ core.BlockWindow = (*badDescendingWindow)(nil)
var _ core.BlockWindow = (*recordingDescendingWindow)(nil)
