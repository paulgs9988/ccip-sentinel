package lifecycle

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestReadinessConditionBoundaries(t *testing.T) {
	for _, mode := range []core.RequestedFinalityMode{core.RequestFinalized, core.RequestSafe, core.RequestDepth} {
		for _, offset := range []int64{-1, 0, 1} {
			name := fmt.Sprintf("%s/%+d", mode, offset)
			t.Run(name, func(t *testing.T) {
				ready, _ := projectReadinessCase(t, readinessCase{mode: mode, offset: offset})
				if ready != (offset >= 0) {
					t.Fatalf("ready = %v at boundary offset %d", ready, offset)
				}
			})
		}
	}
}

func TestReadinessWitnessedBoundaries(t *testing.T) {
	tests := []struct {
		name string
		in   readinessCase
		want bool
	}{
		{name: "gap exactly maximum", in: readinessCase{mode: core.RequestSafe, gap: defaultMaxObservationGap}, want: true},
		{name: "gap one nanosecond over maximum", in: readinessCase{mode: core.RequestSafe, gap: defaultMaxObservationGap + time.Nanosecond}},
		{name: "safe condition held at previous position", in: readinessCase{mode: core.RequestSafe, previousHeld: true}},
		{name: "missing previous safe cannot prove transition", in: readinessCase{mode: core.RequestSafe, previousSafeMissing: true}},
		{name: "send above earlier head proves transition without safe", in: readinessCase{mode: core.RequestSafe, previousSafeMissing: true, sendAbovePreviousHead: true}, want: true},
		{name: "depth one block below at previous position", in: readinessCase{mode: core.RequestDepth}, want: true},
		{name: "depth condition held at previous position", in: readinessCase{mode: core.RequestDepth, previousHeld: true}},
		{name: "finalized one block below at previous position", in: readinessCase{mode: core.RequestFinalized}, want: true},
		{name: "finalized condition held at previous position", in: readinessCase{mode: core.RequestFinalized, previousHeld: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ready, witnessed := projectReadinessCase(t, test.in)
			if !ready || witnessed != test.want {
				t.Fatalf("ready=%v witnessed=%v, want ready=true witnessed=%v", ready, witnessed, test.want)
			}
		})
	}
}

type readinessCase struct {
	mode                  core.RequestedFinalityMode
	offset                int64
	gap                   time.Duration
	previousHeld          bool
	previousSafeMissing   bool
	sendAbovePreviousHead bool
}

func projectReadinessCase(t *testing.T, test readinessCase) (bool, bool) {
	t.Helper()
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 101, Selector: 1001, Name: "facts-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 102, Selector: 1002, Name: "facts-dest"})
	cfg := synth.Config{SourceChain: source.ChainID, DestinationChain: dest.ChainID,
		SourceSelector: source.Selector, DestinationSelector: dest.Selector,
		OnRamp: testAddress(101), OffRamp: testAddress(102)}
	history := generatedFinalityHistory(t, cfg, test.mode, 10_000)
	send := history.Send.Event.(ccip.Send)
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	history.Send.Log.BlockNumber, history.Send.Log.BlockTime = 100, base
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	observed := base.Add(time.Minute)
	gap := test.gap
	if gap == 0 {
		gap = time.Second
	}
	advance := core.ChainAdvance{
		ChainID: source.ChainID, ObservedAt: observed,
		Head: core.BlockRef{Number: 200, Hash: foldHash(200)}, HeadTime: base.Add(2 * time.Minute),
		Finalized:          core.BlockRef{Number: 1, Hash: foldHash(1)},
		PreviousHead:       core.BlockRef{Number: 199, Hash: foldHash(199)},
		PreviousFinalized:  core.BlockRef{Number: 1, Hash: foldHash(1)},
		PreviousObservedAt: observed.Add(-gap),
	}
	switch test.mode {
	case core.RequestFinalized:
		advance.Finalized.Number = readinessBoundary(100, test.offset)
		advance.PreviousFinalized.Number = 99
		if test.previousHeld {
			advance.PreviousFinalized.Number = 100
		}
	case core.RequestSafe:
		currentSafe := core.BlockRef{Number: readinessBoundary(100, test.offset), Hash: foldHash(100)}
		advance.Safe = &currentSafe
		if !test.previousSafeMissing {
			previousSafe := core.BlockRef{Number: 99, Hash: foldHash(99)}
			if test.previousHeld {
				previousSafe.Number = 100
			}
			advance.PreviousSafe = &previousSafe
		}
	case core.RequestDepth:
		depth := uint64(send.RequestedFinality.Depth)
		advance.Head.Number = readinessBoundary(100+depth, test.offset)
		advance.PreviousHead.Number = 100 + depth - 1
		if test.previousHeld {
			advance.PreviousHead.Number = 100 + depth
		}
	}
	if test.sendAbovePreviousHead {
		advance.PreviousHead.Number = 99
	}
	// Change.At deliberately differs from the position time: the observation gap
	// is defined by the two positions, while ready_observed_at uses Change.At.
	changeAt := observed.Add(time.Hour)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: changeAt,
		Batch:   &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive},
		Advance: &advance})
	var ready, witnessed bool
	var readyObserved *time.Time
	if err := pool.QueryRow(context.Background(), `
SELECT ready, ready_witnessed, ready_observed_at FROM message_sends`).Scan(&ready, &witnessed, &readyObserved); err != nil {
		t.Fatal(err)
	}
	if ready && (readyObserved == nil || !readyObserved.Equal(changeAt)) {
		t.Fatalf("ready_observed_at = %v, want %s", readyObserved, changeAt)
	}
	return ready, witnessed
}

func readinessBoundary(base uint64, offset int64) uint64 {
	switch offset {
	case -1:
		return base - 1
	case 0:
		return base
	case 1:
		return base + 1
	default:
		panic("unsupported readiness boundary offset")
	}
}
