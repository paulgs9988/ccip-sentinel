package main

import (
	"reflect"
	"testing"
)

func TestPlanIsDeterministicAndCoversAllActions(t *testing.T) {
	t.Parallel()
	configured := rates{Failure: 0.13, Abandon: 0.07, Reorg: 0.03, Curse: 0.11}
	const ticks = 100_000
	counts := make(map[actionKind]int)
	for tick := uint64(0); tick < ticks; tick++ {
		first := plan(42, tick, configured)
		second := plan(42, tick, configured)
		if !reflect.DeepEqual(first, second) {
			t.Fatalf("tick %d changed: %v != %v", tick, first, second)
		}
		for _, action := range first {
			counts[action.Kind]++
		}
	}
	for _, kind := range []actionKind{actionSend20A, actionSend20B, actionSend16A, actionSend16B, actionFailure, actionAbandon, actionReorg, actionCurse} {
		if counts[kind] == 0 {
			t.Errorf("action %s did not occur", kind)
		}
	}
	for kind, rate := range map[actionKind]float64{actionFailure: configured.Failure, actionAbandon: configured.Abandon, actionReorg: configured.Reorg, actionCurse: configured.Curse} {
		actual := float64(counts[kind]) / ticks
		if difference(actual, rate) > 0.005 {
			t.Errorf("%s rate = %.4f, want %.4f ± 0.005", kind, actual, rate)
		}
	}
}

func difference(a, b float64) float64 {
	if a < b {
		return b - a
	}
	return a - b
}
