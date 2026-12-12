package main

import "math/rand/v2"

type actionKind string

const (
	actionSend20A actionKind = "send_20_a_to_b"
	actionSend20B actionKind = "send_20_b_to_a"
	actionSend16A actionKind = "send_16_a_to_b"
	actionSend16B actionKind = "send_16_b_to_a"
	actionFailure actionKind = "failure_retry"
	actionAbandon actionKind = "leave_unexecuted"
	actionReorg   actionKind = "source_reorg"
	actionCurse   actionKind = "curse_and_lift"
)

type rates struct {
	Failure       float64
	Abandon       float64
	Reorg         float64
	Curse         float64
	CurseMinTicks uint64
}

type plannedAction struct {
	Kind       actionKind
	Variant    uint64
	DelayTicks uint64
}

// plan is pure: a seed and tick always produce the same actions, with no
// dependence on earlier ticks, clocks, nodes, or global random state.
func plan(seed, tick uint64, configured rates) []plannedAction {
	// #nosec G404 -- determinism is the planner's contract.
	random := rand.New(rand.NewPCG(seed, tick+1))
	base := [...]actionKind{actionSend20A, actionSend20B, actionSend16A, actionSend16B}
	result := []plannedAction{{Kind: base[tick%uint64(len(base))]}}
	for _, candidate := range []struct {
		kind actionKind
		rate float64
	}{{actionFailure, configured.Failure}, {actionAbandon, configured.Abandon}, {actionReorg, configured.Reorg}, {actionCurse, configured.Curse}} {
		if random.Float64() < candidate.rate {
			variant := (seed + tick) % 4
			delay := uint64(0)
			if candidate.kind == actionFailure {
				delay = 1 + random.Uint64N(5)
			}
			if candidate.kind == actionCurse {
				variant %= 2
				delay = configured.CurseMinTicks + random.Uint64N(5)
			}
			result = append(result, plannedAction{Kind: candidate.kind, Variant: variant, DelayTicks: delay})
		}
	}
	return result
}
