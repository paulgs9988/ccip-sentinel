package core

import "testing"

func TestIncidentKinds(t *testing.T) {
	kinds := IncidentKinds()
	seen := map[IncidentKind]bool{}
	owned := 0
	for _, k := range kinds {
		if seen[k] {
			t.Errorf("kind %q listed twice", k)
		}
		seen[k] = true
		if k.EvaluatorOwned() {
			owned++
		}
	}
	if len(kinds) != 13 || owned != 7 {
		t.Errorf("%d kinds, %d owned by the evaluator; want 13 and 7", len(kinds), owned)
	}
	if IncidentKind("message_delayed").EvaluatorOwned() {
		t.Error("an unknown kind is not owned by the evaluator")
	}
}
