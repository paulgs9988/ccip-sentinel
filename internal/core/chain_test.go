package core

import "testing"

func TestReorgDepth(t *testing.T) {
	ref := func(n uint64) BlockRef { return BlockRef{Number: n} }
	tests := []struct {
		name  string
		reorg Reorg
		want  uint64
	}{
		{name: "ordinary", reorg: Reorg{Ancestor: ref(90), OldTip: ref(100), Orphaned: []BlockRef{ref(95), ref(100)}}, want: 10},
		{name: "tip at ancestor", reorg: Reorg{Ancestor: ref(100), OldTip: ref(100)}, want: 0},
		{
			name:  "beyond finality counts down to and including the finalized block",
			reorg: Reorg{BeyondFinality: true, OldTip: ref(100), Orphaned: []BlockRef{ref(90), ref(95), ref(100)}},
			want:  11,
		},
		{
			name:  "beyond finality with an empty window",
			reorg: Reorg{BeyondFinality: true, OldTip: ref(90), Orphaned: []BlockRef{ref(90)}},
			want:  1,
		},
		{name: "beyond finality without blocks", reorg: Reorg{BeyondFinality: true, OldTip: ref(90)}, want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.reorg.Depth(); got != tc.want {
				t.Errorf("Depth = %d, want %d", got, tc.want)
			}
		})
	}
}
