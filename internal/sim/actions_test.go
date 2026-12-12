package sim

import (
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestCommitValidationRejectsDroppedRoot(t *testing.T) {
	requested := []requestedRoot{
		{Source: LocalASelector, OnRamp: addressWord(mustAddress(OnRamp16Address)), Min: 1, Max: 1, Root: core.Hash{1}},
		{Source: LocalASelector, OnRamp: addressWord(mustAddress(OnRamp16Address)), Min: 2, Max: 2, Root: core.Hash{2}},
	}
	emitted := []ccip.MerkleRoot{{
		SourceSelector: requested[0].Source,
		OnRamp:         requested[0].OnRamp,
		MinSequence:    requested[0].Min,
		MaxSequence:    requested[0].Max,
		Root:           requested[0].Root,
		Blessed:        true,
	}}
	if err := validateCommitRoots(emitted, requested); err == nil {
		t.Fatal("commit validation accepted an event with the last requested root dropped")
	}
}
