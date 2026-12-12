package synth

import (
	"math"
	"reflect"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestSynthRoundTrip(t *testing.T) {
	cfg := Config{
		SourceChain:         1,
		DestinationChain:    2,
		SourceSelector:      5009297550715157269,
		DestinationSelector: 4949039107694359620,
		OnRamp:              testAddress(0x11),
		OffRamp:             testAddress(0x22),
	}
	for seed := range uint64(200) {
		first, err := GenerateAll(seed, cfg)
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		second, err := GenerateAll(seed, cfg)
		if err != nil {
			t.Fatalf("seed %d repeat: %v", seed, err)
		}
		if !reflect.DeepEqual(first, second) {
			t.Fatalf("seed %d is not deterministic", seed)
		}
		for i, generated := range first {
			if generated.Log.TxIndex > math.MaxInt32 || generated.Log.LogIndex > math.MaxInt32 || generated.Log.BlockNumber > math.MaxInt64 {
				t.Fatalf("seed %d event %d exceeds a database integer column: %#v", seed, i, generated.Log)
			}
			got, err := ccip.Decode(generated.Log)
			if err != nil {
				t.Fatalf("seed %d event %d: %v", seed, i, err)
			}
			if !reflect.DeepEqual(got, generated.Event) {
				t.Fatalf("seed %d event %d mismatch\ngot:  %#v\nwant: %#v", seed, i, got, generated.Event)
			}
			if send, ok := got.(ccip.Send); ok {
				if len(send.TokenTransfers) == 0 && send.TokenTransfers != nil {
					t.Fatalf("seed %d event %d has non-nil empty transfers", seed, i)
				}
				if send.Version == core.Version20 && len(send.TokenTransfers) == 1 && send.TokenTransfers[0].Amount.Cmp(send.TokenTransfers[0].AmountBeforePoolFees) == 0 {
					t.Fatalf("seed %d event %d generated equal before/after pool amounts", seed, i)
				}
			}
		}
	}
}

func TestSynthHistories(t *testing.T) {
	cfg := Config{
		SourceChain:         101,
		DestinationChain:    202,
		SourceSelector:      111,
		DestinationSelector: 222,
		OnRamp:              testAddress(0x33),
		OffRamp:             testAddress(0x44),
	}
	for _, version := range []core.MessageVersion{core.Version16, core.Version20} {
		history, err := GenerateHistory(42, HistoryConfig{Config: cfg, Version: version, IncludeCommit: true, IncludeFailure: true, IncludeSuccess: true})
		if err != nil {
			t.Fatal(err)
		}
		send := history.Send.Event.(ccip.Send)
		if version == core.Version16 && history.Commit == nil {
			t.Fatal("1.6 history has no commit")
		}
		if version == core.Version20 && history.Commit != nil {
			t.Fatal("2.0 history has a commit")
		}
		if len(history.Executions) != 2 {
			t.Fatalf("executions = %d", len(history.Executions))
		}
		for _, generated := range history.Executions {
			execution := generated.Event.(ccip.Execution)
			if execution.MessageID != send.MessageID || execution.SequenceNumber != send.SequenceNumber {
				t.Fatal("history execution does not refer to send")
			}
		}
	}
}

func testAddress(fill byte) core.Address {
	var out core.Address
	for i := range out {
		out[i] = fill
	}
	return out
}
