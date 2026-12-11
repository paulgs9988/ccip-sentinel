package ccip

import (
	"errors"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestNonCCIPAndFilter(t *testing.T) {
	if _, err := Decode(core.Log{}); !errors.Is(err, ErrNotCCIP) {
		t.Fatalf("empty log error = %v", err)
	}
	log := core.Log{Topics: []core.Hash{{1}}}
	if _, err := Decode(log); !errors.Is(err, ErrNotCCIP) {
		t.Fatalf("unrelated log error = %v", err)
	}
	addresses := []core.Address{testCoreAddress(2), testCoreAddress(1), testCoreAddress(1)}
	filter := LogFilter(addresses)
	if len(filter.Addresses) != 2 || len(filter.Topic0) != 5 {
		t.Fatalf("filter = %#v", filter)
	}
}

func TestRequestedFinality(t *testing.T) {
	tests := []struct {
		raw   [4]byte
		mode  core.RequestedFinalityMode
		depth uint16
	}{
		{[4]byte{}, core.RequestFinalized, 0},
		{[4]byte{0, 1, 0, 0}, core.RequestSafe, 0},
		{[4]byte{0, 0, 0, 1}, core.RequestDepth, 1},
		{[4]byte{0, 0, 0xff, 0xff}, core.RequestDepth, 65535},
		{[4]byte{0, 2, 0, 0}, core.RequestFinalized, 0},
	}
	for _, test := range tests {
		got := ParseRequestedFinality(test.raw)
		if got.Mode != test.mode || got.Depth != test.depth || len(got.Raw) != 4 {
			t.Errorf("ParseRequestedFinality(%x) = %#v", test.raw, got)
		}
	}
}
