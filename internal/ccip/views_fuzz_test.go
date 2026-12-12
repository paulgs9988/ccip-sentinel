package ccip

import (
	"errors"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// viewDecoders are the decoders of view return data and of the 2.0 execute
// call, each with arguments that have a layout, so that every error is about
// the data.
var viewDecoders = []func([]byte) error{
	func(b []byte) error { _, err := DecodeTypeAndVersionReturn(b); return err },
	func(b []byte) error { _, err := DecodeGetOffRampsReturn(b); return err },
	func(b []byte) error { _, err := DecodeGetOnRampReturn(b); return err },
	func(b []byte) error { _, err := DecodeStaticConfigReturn(b, core.Version16, RoleOnRamp); return err },
	func(b []byte) error { _, err := DecodeStaticConfigReturn(b, core.Version20, RoleOnRamp); return err },
	func(b []byte) error { _, err := DecodeStaticConfigReturn(b, core.Version16, RoleOffRamp); return err },
	func(b []byte) error { _, err := DecodeStaticConfigReturn(b, core.Version20, RoleOffRamp); return err },
	func(b []byte) error { _, err := DecodeOnRampDynamicConfigReturn(b, core.Version16); return err },
	func(b []byte) error { _, err := DecodeOnRampDynamicConfigReturn(b, core.Version20); return err },
	func(b []byte) error { _, err := DecodeOffRampDynamicConfig16Return(b); return err },
	func(b []byte) error { _, err := DecodeOnRampDestChainConfigReturn(b, core.Version16); return err },
	func(b []byte) error { _, err := DecodeOnRampDestChainConfigReturn(b, core.Version20); return err },
	func(b []byte) error { _, err := DecodeFeeQuoterDestChainConfigReturn(b); return err },
	func(b []byte) error { _, err := DecodeOffRampSourceChainConfigReturn(b, core.Version16); return err },
	func(b []byte) error { _, err := DecodeOffRampSourceChainConfigReturn(b, core.Version20); return err },
	func(b []byte) error { _, err := DecodeIsCursedReturn(b); return err },
	func(b []byte) error {
		_, err := DecodeExecute20Call(append(selectorBytes(SelectorExecute20), b...))
		return err
	},
	func(b []byte) error {
		_ = ClassifyTypeAndVersion(b, RoleOnRamp)
		_ = ClassifyTypeAndVersion(b, RoleOffRamp)
		_ = ClassifyFeeQuoterTypeAndVersion(b, core.Version16)
		return nil
	},
}

// FuzzViewReturns runs the view decoder chosen by which on data: none may panic,
// every error is a *DecodeError with reason layout, and no decode allocates
// more than eight times its input plus a constant (docs/spec/ARCHITECTURE.md
// 20.6).
func FuzzViewReturns(f *testing.F) {
	address := addressWord(testCoreAddress(0x11))
	for _, seed := range [][]byte{
		append(offsetWord(abiWord), encodeBytes([]byte("OnRamp 1.6.2-dev"))...),
		joinWords(offsetWord(abiWord), uint64Word(1), uint64Word(10), address),
		address,
		joinWords(uint64Word(99), address, uint32Word(1), address),
		joinWords(uint64Word(88), uint64Word(3), address, address, uint32Word(4)),
		joinWords(address, uint64Word(0), address, address, address),
		joinWords(address, uint32Word(3600), address),
		joinWords(uint64Word(7), uint64Word(1), address),
		offRampSource20(distinctValueArray(2, 33)),
		offRampSource20(sharedValueArray(3, 40)),
		append(offsetWord(abiWord), encodeTuple([][]byte{address, uint64Word(1), uint64Word(9), uint64Word(0), offsetWord(5 * abiWord)}, [][]byte{encodeBytes([]byte{9, 8})})...),
		encodeTuple([][]byte{offsetWord(4 * abiWord), offsetWord(6 * abiWord), offsetWord(7 * abiWord), uint32Word(5)}, [][]byte{encodeBytes([]byte{1}), uint64Word(0), distinctValueArray(1, 2)}),
	} {
		for i := range viewDecoders {
			f.Add(uint8(i), seed) // #nosec G115 -- there are fewer than 256 decoders.
		}
	}
	f.Fuzz(func(t *testing.T, which uint8, data []byte) {
		i := int(which) % len(viewDecoders)
		var err error
		allocated := allocatedBytes(func() { err = viewDecoders[i](data) })
		if err != nil {
			var decodeError *DecodeError
			if !errors.As(err, &decodeError) || decodeError.Reason != ReasonLayout {
				t.Fatalf("decoder %d: error %T: %v", i, err, err)
			}
		}
		limit := uint64(8*len(data) + allocationSlack) // #nosec G115 -- a size is non-negative.
		if allocated > limit {
			t.Fatalf("decoder %d allocated %d bytes for %d bytes; limit %d", i, allocated, len(data), limit)
		}
	})
}
