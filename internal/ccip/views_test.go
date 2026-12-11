package ccip

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"golang.org/x/crypto/sha3"
)

func TestTopicConstants(t *testing.T) {
	tests := []struct {
		signature string
		topic     string
	}{
		{"CCIPMessageSent(uint64,address,bytes32,address,uint256,bytes,(address,uint32,uint32,uint256,bytes)[],bytes[])", TopicMessageSent20},
		{"ExecutionStateChanged(uint64,uint64,bytes32,uint8,bytes)", TopicExecutionChanged20},
		{"CCIPMessageSent(uint64,uint64,((bytes32,uint64,uint64,uint64,uint64),address,bytes,bytes,bytes,address,uint256,uint256,(address,bytes,bytes,uint256,bytes)[]))", TopicMessageSent16},
		{"CommitReportAccepted((uint64,bytes,uint64,uint64,bytes32)[],(uint64,bytes,uint64,uint64,bytes32)[],((address,uint224)[],(uint64,uint224)[]))", TopicCommitAccepted16},
		{"ExecutionStateChanged(uint64,uint64,bytes32,bytes32,uint8,bytes,uint256)", TopicExecutionChanged16},
	}
	for _, test := range tests {
		if got := keccak([]byte(test.signature)).Hex(); got != test.topic {
			t.Errorf("keccak(%q) = %s, want %s", test.signature, got, test.topic)
		}
	}
}

func TestFunctionSelectors(t *testing.T) {
	tests := []struct {
		signature string
		selector  uint32
	}{
		{SignatureTypeAndVersion, SelectorTypeAndVersion},
		{SignatureGetOffRamps, SelectorGetOffRamps},
		{SignatureGetOnRamp, SelectorGetOnRamp},
		{SignatureGetArmProxy, SelectorGetArmProxy},
		{SignatureGetStaticConfig, SelectorGetStaticConfig},
		{SignatureGetDynamicConfig, SelectorGetDynamicConfig},
		{SignatureGetDestChainConfig, SelectorGetDestChainConfig},
		{SignatureGetSourceChainConfig, SelectorGetSourceChainConfig},
		{SignatureIsCursedSubject, SelectorIsCursedSubject},
		{SignatureIsCursedGlobal, SelectorIsCursedGlobal},
		{SignatureExecute16DON, SelectorExecute16DON},
		{SignatureManualExecute16, SelectorManualExecute16},
		{SignatureExecute20, SelectorExecute20},
	}
	for _, test := range tests {
		h := sha3.NewLegacyKeccak256()
		_, _ = h.Write([]byte(test.signature))
		digest := h.Sum(nil)
		if got := binary.BigEndian.Uint32(digest[:4]); got != test.selector {
			t.Errorf("selector %q = 0x%08x, want 0x%08x", test.signature, got, test.selector)
		}
	}
}

func TestViewCalls(t *testing.T) {
	selector := core.ChainSelector(0x1122334455667788)
	if got := TypeAndVersionCall(); !bytes.Equal(got, selectorBytes(SelectorTypeAndVersion)) {
		t.Errorf("typeAndVersion call = %x", got)
	}
	if got := GetOffRampsCall(); !bytes.Equal(got, selectorBytes(SelectorGetOffRamps)) {
		t.Errorf("getOffRamps call = %x", got)
	}
	for name, got := range map[string][]byte{
		"getOnRamp":          GetOnRampCall(selector),
		"getDestChainConfig": GetDestChainConfigCall(selector),
		"feeQuoter":          FeeQuoterGetDestChainConfigCall(selector),
		"getSourceConfig":    GetSourceChainConfigCall(selector),
	} {
		if len(got) != 36 || binary.BigEndian.Uint64(got[28:]) != uint64(selector) {
			t.Errorf("%s call = %x", name, got)
		}
	}
	subject := CurseSubject(selector)
	if want := [16]byte{0, 0, 0, 0, 0, 0, 0, 0, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}; subject != want {
		t.Errorf("subject = %x", subject)
	}
	curseCall := IsCursedSubjectCall(selector)
	if len(curseCall) != 36 || !bytes.Equal(curseCall[4:20], subject[:]) || !allZero(curseCall[20:]) {
		t.Errorf("curse call = %x", curseCall)
	}
}

func TestViewReturns(t *testing.T) {
	address1 := testCoreAddress(0x11)
	address2 := testCoreAddress(0x22)
	address3 := testCoreAddress(0x33)

	stringReturn := append(offsetWord(abiWord), encodeBytes([]byte("OnRamp 1.6.2-dev"))...)
	value, err := DecodeTypeAndVersionReturn(stringReturn)
	if err != nil || value != "OnRamp 1.6.2-dev" {
		t.Fatalf("typeAndVersion = %q, %v", value, err)
	}
	offRamps := append(offsetWord(abiWord), uint64Word(2)...)
	offRamps = append(offRamps, uint64Word(10)...)
	offRamps = append(offRamps, addressWord(address1)...)
	offRamps = append(offRamps, uint64Word(20)...)
	offRamps = append(offRamps, addressWord(address2)...)
	refs, err := DecodeGetOffRampsReturn(offRamps)
	if err != nil || len(refs) != 2 || refs[1].SourceSelector != 20 || refs[1].Address != address2 {
		t.Fatalf("getOffRamps = %#v, %v", refs, err)
	}
	if got, err := DecodeGetOnRampReturn(addressWord(address1)); err != nil || got != address1 {
		t.Fatalf("getOnRamp = %s, %v", got, err)
	}

	staticOn := joinWords(uint64Word(99), addressWord(address1), uint32Word(1), addressWord(address2))
	if got, err := DecodeStaticConfigReturn(staticOn, core.Version20, RoleOnRamp); err != nil || got.ChainSelector != 99 || got.RMNRemote != address1 {
		t.Fatalf("OnRamp static = %#v, %v", got, err)
	}
	staticOff := joinWords(uint64Word(88), uint64Word(3), addressWord(address2), addressWord(address1), uint32Word(4))
	if got, err := DecodeStaticConfigReturn(staticOff, core.Version20, RoleOffRamp); err != nil || got.ChainSelector != 88 || got.RMNRemote != address2 {
		t.Fatalf("OffRamp static = %#v, %v", got, err)
	}
	dynamicOn16 := joinWords(addressWord(address1), uint64Word(0), addressWord(address2), addressWord(address2), addressWord(address3))
	if got, err := DecodeOnRampDynamicConfigReturn(dynamicOn16, core.Version16); err != nil || got.FeeQuoter != address1 {
		t.Fatalf("OnRamp dynamic = %#v, %v", got, err)
	}
	dynamicOff16 := joinWords(addressWord(address1), uint32Word(3600), addressWord(address2))
	if got, err := DecodeOffRampDynamicConfig16Return(dynamicOff16); err != nil || got.PermissionLessExecutionThresholdSeconds != 3600 {
		t.Fatalf("OffRamp dynamic = %#v, %v", got, err)
	}

	dest16 := joinWords(uint64Word(7), uint64Word(1), addressWord(address3))
	if got, err := DecodeOnRampDestChainConfigReturn(dest16, core.Version16); err != nil || got != address3 {
		t.Fatalf("OnRamp 1.6 destination = %s, %v", got, err)
	}
	addressArray := append(uint64Word(1), addressWord(address2)...)
	offRampBytes := encodeBytes([]byte{1, 2, 3})
	baseHead := 11 * abiWord
	dest20Tuple := encodeTuple([][]byte{
		addressWord(address3), uint64Word(7), uint64Word(20), uint64Word(1), uint64Word(2), uint64Word(3), uint32Word(4), addressWord(address1),
		offsetWord(baseHead), offsetWord(baseHead + len(addressArray)), offsetWord(baseHead + 2*len(addressArray)),
	}, [][]byte{addressArray, addressArray, offRampBytes})
	dest20 := append(offsetWord(abiWord), dest20Tuple...)
	if got, err := DecodeOnRampDestChainConfigReturn(dest20, core.Version20); err != nil || got != address3 {
		t.Fatalf("OnRamp 2.0 destination = %s, %v", got, err)
	}

	if got, err := DecodeFeeQuoterDestChainConfigReturn(joinWords(uint64Word(1), uint64Word(99))); err != nil || !got {
		t.Fatalf("FeeQuoter enabled = %v, %v", got, err)
	}
	source16Tuple := encodeTuple([][]byte{addressWord(address1), uint64Word(1), uint64Word(9), uint64Word(0), offsetWord(5 * abiWord)}, [][]byte{encodeBytes([]byte{9, 8})})
	source16 := append(offsetWord(abiWord), source16Tuple...)
	if got, err := DecodeOffRampSourceChainConfigReturn(source16, core.Version16); err != nil || !got.Enabled || len(got.OnRamps) != 1 || !bytes.Equal(got.OnRamps[0], []byte{9, 8}) {
		t.Fatalf("OffRamp 1.6 source = %#v, %v", got, err)
	}
	bytesElement := encodeBytes([]byte{7, 6, 5})
	bytesArray := encodeDynamicTestArray(bytesElement)
	source20Head := 5 * abiWord
	source20Tuple := encodeTuple([][]byte{addressWord(address1), uint64Word(1), offsetWord(source20Head), offsetWord(source20Head + len(bytesArray)), offsetWord(source20Head + len(bytesArray) + len(addressArray))}, [][]byte{bytesArray, addressArray, addressArray})
	source20 := append(offsetWord(abiWord), source20Tuple...)
	if got, err := DecodeOffRampSourceChainConfigReturn(source20, core.Version20); err != nil || !got.Enabled || len(got.OnRamps) != 1 || !bytes.Equal(got.OnRamps[0], []byte{7, 6, 5}) {
		t.Fatalf("OffRamp 2.0 source = %#v, %v", got, err)
	}
	if got, err := DecodeIsCursedReturn(uint64Word(1)); err != nil || !got {
		t.Fatalf("isCursed = %v, %v", got, err)
	}
}

func TestViewMalformedReturns(t *testing.T) {
	tests := []struct {
		name string
		fn   func() error
	}{
		{"short address", func() error { _, err := DecodeAddressReturn(make([]byte, 31)); return err }},
		{"outside string offset", func() error { _, err := DecodeTypeAndVersionReturn(uint64Word(64)); return err }},
		{"invalid UTF-8", func() error {
			_, err := DecodeTypeAndVersionReturn(append(offsetWord(abiWord), encodeBytes([]byte{0xff})...))
			return err
		}},
		{"partial FeeQuoter word", func() error { _, err := DecodeFeeQuoterDestChainConfigReturn(make([]byte, 33)); return err }},
		{"invalid FeeQuoter bool", func() error { _, err := DecodeFeeQuoterDestChainConfigReturn(uint64Word(2)); return err }},
		{"short curse answer", func() error { _, err := DecodeIsCursedReturn(nil); return err }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := test.fn(); err == nil {
				t.Fatal("accepted malformed return")
			}
		})
	}
}

func TestTypeAndVersionClassification(t *testing.T) {
	tests := []struct {
		value     string
		supported bool
		family    core.MessageVersion
		reason    UnsupportedReason
	}{
		{"Router 1.2.0", true, "", ""},
		{"OnRamp 1.6.0", true, core.Version16, ""},
		{"OffRamp 1.6.2-dev", true, core.Version16, ""},
		{"OnRamp 2.0.9", true, core.Version20, ""},
		{"FeeQuoter 2.0.0", true, core.Version20, ""},
		{"EVM2EVMOnRamp 1.5.0", false, "", UnsupportedOlderVersion},
		{"OffRamp 1.5.0", false, "", UnsupportedOlderVersion},
		{"OnRamp 3.0.0", false, "", UnsupportedUnknownVersion},
		{"Something 1.0.0", false, "", UnsupportedUnknownVersion},
		{"not-readable", false, "", UnsupportedUnreadable},
	}
	for _, test := range tests {
		got := ParseTypeAndVersion(test.value)
		if got.Supported != test.supported || got.Family != test.family || got.Reason != test.reason {
			t.Errorf("ParseTypeAndVersion(%q) = %#v", test.value, got)
		}
	}
}

func TestDecodeExecute20Call(t *testing.T) {
	address1 := testCoreAddress(0x55)
	address2 := testCoreAddress(0x66)
	message := encodeBytes([]byte{1, 2, 3})
	addresses := append(uint64Word(2), addressWord(address1)...)
	addresses = append(addresses, addressWord(address2)...)
	resultElement := encodeBytes([]byte{4, 5})
	results := encodeDynamicTestArray(resultElement)
	headSize := 4 * abiWord
	args := encodeTuple([][]byte{offsetWord(headSize), offsetWord(headSize + len(message)), offsetWord(headSize + len(message) + len(addresses)), uint32Word(123)}, [][]byte{message, addresses, results})
	input := append(selectorBytes(SelectorExecute20), args...)
	got, err := DecodeExecute20Call(input)
	if err != nil || len(got.Verifiers) != 2 || got.Verifiers[0] != address1 || got.Verifiers[1] != address2 || !got.GasLimitOverride {
		t.Fatalf("DecodeExecute20Call = %#v, %v", got, err)
	}
	if ClassifyExecutionCall(input) != ExecutionCallDirect20 || ClassifyExecutionCall(selectorBytes(SelectorExecute16DON)) != ExecutionCallDON16 || ClassifyExecutionCall(selectorBytes(SelectorManualExecute16)) != ExecutionCallManual16 {
		t.Fatal("execution call classification failed")
	}
}

func selectorBytes(selector uint32) []byte {
	out := make([]byte, 4)
	binary.BigEndian.PutUint32(out, selector)
	return out
}

func joinWords(words ...[]byte) []byte {
	var out []byte
	for _, word := range words {
		out = append(out, word...)
	}
	return out
}

func encodeDynamicTestArray(elements ...[]byte) []byte {
	out := uint64Word(uint64(len(elements)))
	off := len(elements) * abiWord
	for _, element := range elements {
		out = append(out, offsetWord(off)...)
		off += len(element)
	}
	for _, element := range elements {
		out = append(out, element...)
	}
	return out
}

func testCoreAddress(fill byte) core.Address {
	var out core.Address
	for i := range out {
		out[i] = fill
	}
	return out
}
