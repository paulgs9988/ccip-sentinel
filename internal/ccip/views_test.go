package ccip

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"strings"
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
	if got, err := DecodeOffRampDynamicConfig16Return(dynamicOff16); err != nil || got.FeeQuoter != address1 || got.PermissionLessExecutionThresholdSeconds != 3600 {
		t.Fatalf("OffRamp dynamic = %#v, %v", got, err)
	}

	dest16 := joinWords(uint64Word(7), uint64Word(1), addressWord(address3))
	if got, err := DecodeOnRampDestChainConfigReturn(dest16, core.Version16); err != nil || got != address3 {
		t.Fatalf("OnRamp 1.6 destination = %s, %v", got, err)
	}
	addressArray := append(uint64Word(1), addressWord(address2)...)
	secondAddressArray := append(uint64Word(1), addressWord(address3)...)
	offRampBytes := encodeBytes([]byte{1, 2, 3})
	baseHead := 11 * abiWord
	dest20Tuple := encodeTuple([][]byte{
		addressWord(address3), uint64Word(7), uint64Word(20), uint64Word(1), uint64Word(2), uint64Word(3), uint32Word(4), addressWord(address1),
		offsetWord(baseHead), offsetWord(baseHead + len(addressArray)), offsetWord(baseHead + len(addressArray) + len(secondAddressArray)),
	}, [][]byte{addressArray, secondAddressArray, offRampBytes})
	dest20 := append(offsetWord(abiWord), dest20Tuple...)
	if got, err := DecodeOnRampDestChainConfigReturn(dest20, core.Version20); err != nil || got != address3 {
		t.Fatalf("OnRamp 2.0 destination = %s, %v", got, err)
	}
	// Each address array is reported under its own name.
	firstArrayElement := abiWord + baseHead + abiWord
	for field, at := range map[string]int{"laneMandatedCCVs": firstArrayElement, "defaultCCVs": firstArrayElement + len(addressArray)} {
		dirty := bytes.Clone(dest20)
		dirty[at] = 1
		_, err := DecodeOnRampDestChainConfigReturn(dirty, core.Version20)
		var decodeError *DecodeError
		if !errors.As(err, &decodeError) || decodeError.Reason != ReasonLayout || !strings.Contains(err.Error(), ": "+field+": ") {
			t.Errorf("dirty %s element: error = %v", field, err)
		}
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
	dirtySource20 := bytes.Clone(source20)
	dirtySource20[abiWord+source20Head+3*abiWord+3] = 1
	if _, err := DecodeOffRampSourceChainConfigReturn(dirtySource20, core.Version20); err == nil {
		t.Fatal("accepted non-zero padding after an OnRamp")
	}
	if got, err := DecodeIsCursedReturn(uint64Word(1)); err != nil || !got {
		t.Fatalf("isCursed = %v, %v", got, err)
	}
}

func TestViewMalformedReturns(t *testing.T) {
	validString := append(offsetWord(abiWord), encodeBytes([]byte("OnRamp 1.6.0"))...)
	emptyOffRamps := append(offsetWord(abiWord), uint64Word(0)...)
	dirtyOnRampStatic := joinWords(uint64Word(1), addressWord(testCoreAddress(1)), uint32Word(2), addressWord(testCoreAddress(2)))
	dirtyOnRampStatic[2*abiWord+12] = 1
	dirtyOffRampStatic := joinWords(uint64Word(1), uint64Word(2), addressWord(testCoreAddress(1)), addressWord(testCoreAddress(2)), uint32Word(3))
	dirtyOffRampStatic[abiWord+29] = 1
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
		{"typeAndVersion trailing word", func() error {
			_, err := DecodeTypeAndVersionReturn(append(validString, make([]byte, abiWord)...))
			return err
		}},
		{"getOffRamps trailing word", func() error {
			_, err := DecodeGetOffRampsReturn(append(emptyOffRamps, make([]byte, abiWord)...))
			return err
		}},
		{"OnRamp 2.0 static word two is uint32", func() error {
			_, err := DecodeStaticConfigReturn(dirtyOnRampStatic, core.Version20, RoleOnRamp)
			return err
		}},
		{"OffRamp static uint16 high bytes", func() error {
			_, err := DecodeStaticConfigReturn(dirtyOffRampStatic, core.Version20, RoleOffRamp)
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

func TestTypeAndVersionParsing(t *testing.T) {
	tests := []struct {
		value  string
		valid  bool
		suffix string
	}{
		{"OnRamp 1.6.0", true, ""},
		{"OnRamp 1.6.2-beta-1", true, "beta-1"},
		{"OnRamp 01.6.0", false, ""},
		{"OnRamp 1.06.0", false, ""},
		{"OnRamp 1.6.00", false, ""},
		{"OnRamp 1.6.0-", false, ""},
		{"OnRamp 18446744073709551616.6.0", false, ""},
		{"OnRamp 1.18446744073709551616.0", false, ""},
		{"OnRamp 1.6.18446744073709551616", false, ""},
		{"OnRamp 18446744073709551615.18446744073709551615.18446744073709551615", true, ""},
		{"OnRamp 1.6.2-dev build", false, ""},
		{"OnRamp 1.6.0 ", false, ""},
		{"OnRamp 1.6.0\t", false, ""},
		{"OnRamp\t1.6.0", false, ""},
		{"OnRamp 1.6.0\n", false, ""},
		{"OnRamp 1.6.0-dev\n", false, ""},
		{"not-readable", false, ""},
	}
	for _, test := range tests {
		got := ParseTypeAndVersion(test.value)
		if (got.Reason != UnsupportedUnreadable) != test.valid || got.Suffix != test.suffix {
			t.Errorf("ParseTypeAndVersion(%q) = %#v", test.value, got)
		}
	}
	if got := ParseTypeAndVersion("OnRamp 18446744073709551615.18446744073709551615.18446744073709551615"); got.Major != math.MaxUint64 || got.Minor != math.MaxUint64 || got.Patch != math.MaxUint64 {
		t.Errorf("largest version = %#v", got)
	}
	// In a ramp role the largest numbers are an unknown version, and one
	// beyond them does not parse.
	for value, want := range map[string]UnsupportedReason{
		"OnRamp 18446744073709551615.0.0": UnsupportedUnknownVersion,
		"OnRamp 18446744073709551616.0.0": UnsupportedUnreadable,
		"OnRamp 1.6.2-dev build":          UnsupportedUnreadable,
	} {
		data := append(offsetWord(abiWord), encodeBytes([]byte(value))...)
		if got := ClassifyTypeAndVersion(data, RoleOnRamp); got.Reason != want {
			t.Errorf("ClassifyTypeAndVersion(%q) = %#v", value, got)
		}
	}
}

func TestTypeAndVersionClassification(t *testing.T) {
	tests := []struct {
		role      ContractRole
		value     string
		supported bool
		family    core.MessageVersion
		reason    UnsupportedReason
	}{
		{RoleRouter, "Router 1.2.0", true, "", ""},
		{RoleRouter, "OnRamp 1.6.0", false, "", UnsupportedUnknownVersion},
		{RoleRouter, "Router1.2.0", false, "", UnsupportedUnreadable},
		{RoleOnRamp, "OnRamp 1.6.0", true, core.Version16, ""},
		{RoleOnRamp, "OnRamp 1.6.2-dev", true, core.Version16, ""},
		{RoleOnRamp, "OnRamp 1.6.2-beta-1", true, core.Version16, ""},
		{RoleOnRamp, "OnRamp 2.0.9", true, core.Version20, ""},
		{RoleOnRamp, "OnRamp 1.5.0", false, "", UnsupportedOlderVersion},
		{RoleOnRamp, "EVM2EVMOnRamp 1.5.0", false, "", UnsupportedOlderVersion},
		{RoleOnRamp, "EVM2EVMOnRamp 1.6.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "EVM2EVMOnRamp 2.0.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "OffRamp 1.5.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "OffRamp 1.6.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "EVM2EVMOffRamp 1.5.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "Router 1.2.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "FeeQuoter 2.0.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "OnRamp 3.0.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "OnRamp 1.7.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "Something 1.6.0", false, "", UnsupportedUnknownVersion},
		{RoleOnRamp, "OnRamp 01.6.0", false, "", UnsupportedUnreadable},
		{RoleOnRamp, "OnRamp 1.6.0-", false, "", UnsupportedUnreadable},
		{RoleOnRamp, "not-readable", false, "", UnsupportedUnreadable},
		{RoleOffRamp, "OffRamp 1.6.0", true, core.Version16, ""},
		{RoleOffRamp, "OffRamp 1.6.2-dev", true, core.Version16, ""},
		{RoleOffRamp, "OffRamp 2.0.0-beta-1", true, core.Version20, ""},
		{RoleOffRamp, "OffRamp 2.0.0", true, core.Version20, ""},
		{RoleOffRamp, "OffRamp 1.5.0", false, "", UnsupportedOlderVersion},
		{RoleOffRamp, "EVM2EVMOffRamp 1.5.0", false, "", UnsupportedOlderVersion},
		{RoleOffRamp, "EVM2EVMOffRamp 1.6.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "EVM2EVMOffRamp 2.0.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "OnRamp 1.5.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "OnRamp 1.6.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "EVM2EVMOnRamp 1.5.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "Router 1.2.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "FeeQuoter 1.6.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "OffRamp 1.7.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "OffRamp 3.0.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "FeeQuoter 2.0.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "Something 2.0.0", false, "", UnsupportedUnknownVersion},
		{RoleOffRamp, "OffRamp 1.06.0", false, "", UnsupportedUnreadable},
		{RoleOffRamp, "OffRamp 1.6", false, "", UnsupportedUnreadable},
	}
	for _, test := range tests {
		t.Run(string(test.role)+"/"+test.value, func(t *testing.T) {
			data := append(offsetWord(abiWord), encodeBytes([]byte(test.value))...)
			got := ClassifyTypeAndVersion(data, test.role)
			if got.Supported != test.supported || got.Family != test.family || got.Reason != test.reason || got.Role != test.role {
				t.Errorf("ClassifyTypeAndVersion = %#v", got)
			}
		})
	}
	for _, role := range []ContractRole{RoleOnRamp, RoleOffRamp} {
		if got := ClassifyTypeAndVersion(nil, role); got.Supported || got.Reason != UnsupportedUnreadable || got.Role != role {
			t.Errorf("%s: classification of an empty answer = %#v", role, got)
		}
	}
}

func TestFeeQuoterCompatibility(t *testing.T) {
	tests := []struct {
		family    core.MessageVersion
		value     string
		supported bool
		reason    UnsupportedReason
		fqFamily  core.MessageVersion
	}{
		{core.Version16, "FeeQuoter 1.6.0", true, "", core.Version16},
		{core.Version16, "FeeQuoter 1.6.3-dev", true, "", core.Version16},
		{core.Version16, "FeeQuoter 2.0.0", true, "", core.Version20},
		{core.Version16, "FeeQuoter 1.5.0", false, UnsupportedUnknownVersion, ""},
		{core.Version16, "FeeQuoter 2.1.0", false, UnsupportedUnknownVersion, ""},
		{core.Version16, "Router 2.0.0", false, UnsupportedUnknownVersion, ""},
		{core.Version16, "OnRamp 1.6.0", false, UnsupportedUnknownVersion, ""},
		{core.Version16, "FeeQuoter 1.6.0-", false, UnsupportedUnreadable, ""},
		{core.Version20, "FeeQuoter 1.6.0", false, UnsupportedUnknownVersion, ""},
		{core.Version20, "FeeQuoter 2.0.0", true, "", core.Version20},
		{core.Version20, "FeeQuoter 2.0.1-beta-1", true, "", core.Version20},
		{core.Version20, "FeeQuoter 2.1.0", false, UnsupportedUnknownVersion, ""},
		{core.Version20, "FeeQuoter 1.5.0", false, UnsupportedUnknownVersion, ""},
		{core.Version20, "OnRamp 2.0.0", false, UnsupportedUnknownVersion, ""},
		{core.Version20, "FeeQuoter 02.0.0", false, UnsupportedUnreadable, ""},
		{"", "FeeQuoter 2.0.0", false, UnsupportedUnknownVersion, ""},
	}
	for _, test := range tests {
		t.Run(string(test.family)+"/"+test.value, func(t *testing.T) {
			data := append(offsetWord(abiWord), encodeBytes([]byte(test.value))...)
			got := ClassifyFeeQuoterTypeAndVersion(data, test.family)
			if got.Supported != test.supported || got.Reason != test.reason || got.Family != test.fqFamily || got.Role != RoleFeeQuoter {
				t.Errorf("ClassifyFeeQuoterTypeAndVersion = %#v", got)
			}
		})
	}
	for _, family := range []core.MessageVersion{core.Version16, core.Version20} {
		if got := ClassifyFeeQuoterTypeAndVersion(nil, family); got.Supported || got.Reason != UnsupportedUnreadable {
			t.Errorf("%s: classification of an empty answer = %#v", family, got)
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
	args := encodeTuple([][]byte{offsetWord(headSize), offsetWord(headSize + len(message)), offsetWord(headSize + len(message) + len(addresses)), uint32Word(0)}, [][]byte{message, addresses, results})
	input := append(selectorBytes(SelectorExecute20), args...)
	got, err := DecodeExecute20Call(input)
	if err != nil || len(got.Verifiers) != 2 || got.Verifiers[0] != address1 || got.Verifiers[1] != address2 || got.GasLimitOverride {
		t.Fatalf("DecodeExecute20Call = %#v, %v", got, err)
	}
	if ClassifyExecutionCall(input) != ExecutionCallDirect20 || ClassifyExecutionCall(selectorBytes(SelectorExecute16DON)) != ExecutionCallDON16 || ClassifyExecutionCall(selectorBytes(SelectorManualExecute16)) != ExecutionCallManual16 {
		t.Fatal("execution call classification failed")
	}
	malformed := bytes.Clone(input)
	malformed[len(malformed)-1] = 1
	if _, err := DecodeExecute20Call(malformed); err == nil {
		t.Fatal("accepted non-zero verifier-result padding")
	}
	withOverride := bytes.Clone(input)
	copy(withOverride[4+3*abiWord:], uint32Word(123))
	if got, err := DecodeExecute20Call(withOverride); err != nil || !got.GasLimitOverride {
		t.Fatalf("gas limit override 123 = %#v, %v", got, err)
	}
	dirtyOverride := bytes.Clone(withOverride)
	dirtyOverride[4+3*abiWord] = 1
	if _, err := DecodeExecute20Call(dirtyOverride); err == nil {
		t.Fatal("accepted a gas limit override with bytes above uint32")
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

// offRampSource20 is the return data of a 2.0 OffRamp's getSourceChainConfig
// with the given encoded OnRamps array and empty verifier arrays.
func offRampSource20(onRamps []byte) []byte {
	head := 5 * abiWord
	empty := uint64Word(0)
	tuple := encodeTuple([][]byte{
		addressWord(testCoreAddress(0x11)), uint64Word(1),
		offsetWord(head), offsetWord(head + len(onRamps)), offsetWord(head + len(onRamps) + len(empty)),
	}, [][]byte{onRamps, empty, empty})
	return append(offsetWord(abiWord), tuple...)
}

// sharedValueArray is an array of count bytes values whose offsets all name
// one value of n bytes.
func sharedValueArray(count, n int) []byte {
	array := make([]byte, abiWord+count*abiWord)
	putWordInt(array, count)
	for i := range count {
		putWordInt(array[abiWord+i*abiWord:], count*abiWord)
	}
	return append(array, encodeBytes(bytes.Repeat([]byte{0x5a}, n))...)
}

func TestViewBytesArrays(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		ok   bool
	}{
		{"4096 OnRamps that name one 128 KiB value", offRampSource20(sharedValueArray(4096, 128<<10)), false},
		{"two OnRamps that name one value", offRampSource20(sharedValueArray(2, 3)), false},
		{"an OnRamp inside the offsets", offRampSource20(joinWords(uint64Word(1), uint64Word(0))), false},
		// The second offset follows the first, but the first value, 64 zero
		// bytes, runs over the second, which reads its first word as a zero
		// length.
		{"an OnRamp that runs over the next", offRampSource20(append(joinWords(uint64Word(2), offsetWord(2*abiWord), offsetWord(3*abiWord)), encodeBytes(make([]byte, 64))...)), false},
		{"4096 distinct 32-byte OnRamps", offRampSource20(distinctValueArray(4096, 32)), true},
		{"one 128 KiB OnRamp", offRampSource20(distinctValueArray(1, 128<<10)), true},
		{"no OnRamps", offRampSource20(uint64Word(0)), true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var err error
			allocated := allocatedBytes(func() { _, err = DecodeOffRampSourceChainConfigReturn(test.data, core.Version20) })
			t.Logf("%d bytes allocated for %d bytes of return data", allocated, len(test.data))
			limit := uint64(8*len(test.data) + allocationSlack) // #nosec G115 -- a size is non-negative.
			if allocated > limit {
				t.Errorf("decode allocated %d bytes for %d bytes of return data; limit %d", allocated, len(test.data), limit)
			}
			if test.ok && err != nil {
				t.Fatalf("decode: %v", err)
			}
			if !test.ok {
				assertErrorReason(t, err, ReasonLayout)
				if !errors.Is(err, errElementOrder) {
					t.Fatalf("error = %v, want one caused by %v", err, errElementOrder)
				}
			}
		})
	}
	t.Run("execute call results that name one value", func(t *testing.T) {
		message := encodeBytes([]byte{1})
		addresses := uint64Word(0)
		results := sharedValueArray(2, 3)
		head := 4 * abiWord
		args := encodeTuple([][]byte{offsetWord(head), offsetWord(head + len(message)), offsetWord(head + len(message) + len(addresses)), uint32Word(0)}, [][]byte{message, addresses, results})
		_, err := DecodeExecute20Call(append(selectorBytes(SelectorExecute20), args...))
		assertErrorReason(t, err, ReasonLayout)
		if !errors.Is(err, errElementOrder) {
			t.Fatalf("error = %v, want one caused by %v", err, errElementOrder)
		}
	})
}

// distinctValueArray is an array of count bytes values of n bytes each.
func distinctValueArray(count, n int) []byte {
	values := make([][]byte, count)
	for i := range values {
		values[i] = encodeBytes(bytes.Repeat([]byte{byte(i)}, n))
	}
	return encodeDynamicTestArray(values...)
}

func TestOffRampSourceConfigJudgesFamilyBeforeData(t *testing.T) {
	inputs := map[string][]byte{
		"no data":        nil,
		"one word":       make([]byte, 32),
		"offset outside": append(make([]byte, 31), 0xff),
	}
	for name, data := range inputs {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeOffRampSourceChainConfigReturn(data, core.MessageVersion("bogus"))
			if err == nil {
				t.Fatal("an unsupported family was accepted")
			}
			var decodeErr *DecodeError
			if errors.As(err, &decodeErr) {
				t.Fatalf("an unsupported family was reported as malformed return data: %v", err)
			}
			if !strings.Contains(err.Error(), "unsupported OffRamp family") {
				t.Fatalf("error = %v, want the unsupported family named", err)
			}
		})
	}
	// The same data under a supported family is malformed return data.
	for _, family := range []core.MessageVersion{core.Version16, core.Version20} {
		_, err := DecodeOffRampSourceChainConfigReturn(nil, family)
		var decodeErr *DecodeError
		if !errors.As(err, &decodeErr) || decodeErr.Reason != ReasonLayout {
			t.Fatalf("family %s, no data: error = %v, want a layout decode error", family, err)
		}
	}
}
