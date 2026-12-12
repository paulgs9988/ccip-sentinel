package ccip

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Function selectors used for contract discovery and lane status.
const (
	SelectorTypeAndVersion       uint32 = 0x181f5a77
	SelectorGetOffRamps          uint32 = 0xa40e69c7
	SelectorGetOnRamp            uint32 = 0xa8d87a3b
	SelectorGetArmProxy          uint32 = 0x5246492f
	SelectorGetStaticConfig      uint32 = 0x06285c69
	SelectorGetDynamicConfig     uint32 = 0x7437ff9f
	SelectorGetDestChainConfig   uint32 = 0x6def4ce7
	SelectorGetSourceChainConfig uint32 = 0xe9d68a8e
	SelectorIsCursedSubject      uint32 = 0x2cbc26bb
	SelectorIsCursedGlobal       uint32 = 0x397796f7
)

const (
	SignatureTypeAndVersion       = "typeAndVersion()"
	SignatureGetOffRamps          = "getOffRamps()"
	SignatureGetOnRamp            = "getOnRamp(uint64)"
	SignatureGetArmProxy          = "getArmProxy()"
	SignatureGetStaticConfig      = "getStaticConfig()"
	SignatureGetDynamicConfig     = "getDynamicConfig()"
	SignatureGetDestChainConfig   = "getDestChainConfig(uint64)"
	SignatureGetSourceChainConfig = "getSourceChainConfig(uint64)"
	SignatureIsCursedSubject      = "isCursed(bytes16)"
	SignatureIsCursedGlobal       = "isCursed()"
)

// ContractRole determines which version-dependent return layout is used.
type ContractRole string

const (
	RoleRouter    ContractRole = "Router"
	RoleOnRamp    ContractRole = "OnRamp"
	RoleOffRamp   ContractRole = "OffRamp"
	RoleFeeQuoter ContractRole = "FeeQuoter"
)

// UnsupportedReason is the discovery classification for a contract that
// cannot be indexed.
type UnsupportedReason string

const (
	UnsupportedOlderVersion   UnsupportedReason = "older_version"
	UnsupportedUnknownVersion UnsupportedReason = "unknown_version"
	UnsupportedUnreadable     UnsupportedReason = "unreadable"
)

// TypeAndVersion is a parsed typeAndVersion response and its classification.
type TypeAndVersion struct {
	Raw       string
	Type      string
	Major     uint64
	Minor     uint64
	Patch     uint64
	Suffix    string
	Role      ContractRole
	Family    core.MessageVersion
	Supported bool
	Reason    UnsupportedReason
}

// OffRampRef is one Router.getOffRamps result.
type OffRampRef struct {
	SourceSelector core.ChainSelector
	Address        core.Address
}

// StaticConfig is the discovery-relevant subset shared by ramp static
// configurations.
type StaticConfig struct {
	ChainSelector core.ChainSelector
	RMNRemote     core.Address
}

// DynamicConfig is the discovery-relevant subset of a ramp dynamic config.
type DynamicConfig struct {
	FeeQuoter                               core.Address
	PermissionLessExecutionThresholdSeconds uint32
}

// OffRampSourceConfig is the lane-status subset of getSourceChainConfig.
type OffRampSourceConfig struct {
	Router  core.Address
	Enabled bool
	OnRamps [][]byte
}

func selectorCall(selector uint32) []byte {
	out := make([]byte, 4)
	binary.BigEndian.PutUint32(out, selector)
	return out
}

func selectorUint64Call(selector uint32, value core.ChainSelector) []byte {
	out := make([]byte, 4+abiWord)
	binary.BigEndian.PutUint32(out, selector)
	binary.BigEndian.PutUint64(out[4+24:], uint64(value))
	return out
}

func TypeAndVersionCall() []byte { return selectorCall(SelectorTypeAndVersion) }
func GetOffRampsCall() []byte    { return selectorCall(SelectorGetOffRamps) }
func GetOnRampCall(selector core.ChainSelector) []byte {
	return selectorUint64Call(SelectorGetOnRamp, selector)
}
func GetArmProxyCall() []byte      { return selectorCall(SelectorGetArmProxy) }
func GetStaticConfigCall() []byte  { return selectorCall(SelectorGetStaticConfig) }
func GetDynamicConfigCall() []byte { return selectorCall(SelectorGetDynamicConfig) }
func GetDestChainConfigCall(selector core.ChainSelector) []byte {
	return selectorUint64Call(SelectorGetDestChainConfig, selector)
}
func GetSourceChainConfigCall(selector core.ChainSelector) []byte {
	return selectorUint64Call(SelectorGetSourceChainConfig, selector)
}
func FeeQuoterGetDestChainConfigCall(selector core.ChainSelector) []byte {
	return GetDestChainConfigCall(selector)
}
func IsCursedGlobalCall() []byte { return selectorCall(SelectorIsCursedGlobal) }

// CurseSubject returns bytes16(uint128(selector)).
func CurseSubject(selector core.ChainSelector) [16]byte {
	var subject [16]byte
	binary.BigEndian.PutUint64(subject[8:], uint64(selector))
	return subject
}

func IsCursedSubjectCall(selector core.ChainSelector) []byte {
	subject := CurseSubject(selector)
	out := make([]byte, 4+abiWord)
	binary.BigEndian.PutUint32(out, SelectorIsCursedSubject)
	copy(out[4:20], subject[:])
	return out
}

// DecodeTypeAndVersionReturn decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeTypeAndVersionReturn(data []byte) (string, error) {
	v, err := decodeTypeAndVersionReturn(data)
	return v, viewError("typeAndVersion", err)
}

func decodeTypeAndVersionReturn(data []byte) (string, error) {
	d := abiDecoder{data: data}
	value, err := d.string(0, 0)
	if err != nil {
		return "", err
	}
	off, err := d.relativeOffset(0, 0)
	if err != nil {
		return "", err
	}
	n, err := d.uint64(off)
	if err != nil {
		return "", err
	}
	// #nosec G115 -- the non-negative input length always fits uint64.
	remaining := uint64(len(data) - off - abiWord)
	if n > remaining {
		return "", fmt.Errorf("%w: string length outside return", errABI)
	}
	// #nosec G115 -- n is bounded by the remaining input length above.
	end, ok := paddedSize(off + abiWord + int(n))
	if !ok || end != len(data) {
		return "", fmt.Errorf("%w: string return has trailing data", errABI)
	}
	return value, nil
}

// ClassifyTypeAndVersion decodes and classifies a typeAndVersion return. A
// revert is represented by the caller as an unreadable classification.
func ClassifyTypeAndVersion(data []byte, role ContractRole) TypeAndVersion {
	value, err := DecodeTypeAndVersionReturn(data)
	if err != nil {
		return TypeAndVersion{Role: role, Reason: UnsupportedUnreadable}
	}
	return classifyRampTypeAndVersion(ParseTypeAndVersion(value), role)
}

// ParseTypeAndVersion parses the typeAndVersion grammar without assigning a
// discovery role or deciding whether that role supports the reported type.
func ParseTypeAndVersion(value string) TypeAndVersion {
	out := TypeAndVersion{Raw: value}
	typeName, version, ok := strings.Cut(value, " ")
	// The type precedes the first space and the version follows it; a version
	// that holds white space of any kind does not parse (21.1 step 4).
	if !ok || typeName == "" || version == "" || strings.ContainsFunc(version, unicode.IsSpace) {
		out.Reason = UnsupportedUnreadable
		return out
	}
	base, suffix, hasSuffix := strings.Cut(version, "-")
	if hasSuffix && suffix == "" {
		out.Reason = UnsupportedUnreadable
		return out
	}
	parts := strings.Split(base, ".")
	if len(parts) != 3 {
		out.Reason = UnsupportedUnreadable
		return out
	}
	values := []*uint64{&out.Major, &out.Minor, &out.Patch}
	for i, part := range parts {
		if part == "" || (len(part) > 1 && part[0] == '0') {
			out.Reason = UnsupportedUnreadable
			return out
		}
		for _, digit := range part {
			if digit < '0' || digit > '9' {
				out.Reason = UnsupportedUnreadable
				return out
			}
		}
		v, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			out.Reason = UnsupportedUnreadable
			return out
		}
		*values[i] = v
	}
	out.Type = typeName
	out.Suffix = suffix
	return out
}

func classifyRampTypeAndVersion(parsed TypeAndVersion, role ContractRole) TypeAndVersion {
	parsed.Role = role
	if parsed.Reason == UnsupportedUnreadable {
		return parsed
	}
	if role == RoleRouter {
		if parsed.Type == "Router" {
			parsed.Supported = true
		} else {
			parsed.Reason = UnsupportedUnknownVersion
		}
		return parsed
	}
	if role != RoleOnRamp && role != RoleOffRamp {
		parsed.Reason = UnsupportedUnknownVersion
		return parsed
	}
	expected := string(role)
	legacy := "EVM2EVM" + expected
	if parsed.Type != expected && parsed.Type != legacy {
		parsed.Reason = UnsupportedUnknownVersion
		return parsed
	}
	if parsed.Major < 1 || (parsed.Major == 1 && parsed.Minor < 6) {
		parsed.Reason = UnsupportedOlderVersion
		return parsed
	}
	if parsed.Type == legacy {
		parsed.Reason = UnsupportedUnknownVersion
		return parsed
	}
	switch {
	case parsed.Major == 1 && parsed.Minor == 6:
		parsed.Supported = true
		parsed.Family = core.Version16
	case parsed.Major == 2 && parsed.Minor == 0:
		parsed.Supported = true
		parsed.Family = core.Version20
	default:
		parsed.Reason = UnsupportedUnknownVersion
	}
	return parsed
}

// ClassifyFeeQuoterTypeAndVersion checks whether a FeeQuoter response is
// callable by an OnRamp of rampFamily.
func ClassifyFeeQuoterTypeAndVersion(data []byte, rampFamily core.MessageVersion) TypeAndVersion {
	value, err := DecodeTypeAndVersionReturn(data)
	if err != nil {
		return TypeAndVersion{Role: RoleFeeQuoter, Reason: UnsupportedUnreadable}
	}
	parsed := ParseTypeAndVersion(value)
	parsed.Role = RoleFeeQuoter
	if parsed.Reason == UnsupportedUnreadable {
		return parsed
	}
	if parsed.Type != "FeeQuoter" {
		parsed.Reason = UnsupportedUnknownVersion
		return parsed
	}
	is16 := parsed.Major == 1 && parsed.Minor == 6
	is20 := parsed.Major == 2 && parsed.Minor == 0
	if (rampFamily == core.Version16 && (is16 || is20)) || (rampFamily == core.Version20 && is20) {
		parsed.Supported = true
		if is16 {
			parsed.Family = core.Version16
		} else {
			parsed.Family = core.Version20
		}
		return parsed
	}
	parsed.Reason = UnsupportedUnknownVersion
	return parsed
}

// DecodeGetOffRampsReturn decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeGetOffRampsReturn(data []byte) ([]OffRampRef, error) {
	v, err := decodeGetOffRampsReturn(data)
	return v, viewError("getOffRamps", err)
}

func decodeGetOffRampsReturn(data []byte) ([]OffRampRef, error) {
	d := abiDecoder{data: data}
	start, count, err := d.staticArray(0, 0, 2)
	if err != nil {
		return nil, err
	}
	if start+count*2*abiWord != len(data) {
		return nil, fmt.Errorf("%w: OffRamp list has trailing data", errABI)
	}
	out := make([]OffRampRef, count)
	for i := range count {
		base := start + i*2*abiWord
		selector, err := d.uint64(base)
		if err != nil {
			return nil, err
		}
		address, err := d.address(base + abiWord)
		if err != nil {
			return nil, err
		}
		out[i] = OffRampRef{SourceSelector: core.ChainSelector(selector), Address: address}
	}
	return out, nil
}

// DecodeAddressReturn decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeAddressReturn(data []byte) (core.Address, error) {
	v, err := decodeAddressReturn(data)
	return v, viewError("address", err)
}

func decodeAddressReturn(data []byte) (core.Address, error) {
	if len(data) != abiWord {
		return core.Address{}, fmt.Errorf("%w: address return is %d bytes", errABI, len(data))
	}
	return (abiDecoder{data: data}).address(0)
}

func DecodeGetOnRampReturn(data []byte) (core.Address, error)   { return DecodeAddressReturn(data) }
func DecodeGetArmProxyReturn(data []byte) (core.Address, error) { return DecodeAddressReturn(data) }

// DecodeStaticConfigReturn decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeStaticConfigReturn(data []byte, family core.MessageVersion, role ContractRole) (StaticConfig, error) {
	v, err := decodeStaticConfigReturn(data, family, role)
	return v, viewError("static config", err)
}

func decodeStaticConfigReturn(data []byte, family core.MessageVersion, role ContractRole) (StaticConfig, error) {
	d := abiDecoder{data: data}
	var words, rmnWord int
	switch {
	case role == RoleOnRamp && (family == core.Version16 || family == core.Version20):
		words, rmnWord = 4, 1
	case role == RoleOffRamp && (family == core.Version16 || family == core.Version20):
		words, rmnWord = 5, 2
	default:
		return StaticConfig{}, fmt.Errorf("unsupported static config family %q role %q", family, role)
	}
	if len(data) != words*abiWord {
		return StaticConfig{}, fmt.Errorf("%w: static config is %d bytes", errABI, len(data))
	}
	selector, err := d.uint64(0)
	if err != nil {
		return StaticConfig{}, err
	}
	rmn, err := d.address(rmnWord * abiWord)
	if err != nil {
		return StaticConfig{}, err
	}
	// Validate every narrow word in the four layouts.
	if role == RoleOffRamp {
		if err := d.validateUint16(abiWord); err != nil {
			return StaticConfig{}, err
		}
	}
	switch {
	case role == RoleOnRamp && family == core.Version16:
		if _, err := d.address(2 * abiWord); err != nil {
			return StaticConfig{}, err
		}
		if _, err := d.address(3 * abiWord); err != nil {
			return StaticConfig{}, err
		}
	case role == RoleOnRamp && family == core.Version20:
		if _, err := d.uint32(2 * abiWord); err != nil {
			return StaticConfig{}, err
		}
		if _, err := d.address(3 * abiWord); err != nil {
			return StaticConfig{}, err
		}
	case role == RoleOffRamp && family == core.Version16:
		if _, err := d.address(3 * abiWord); err != nil {
			return StaticConfig{}, err
		}
		if _, err := d.address(4 * abiWord); err != nil {
			return StaticConfig{}, err
		}
	case role == RoleOffRamp && family == core.Version20:
		if _, err := d.address(3 * abiWord); err != nil {
			return StaticConfig{}, err
		}
		if _, err := d.uint32(4 * abiWord); err != nil {
			return StaticConfig{}, err
		}
	}
	return StaticConfig{ChainSelector: core.ChainSelector(selector), RMNRemote: rmn}, nil
}

// DecodeOnRampDynamicConfigReturn decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeOnRampDynamicConfigReturn(data []byte, family core.MessageVersion) (DynamicConfig, error) {
	v, err := decodeOnRampDynamicConfigReturn(data, family)
	return v, viewError("OnRamp dynamic config", err)
}

func decodeOnRampDynamicConfigReturn(data []byte, family core.MessageVersion) (DynamicConfig, error) {
	d := abiDecoder{data: data}
	words := 0
	switch family {
	case core.Version16:
		words = 5
	case core.Version20:
		words = 3
	default:
		return DynamicConfig{}, fmt.Errorf("unsupported OnRamp family %q", family)
	}
	if len(data) != words*abiWord {
		return DynamicConfig{}, fmt.Errorf("%w: dynamic config is %d bytes", errABI, len(data))
	}
	feeQuoter, err := d.address(0)
	if err != nil {
		return DynamicConfig{}, err
	}
	if _, err := d.boolean(abiWord); err != nil {
		return DynamicConfig{}, err
	}
	for i := 2; i < words; i++ {
		if _, err := d.address(i * abiWord); err != nil {
			return DynamicConfig{}, err
		}
	}
	return DynamicConfig{FeeQuoter: feeQuoter}, nil
}

// DecodeOffRampDynamicConfig16Return decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeOffRampDynamicConfig16Return(data []byte) (DynamicConfig, error) {
	v, err := decodeOffRampDynamicConfig16Return(data)
	return v, viewError("OffRamp dynamic config", err)
}

func decodeOffRampDynamicConfig16Return(data []byte) (DynamicConfig, error) {
	if len(data) != 3*abiWord {
		return DynamicConfig{}, fmt.Errorf("%w: OffRamp dynamic config is %d bytes", errABI, len(data))
	}
	d := abiDecoder{data: data}
	feeQuoter, err := d.address(0)
	if err != nil {
		return DynamicConfig{}, err
	}
	threshold, err := d.uint32(abiWord)
	if err != nil {
		return DynamicConfig{}, err
	}
	if _, err := d.address(2 * abiWord); err != nil {
		return DynamicConfig{}, err
	}
	return DynamicConfig{FeeQuoter: feeQuoter, PermissionLessExecutionThresholdSeconds: threshold}, nil
}

// DecodeOnRampDestChainConfigReturn decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeOnRampDestChainConfigReturn(data []byte, family core.MessageVersion) (core.Address, error) {
	v, err := decodeOnRampDestChainConfigReturn(data, family)
	return v, viewError("OnRamp destination config", err)
}

func decodeOnRampDestChainConfigReturn(data []byte, family core.MessageVersion) (core.Address, error) {
	d := abiDecoder{data: data}
	switch family {
	case core.Version16:
		if len(data) != 3*abiWord {
			return core.Address{}, fmt.Errorf("%w: 1.6 destination config is %d bytes", errABI, len(data))
		}
		if _, err := d.uint64(0); err != nil {
			return core.Address{}, err
		}
		if _, err := d.boolean(abiWord); err != nil {
			return core.Address{}, err
		}
		return d.address(2 * abiWord)
	case core.Version20:
		base, err := d.relativeOffset(0, 0)
		if err != nil {
			return core.Address{}, err
		}
		if base > len(data)-11*abiWord {
			return core.Address{}, fmt.Errorf("%w: 2.0 destination config head outside input", errABI)
		}
		router, err := d.address(base)
		if err != nil {
			return core.Address{}, err
		}
		if _, err := d.uint64(base + abiWord); err != nil {
			return core.Address{}, err
		}
		if _, err := d.uint8(base + 2*abiWord); err != nil {
			return core.Address{}, err
		}
		if _, err := d.boolean(base + 3*abiWord); err != nil {
			return core.Address{}, err
		}
		if err := d.validateUint16(base + 4*abiWord); err != nil {
			return core.Address{}, err
		}
		if err := d.validateUint16(base + 5*abiWord); err != nil {
			return core.Address{}, err
		}
		if _, err := d.uint32(base + 6*abiWord); err != nil {
			return core.Address{}, err
		}
		if _, err := d.address(base + 7*abiWord); err != nil {
			return core.Address{}, err
		}
		if err := validateAddressArray(d, base+8*abiWord, base); err != nil {
			return core.Address{}, fmt.Errorf("laneMandatedCCVs: %w", err)
		}
		if err := validateAddressArray(d, base+9*abiWord, base); err != nil {
			return core.Address{}, fmt.Errorf("defaultCCVs: %w", err)
		}
		if _, err := d.dynamicBytes(base+10*abiWord, base); err != nil {
			return core.Address{}, err
		}
		return router, nil
	default:
		return core.Address{}, fmt.Errorf("unsupported OnRamp family %q", family)
	}
}

// DecodeFeeQuoterDestChainConfigReturn decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeFeeQuoterDestChainConfigReturn(data []byte) (bool, error) {
	v, err := decodeFeeQuoterDestChainConfigReturn(data)
	return v, viewError("FeeQuoter destination config", err)
}

func decodeFeeQuoterDestChainConfigReturn(data []byte) (bool, error) {
	if len(data) == 0 || len(data)%abiWord != 0 {
		return false, fmt.Errorf("%w: FeeQuoter answer is not whole words", errABI)
	}
	return (abiDecoder{data: data}).boolean(0)
}

// DecodeOffRampSourceChainConfigReturn decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeOffRampSourceChainConfigReturn(data []byte, family core.MessageVersion) (OffRampSourceConfig, error) {
	v, err := decodeOffRampSourceChainConfigReturn(data, family)
	return v, viewError("OffRamp source config", err)
}

func decodeOffRampSourceChainConfigReturn(data []byte, family core.MessageVersion) (OffRampSourceConfig, error) {
	// The family is the caller's argument: it is judged before the data, so
	// that a wrong argument is never reported as malformed return data.
	if family != core.Version16 && family != core.Version20 {
		return OffRampSourceConfig{}, fmt.Errorf("unsupported OffRamp family %q", family)
	}
	d := abiDecoder{data: data}
	base, err := d.relativeOffset(0, 0)
	if err != nil {
		return OffRampSourceConfig{}, err
	}
	if base > len(data)-5*abiWord {
		return OffRampSourceConfig{}, fmt.Errorf("%w: source config head outside input", errABI)
	}
	router, err := d.address(base)
	if err != nil {
		return OffRampSourceConfig{}, err
	}
	enabled, err := d.boolean(base + abiWord)
	if err != nil {
		return OffRampSourceConfig{}, err
	}
	out := OffRampSourceConfig{Router: router, Enabled: enabled}
	switch family {
	case core.Version16:
		if _, err := d.uint64(base + 2*abiWord); err != nil {
			return OffRampSourceConfig{}, err
		}
		if _, err := d.boolean(base + 3*abiWord); err != nil {
			return OffRampSourceConfig{}, err
		}
		onRamp, err := d.dynamicBytes(base+4*abiWord, base)
		if err != nil {
			return OffRampSourceConfig{}, err
		}
		if len(onRamp) != 0 {
			out.OnRamps = [][]byte{onRamp}
		}
	case core.Version20:
		onRamps, err := decodeBytesArray(d, base+2*abiWord, base)
		if err != nil {
			return OffRampSourceConfig{}, err
		}
		out.OnRamps = onRamps
		if err := validateAddressArray(d, base+3*abiWord, base); err != nil {
			return OffRampSourceConfig{}, err
		}
		if err := validateAddressArray(d, base+4*abiWord, base); err != nil {
			return OffRampSourceConfig{}, err
		}
	default:
		return OffRampSourceConfig{}, fmt.Errorf("unsupported OffRamp family %q", family)
	}
	return out, nil
}

func decodeBytesArray(d abiDecoder, wordOff, base int) ([][]byte, error) {
	return d.bytesArray(wordOff, base, true)
}

func validateAddressArray(d abiDecoder, wordOff, base int) error {
	start, count, err := d.staticArray(wordOff, base, 1)
	if err != nil {
		return err
	}
	for i := range count {
		if _, err := d.address(start + i*abiWord); err != nil {
			return err
		}
	}
	return nil
}

// DecodeIsCursedReturn decodes the answer. Malformed data gives a *DecodeError with reason
// layout.
func DecodeIsCursedReturn(data []byte) (bool, error) {
	v, err := decodeIsCursedReturn(data)
	return v, viewError("isCursed", err)
}

func decodeIsCursedReturn(data []byte) (bool, error) {
	if len(data) != abiWord {
		return false, fmt.Errorf("%w: curse answer is %d bytes", errABI, len(data))
	}
	return (abiDecoder{data: data}).boolean(0)
}

// viewError gives malformed return or call data the reason layout. An error
// about the arguments, such as a family without a layout, is returned as it
// is.
func viewError(what string, err error) error {
	if err == nil || !errors.Is(err, errABI) {
		return err
	}
	return layoutError(what, err)
}
