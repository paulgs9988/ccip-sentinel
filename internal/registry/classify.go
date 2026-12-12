package registry

import (
	"errors"
	"fmt"
	"strings"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const unsupportedSelectorMismatch = "selector_mismatch"

// classifyRamp is the role-aware adapter around ParseTypeAndVersion. Once
// ccip exposes role-aware classification, only this function needs changing.
func classifyRamp(data []byte, expected Role) contractRecord {
	raw, err := ccip.DecodeTypeAndVersionReturn(data)
	if err != nil {
		return contractRecord{role: expected, reason: string(ccip.UnsupportedUnreadable)}
	}
	result := contractRecord{role: expected, typeAndVersion: &raw}
	parsed := ccip.ParseTypeAndVersion(raw)
	if parsed.Reason == ccip.UnsupportedUnreadable {
		result.reason = string(ccip.UnsupportedUnreadable)
		return result
	}

	want := "OnRamp"
	if expected == RoleOffRamp {
		want = "OffRamp"
	}
	if parsed.Type == want {
		switch {
		case parsed.Major == 1 && parsed.Minor == 6:
			result.supported = true
			result.family = core.Version16
			return result
		case parsed.Major == 2 && parsed.Minor == 0:
			result.supported = true
			result.family = core.Version20
			return result
		case versionBelow16(parsed.Major, parsed.Minor):
			result.reason = string(ccip.UnsupportedOlderVersion)
			return result
		}
	}
	if parsed.Type == "EVM2EVM"+want && versionBelow16(parsed.Major, parsed.Minor) {
		result.reason = string(ccip.UnsupportedOlderVersion)
		return result
	}
	result.reason = string(ccip.UnsupportedUnknownVersion)
	return result
}

func versionBelow16(major, minor uint64) bool {
	return major < 1 || major == 1 && minor < 6
}

func validRouter(data []byte) (*string, error) {
	raw, err := ccip.DecodeTypeAndVersionReturn(data)
	if err != nil {
		return nil, fmt.Errorf("decode Router typeAndVersion: %w", err)
	}
	parsed := ccip.ParseTypeAndVersion(raw)
	if parsed.Type != "Router" || !parsed.Supported {
		return nil, fmt.Errorf("router reports %q", raw)
	}
	return &raw, nil
}

func feeQuoterAccepted(data []byte, rampFamily core.MessageVersion) bool {
	raw, err := ccip.DecodeTypeAndVersionReturn(data)
	if err != nil {
		return false
	}
	parsed := ccip.ParseTypeAndVersion(raw)
	if !parsed.Supported || parsed.Role != ccip.RoleFeeQuoter {
		return false
	}
	return parsed.Family == core.Version20 || rampFamily == core.Version16 && parsed.Family == core.Version16
}

func statusCallReason(err error) string {
	if err == nil {
		return "decode_error"
	}
	if errors.Is(err, core.ErrCallReverted) {
		return "call_reverted"
	}
	return core.KindOf(err).String()
}

func joinStatusErrors(values []string) *string {
	if len(values) == 0 {
		return nil
	}
	value := strings.Join(values, "; ")
	return &value
}
