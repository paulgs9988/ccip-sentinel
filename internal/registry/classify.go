package registry

import (
	"errors"
	"strings"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const unsupportedSelectorMismatch = "selector_mismatch"

func classifyRamp(data []byte, expected Role) contractRecord {
	classified := ccip.ClassifyTypeAndVersion(data, ccipRole(expected))
	result := contractRecord{
		role: expected, family: classified.Family, supported: classified.Supported,
		reason: string(classified.Reason),
	}
	if classified.Raw != "" {
		result.typeAndVersion = &classified.Raw
	}
	return result
}

func validRouter(data []byte) (*string, error) {
	classified := ccip.ClassifyTypeAndVersion(data, ccip.RoleRouter)
	if !classified.Supported {
		return nil, core.Errorf(core.KindInvalidRequest, "registry.discover", "router reports %q", classified.Raw)
	}
	return &classified.Raw, nil
}

func feeQuoterAccepted(data []byte, rampFamily core.MessageVersion) bool {
	return ccip.ClassifyFeeQuoterTypeAndVersion(data, rampFamily).Supported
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
