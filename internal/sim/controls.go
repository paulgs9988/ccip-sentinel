package sim

import (
	"context"
	"fmt"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// CurseSource selects one of the independently observed curse contracts.
type CurseSource string

const (
	CurseRampRMN   CurseSource = "ramp_rmn"
	CurseRouterRMN CurseSource = "router_rmn"
)

// SetCurse curses or lifts one lane, or all lanes when global is true.
func (c *Client) SetCurse(ctx context.Context, deployment Deployment, source CurseSource, selector core.ChainSelector, global, cursed bool) (ActionResult, error) {
	var target core.Address
	switch source {
	case CurseRampRMN:
		target = deployment.RampRMN
	case CurseRouterRMN:
		target = deployment.RouterRMN
	default:
		return ActionResult{}, fmt.Errorf("sim: unknown curse source %q", source)
	}
	var data []byte
	if global {
		if cursed {
			data = callData("curseGlobally()")
		} else {
			data = callData("liftGlobalCurse()")
		}
	} else {
		subject := make([]byte, 16)
		copy(subject, wordUint(uint64(selector)).data[16:])
		if cursed {
			data = callData("curse(bytes16)", wordFixed(subject))
		} else {
			data = callData("liftCurse(bytes16)", wordFixed(subject))
		}
	}
	receipt, err := c.transact(ctx, &target, data)
	if err != nil {
		return ActionResult{}, err
	}
	return basicResult(receipt), nil
}

// LaneGate selects one configuration gate read by section 21.3.
type LaneGate string

const (
	GateOnRamp20    LaneGate = "onramp_20"
	GateOnRamp16    LaneGate = "onramp_16"
	GateOffRamp20   LaneGate = "offramp_20"
	GateOffRamp16   LaneGate = "offramp_16"
	GateFeeQuoter20 LaneGate = "fee_quoter_20"
	GateFeeQuoter16 LaneGate = "fee_quoter_16"
)

// SetLaneEnabled disables or enables a lane through exactly one selected gate.
func (c *Client) SetLaneEnabled(ctx context.Context, deployment Deployment, gate LaneGate, remote core.ChainSelector, enabled bool) (ActionResult, error) {
	var target core.Address
	var signature string
	switch gate {
	case GateOnRamp20:
		target, signature = deployment.OnRamp20, "setDestinationEnabled(uint64,bool)"
	case GateOnRamp16:
		target, signature = deployment.OnRamp16, "setDestinationEnabled(uint64,bool)"
	case GateOffRamp20:
		target, signature = deployment.OffRamp20, "setSourceEnabled(uint64,bool)"
	case GateOffRamp16:
		target, signature = deployment.OffRamp16, "setSourceEnabled(uint64,bool)"
	case GateFeeQuoter20:
		target, signature = deployment.FeeQuoter20, "setDestinationEnabled(uint64,bool)"
	case GateFeeQuoter16:
		target, signature = deployment.FeeQuoter16, "setDestinationEnabled(uint64,bool)"
	default:
		return ActionResult{}, fmt.Errorf("sim: unknown lane gate %q", gate)
	}
	receipt, err := c.transact(ctx, &target, callData(signature, wordUint(uint64(remote)), wordBool(enabled)))
	if err != nil {
		return ActionResult{}, err
	}
	return basicResult(receipt), nil
}

// SetRampSupported changes a ramp's reported type and version.
func (c *Client) SetRampSupported(ctx context.Context, ramp core.Address, role string, supported bool) (ActionResult, error) {
	version := role + " 9.9.9"
	if supported {
		switch ramp {
		case mustAddress(OnRamp20Address):
			version = "OnRamp 2.0.0"
		case mustAddress(OffRamp20Address):
			version = "OffRamp 2.0.0"
		case mustAddress(OnRamp16Address):
			version = "OnRamp 1.6.0"
		case mustAddress(OffRamp16Address):
			version = "OffRamp 1.6.0"
		default:
			return ActionResult{}, fmt.Errorf("sim: unknown ramp %s", ramp)
		}
	}
	receipt, err := c.transact(ctx, &ramp, callData("setTypeAndVersion(string)", dynamicString(version)))
	if err != nil {
		return ActionResult{}, err
	}
	return basicResult(receipt), nil
}

// SetFeeQuoterSupported changes a FeeQuoter's reported type and version.
func (c *Client) SetFeeQuoterSupported(ctx context.Context, quoter core.Address, family core.MessageVersion, supported bool) (ActionResult, error) {
	version := "FeeQuoter 9.9.9"
	if supported {
		switch family {
		case core.Version16:
			version = "FeeQuoter 1.6.0"
		case core.Version20:
			version = "FeeQuoter 2.0.0"
		default:
			return ActionResult{}, fmt.Errorf("sim: unsupported FeeQuoter family %q", family)
		}
	}
	receipt, err := c.transact(ctx, &quoter, callData("setTypeAndVersion(string)", dynamicString(version)))
	if err != nil {
		return ActionResult{}, err
	}
	return basicResult(receipt), nil
}

func basicResult(receipt Receipt) ActionResult {
	return ActionResult{TransactionHash: receipt.TransactionHash, BlockNumber: receipt.BlockNumber, BlockHash: receipt.BlockHash}
}
