package sim

import (
	"context"
	"fmt"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// ExecutionState20 reads the OffRamp's per-message state.
func (c *Client) ExecutionState20(ctx context.Context, deployment Deployment, messageID core.Hash, block string) (uint8, error) {
	raw, err := c.Call(ctx, deployment.OffRamp20, callData("getExecutionState(bytes32)", wordHash(messageID)), block)
	if err != nil {
		return 0, err
	}
	return uint8Word(raw)
}

// ExecutionState16 reads the OffRamp's per-sequence state.
func (c *Client) ExecutionState16(ctx context.Context, deployment Deployment, source core.ChainSelector, sequence uint64, block string) (uint8, error) {
	raw, err := c.Call(ctx, deployment.OffRamp16, callData("getExecutionState(uint64,uint64)", wordUint(uint64(source)), wordUint(sequence)), block)
	if err != nil {
		return 0, err
	}
	return uint8Word(raw)
}

// CommitTimestamp reads whether a 1.6 root is held by the OffRamp.
func (c *Client) CommitTimestamp(ctx context.Context, deployment Deployment, source core.ChainSelector, root core.Hash, block string) (uint64, error) {
	raw, err := c.Call(ctx, deployment.OffRamp16, callData("getMerkleRoot(uint64,bytes32)", wordUint(uint64(source)), wordHash(root)), block)
	if err != nil {
		return 0, err
	}
	if len(raw) != abiWord {
		return 0, fmt.Errorf("sim: uint256 return is %d bytes", len(raw))
	}
	for _, value := range raw[:24] {
		if value != 0 {
			return 0, fmt.Errorf("sim: uint256 return exceeds uint64")
		}
	}
	return parseQuantity(encodeHex(raw[24:]))
}

func uint8Word(raw []byte) (uint8, error) {
	if len(raw) != abiWord {
		return 0, fmt.Errorf("sim: uint8 return is %d bytes", len(raw))
	}
	for _, value := range raw[:31] {
		if value != 0 {
			return 0, fmt.Errorf("sim: malformed uint8 return")
		}
	}
	return raw[31], nil
}
