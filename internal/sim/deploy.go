package sim

import (
	"context"
	"fmt"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/sim/artifacts"
)

// Deterministic addresses from the first unlocked Anvil account at nonce zero.
const (
	LocalASelector core.ChainSelector = 3379446385462418246
	LocalBSelector core.ChainSelector = 3379446385462418247

	RouterAddress           = "0x5fbdb2315678afecb367f032d93f642f64180aa3"
	RampRMNAddress          = "0xe7f1725e7734ce288f8367e1bb143e90bb3f0512"
	RouterRMNAddress        = "0x9fe46736679d2d9a65f0992f2272de9f3c7fa6e0"
	FeeQuoter20Address      = "0xcf7ed3acca5a467e9e704c703e8d87f634fb0fc9"
	FeeQuoter16Address      = "0xdc64a140aa3e981100a9beca4e685f962f0cf6c9"
	OnRamp20Address         = "0x5fc8d32690cc91d4c39d9d3abcbd16989f875707"
	OffRamp20Address        = "0x0165878a594ca255338adfa4d48449f69242eb8f"
	OnRamp16Address         = "0xa513e6e4b8f2a923d98304ec87f64353c4d5c853"
	OffRamp16Address        = "0x2279b7a0a67db372996a5fab50d91eaa73d2ebe6"
	ReceiverAddress         = "0x8a791620dd6260079bf849dc5567adc3f2fdc318"
	ExecuteForwarderAddress = "0x610178da211fef7d417bc0e6fed39f05609ad788"
)

// Deployment is one complete local-chain harness deployment.
type Deployment struct {
	ChainSelector  core.ChainSelector
	RemoteSelector core.ChainSelector
	Router         core.Address
	RampRMN        core.Address
	RouterRMN      core.Address
	FeeQuoter20    core.Address
	FeeQuoter16    core.Address
	OnRamp20       core.Address
	OffRamp20      core.Address
	OnRamp16       core.Address
	OffRamp16      core.Address
	Receiver       core.Address
	Forwarder      core.Address
}

func expectedDeployment(local, remote core.ChainSelector) Deployment {
	return Deployment{
		ChainSelector: local, RemoteSelector: remote,
		Router: mustAddress(RouterAddress), RampRMN: mustAddress(RampRMNAddress), RouterRMN: mustAddress(RouterRMNAddress),
		FeeQuoter20: mustAddress(FeeQuoter20Address), FeeQuoter16: mustAddress(FeeQuoter16Address),
		OnRamp20: mustAddress(OnRamp20Address), OffRamp20: mustAddress(OffRamp20Address),
		OnRamp16: mustAddress(OnRamp16Address), OffRamp16: mustAddress(OffRamp16Address),
		Receiver: mustAddress(ReceiverAddress), Forwarder: mustAddress(ExecuteForwarderAddress),
	}
}

// DeterministicDeployment returns the addresses Deploy expects on a fresh node.
func DeterministicDeployment(local, remote core.ChainSelector) Deployment {
	return expectedDeployment(local, remote)
}

func mustAddress(value string) core.Address {
	result, err := core.ParseAddress(value)
	if err != nil {
		panic(err)
	}
	return result
}

// Deploy deploys and configures the complete harness in a fixed order.
func (c *Client) Deploy(ctx context.Context, local, remote core.ChainSelector) (Deployment, error) {
	if local == 0 || remote == 0 || local == remote {
		return Deployment{}, fmt.Errorf("sim: local and remote selectors must be distinct and non-zero")
	}
	if err := c.guard(ctx); err != nil {
		return Deployment{}, err
	}
	var nonce string
	if err := c.rpc(ctx, "eth_getTransactionCount", []any{c.account().Hex(), "latest"}, &nonce); err != nil {
		return Deployment{}, err
	}
	parsedNonce, err := parseQuantity(nonce)
	if err != nil {
		return Deployment{}, err
	}
	if parsedNonce != 0 {
		return Deployment{}, fmt.Errorf("sim: node is not fresh: first unlocked account nonce is %d, want 0", parsedNonce)
	}
	expected := expectedDeployment(local, remote)
	deployments := []struct {
		name string
		want core.Address
		args []abiValue
	}{
		{"SimRouter", expected.Router, []abiValue{wordAddress(expected.RouterRMN), wordAddress(c.account())}},
		{"SimRMN", expected.RampRMN, nil},
		{"SimRMN", expected.RouterRMN, nil},
		{"SimFeeQuoter", expected.FeeQuoter20, []abiValue{dynamicString("FeeQuoter 2.0.0")}},
		{"SimFeeQuoter", expected.FeeQuoter16, []abiValue{dynamicString("FeeQuoter 1.6.0")}},
		{"SimOnRamp20", expected.OnRamp20, []abiValue{wordUint(uint64(local)), wordAddress(expected.RampRMN), wordAddress(expected.FeeQuoter20)}},
		{"SimOffRamp20", expected.OffRamp20, []abiValue{wordUint(uint64(local)), wordAddress(expected.RampRMN)}},
		{"SimOnRamp16", expected.OnRamp16, []abiValue{wordUint(uint64(local)), wordAddress(expected.RampRMN), wordAddress(expected.FeeQuoter16)}},
		{"SimOffRamp16", expected.OffRamp16, []abiValue{wordUint(uint64(local)), wordAddress(expected.RampRMN), wordAddress(expected.FeeQuoter16), wordUint(0)}},
		{"SimReceiver", expected.Receiver, nil},
		{"SimExecuteForwarder", expected.Forwarder, nil},
	}
	for _, contract := range deployments {
		code, err := artifacts.CreationCode(contract.name)
		if err != nil {
			return Deployment{}, err
		}
		creation, err := constructor(code, contract.args...)
		if err != nil {
			return Deployment{}, err
		}
		raw, err := decodeHex(creation)
		if err != nil {
			return Deployment{}, err
		}
		receipt, err := c.transact(ctx, nil, raw)
		if err != nil {
			return Deployment{}, fmt.Errorf("deploy %s: %w", contract.name, err)
		}
		if receipt.ContractAddress != contract.want {
			return Deployment{}, fmt.Errorf("sim: node is not fresh: %s deployed at %s, want %s", contract.name, receipt.ContractAddress, contract.want)
		}
	}
	if err := c.configure(ctx, expected); err != nil {
		return Deployment{}, err
	}
	return expected, nil
}

func (c *Client) configure(ctx context.Context, d Deployment) error {
	remote := wordUint(uint64(d.RemoteSelector))
	calls := []struct {
		name string
		to   core.Address
		data []byte
	}{
		{"enable 2.0 FeeQuoter", d.FeeQuoter20, callData("setDestinationEnabled(uint64,bool)", remote, wordBool(true))},
		{"enable 1.6 FeeQuoter", d.FeeQuoter16, callData("setDestinationEnabled(uint64,bool)", remote, wordBool(true))},
		{"configure 2.0 OnRamp", d.OnRamp20, callData("setDestChainConfig(uint64,address,bytes)", remote, wordAddress(d.Router), dynamicBytes(d.OffRamp20.Bytes()))},
		{"configure 1.6 OnRamp", d.OnRamp16, callData("setDestChainConfig(uint64,address,bool)", remote, wordAddress(c.account()), wordBool(false))},
		{"configure 2.0 OffRamp", d.OffRamp20, callData("setSourceChainConfig(uint64,address,bool,bytes[])", remote, wordAddress(d.Router), wordBool(true), dynamicArray(dynamicBytes(addressWord(d.OnRamp20))))},
		{"configure 1.6 OffRamp", d.OffRamp16, callData("setSourceChainConfig(uint64,address,bool,bool,bytes)", remote, wordAddress(d.Router), wordBool(true), wordBool(false), dynamicBytes(addressWord(d.OnRamp16)))},
		{"select 2.0 OnRamp", d.Router, callData("setOnRamp(uint64,address)", remote, wordAddress(d.OnRamp20))},
		{"add 2.0 OffRamp", d.Router, callData("addOffRamp(uint64,address)", remote, wordAddress(d.OffRamp20))},
		{"add 1.6 OffRamp", d.Router, callData("addOffRamp(uint64,address)", remote, wordAddress(d.OffRamp16))},
	}
	for _, item := range calls {
		if _, err := c.transact(ctx, &item.to, item.data); err != nil {
			return fmt.Errorf("sim: %s: %w", item.name, err)
		}
	}
	return nil
}

// DeployOrAttach deploys on a fresh node or verifies and returns the existing
// deterministic deployment. A partial or foreign deployment is rejected.
func (c *Client) DeployOrAttach(ctx context.Context, local, remote core.ChainSelector) (Deployment, error) {
	expected := expectedDeployment(local, remote)
	addresses := []core.Address{
		expected.Router, expected.RampRMN, expected.RouterRMN, expected.FeeQuoter20,
		expected.FeeQuoter16, expected.OnRamp20, expected.OffRamp20, expected.OnRamp16,
		expected.OffRamp16, expected.Receiver, expected.Forwarder,
	}
	present := 0
	for _, address := range addresses {
		code, err := c.Code(ctx, address, "latest")
		if err != nil {
			return Deployment{}, err
		}
		if len(code) != 0 {
			present++
		}
	}
	if present == 0 {
		return c.Deploy(ctx, local, remote)
	}
	if present != len(addresses) {
		return Deployment{}, fmt.Errorf("sim: deterministic deployment is partial: code exists at %d of %d addresses", present, len(addresses))
	}
	raw, err := c.Call(ctx, expected.Router, ccip.TypeAndVersionCall(), "latest")
	if err != nil {
		return Deployment{}, fmt.Errorf("sim: verify existing Router: %w", err)
	}
	version, err := ccip.DecodeTypeAndVersionReturn(raw)
	if err != nil {
		return Deployment{}, fmt.Errorf("sim: deterministic Router address contains an unexpected contract: %w", err)
	}
	if version != "Router 1.2.0" {
		return Deployment{}, fmt.Errorf("sim: deterministic Router address contains an unexpected contract: version %q", version)
	}
	return expected, nil
}

func addressWord(address core.Address) []byte { return wordAddress(address).data }
