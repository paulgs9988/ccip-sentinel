package sim

import (
	"bytes"
	"context"
	"fmt"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/sim/artifacts"
)

type contractDeployment struct {
	name string
	want core.Address
	args []abiValue
}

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
	deployments := c.deploymentContracts(expected)
	for _, contract := range deployments {
		creation, err := contract.creationCode()
		if err != nil {
			return Deployment{}, err
		}
		receipt, err := c.transact(ctx, nil, creation)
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

func (c *Client) deploymentContracts(d Deployment) []contractDeployment {
	return []contractDeployment{
		{"SimRouter", d.Router, []abiValue{wordAddress(d.RouterRMN), wordAddress(c.account())}},
		{"SimRMN", d.RampRMN, nil},
		{"SimRMN", d.RouterRMN, nil},
		{"SimFeeQuoter", d.FeeQuoter20, []abiValue{dynamicString("FeeQuoter 2.0.0")}},
		{"SimFeeQuoter", d.FeeQuoter16, []abiValue{dynamicString("FeeQuoter 1.6.0")}},
		{"SimOnRamp20", d.OnRamp20, []abiValue{wordUint(uint64(d.ChainSelector)), wordAddress(d.RampRMN), wordAddress(d.FeeQuoter20)}},
		{"SimOffRamp20", d.OffRamp20, []abiValue{wordUint(uint64(d.ChainSelector)), wordAddress(d.RampRMN)}},
		{"SimOnRamp16", d.OnRamp16, []abiValue{wordUint(uint64(d.ChainSelector)), wordAddress(d.RampRMN), wordAddress(d.FeeQuoter16)}},
		{"SimOffRamp16", d.OffRamp16, []abiValue{wordUint(uint64(d.ChainSelector)), wordAddress(d.RampRMN), wordAddress(d.FeeQuoter16), wordUint(0)}},
		{"SimReceiver", d.Receiver, nil},
		{"SimExecuteForwarder", d.Forwarder, nil},
	}
}

func (d contractDeployment) creationCode() ([]byte, error) {
	code, err := artifacts.CreationCode(d.name)
	if err != nil {
		return nil, err
	}
	creation, err := constructor(code, d.args...)
	if err != nil {
		return nil, err
	}
	return decodeHex(creation)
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
// deterministic deployment. Attachment compares constructor-derived runtime
// bytecode at every exported address; typeAndVersion for Router, RMNs,
// FeeQuoters and ramps; Router routing and RMN/wrapped-native links; ramp
// static, dynamic and lane configuration; FeeQuoter lane gates; and Receiver
// ownership. A partial, foreign or reconfigured deployment is rejected.
func (c *Client) DeployOrAttach(ctx context.Context, local, remote core.ChainSelector) (Deployment, error) {
	if err := c.guard(ctx); err != nil {
		return Deployment{}, err
	}
	expected := expectedDeployment(local, remote)
	contracts := c.deploymentContracts(expected)
	present := 0
	var firstMissing *contractDeployment
	for _, contract := range contracts {
		code, err := c.Code(ctx, contract.want, "latest")
		if err != nil {
			return Deployment{}, fmt.Errorf("sim: inspect %s at %s: %w", contract.name, contract.want, err)
		}
		if len(code) != 0 {
			present++
		} else if firstMissing == nil {
			copyOfContract := contract
			firstMissing = &copyOfContract
		}
	}
	if present == 0 {
		return c.Deploy(ctx, local, remote)
	}
	if present != len(contracts) {
		return Deployment{}, fmt.Errorf("sim: deterministic deployment is partial: code exists at %d of %d addresses; missing %s at %s", present, len(contracts), firstMissing.name, firstMissing.want)
	}
	for _, contract := range contracts {
		actual, err := c.Code(ctx, contract.want, "latest")
		if err != nil {
			return Deployment{}, fmt.Errorf("sim: inspect %s at %s: %w", contract.name, contract.want, err)
		}
		creation, err := contract.creationCode()
		if err != nil {
			return Deployment{}, err
		}
		expectedRuntime, err := c.creationRuntime(ctx, creation)
		if err != nil {
			return Deployment{}, fmt.Errorf("sim: derive runtime for %s at %s: %w", contract.name, contract.want, err)
		}
		if !bytes.Equal(actual, expectedRuntime) {
			return Deployment{}, fmt.Errorf("sim: unexpected runtime bytecode at %s (%s)", contract.want, contract.name)
		}
	}
	if err := c.verifyAttachedViews(ctx, expected); err != nil {
		return Deployment{}, err
	}
	return expected, nil
}

func (c *Client) creationRuntime(ctx context.Context, creation []byte) ([]byte, error) {
	var result string
	tx := transactionRequest{From: c.account().Hex(), Data: encodeHex(creation), Gas: quantity(30_000_000)}
	if err := c.rpc(ctx, "eth_call", []any{tx, "latest"}, &result); err != nil {
		return nil, err
	}
	return decodeHex(result)
}

func (c *Client) verifyAttachedViews(ctx context.Context, d Deployment) error {
	versions := []struct {
		address core.Address
		want    string
	}{
		{d.Router, "Router 1.2.0"},
		{d.RampRMN, "RMN 2.0.0"},
		{d.RouterRMN, "RMN 2.0.0"},
		{d.FeeQuoter20, "FeeQuoter 2.0.0"},
		{d.FeeQuoter16, "FeeQuoter 1.6.0"},
		{d.OnRamp20, "OnRamp 2.0.0"},
		{d.OffRamp20, "OffRamp 2.0.0"},
		{d.OnRamp16, "OnRamp 1.6.0"},
		{d.OffRamp16, "OffRamp 1.6.0"},
	}
	for _, item := range versions {
		raw, err := c.attachmentCall(ctx, item.address, ccip.TypeAndVersionCall(), "typeAndVersion")
		if err != nil {
			return err
		}
		version, err := ccip.DecodeTypeAndVersionReturn(raw)
		if err != nil || version != item.want {
			return attachmentMismatch(item.address, fmt.Sprintf("unexpected typeAndVersion: got %q, want %q", version, item.want), err)
		}
	}
	if err := c.verifyRouterViews(ctx, d); err != nil {
		return err
	}
	for _, ramp := range []struct {
		address   core.Address
		role      ccip.ContractRole
		family    core.MessageVersion
		feeQuoter core.Address
	}{
		{d.OnRamp20, ccip.RoleOnRamp, core.Version20, d.FeeQuoter20},
		{d.OffRamp20, ccip.RoleOffRamp, core.Version20, core.Address{}},
		{d.OnRamp16, ccip.RoleOnRamp, core.Version16, d.FeeQuoter16},
		{d.OffRamp16, ccip.RoleOffRamp, core.Version16, d.FeeQuoter16},
	} {
		raw, err := c.attachmentCall(ctx, ramp.address, ccip.GetStaticConfigCall(), "getStaticConfig")
		if err != nil {
			return err
		}
		static, err := ccip.DecodeStaticConfigReturn(raw, ramp.family, ramp.role)
		if err != nil || static.ChainSelector != d.ChainSelector || static.RMNRemote != d.RampRMN {
			return attachmentMismatch(ramp.address, fmt.Sprintf("unexpected static configuration: %#v", static), err)
		}
		if ramp.feeQuoter.IsZero() {
			continue
		}
		raw, err = c.attachmentCall(ctx, ramp.address, ccip.GetDynamicConfigCall(), "getDynamicConfig")
		if err != nil {
			return err
		}
		var dynamic ccip.DynamicConfig
		if ramp.role == ccip.RoleOffRamp {
			dynamic, err = ccip.DecodeOffRampDynamicConfig16Return(raw)
		} else {
			dynamic, err = ccip.DecodeOnRampDynamicConfigReturn(raw, ramp.family)
		}
		if err != nil || dynamic.FeeQuoter != ramp.feeQuoter || (ramp.role == ccip.RoleOffRamp && dynamic.PermissionLessExecutionThresholdSeconds != 0) {
			return attachmentMismatch(ramp.address, fmt.Sprintf("unexpected dynamic configuration: %#v", dynamic), err)
		}
	}
	if err := c.verifyLaneViews(ctx, d); err != nil {
		return err
	}
	ownerRaw, err := c.attachmentCall(ctx, d.Receiver, callData("owner()"), "owner")
	if err != nil {
		return err
	}
	owner, err := ccip.DecodeAddressReturn(ownerRaw)
	if err != nil || owner != c.account() {
		return attachmentMismatch(d.Receiver, fmt.Sprintf("unexpected owner: got %s, want %s", owner, c.account()), err)
	}
	return nil
}

func (c *Client) verifyRouterViews(ctx context.Context, d Deployment) error {
	onRampRaw, err := c.attachmentCall(ctx, d.Router, ccip.GetOnRampCall(d.RemoteSelector), "getOnRamp")
	if err != nil {
		return err
	}
	onRamp, err := ccip.DecodeGetOnRampReturn(onRampRaw)
	if err != nil || onRamp != d.OnRamp20 {
		return attachmentMismatch(d.Router, fmt.Sprintf("unexpected OnRamp: got %s, want %s", onRamp, d.OnRamp20), err)
	}
	offRampRaw, err := c.attachmentCall(ctx, d.Router, ccip.GetOffRampsCall(), "getOffRamps")
	if err != nil {
		return err
	}
	offRamps, err := ccip.DecodeGetOffRampsReturn(offRampRaw)
	if err != nil || len(offRamps) != 2 || offRamps[0].SourceSelector != d.RemoteSelector || offRamps[0].Address != d.OffRamp20 || offRamps[1].SourceSelector != d.RemoteSelector || offRamps[1].Address != d.OffRamp16 {
		return attachmentMismatch(d.Router, fmt.Sprintf("unexpected OffRamps: %#v", offRamps), err)
	}
	for _, item := range []struct {
		name string
		call []byte
		want core.Address
	}{
		{"getArmProxy", ccip.GetArmProxyCall(), d.RouterRMN},
		{"getWrappedNative", callData("getWrappedNative()"), c.account()},
	} {
		raw, err := c.attachmentCall(ctx, d.Router, item.call, item.name)
		if err != nil {
			return err
		}
		got, err := ccip.DecodeAddressReturn(raw)
		if err != nil || got != item.want {
			return attachmentMismatch(d.Router, fmt.Sprintf("unexpected %s: got %s, want %s", item.name, got, item.want), err)
		}
	}
	return nil
}

func (c *Client) verifyLaneViews(ctx context.Context, d Deployment) error {
	for _, item := range []struct {
		address core.Address
		family  core.MessageVersion
		want    core.Address
	}{
		{d.OnRamp20, core.Version20, d.Router},
		{d.OnRamp16, core.Version16, c.account()},
	} {
		raw, err := c.attachmentCall(ctx, item.address, ccip.GetDestChainConfigCall(d.RemoteSelector), "getDestChainConfig")
		if err != nil {
			return err
		}
		router, err := ccip.DecodeOnRampDestChainConfigReturn(raw, item.family)
		if err != nil || router != item.want {
			return attachmentMismatch(item.address, fmt.Sprintf("unexpected destination configuration: router %s, want %s", router, item.want), err)
		}
		if item.family == core.Version20 {
			base, offsetErr := abiOffset(raw, 0, 0)
			if offsetErr != nil {
				return fmt.Errorf("sim: invalid destination configuration at %s: %w", item.address, offsetErr)
			}
			offRamp, bytesErr := abiBytes(raw, base+10*abiWord, base)
			if bytesErr != nil || !bytes.Equal(offRamp, d.OffRamp20.Bytes()) {
				return attachmentMismatch(item.address, fmt.Sprintf("unexpected destination OffRamp: %x", offRamp), bytesErr)
			}
		}
	}
	for _, item := range []struct {
		address core.Address
		family  core.MessageVersion
		onRamp  core.Address
	}{
		{d.OffRamp20, core.Version20, d.OnRamp20},
		{d.OffRamp16, core.Version16, d.OnRamp16},
	} {
		raw, err := c.attachmentCall(ctx, item.address, ccip.GetSourceChainConfigCall(d.RemoteSelector), "getSourceChainConfig")
		if err != nil {
			return err
		}
		config, err := ccip.DecodeOffRampSourceChainConfigReturn(raw, item.family)
		if err != nil || config.Router != d.Router || !config.Enabled || len(config.OnRamps) != 1 || !bytes.Equal(config.OnRamps[0], addressWord(item.onRamp)) {
			return attachmentMismatch(item.address, fmt.Sprintf("unexpected source configuration: %#v", config), err)
		}
	}
	for _, address := range []core.Address{d.FeeQuoter20, d.FeeQuoter16} {
		raw, err := c.attachmentCall(ctx, address, ccip.FeeQuoterGetDestChainConfigCall(d.RemoteSelector), "getDestChainConfig")
		if err != nil {
			return err
		}
		enabled, err := ccip.DecodeFeeQuoterDestChainConfigReturn(raw)
		if err != nil || !enabled {
			return attachmentMismatch(address, "disabled or invalid destination configuration", err)
		}
	}
	return nil
}

func (c *Client) attachmentCall(ctx context.Context, address core.Address, data []byte, name string) ([]byte, error) {
	raw, err := c.Call(ctx, address, data, "latest")
	if err != nil {
		return nil, fmt.Errorf("sim: verify %s at %s: %w", name, address, err)
	}
	return raw, nil
}

func attachmentMismatch(address core.Address, detail string, err error) error {
	if err != nil {
		return fmt.Errorf("sim: %s at %s: %w", detail, address, err)
	}
	return fmt.Errorf("sim: %s at %s", detail, address)
}

func addressWord(address core.Address) []byte { return wordAddress(address).data }
