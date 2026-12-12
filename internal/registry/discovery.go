package registry

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type discoveryResult struct {
	block      core.Header
	routerType *string
	armProxy   *core.Address
	contracts  map[core.Address]contractRecord
	pairs      map[pairKey]pairRecord
}

// Discover reads and atomically stores one latest-block Router discovery.
func (r *Registry) Discover(ctx context.Context, lease core.Lease) (bool, error) {
	r.opMu.Lock()
	defer r.opMu.Unlock()
	return r.discoverLocked(ctx, lease)
}

func (r *Registry) discoverLocked(ctx context.Context, lease core.Lease) (bool, error) {
	result, err := r.readDiscovery(ctx)
	if err != nil {
		r.metrics.discoveries.WithLabelValues(r.cfg.ChainName, "error").Inc()
		return false, err
	}
	changed, err := r.storeDiscovery(ctx, lease, result)
	if err != nil {
		r.metrics.discoveries.WithLabelValues(r.cfg.ChainName, "error").Inc()
		return false, err
	}
	r.metrics.discoveries.WithLabelValues(r.cfg.ChainName, "ok").Inc()
	if changed {
		r.signalFilterChange()
	}
	return changed, nil
}

func (r *Registry) readDiscovery(ctx context.Context) (discoveryResult, error) {
	client, release, err := r.pinner.Pin(ctx)
	if err != nil {
		return discoveryResult{}, err
	}
	defer release()
	if client.ChainID() != r.cfg.ChainID {
		return discoveryResult{}, core.E(core.KindFatal, "registry.discover", core.ErrChainMismatch)
	}
	header, err := client.HeaderByTag(ctx, core.TagLatest)
	if err != nil {
		return discoveryResult{}, err
	}
	if header.Hash.IsZero() {
		return discoveryResult{}, core.Errorf(core.KindInconsistent, "registry.discover", "latest block has zero hash")
	}
	at := header.Ref()

	routerData, err := client.Call(ctx, r.cfg.Router, ccip.TypeAndVersionCall(), at)
	if err != nil {
		return discoveryResult{}, fmt.Errorf("read Router typeAndVersion: %w", err)
	}
	routerType, err := validRouter(routerData)
	if err != nil {
		return discoveryResult{}, core.E(core.KindInvalidRequest, "registry.discover", err)
	}
	offData, err := client.Call(ctx, r.cfg.Router, ccip.GetOffRampsCall(), at)
	if err != nil {
		return discoveryResult{}, fmt.Errorf("read Router OffRamps: %w", err)
	}
	offRamps, err := ccip.DecodeGetOffRampsReturn(offData)
	if err != nil {
		return discoveryResult{}, core.E(core.KindInconsistent, "registry.discover", err)
	}

	watched := make(map[core.ChainSelector]bool, len(r.cfg.Watched))
	candidates := make(map[core.ChainSelector]struct{}, len(r.cfg.Watched)+len(offRamps))
	for _, selector := range r.cfg.Watched {
		if selector != 0 {
			watched[selector] = true
			candidates[selector] = struct{}{}
		}
	}
	pairs := make(map[pairKey]pairRecord, len(offRamps)+len(candidates)+len(r.cfg.ExtraContracts))
	for _, offRamp := range offRamps {
		if offRamp.SourceSelector == 0 || offRamp.Address.IsZero() {
			return discoveryResult{}, core.Errorf(core.KindInconsistent, "registry.discover", "Router returned a zero OffRamp pair")
		}
		candidates[offRamp.SourceSelector] = struct{}{}
		key := pairKey{role: RoleOffRamp, remote: offRamp.SourceSelector, address: offRamp.Address}
		pairs[key] = pairRecord{pairKey: key, active: true, watched: watched[offRamp.SourceSelector], named: at}
	}
	selectors := make([]core.ChainSelector, 0, len(candidates))
	for selector := range candidates {
		selectors = append(selectors, selector)
	}
	slices.Sort(selectors)
	for _, selector := range selectors {
		data, callErr := client.Call(ctx, r.cfg.Router, ccip.GetOnRampCall(selector), at)
		if callErr != nil {
			return discoveryResult{}, fmt.Errorf("read Router OnRamp for %s: %w", selector, callErr)
		}
		address, decodeErr := ccip.DecodeGetOnRampReturn(data)
		if decodeErr != nil {
			return discoveryResult{}, core.E(core.KindInconsistent, "registry.discover", decodeErr)
		}
		if address.IsZero() {
			continue
		}
		key := pairKey{role: RoleOnRamp, remote: selector, address: address}
		pairs[key] = pairRecord{pairKey: key, active: true, watched: watched[selector], named: at}
	}

	contracts := make(map[core.Address]contractRecord, len(pairs))
	for key := range pairs {
		if existing, ok := contracts[key.address]; ok {
			if existing.role != key.role {
				return discoveryResult{}, core.Errorf(core.KindInconsistent, "registry.discover",
					"Router named %s as both OnRamp and OffRamp", key.address)
			}
			continue
		}
		contract, inspectErr := r.inspectRamp(ctx, client, at, key.address, key.role, "", false)
		if inspectErr != nil {
			return discoveryResult{}, inspectErr
		}
		contracts[key.address] = contract
	}

	for _, extra := range r.cfg.ExtraContracts {
		key := pairKey{role: extra.Role, remote: extra.RemoteSelector, address: extra.Address}
		pairs[key] = pairRecord{
			pairKey: key, active: true, confirmed: true,
			watched: watched[extra.RemoteSelector],
		}
		if existing, ok := contracts[extra.Address]; ok && existing.role != extra.Role {
			return discoveryResult{}, core.Errorf(core.KindInvalidRequest, "registry.discover",
				"configured ramp %s has a different Router role", extra.Address)
		}
		contract, _ := r.inspectRamp(ctx, client, at, extra.Address, extra.Role, extra.Family, false)
		contract.address = extra.Address
		contract.role = extra.Role
		contract.family = extra.Family
		contract.supported = true
		contract.reason = ""
		contract.originConfigured = true
		contracts[extra.Address] = contract
	}

	var armProxy *core.Address
	if data, callErr := client.Call(ctx, r.cfg.Router, ccip.GetArmProxyCall(), at); callErr == nil {
		if address, decodeErr := ccip.DecodeGetArmProxyReturn(data); decodeErr == nil && !address.IsZero() {
			armProxy = &address
		}
	}
	return discoveryResult{
		block: header, routerType: routerType, armProxy: armProxy,
		contracts: contracts, pairs: pairs,
	}, nil
}

func (r *Registry) inspectRamp(
	ctx context.Context,
	client core.ChainClient,
	at core.BlockRef,
	address core.Address,
	role Role,
	configuredFamily core.MessageVersion,
	historical bool,
) (contractRecord, error) {
	record := contractRecord{address: address, role: role}
	data, err := client.Call(ctx, address, ccip.TypeAndVersionCall(), at)
	if err != nil && !errors.Is(err, core.ErrCallReverted) {
		if configuredFamily == "" {
			return contractRecord{}, fmt.Errorf("read ramp %s typeAndVersion: %w", address, err)
		}
		r.warnConfigured(address, "typeAndVersion", err.Error())
	}
	if err != nil {
		record.reason = string(ccip.UnsupportedUnreadable)
	} else {
		record = classifyRamp(data, role)
		record.address = address
	}
	if configuredFamily != "" {
		if !record.supported || record.family != configuredFamily {
			r.warnConfigured(address, "typeAndVersion", "reported type or family does not match configuration")
		}
		record.family = configuredFamily
		record.supported = true
		record.reason = ""
	}
	if !record.supported {
		return record, nil
	}

	staticData, staticErr := client.Call(ctx, address, ccip.GetStaticConfigCall(), at)
	if staticErr != nil {
		if configuredFamily != "" {
			r.warnConfigured(address, "getStaticConfig", staticErr.Error())
			return record, nil
		}
		if errors.Is(staticErr, core.ErrCallReverted) {
			record.supported = false
			record.reason = string(ccip.UnsupportedUnreadable)
			return record, nil
		}
		return contractRecord{}, fmt.Errorf("read ramp %s static config: %w", address, staticErr)
	}
	static, staticErr := ccip.DecodeStaticConfigReturn(staticData, record.family, ccipRole(role))
	if staticErr != nil {
		if configuredFamily != "" {
			r.warnConfigured(address, "getStaticConfig", staticErr.Error())
			return record, nil
		}
		record.supported = false
		record.reason = string(ccip.UnsupportedUnreadable)
		return record, nil
	}
	if static.ChainSelector != r.cfg.Selector && configuredFamily == "" {
		record.supported = false
		record.reason = unsupportedSelectorMismatch
		return record, nil
	}
	if static.ChainSelector != r.cfg.Selector && configuredFamily != "" {
		r.warnConfigured(address, "getStaticConfig", fmt.Sprintf(
			"reported selector %s, configured selector is %s", static.ChainSelector, r.cfg.Selector))
	}
	if !static.RMNRemote.IsZero() {
		record.rmnRemote = &static.RMNRemote
	}

	if role == RoleOnRamp {
		dynamicData, dynamicErr := client.Call(ctx, address, ccip.GetDynamicConfigCall(), at)
		if historical && stateUnavailable(dynamicErr) {
			return contractRecord{}, fmt.Errorf("read historical ramp %s dynamic config: %w", address, dynamicErr)
		}
		if dynamicErr == nil {
			dynamic, decodeErr := ccip.DecodeOnRampDynamicConfigReturn(dynamicData, record.family)
			if decodeErr == nil && !dynamic.FeeQuoter.IsZero() {
				feeData, feeErr := client.Call(ctx, dynamic.FeeQuoter, ccip.TypeAndVersionCall(), at)
				if historical && stateUnavailable(feeErr) {
					return contractRecord{}, fmt.Errorf("read historical FeeQuoter %s: %w", dynamic.FeeQuoter, feeErr)
				}
				if feeErr == nil && feeQuoterAccepted(feeData, record.family) {
					record.feeQuoter = &dynamic.FeeQuoter
				}
			}
		}
	}
	return record, nil
}

func (r *Registry) warnConfigured(address core.Address, step, message string) {
	if r.cfg.Warn != nil {
		r.cfg.Warn(Warning{Address: address, Step: step, Message: message})
	}
}

func ccipRole(role Role) ccip.ContractRole {
	if role == RoleOnRamp {
		return ccip.RoleOnRamp
	}
	return ccip.RoleOffRamp
}
