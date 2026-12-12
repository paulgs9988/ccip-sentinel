package registry

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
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
		r.logFailure("discovery", err)
		if statusErr := r.recordUnknownIfEmpty(ctx, lease); statusErr != nil && fatalLoopError(statusErr) {
			return false, statusErr
		}
		return false, err
	}
	changed, err := r.storeDiscovery(ctx, lease, result)
	if err != nil {
		r.metrics.discoveries.WithLabelValues(r.cfg.ChainName, "error").Inc()
		r.logFailure("discovery", err)
		return false, err
	}
	r.metrics.discoveries.WithLabelValues(r.cfg.ChainName, "ok").Inc()
	if changed {
		r.signalFilterChange()
	}
	if err := r.recordUnknownIfEmpty(ctx, lease); err != nil {
		return changed, err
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
		if offRamp.Address.IsZero() {
			r.logger.Warn("skipping zero Router OffRamp", "chain", r.cfg.ChainName,
				"remote_selector", offRamp.SourceSelector, "address", offRamp.Address.Hex())
			continue
		}
		if offRamp.SourceSelector == 0 {
			return discoveryResult{}, core.Errorf(core.KindInconsistent, "registry.discover",
				"Router returned an OffRamp with zero source selector")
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

	roles := make(map[core.Address]map[Role]struct{}, len(pairs))
	for key := range pairs {
		if roles[key.address] == nil {
			roles[key.address] = make(map[Role]struct{}, 2)
		}
		roles[key.address][key.role] = struct{}{}
	}
	contracts := make(map[core.Address]contractRecord, len(roles))
	fixed, err := r.loadConfirmedContracts(ctx)
	if err != nil {
		return discoveryResult{}, err
	}
	for address, namedRoles := range roles {
		role := RoleOffRamp // step 2 wins when the contract names neither role.
		if _, off := namedRoles[RoleOffRamp]; !off {
			role = RoleOnRamp
		}
		var typeData []byte
		if len(namedRoles) == 2 {
			data, callErr := client.Call(ctx, address, ccip.TypeAndVersionCall(), at)
			if callErr != nil && !errors.Is(callErr, core.ErrCallReverted) {
				return discoveryResult{}, fmt.Errorf("read ramp %s typeAndVersion: %w", address, callErr)
			}
			typeData = data
			if callErr == nil {
				if namedRole, ok := roleNamedByDecoder(data); ok {
					role = namedRole
				}
			}
		}
		if prior, ok := fixed[address]; ok {
			role = prior.role
		}
		droppedOtherRole := false
		for key := range pairs {
			if key.address == address && key.role != role {
				delete(pairs, key)
				droppedOtherRole = true
			}
		}
		if droppedOtherRole {
			r.logger.Warn("Router named contract in another ramp role", "chain", r.cfg.ChainName,
				"address", address.Hex(), "kept_role", role)
		}
		var contract contractRecord
		var inspectErr error
		if prior, ok := fixed[address]; ok {
			contract, inspectErr = r.inspectConfirmedRamp(ctx, client, at, prior, typeData)
		} else {
			contract, inspectErr = r.inspectRampWithType(ctx, client, at, address, role, "", typeData)
		}
		if inspectErr != nil {
			return discoveryResult{}, inspectErr
		}
		contracts[address] = contract
	}

	for _, extra := range r.cfg.ExtraContracts {
		key := pairKey{role: extra.Role, remote: extra.RemoteSelector, address: extra.Address}
		pairs[key] = pairRecord{
			pairKey: key, active: true, confirmed: true,
			watched: watched[extra.RemoteSelector],
		}
		if existing, ok := contracts[extra.Address]; ok && existing.role != extra.Role {
			r.logger.Warn("configured ramp has a different Router role", "chain", r.cfg.ChainName,
				"address", extra.Address.Hex(), "configured_role", extra.Role, "router_role", existing.role)
			delete(pairs, key)
			continue
		}
		if established, ok := fixed[extra.Address]; ok && established.role != extra.Role {
			r.logger.Warn("configured ramp has a different established role", "chain", r.cfg.ChainName,
				"address", extra.Address.Hex(), "configured_role", extra.Role, "established_role", established.role)
			delete(pairs, key)
			continue
		}
		contract, inspectErr := r.inspectRamp(ctx, client, at, extra.Address, extra.Role, extra.Family)
		if inspectErr != nil {
			return discoveryResult{}, inspectErr
		}
		contract.address = extra.Address
		contract.role = extra.Role
		contract.family = extra.Family
		contract.supported = true
		contract.reason = ""
		contract.originConfigured = true
		contracts[extra.Address] = contract
	}

	var armProxy *core.Address
	data, callErr := client.Call(ctx, r.cfg.Router, ccip.GetArmProxyCall(), at)
	if callErr != nil && !errors.Is(callErr, core.ErrCallReverted) {
		return discoveryResult{}, fmt.Errorf("read Router arm proxy: %w", callErr)
	}
	if callErr == nil {
		if address, decodeErr := ccip.DecodeGetArmProxyReturn(data); decodeErr == nil && !address.IsZero() {
			armProxy = &address
		}
	}
	return discoveryResult{
		block: header, routerType: routerType, armProxy: armProxy,
		contracts: contracts, pairs: pairs,
	}, nil
}

func (r *Registry) loadConfirmedContracts(ctx context.Context) (map[core.Address]contractRecord, error) {
	rows, err := r.pool.Query(ctx, `
SELECT c.address, c.role, c.family, c.type_and_version, c.rmn_remote, c.fee_quoter
FROM contracts c
WHERE c.chain_id = $1 AND c.supported AND EXISTS (
    SELECT 1 FROM lane_contracts lc
    WHERE lc.chain_id = c.chain_id AND lc.address = c.address AND lc.confirmed
)`, r.cfg.ChainID)
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	result := make(map[core.Address]contractRecord)
	for rows.Next() {
		var addressBytes, rmnBytes, feeBytes []byte
		var role Role
		var family string
		var typeAndVersion *string
		if err := rows.Scan(&addressBytes, &role, &family, &typeAndVersion, &rmnBytes, &feeBytes); err != nil {
			return nil, store.Classify(err)
		}
		address, err := core.AddressFromBytes(addressBytes)
		if err != nil {
			return nil, err
		}
		record := contractRecord{address: address, role: role, family: core.MessageVersion(family),
			supported: true, typeAndVersion: typeAndVersion}
		if len(rmnBytes) != 0 {
			rmn, err := core.AddressFromBytes(rmnBytes)
			if err != nil {
				return nil, err
			}
			record.rmnRemote = &rmn
		}
		if len(feeBytes) != 0 {
			fee, err := core.AddressFromBytes(feeBytes)
			if err != nil {
				return nil, err
			}
			record.feeQuoter = &fee
		}
		result[address] = record
	}
	return result, store.Classify(rows.Err())
}

func (r *Registry) inspectRamp(
	ctx context.Context,
	client core.ChainClient,
	at core.BlockRef,
	address core.Address,
	role Role,
	configuredFamily core.MessageVersion,
) (contractRecord, error) {
	return r.inspectRampWithType(ctx, client, at, address, role, configuredFamily, nil)
}

func (r *Registry) inspectRampWithType(
	ctx context.Context,
	client core.ChainClient,
	at core.BlockRef,
	address core.Address,
	role Role,
	configuredFamily core.MessageVersion,
	typeData []byte,
) (contractRecord, error) {
	record := contractRecord{address: address, role: role}
	data, err := typeData, error(nil)
	if data == nil {
		data, err = client.Call(ctx, address, ccip.TypeAndVersionCall(), at)
	}
	if err != nil && !errors.Is(err, core.ErrCallReverted) {
		if configuredFamily != "" {
			r.warnConfigured(address, "typeAndVersion", err.Error())
		}
		return contractRecord{}, fmt.Errorf("read ramp %s typeAndVersion: %w", address, err)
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
			if errors.Is(staticErr, core.ErrCallReverted) {
				return record, nil
			}
			return contractRecord{}, fmt.Errorf("read ramp %s static config: %w", address, staticErr)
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
		record.feeQuoter, err = r.readFeeQuoter(ctx, client, at, address, record.family)
		if err != nil {
			return contractRecord{}, err
		}
	}
	return record, nil
}

func roleNamedByDecoder(data []byte) (Role, bool) {
	onRamp := ccip.ClassifyTypeAndVersion(data, ccip.RoleOnRamp)
	offRamp := ccip.ClassifyTypeAndVersion(data, ccip.RoleOffRamp)
	onNamesRole := onRamp.Supported || onRamp.Reason == ccip.UnsupportedOlderVersion ||
		onRamp.Type == string(onRamp.Role)
	offNamesRole := offRamp.Supported || offRamp.Reason == ccip.UnsupportedOlderVersion ||
		offRamp.Type == string(offRamp.Role)
	if onNamesRole && !offNamesRole {
		return RoleOnRamp, true
	}
	if offNamesRole && !onNamesRole {
		return RoleOffRamp, true
	}
	return "", false
}

func (r *Registry) inspectConfirmedRamp(
	ctx context.Context,
	client core.ChainClient,
	at core.BlockRef,
	prior contractRecord,
	typeData []byte,
) (contractRecord, error) {
	data, err := typeData, error(nil)
	if data == nil {
		data, err = client.Call(ctx, prior.address, ccip.TypeAndVersionCall(), at)
	}
	if err != nil && !errors.Is(err, core.ErrCallReverted) {
		return contractRecord{}, fmt.Errorf("read ramp %s typeAndVersion: %w", prior.address, err)
	}
	if err != nil {
		r.logger.Warn("ignoring later ramp classification", "chain", r.cfg.ChainName,
			"address", prior.address.Hex(), "reason", "unreadable")
	} else {
		answer := classifyRamp(data, prior.role)
		if !answer.supported || answer.family != prior.family {
			r.logger.Warn("ignoring later ramp classification", "chain", r.cfg.ChainName,
				"address", prior.address.Hex(), "reason", answer.reason)
		}
	}
	staticData, staticErr := client.Call(ctx, prior.address, ccip.GetStaticConfigCall(), at)
	if staticErr != nil && !errors.Is(staticErr, core.ErrCallReverted) {
		return contractRecord{}, fmt.Errorf("read ramp %s static config: %w", prior.address, staticErr)
	}
	if staticErr != nil {
		r.logger.Warn("ignoring later ramp static configuration", "chain", r.cfg.ChainName,
			"address", prior.address.Hex(), "reason", "unreadable")
	} else if static, decodeErr := ccip.DecodeStaticConfigReturn(staticData, prior.family, ccipRole(prior.role)); decodeErr != nil ||
		static.ChainSelector != r.cfg.Selector || prior.rmnRemote == nil || static.RMNRemote != *prior.rmnRemote {
		r.logger.Warn("ignoring later ramp static configuration", "chain", r.cfg.ChainName,
			"address", prior.address.Hex())
	}
	if prior.role == RoleOnRamp {
		prior.feeQuoter, err = r.readFeeQuoter(ctx, client, at, prior.address, prior.family)
		if err != nil {
			return contractRecord{}, err
		}
	}
	return prior, nil
}

func (r *Registry) readFeeQuoter(
	ctx context.Context,
	client core.ChainClient,
	at core.BlockRef,
	ramp core.Address,
	family core.MessageVersion,
) (*core.Address, error) {
	dynamicData, err := client.Call(ctx, ramp, ccip.GetDynamicConfigCall(), at)
	if err != nil {
		if errors.Is(err, core.ErrCallReverted) {
			return emptyFeeQuoter()
		}
		return nil, fmt.Errorf("read ramp %s dynamic config: %w", ramp, err)
	}
	dynamic, err := ccip.DecodeOnRampDynamicConfigReturn(dynamicData, family)
	if err != nil || dynamic.FeeQuoter.IsZero() {
		return emptyFeeQuoter()
	}
	feeData, err := client.Call(ctx, dynamic.FeeQuoter, ccip.TypeAndVersionCall(), at)
	if err != nil {
		if errors.Is(err, core.ErrCallReverted) {
			return emptyFeeQuoter()
		}
		return nil, fmt.Errorf("read FeeQuoter %s typeAndVersion: %w", dynamic.FeeQuoter, err)
	}
	if !ccip.ClassifyFeeQuoterTypeAndVersion(feeData, family).Supported {
		return nil, nil
	}
	return &dynamic.FeeQuoter, nil
}

func emptyFeeQuoter() (*core.Address, error) { return nil, nil }

func (r *Registry) warnConfigured(address core.Address, step, message string) {
	r.logger.Warn("configured contract answer differs from configuration", "chain", r.cfg.ChainName,
		"address", address.Hex(), "step", step, "answer", message)
}

func ccipRole(role Role) ccip.ContractRole {
	if role == RoleOnRamp {
		return ccip.RoleOnRamp
	}
	return ccip.RoleOffRamp
}
