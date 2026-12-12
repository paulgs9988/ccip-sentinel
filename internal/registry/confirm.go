package registry

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

type confirmationPlan struct {
	confirmed      map[pairKey]contractRecord
	byOwnBlock     map[pairKey]struct{}
	reanchored     map[pairKey]reanchoredPair
	deleted        map[pairKey]struct{}
	rediscovery    *discoveryResult
	rediscoveryErr error
}

type reanchoredPair struct {
	block    core.BlockRef
	contract contractRecord
}

// Confirm confirms or removes unconfirmed Router pairs using the two paths in
// section 21.1. State unavailable at the final block is not an error.
func (r *Registry) Confirm(ctx context.Context, lease core.Lease) (bool, error) {
	r.opMu.Lock()
	defer r.opMu.Unlock()
	pairs, err := r.loadUnconfirmed(ctx)
	if err != nil || len(pairs) == 0 {
		return false, err
	}
	client, release, err := r.pinner.Pin(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	observation, err := r.view.Observe(ctx, client)
	if err != nil {
		return false, err
	}
	plan, err := r.planConfirmation(ctx, client, observation.Finalized, pairs)
	if err != nil {
		return false, err
	}
	changed := false
	var rediscoveryErr error
	if plan.rediscovery != nil {
		discoveryChanged, storeErr := r.storeDiscovery(ctx, lease, *plan.rediscovery)
		outcome := "ok"
		if storeErr != nil {
			outcome = "error"
		}
		r.metrics.discoveries.WithLabelValues(r.cfg.ChainName, outcome).Inc()
		if storeErr != nil {
			return false, storeErr
		}
		changed = discoveryChanged
		if discoveryChanged {
			r.signalFilterChange()
		}
	}
	if plan.rediscoveryErr != nil {
		rediscoveryErr = plan.rediscoveryErr
		r.metrics.discoveries.WithLabelValues(r.cfg.ChainName, "error").Inc()
		r.logFailure("discovery", rediscoveryErr)
	}
	confirmationChanged, err := r.storeConfirmation(ctx, lease, plan)
	changed = changed || confirmationChanged
	if changed && err == nil {
		r.signalFilterChange()
	}
	if err != nil {
		return changed, err
	}
	if statusErr := r.recordUnknownIfEmpty(ctx, lease); statusErr != nil {
		return changed, statusErr
	}
	return changed, rediscoveryErr
}

func (r *Registry) loadUnconfirmed(ctx context.Context) ([]pairRecord, error) {
	rows, err := r.pool.Query(ctx, `
SELECT role, remote_selector::text, address, named_block_number, named_block_hash, active, watched
FROM lane_contracts
WHERE chain_id = $1 AND NOT confirmed
ORDER BY role, remote_selector, address`, r.cfg.ChainID)
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	var result []pairRecord
	for rows.Next() {
		var role Role
		var remoteText string
		var addressBytes, hashBytes []byte
		var number uint64
		var active, watched bool
		if err := rows.Scan(&role, &remoteText, &addressBytes, &number, &hashBytes, &active, &watched); err != nil {
			return nil, store.Classify(err)
		}
		remote, err := core.ParseChainSelector(remoteText)
		if err != nil {
			return nil, err
		}
		address, err := core.AddressFromBytes(addressBytes)
		if err != nil {
			return nil, err
		}
		hash, err := core.HashFromBytes(hashBytes)
		if err != nil {
			return nil, err
		}
		result = append(result, pairRecord{
			pairKey: pairKey{role: role, remote: remote, address: address}, active: active,
			watched: watched, named: core.BlockRef{Number: number, Hash: hash},
		})
	}
	return result, store.Classify(rows.Err())
}

func (r *Registry) planConfirmation(
	ctx context.Context,
	client core.ChainClient,
	final core.Header,
	pairs []pairRecord,
) (confirmationPlan, error) {
	plan := confirmationPlan{
		confirmed:  make(map[pairKey]contractRecord),
		byOwnBlock: make(map[pairKey]struct{}), reanchored: make(map[pairKey]reanchoredPair),
		deleted: make(map[pairKey]struct{}),
	}
	finalFound, err := r.pairsAtFinal(ctx, client, final.Ref(), pairs)
	if err != nil {
		return confirmationPlan{}, err
	}
	classified := make(map[core.Address]contractRecord)
	for key := range finalFound {
		contract, ok := classified[key.address]
		if !ok {
			contract, err = r.inspectRamp(ctx, client, final.Ref(), key.address, key.role, "")
			if err != nil {
				if stateUnavailable(err) {
					continue
				}
				return confirmationPlan{}, err
			}
			classified[key.address] = contract
		}
		plan.confirmed[key] = contract
	}

	var replaced []pairKey
	for _, pair := range pairs {
		if _, ok := plan.confirmed[pair.pairKey]; ok || pair.named.Number > final.Number {
			continue
		}
		header, err := client.HeaderByNumber(ctx, pair.named.Number)
		if err != nil {
			if stateUnavailable(err) {
				continue
			}
			return confirmationPlan{}, err
		}
		if header.Hash == pair.named.Hash {
			plan.byOwnBlock[pair.pairKey] = struct{}{}
		} else {
			replaced = append(replaced, pair.pairKey)
		}
	}
	if len(replaced) != 0 {
		latest, err := r.readDiscovery(ctx)
		if err != nil {
			plan.rediscoveryErr = err
			return plan, nil //nolint:nilerr // prior confirmations remain writable when refresh fails
		}
		plan.rediscovery = &latest
		for _, key := range replaced {
			if _, found := latest.pairs[key]; found {
				plan.reanchored[key] = reanchoredPair{
					block: latest.block.Ref(), contract: latest.contracts[key.address],
				}
				continue
			}
			plan.deleted[key] = struct{}{}
		}
	}
	return plan, nil
}

func (r *Registry) pairsAtFinal(
	ctx context.Context,
	client core.ChainClient,
	at core.BlockRef,
	want []pairRecord,
) (map[pairKey]struct{}, error) {
	result := make(map[pairKey]struct{})
	hasOff := false
	onSelectors := make(map[core.ChainSelector]struct{})
	for _, pair := range want {
		if pair.role == RoleOffRamp {
			hasOff = true
		} else {
			onSelectors[pair.remote] = struct{}{}
		}
	}
	if hasOff {
		data, err := client.Call(ctx, r.cfg.Router, ccip.GetOffRampsCall(), at)
		if err != nil {
			if !stateUnavailable(err) {
				return nil, fmt.Errorf("read final Router OffRamps: %w", err)
			}
		} else {
			offRamps, decodeErr := ccip.DecodeGetOffRampsReturn(data)
			if decodeErr != nil {
				return nil, core.E(core.KindInconsistent, "registry.confirm", decodeErr)
			}
			for _, offRamp := range offRamps {
				key := pairKey{role: RoleOffRamp, remote: offRamp.SourceSelector, address: offRamp.Address}
				if containsPair(want, key) {
					result[key] = struct{}{}
				}
			}
		}
	}
	selectors := make([]core.ChainSelector, 0, len(onSelectors))
	for selector := range onSelectors {
		selectors = append(selectors, selector)
	}
	slices.Sort(selectors)
	for _, selector := range selectors {
		data, err := client.Call(ctx, r.cfg.Router, ccip.GetOnRampCall(selector), at)
		if err != nil {
			if stateUnavailable(err) {
				continue
			}
			return nil, fmt.Errorf("read final Router OnRamp: %w", err)
		}
		address, decodeErr := ccip.DecodeGetOnRampReturn(data)
		if decodeErr != nil {
			return nil, core.E(core.KindInconsistent, "registry.confirm", decodeErr)
		}
		key := pairKey{role: RoleOnRamp, remote: selector, address: address}
		if !address.IsZero() && containsPair(want, key) {
			result[key] = struct{}{}
		}
	}
	return result, nil
}

func containsPair(pairs []pairRecord, key pairKey) bool {
	return slices.ContainsFunc(pairs, func(pair pairRecord) bool { return pair.pairKey == key })
}

func stateUnavailable(err error) bool {
	kind := core.KindOf(err)
	return kind == core.KindNotFound || kind == core.KindUnsupported
}

func (r *Registry) storeConfirmation(
	ctx context.Context,
	lease core.Lease,
	plan confirmationPlan,
) (bool, error) {
	var changed bool
	err := store.InTx(ctx, r.pool, func(tx pgx.Tx) error {
		if err := r.leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		before, err := filterAddresses(ctx, tx, r.cfg.ChainID)
		if err != nil {
			return err
		}
		now := r.clock.Now()
		keys := make([]pairKey, 0, len(plan.confirmed))
		for key := range plan.confirmed {
			keys = append(keys, key)
		}
		slices.SortFunc(keys, comparePairKey)
		for _, key := range keys {
			contract := plan.confirmed[key]
			var classificationFixed bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM lane_contracts lc
    JOIN contracts c ON c.chain_id = lc.chain_id AND c.address = lc.address
    WHERE lc.chain_id = $1 AND lc.address = $2 AND lc.confirmed AND c.supported
)`, r.cfg.ChainID, key.address.Bytes()).Scan(&classificationFixed); err != nil {
				return store.Classify(err)
			}
			var hadIncidentClassification bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM contracts WHERE chain_id = $1 AND address = $2 AND NOT supported
      AND unsupported_reason <> 'older_version'
)`, r.cfg.ChainID, key.address.Bytes()).Scan(&hadIncidentClassification); err != nil {
				return store.Classify(err)
			}
			if _, err := tx.Exec(ctx, `
UPDATE contracts SET
    family = CASE WHEN $9 THEN family ELSE $3 END,
    supported = CASE WHEN $9 THEN supported ELSE $4 END,
    unsupported_reason = CASE WHEN $9 THEN unsupported_reason ELSE $5 END,
    type_and_version = CASE WHEN $9 THEN type_and_version ELSE $6 END,
    rmn_remote = CASE WHEN $9 THEN rmn_remote ELSE $7 END,
    fee_quoter = $8
WHERE chain_id = $1 AND address = $2`,
				r.cfg.ChainID, key.address.Bytes(), nullableVersion(contract.family), contract.supported,
				nullableString(contract.reason), contract.typeAndVersion,
				addressValue(contract.rmnRemote), addressValue(contract.feeQuoter), classificationFixed); err != nil {
				return store.Classify(err)
			}
			if _, err := tx.Exec(ctx, `
UPDATE lane_contracts SET confirmed = TRUE, named_block_number = NULL, named_block_hash = NULL
WHERE chain_id = $1 AND role = $2 AND remote_selector = $3::numeric AND address = $4 AND NOT confirmed`,
				r.cfg.ChainID, key.role, key.remote.String(), key.address.Bytes()); err != nil {
				return store.Classify(err)
			}
			if !classificationFixed && !contract.supported && contract.reason != string(ccip.UnsupportedOlderVersion) {
				if err := r.openUnsupported(ctx, tx, contract, now); err != nil {
					return err
				}
			} else if !classificationFixed && contract.supported && hadIncidentClassification {
				if _, err := r.incidents.Resolve(ctx, tx, core.IncidentUnsupportedContract,
					r.unsupportedKey(key.address), core.ResolutionCleared, now); err != nil {
					return err
				}
			}
		}
		for key := range plan.byOwnBlock {
			if _, err := tx.Exec(ctx, `
UPDATE lane_contracts SET confirmed = TRUE, named_block_number = NULL, named_block_hash = NULL
WHERE chain_id = $1 AND role = $2 AND remote_selector = $3::numeric AND address = $4 AND NOT confirmed`,
				r.cfg.ChainID, key.role, key.remote.String(), key.address.Bytes()); err != nil {
				return store.Classify(err)
			}
		}
		for key, reanchored := range plan.reanchored {
			contract := reanchored.contract
			var classificationFixed bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM lane_contracts lc
    JOIN contracts c ON c.chain_id = lc.chain_id AND c.address = lc.address
    WHERE lc.chain_id = $1 AND lc.address = $2 AND lc.confirmed AND c.supported
)`, r.cfg.ChainID, key.address.Bytes()).Scan(&classificationFixed); err != nil {
				return store.Classify(err)
			}
			if _, err := tx.Exec(ctx, `
UPDATE contracts SET
    family = CASE WHEN $9 THEN family ELSE $3 END,
    supported = CASE WHEN $9 THEN supported ELSE $4 END,
    unsupported_reason = CASE WHEN $9 THEN unsupported_reason ELSE $5 END,
    type_and_version = CASE WHEN $9 THEN type_and_version ELSE $6 END,
    rmn_remote = CASE WHEN $9 THEN rmn_remote ELSE $7 END,
    fee_quoter = $8
WHERE chain_id = $1 AND address = $2`,
				r.cfg.ChainID, key.address.Bytes(), nullableVersion(contract.family), contract.supported,
				nullableString(contract.reason), contract.typeAndVersion,
				addressValue(contract.rmnRemote), addressValue(contract.feeQuoter), classificationFixed); err != nil {
				return store.Classify(err)
			}
			if _, err := tx.Exec(ctx, `
UPDATE lane_contracts SET named_block_number = $5, named_block_hash = $6
WHERE chain_id = $1 AND role = $2 AND remote_selector = $3::numeric AND address = $4 AND NOT confirmed`,
				r.cfg.ChainID, key.role, key.remote.String(), key.address.Bytes(),
				reanchored.block.Number, reanchored.block.Hash.Bytes()); err != nil {
				return store.Classify(err)
			}
		}
		for key := range plan.deleted {
			if _, err := tx.Exec(ctx, `
DELETE FROM lane_contracts
WHERE chain_id = $1 AND role = $2 AND remote_selector = $3::numeric AND address = $4 AND NOT confirmed`,
				r.cfg.ChainID, key.role, key.remote.String(), key.address.Bytes()); err != nil {
				return store.Classify(err)
			}
			var stillFound bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM lane_contracts WHERE chain_id = $1 AND address = $2 AND active
)`, r.cfg.ChainID, key.address.Bytes()).Scan(&stillFound); err != nil {
				return store.Classify(err)
			}
			if !stillFound {
				if _, err := r.incidents.Resolve(ctx, tx, core.IncidentUnsupportedContract,
					r.unsupportedKey(key.address), core.ResolutionCleared, now); err != nil {
					return err
				}
			}
		}
		after, err := filterAddresses(ctx, tx, r.cfg.ChainID)
		if err != nil {
			return err
		}
		changed = !slices.Equal(before, after)
		return nil
	})
	return changed, err
}
