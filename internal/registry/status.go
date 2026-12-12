package registry

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

type statusTarget struct {
	pairRecord
	family    core.MessageVersion
	rmnRemote *core.Address
	feeQuoter *core.Address
}

type statusResult struct {
	key                    pairKey
	enabled                *bool
	feeQuoterEnabled       *bool
	cursed                 *bool
	globallyCursed         *bool
	routerCursed           *bool
	error                  *string
	manualThreshold        *uint32
	manualThresholdAtBlock bool
}

type boolRead struct {
	value  *bool
	reason string
}

// CheckStatus reads the Router's OffRamp list and every gate of active,
// confirmed, watched pairs at one latest block. Individual gate failures are
// stored as unknown answers and do not fail the check.
func (r *Registry) CheckStatus(ctx context.Context, lease core.Lease) (bool, error) {
	r.opMu.Lock()
	defer r.opMu.Unlock()
	changed, err := r.checkStatusLocked(ctx, lease)
	outcome := "ok"
	if err != nil {
		outcome = "error"
		r.logFailure("status read", err)
	}
	r.metrics.statusChecks.WithLabelValues(r.cfg.ChainName, outcome).Inc()
	reason := "no supported confirmed ramp"
	if err != nil {
		reason = "status: " + errorKind(err)
	}
	if statusErr := r.recordUnknownIfEmpty(ctx, lease, reason); statusErr != nil && (err == nil || fatalLoopError(statusErr)) {
		err = statusErr
	}
	return changed, err
}

func (r *Registry) checkStatusLocked(ctx context.Context, lease core.Lease) (bool, error) {
	readAt := r.clock.Now()
	targets, _, err := r.loadStatusTargets(ctx)
	if err != nil {
		return false, err
	}
	client, release, err := r.pinner.Pin(ctx)
	if err != nil {
		results := unknownStatuses(targets, "no_provider")
		if storeErr := r.storeStatuses(ctx, lease, nil, readAt, false, results); storeErr != nil {
			return false, storeErr
		}
		return false, err
	}
	defer release()
	header, err := client.HeaderByTag(ctx, core.TagLatest)
	if err != nil {
		results := unknownStatuses(targets, statusCallReason(err))
		if storeErr := r.storeStatuses(ctx, lease, nil, readAt, false, results); storeErr != nil {
			return false, storeErr
		}
		return false, err
	}
	at := header.Ref()
	var operationErr error
	var offRamps []ccip.OffRampRef
	offData, listErr := client.Call(ctx, r.cfg.Router, ccip.GetOffRampsCall(), at)
	if listErr != nil {
		operationErr = fmt.Errorf("read Router OffRamps during status: %w", listErr)
	} else if offRamps, listErr = ccip.DecodeGetOffRampsReturn(offData); listErr != nil {
		operationErr = core.E(core.KindInconsistent, "registry.status", listErr)
	} else {
		offRamps = slices.DeleteFunc(offRamps, func(ramp ccip.OffRampRef) bool {
			return ramp.Address.IsZero()
		})
	}

	missing := false
	if operationErr == nil {
		missing, err = r.missingOffRamps(ctx, offRamps)
		if err != nil {
			operationErr = err
		}
	}
	discoveryChanged := false
	if operationErr == nil && missing {
		discoveryChanged, err = r.discoverLocked(ctx, lease)
		if err != nil {
			operationErr = err
		}
	}
	allKnown := false
	if operationErr == nil {
		allKnown, err = r.allOffRampsKnown(ctx, offRamps)
		if err != nil {
			operationErr = err
		}
	}
	var armProxy *core.Address
	targets, armProxy, err = r.loadStatusTargets(ctx)
	if err != nil {
		return discoveryChanged, err
	}
	results := r.readStatuses(ctx, client, at, targets, armProxy)
	if err := r.storeStatuses(ctx, lease, &header, readAt, allKnown, results); err != nil {
		return discoveryChanged, err
	}
	return discoveryChanged, operationErr
}

func unknownStatuses(targets []statusTarget, reason string) []statusResult {
	results := make([]statusResult, 0, len(targets))
	for _, target := range targets {
		failures := []string{"enabled: " + reason, "cursed: " + reason,
			"globally_cursed: " + reason, "router_cursed: " + reason}
		if target.role == RoleOnRamp {
			failures = append(failures, "fee_quoter_enabled: "+reason)
		}
		results = append(results, statusResult{key: target.pairKey, error: joinStatusErrors(failures)})
	}
	return results
}

func (r *Registry) missingOffRamps(ctx context.Context, ramps []ccip.OffRampRef) (bool, error) {
	for _, ramp := range ramps {
		var exists bool
		err := r.pool.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM lane_contracts
    WHERE chain_id = $1 AND role = 'offramp' AND remote_selector = $2::numeric AND address = $3
)`, r.cfg.ChainID, ramp.SourceSelector.String(), ramp.Address.Bytes()).Scan(&exists)
		if err != nil {
			return false, store.Classify(err)
		}
		if !exists {
			return true, nil
		}
	}
	return false, nil
}

func (r *Registry) allOffRampsKnown(ctx context.Context, ramps []ccip.OffRampRef) (bool, error) {
	missing, err := r.missingOffRamps(ctx, ramps)
	return !missing, err
}

func (r *Registry) loadStatusTargets(ctx context.Context) ([]statusTarget, *core.Address, error) {
	var armBytes []byte
	err := r.pool.QueryRow(ctx, `SELECT arm_proxy FROM contracts WHERE chain_id = $1 AND address = $2`,
		r.cfg.ChainID, r.cfg.Router.Bytes()).Scan(&armBytes)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, store.Classify(err)
	}
	var armProxy *core.Address
	if len(armBytes) != 0 {
		address, decodeErr := core.AddressFromBytes(armBytes)
		if decodeErr != nil {
			return nil, nil, decodeErr
		}
		armProxy = &address
	}
	rows, err := r.pool.Query(ctx, `
SELECT lc.role, lc.remote_selector::text, lc.address, c.family, c.rmn_remote, c.fee_quoter
FROM lane_contracts lc
JOIN contracts c ON c.chain_id = lc.chain_id AND c.address = lc.address
WHERE lc.chain_id = $1 AND lc.active AND lc.confirmed AND lc.watched AND c.supported
ORDER BY lc.role, lc.remote_selector, lc.address`, r.cfg.ChainID)
	if err != nil {
		return nil, nil, store.Classify(err)
	}
	defer rows.Close()
	var targets []statusTarget
	for rows.Next() {
		var role Role
		var remoteText, familyText string
		var addressBytes, rmnBytes, feeBytes []byte
		if err := rows.Scan(&role, &remoteText, &addressBytes, &familyText, &rmnBytes, &feeBytes); err != nil {
			return nil, nil, store.Classify(err)
		}
		remote, err := core.ParseChainSelector(remoteText)
		if err != nil {
			return nil, nil, err
		}
		address, err := core.AddressFromBytes(addressBytes)
		if err != nil {
			return nil, nil, err
		}
		target := statusTarget{
			pairRecord: pairRecord{pairKey: pairKey{role: role, remote: remote, address: address}},
			family:     core.MessageVersion(familyText),
		}
		if len(rmnBytes) != 0 {
			rmn, decodeErr := core.AddressFromBytes(rmnBytes)
			if decodeErr != nil {
				return nil, nil, decodeErr
			}
			target.rmnRemote = &rmn
		}
		if len(feeBytes) != 0 {
			fee, decodeErr := core.AddressFromBytes(feeBytes)
			if decodeErr != nil {
				return nil, nil, decodeErr
			}
			target.feeQuoter = &fee
		}
		targets = append(targets, target)
	}
	return targets, armProxy, store.Classify(rows.Err())
}

func (r *Registry) readStatuses(
	ctx context.Context,
	client core.ChainClient,
	at core.BlockRef,
	targets []statusTarget,
	armProxy *core.Address,
) []statusResult {
	globalCache := make(map[core.Address]boolRead)
	routerGlobal := boolRead{reason: "router_arm_proxy_not_known"}
	if armProxy != nil {
		routerGlobal = readBool(ctx, client, *armProxy, ccip.IsCursedGlobalCall(), at, ccip.DecodeIsCursedReturn)
	}
	results := make([]statusResult, 0, len(targets))
	for _, target := range targets {
		result := statusResult{key: target.pairKey}
		var failures []string
		if target.role == RoleOnRamp {
			answer := readBool(ctx, client, target.address, ccip.GetDestChainConfigCall(target.remote), at,
				func(data []byte) (bool, error) {
					router, err := ccip.DecodeOnRampDestChainConfigReturn(data, target.family)
					return !router.IsZero(), err
				})
			result.enabled = answer.value
			appendFailure(&failures, "enabled", answer)
			if target.feeQuoter == nil {
				failures = append(failures, "fee_quoter_enabled: fee_quoter_not_known")
			} else {
				fee := readBool(ctx, client, *target.feeQuoter,
					ccip.FeeQuoterGetDestChainConfigCall(target.remote), at,
					ccip.DecodeFeeQuoterDestChainConfigReturn)
				result.feeQuoterEnabled = fee.value
				appendFailure(&failures, "fee_quoter_enabled", fee)
			}
		} else {
			answer := readBool(ctx, client, target.address, ccip.GetSourceChainConfigCall(target.remote), at,
				func(data []byte) (bool, error) {
					config, err := ccip.DecodeOffRampSourceChainConfigReturn(data, target.family)
					if err != nil {
						return false, err
					}
					enabled := config.Enabled
					if target.family == core.Version20 {
						enabled = enabled && len(config.OnRamps) != 0
					}
					return enabled, nil
				})
			result.enabled = answer.value
			appendFailure(&failures, "enabled", answer)
			if target.family == core.Version16 {
				data, callErr := client.Call(ctx, target.address, ccip.GetDynamicConfigCall(), at)
				if callErr != nil {
					failures = append(failures, "manual_execution_threshold: "+statusCallReason(callErr))
				} else if dynamic, decodeErr := ccip.DecodeOffRampDynamicConfig16Return(data); decodeErr != nil {
					failures = append(failures, "manual_execution_threshold: decode_error")
				} else {
					result.manualThreshold = &dynamic.PermissionLessExecutionThresholdSeconds
					result.manualThresholdAtBlock = true
				}
			}
		}

		if target.rmnRemote == nil {
			failures = append(failures, "cursed: rmn_remote_not_known", "globally_cursed: rmn_remote_not_known")
		} else {
			curse := readBool(ctx, client, *target.rmnRemote,
				ccip.IsCursedSubjectCall(target.remote), at, ccip.DecodeIsCursedReturn)
			result.cursed = curse.value
			appendFailure(&failures, "cursed", curse)
			global, ok := globalCache[*target.rmnRemote]
			if !ok {
				global = readBool(ctx, client, *target.rmnRemote,
					ccip.IsCursedGlobalCall(), at, ccip.DecodeIsCursedReturn)
				globalCache[*target.rmnRemote] = global
			}
			result.globallyCursed = global.value
			appendFailure(&failures, "globally_cursed", global)
		}
		result.routerCursed = routerGlobal.value
		appendFailure(&failures, "router_cursed", routerGlobal)
		result.error = joinStatusErrors(failures)
		results = append(results, result)
	}
	return results
}

func readBool(
	ctx context.Context,
	client core.ChainClient,
	address core.Address,
	data []byte,
	at core.BlockRef,
	decode func([]byte) (bool, error),
) boolRead {
	answer, err := client.Call(ctx, address, data, at)
	if err != nil {
		return boolRead{reason: statusCallReason(err)}
	}
	value, err := decode(answer)
	if err != nil {
		return boolRead{reason: "decode_error"}
	}
	return boolRead{value: &value}
}

func appendFailure(failures *[]string, gate string, answer boolRead) {
	if answer.value == nil {
		*failures = append(*failures, gate+": "+answer.reason)
	}
}

func (r *Registry) storeStatuses(
	ctx context.Context,
	lease core.Lease,
	header *core.Header,
	readAt time.Time,
	allRampsKnown bool,
	results []statusResult,
) error {
	return store.InTx(ctx, r.pool, func(tx pgx.Tx) error {
		if err := r.leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		checkedAt := r.clock.Now()
		if allRampsKnown && header != nil {
			if _, err := tx.Exec(ctx, `
UPDATE contracts SET ramps_read_block_number = $3, ramps_read_block_time = $4, ramps_read_at = $5
WHERE chain_id = $1 AND address = $2 AND role = 'router'`,
				r.cfg.ChainID, r.cfg.Router.Bytes(), header.Number, header.Time, readAt); err != nil {
				return store.Classify(err)
			}
		}
		slices.SortFunc(results, func(a, b statusResult) int { return comparePairKey(a.key, b.key) })
		var statusBlock any
		if header != nil {
			statusBlock = header.Number
		}
		for _, result := range results {
			if _, err := tx.Exec(ctx, `
UPDATE lane_contracts SET
    enabled = $5, fee_quoter_enabled = $6, cursed = $7,
    globally_cursed = $8, router_cursed = $9,
    status_block_number = $10, status_checked_at = $11, status_error = $12
WHERE chain_id = $1 AND role = $2 AND remote_selector = $3::numeric AND address = $4
  AND active AND confirmed AND watched`,
				r.cfg.ChainID, result.key.role, result.key.remote.String(), result.key.address.Bytes(),
				result.enabled, result.feeQuoterEnabled, result.cursed, result.globallyCursed,
				result.routerCursed, statusBlock, checkedAt, result.error); err != nil {
				return store.Classify(err)
			}
			if result.manualThresholdAtBlock && header != nil {
				if _, err := tx.Exec(ctx, `
UPDATE contracts SET manual_execution_threshold_seconds = $3,
    manual_execution_threshold_block = $4
WHERE chain_id = $1 AND address = $2 AND role = 'offramp'`,
					r.cfg.ChainID, result.key.address.Bytes(), *result.manualThreshold, header.Number); err != nil {
					return store.Classify(err)
				}
			}
		}
		return nil
	})
}
