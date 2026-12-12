package registry

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

func (r *Registry) storeDiscovery(
	ctx context.Context,
	lease core.Lease,
	result discoveryResult,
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
		previousTrouble, err := activeUnsupportedAddresses(ctx, tx, r.cfg.ChainID)
		if err != nil {
			return err
		}
		now := r.clock.Now()
		if _, err := tx.Exec(ctx, `
INSERT INTO contracts (
    chain_id, address, role, family, supported, unsupported_reason,
    type_and_version, arm_proxy, origin, first_seen_at, last_seen_at
) VALUES ($1, $2, 'router', NULL, TRUE, NULL, $3, $4, 'discovered', $5, $5)
ON CONFLICT (chain_id, address) DO UPDATE SET
    role = 'router', family = NULL, supported = TRUE, unsupported_reason = NULL,
    type_and_version = EXCLUDED.type_and_version, arm_proxy = EXCLUDED.arm_proxy,
    origin = 'discovered', last_seen_at = EXCLUDED.last_seen_at`,
			r.cfg.ChainID, r.cfg.Router.Bytes(), result.routerType, addressValue(result.armProxy), now); err != nil {
			return store.Classify(err)
		}
		if _, err := tx.Exec(ctx, `UPDATE lane_contracts SET active = FALSE WHERE chain_id = $1 AND active`,
			r.cfg.ChainID); err != nil {
			return store.Classify(err)
		}

		addresses := make([]core.Address, 0, len(result.contracts))
		for address := range result.contracts {
			addresses = append(addresses, address)
		}
		slices.SortFunc(addresses, compareAddress)
		for _, address := range addresses {
			contract := result.contracts[address]
			var classificationFixed bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM lane_contracts lc
    JOIN contracts c ON c.chain_id = lc.chain_id AND c.address = lc.address
    WHERE lc.chain_id = $1 AND lc.address = $2 AND lc.confirmed AND c.supported
)`, r.cfg.ChainID, address.Bytes()).Scan(&classificationFixed); err != nil {
				return store.Classify(err)
			}
			origin := "discovered"
			if contract.originConfigured {
				origin = "configured"
			}
			if _, err := tx.Exec(ctx, `
INSERT INTO contracts (
    chain_id, address, role, family, supported, unsupported_reason,
    type_and_version, rmn_remote, fee_quoter, origin, first_seen_at, last_seen_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11)
ON CONFLICT (chain_id, address) DO UPDATE SET
	role = CASE WHEN $12 THEN contracts.role ELSE EXCLUDED.role END,
	family = CASE WHEN $12 THEN contracts.family ELSE EXCLUDED.family END,
	supported = CASE WHEN $12 THEN contracts.supported ELSE EXCLUDED.supported END,
	unsupported_reason = CASE WHEN $12 THEN contracts.unsupported_reason ELSE EXCLUDED.unsupported_reason END,
	type_and_version = CASE WHEN $12 THEN contracts.type_and_version ELSE EXCLUDED.type_and_version END,
	rmn_remote = CASE WHEN $12 THEN contracts.rmn_remote ELSE EXCLUDED.rmn_remote END,
    fee_quoter = EXCLUDED.fee_quoter, origin = EXCLUDED.origin,
    last_seen_at = EXCLUDED.last_seen_at`,
				r.cfg.ChainID, address.Bytes(), contract.role, nullableVersion(contract.family),
				contract.supported, nullableString(contract.reason), contract.typeAndVersion,
				addressValue(contract.rmnRemote), addressValue(contract.feeQuoter), origin, now,
				classificationFixed); err != nil {
				return store.Classify(err)
			}
		}

		keys := make([]pairKey, 0, len(result.pairs))
		for key := range result.pairs {
			keys = append(keys, key)
		}
		slices.SortFunc(keys, comparePairKey)
		for _, key := range keys {
			pair := result.pairs[key]
			var namedNumber any
			var namedHash any
			if !pair.confirmed {
				namedNumber = pair.named.Number
				namedHash = pair.named.Hash.Bytes()
			}
			if _, err := tx.Exec(ctx, `
INSERT INTO lane_contracts (
    chain_id, role, remote_selector, address, active, confirmed,
    named_block_number, named_block_hash, watched, first_seen_at, last_seen_at
) VALUES ($1, $2, $3::numeric, $4, TRUE, $5, $6, $7, $8, $9, $9)
ON CONFLICT (chain_id, role, remote_selector, address) DO UPDATE SET
    active = TRUE,
    confirmed = lane_contracts.confirmed OR EXCLUDED.confirmed,
    named_block_number = CASE
        WHEN lane_contracts.confirmed OR EXCLUDED.confirmed THEN NULL
		ELSE lane_contracts.named_block_number END,
    named_block_hash = CASE
        WHEN lane_contracts.confirmed OR EXCLUDED.confirmed THEN NULL
		ELSE lane_contracts.named_block_hash END,
    watched = EXCLUDED.watched,
    last_seen_at = EXCLUDED.last_seen_at`,
				r.cfg.ChainID, key.role, key.remote.String(), key.address.Bytes(), pair.confirmed,
				namedNumber, namedHash, pair.watched, now); err != nil {
				return store.Classify(err)
			}
		}

		found := make(map[core.Address]contractRecord, len(result.contracts))
		for address, contract := range result.contracts {
			found[address] = contract
			if !contract.supported && contract.reason != string(ccip.UnsupportedOlderVersion) {
				if err := r.openUnsupported(ctx, tx, contract, now); err != nil {
					return err
				}
			}
		}
		for _, address := range previousTrouble {
			if _, ok := found[address]; !ok {
				if _, err := r.incidents.Resolve(ctx, tx, core.IncidentUnsupportedContract,
					r.unsupportedKey(address), core.ResolutionCleared, now); err != nil {
					return err
				}
				continue
			}
			var storedSupported bool
			if err := tx.QueryRow(ctx, `SELECT supported FROM contracts
WHERE chain_id = $1 AND address = $2`, r.cfg.ChainID, address.Bytes()).Scan(&storedSupported); err != nil {
				return store.Classify(err)
			}
			if !storedSupported {
				continue
			}
			if _, err := r.incidents.Resolve(ctx, tx, core.IncidentUnsupportedContract,
				r.unsupportedKey(address), core.ResolutionCleared, now); err != nil {
				return err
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

// Filter loads the current filter. Its address list is empty until at least
// one supported pair is confirmed.
func (r *Registry) Filter(ctx context.Context) (core.LogFilter, error) {
	addresses, err := filterAddresses(ctx, r.pool, r.cfg.ChainID)
	if err != nil {
		return core.LogFilter{}, err
	}
	return ccip.LogFilter(addresses), nil
}

type queryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func filterAddresses(ctx context.Context, q queryer, chainID core.ChainID) ([]core.Address, error) {
	rows, err := q.Query(ctx, `
SELECT DISTINCT lc.address
FROM lane_contracts lc
JOIN contracts c ON c.chain_id = lc.chain_id AND c.address = lc.address
WHERE lc.chain_id = $1 AND lc.confirmed AND c.supported
ORDER BY lc.address`, chainID)
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	var result []core.Address
	for rows.Next() {
		var value []byte
		if err := rows.Scan(&value); err != nil {
			return nil, store.Classify(err)
		}
		address, err := core.AddressFromBytes(value)
		if err != nil {
			return nil, err
		}
		result = append(result, address)
	}
	if err := rows.Err(); err != nil {
		return nil, store.Classify(err)
	}
	return result, nil
}

func activeUnsupportedAddresses(ctx context.Context, q queryer, chainID core.ChainID) ([]core.Address, error) {
	rows, err := q.Query(ctx, `
SELECT c.address FROM contracts c
WHERE c.chain_id = $1 AND c.role IN ('onramp', 'offramp') AND NOT c.supported
  AND c.unsupported_reason <> 'older_version' AND EXISTS (
    SELECT 1 FROM lane_contracts lc
    WHERE lc.chain_id = c.chain_id AND lc.address = c.address AND lc.active
  )`, chainID)
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()
	var result []core.Address
	for rows.Next() {
		var value []byte
		if err := rows.Scan(&value); err != nil {
			return nil, store.Classify(err)
		}
		address, err := core.AddressFromBytes(value)
		if err != nil {
			return nil, err
		}
		result = append(result, address)
	}
	return result, store.Classify(rows.Err())
}

func (r *Registry) openUnsupported(
	ctx context.Context,
	tx pgx.Tx,
	contract contractRecord,
	at time.Time,
) error {
	_, _, err := r.incidents.Open(ctx, tx, core.Incident{
		Kind: core.IncidentUnsupportedContract, Key: r.unsupportedKey(contract.address),
		Severity:   core.SeverityWarning,
		Title:      "Unsupported CCIP contract",
		Summary:    fmt.Sprintf("%s %s is not followed: %s", contract.role, contract.address, contract.reason),
		Provenance: core.Observed, DataSource: r.cfg.DataSource, ChainID: r.cfg.ChainID,
		Evidence: []core.Evidence{
			{Label: "address", Value: contract.address.Hex()},
			{Label: "role", Value: string(contract.role)},
			{Label: "reason", Value: contract.reason},
		},
		At: at,
	})
	return err
}

func (r *Registry) unsupportedKey(address core.Address) string {
	return fmt.Sprintf("%s:%s", r.cfg.ChainID, address.Hex())
}

func compareAddress(a, b core.Address) int { return slices.Compare(a[:], b[:]) }

func comparePairKey(a, b pairKey) int {
	if a.role < b.role {
		return -1
	}
	if a.role > b.role {
		return 1
	}
	if a.remote < b.remote {
		return -1
	}
	if a.remote > b.remote {
		return 1
	}
	return compareAddress(a.address, b.address)
}

func addressValue(address *core.Address) any {
	if address == nil {
		return nil
	}
	return address.Bytes()
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func nullableVersion(value core.MessageVersion) any {
	if value == "" {
		return nil
	}
	return value
}
