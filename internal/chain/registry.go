package chain

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// NetworkType says whether a configured chain is a public mainnet, public
// testnet, or local development network.
type NetworkType string

const (
	NetworkMainnet NetworkType = "mainnet"
	NetworkTestnet NetworkType = "testnet"
	NetworkLocal   NetworkType = "local"
)

// ConfiguredChain is the part of one configured chain owned by the chains
// table. Configuration parsing remains outside this package.
type ConfiguredChain struct {
	ChainID     core.ChainID
	Selector    core.ChainSelector
	Name        string
	DisplayName string
	NetworkType NetworkType
	DataSource  core.DataSource
	Finality    core.FinalityPolicy
}

// ChainChangeKind describes what SyncConfiguredChains did to one chain row.
type ChainChangeKind string

const (
	ChainInserted  ChainChangeKind = "inserted"
	ChainUpdated   ChainChangeKind = "updated"
	ChainEnabled   ChainChangeKind = "enabled"
	ChainDisabled  ChainChangeKind = "disabled"
	ChainUnchanged ChainChangeKind = "unchanged"
)

// ChainChange is one deterministic, chain-id-ordered result of synchronizing
// configuration. Fields names the columns changed; it is empty for unchanged
// rows and contains every supplied column for an insert.
type ChainChange struct {
	ChainID core.ChainID
	Name    string
	Kind    ChainChangeKind
	Fields  []string
}

// SyncConfiguredChains makes the chains table match configuration in the
// caller's transaction. Under READ COMMITTED it must be the first operation
// in that transaction: calls take a transaction-scoped advisory lock and therefore
// wait for an earlier call to commit or roll back. This serialization makes
// two processes starting with the same configuration both succeed; the first
// changes rows and the second reports them unchanged. REPEATABLE READ and
// SERIALIZABLE are not supported because a snapshot established before the
// lock is granted can be stale after the wait.
//
// The operation never deletes a chain or changes chain_id. Inserts, disabling,
// enabling, and updates of display name, network type, data source, or finality
// policy do not wait for a transaction merely holding a key-share lock on a
// chain row, as every insert referencing a chain does. Changes to name,
// selector, or finality policy require acceptChanges. Accepted name and
// selector updates do wait for key-share holders: each has a non-partial unique
// index and PostgreSQL treats both as keys that a foreign key could reference.
// The caller must stop other processes before accepting either key change, as
// required by docs/spec/ARCHITECTURE.md section 7.3. Any update can also wait
// for a transaction updating the same row. The caller must commit or roll back
// before another SyncConfiguredChains call can pass its advisory lock.
func SyncConfiguredChains(
	ctx context.Context,
	tx pgx.Tx,
	configured []ConfiguredChain,
	acceptChanges bool,
	at time.Time,
) ([]ChainChange, error) {
	if tx == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.registry.sync", "nil transaction")
	}
	if err := validateConfiguredChains(configured); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('ccip-sentinel:chain-registry'))`); err != nil {
		return nil, classifyStoreError(err)
	}

	stored, err := readStoredChains(ctx, tx)
	if err != nil {
		return nil, err
	}
	byID := make(map[core.ChainID]ConfiguredChain, len(configured))
	for _, chain := range configured {
		byID[chain.ChainID] = chain
	}
	if err := validateKeyExchanges(stored, byID); err != nil {
		return nil, err
	}

	var policyErrors []string
	for _, row := range stored {
		chain, named := byID[row.ChainID]
		if !named {
			continue
		}
		if differences := immutableDifferences(row, chain); len(differences) > 0 && !acceptChanges {
			policyErrors = append(policyErrors, fmt.Sprintf("chain %q (id %s): %s",
				chain.Name, chain.ChainID, strings.Join(differences, ", ")))
		}
	}
	if len(policyErrors) > 0 {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.registry.sync", "%s", strings.Join(policyErrors, "; "))
	}
	if err := validateFinalRegistry(stored, byID); err != nil {
		return nil, err
	}

	storedByID := make(map[core.ChainID]storedChain, len(stored))
	ids := make([]core.ChainID, 0, len(stored)+len(configured))
	for _, row := range stored {
		storedByID[row.ChainID] = row
		ids = append(ids, row.ChainID)
	}
	for _, chain := range configured {
		if _, exists := storedByID[chain.ChainID]; !exists {
			ids = append(ids, chain.ChainID)
		}
	}
	slices.Sort(ids)

	changes := make([]ChainChange, 0, len(ids))
	for _, id := range ids {
		row, exists := storedByID[id]
		chain, named := byID[id]
		switch {
		case !exists:
			if err := insertConfiguredChain(ctx, tx, chain, at); err != nil {
				return nil, err
			}
			changes = append(changes, ChainChange{ChainID: id, Name: chain.Name, Kind: ChainInserted,
				Fields: []string{"selector", "name", "display_name", "network_type", "data_source", "finality_mode", "finality_depth", "finality_tag_offset", "safe_tag", "enabled"}})
		case !named:
			if !row.Enabled {
				changes = append(changes, ChainChange{ChainID: id, Name: row.Name, Kind: ChainUnchanged})
				continue
			}
			if _, err := tx.Exec(ctx, `UPDATE chains SET enabled=FALSE, updated_at=$2 WHERE chain_id=$1`, id, at); err != nil {
				return nil, classifyStoreError(err)
			}
			changes = append(changes, ChainChange{ChainID: id, Name: row.Name, Kind: ChainDisabled, Fields: []string{"enabled"}})
		default:
			fields := changedFields(row, chain)
			if !row.Enabled {
				fields = append(fields, "enabled")
			}
			if len(fields) == 0 {
				changes = append(changes, ChainChange{ChainID: id, Name: chain.Name, Kind: ChainUnchanged})
				continue
			}
			keyChanged := row.Selector != chain.Selector || row.Name != chain.Name
			if err := updateConfiguredChain(ctx, tx, chain, keyChanged, at); err != nil {
				return nil, err
			}
			kind := ChainUpdated
			if !row.Enabled {
				kind = ChainEnabled
			}
			changes = append(changes, ChainChange{ChainID: id, Name: chain.Name, Kind: kind, Fields: fields})
		}
	}
	return changes, nil
}

type storedChain struct {
	ConfiguredChain
	Enabled bool
}

func readStoredChains(ctx context.Context, tx pgx.Tx) ([]storedChain, error) {
	rows, err := tx.Query(ctx, `SELECT chain_id, selector::text, name, display_name, network_type, data_source,
finality_mode, finality_depth, finality_tag_offset, safe_tag, enabled
FROM chains ORDER BY chain_id`)
	if err != nil {
		return nil, classifyStoreError(err)
	}
	defer rows.Close()

	var result []storedChain
	for rows.Next() {
		var row storedChain
		var selector string
		var networkType string
		var dataSource string
		var mode string
		var depth, offset int64
		if err := rows.Scan(&row.ChainID, &selector, &row.Name, &row.DisplayName, &networkType, &dataSource,
			&mode, &depth, &offset, &row.Finality.SafeTag, &row.Enabled); err != nil {
			return nil, classifyStoreError(err)
		}
		parsed, err := core.ParseChainSelector(selector)
		if err != nil {
			return nil, corruptStore("chain.registry.read", err)
		}
		row.Selector = parsed
		row.NetworkType = NetworkType(networkType)
		row.DataSource = core.DataSource(dataSource)
		row.Finality.Mode = core.FinalityMode(mode)
		row.Finality.Depth = uint64(depth)      // #nosec G115 -- the schema requires a non-negative BIGINT.
		row.Finality.TagOffset = uint64(offset) // #nosec G115 -- the schema requires a non-negative BIGINT.
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, classifyStoreError(err)
	}
	return result, nil
}

func validateConfiguredChains(configured []ConfiguredChain) error {
	var problems []string
	ids := make(map[core.ChainID]int, len(configured))
	selectors := make(map[core.ChainSelector]int, len(configured))
	names := make(map[string]int, len(configured))
	for i, chain := range configured {
		path := fmt.Sprintf("chains[%d]", i)
		if chain.ChainID == 0 || uint64(chain.ChainID) > math.MaxInt64 {
			problems = append(problems, path+".chain_id must be between 1 and 9223372036854775807")
		}
		if chain.Selector == 0 {
			problems = append(problems, path+".selector must be positive")
		}
		if previous, ok := ids[chain.ChainID]; ok {
			problems = append(problems, fmt.Sprintf("%s.chain_id duplicates chains[%d].chain_id", path, previous))
		} else {
			ids[chain.ChainID] = i
		}
		if previous, ok := selectors[chain.Selector]; ok {
			problems = append(problems, fmt.Sprintf("%s.selector duplicates chains[%d].selector", path, previous))
		} else {
			selectors[chain.Selector] = i
		}
		if previous, ok := names[chain.Name]; ok {
			problems = append(problems, fmt.Sprintf("%s.name duplicates chains[%d].name", path, previous))
		} else {
			names[chain.Name] = i
		}
		switch chain.NetworkType {
		case NetworkMainnet, NetworkTestnet:
			if chain.DataSource != core.DataLive {
				problems = append(problems, path+".data_source must be live for a public network")
			}
		case NetworkLocal:
			if chain.DataSource != core.DataSimulated {
				problems = append(problems, path+".data_source must be simulated for a local network")
			}
		default:
			problems = append(problems, path+".network_type must be mainnet, testnet, or local")
		}
		if chain.DataSource != core.DataLive && chain.DataSource != core.DataSimulated {
			problems = append(problems, path+".data_source must be live or simulated")
		}
		if err := validateFinalityPolicy(chain.Finality); err != nil {
			problems = append(problems, path+".finality: "+err.Error())
		}
		if chain.Finality.Depth > math.MaxInt64 {
			problems = append(problems, path+".finality.depth exceeds BIGINT")
		}
		if chain.Finality.TagOffset > math.MaxInt64 {
			problems = append(problems, path+".finality.tag_offset exceeds BIGINT")
		}
	}
	if len(problems) > 0 {
		return core.Errorf(core.KindInvalidRequest, "chain.registry.sync", "%s", strings.Join(problems, "; "))
	}
	return nil
}

func validateFinalRegistry(stored []storedChain, configured map[core.ChainID]ConfiguredChain) error {
	selectors := make(map[core.ChainSelector]core.ChainID, len(stored)+len(configured))
	names := make(map[string]core.ChainID, len(stored)+len(configured))
	var problems []string
	seen := make(map[core.ChainID]struct{}, len(stored))
	add := func(chain ConfiguredChain) {
		if id, exists := selectors[chain.Selector]; exists && id != chain.ChainID {
			problems = append(problems, fmt.Sprintf("chain %q (id %s) selector %s is already stored for chain %s",
				chain.Name, chain.ChainID, chain.Selector, id))
		} else {
			selectors[chain.Selector] = chain.ChainID
		}
		if id, exists := names[chain.Name]; exists && id != chain.ChainID {
			problems = append(problems, fmt.Sprintf("chain %q (id %s) name is already stored for chain %s",
				chain.Name, chain.ChainID, id))
		} else {
			names[chain.Name] = chain.ChainID
		}
	}
	for _, row := range stored {
		seen[row.ChainID] = struct{}{}
		if chain, ok := configured[row.ChainID]; ok {
			add(chain)
		} else {
			add(row.ConfiguredChain)
		}
	}
	for id, chain := range configured {
		if _, exists := seen[id]; !exists {
			add(chain)
		}
	}
	if len(problems) > 0 {
		return core.Errorf(core.KindInvalidRequest, "chain.registry.sync", "%s", strings.Join(problems, "; "))
	}
	return nil
}

func validateKeyExchanges(stored []storedChain, configured map[core.ChainID]ConfiguredChain) error {
	nameOwners := make(map[string]storedChain, len(stored))
	selectorOwners := make(map[core.ChainSelector]storedChain, len(stored))
	for _, row := range stored {
		nameOwners[row.Name] = row
		selectorOwners[row.Selector] = row
	}

	var problems []string
	seen := make(map[string]struct{})
	add := func(field string, first, second storedChain) {
		low, high := first.ChainID, second.ChainID
		if low > high {
			low, high = high, low
			first, second = second, first
		}
		key := fmt.Sprintf("%s:%d:%d", field, low, high)
		if _, exists := seen[key]; exists {
			return
		}
		seen[key] = struct{}{}
		problems = append(problems, fmt.Sprintf(
			"chains %q (id %s) and %q (id %s) cannot exchange %s in one start; make the change in two steps",
			first.Name, first.ChainID, second.Name, second.ChainID, field))
	}
	for _, row := range stored {
		desired, named := configured[row.ChainID]
		if !named {
			continue
		}
		if desired.Name != row.Name {
			if owner, exists := nameOwners[desired.Name]; exists && owner.ChainID != row.ChainID {
				if ownerDesired, moving := configured[owner.ChainID]; moving && ownerDesired.Name == row.Name {
					add("names", row, owner)
				}
			}
		}
		if desired.Selector != row.Selector {
			if owner, exists := selectorOwners[desired.Selector]; exists && owner.ChainID != row.ChainID {
				if ownerDesired, moving := configured[owner.ChainID]; moving && ownerDesired.Selector == row.Selector {
					add("selectors", row, owner)
				}
			}
		}
	}
	if len(problems) > 0 {
		return core.Errorf(core.KindInvalidRequest, "chain.registry.sync", "%s", strings.Join(problems, "; "))
	}
	return nil
}

func immutableDifferences(stored storedChain, configured ConfiguredChain) []string {
	var result []string
	if stored.Name != configured.Name {
		result = append(result, fmt.Sprintf("name stored=%q configured=%q", stored.Name, configured.Name))
	}
	if stored.Selector != configured.Selector {
		result = append(result, fmt.Sprintf("selector stored=%s configured=%s", stored.Selector, configured.Selector))
	}
	if stored.Finality.Mode != configured.Finality.Mode {
		result = append(result, fmt.Sprintf("finality mode stored=%q configured=%q", stored.Finality.Mode, configured.Finality.Mode))
	}
	if stored.Finality.Depth != configured.Finality.Depth {
		result = append(result, fmt.Sprintf("finality depth stored=%d configured=%d", stored.Finality.Depth, configured.Finality.Depth))
	}
	if stored.Finality.TagOffset != configured.Finality.TagOffset {
		result = append(result, fmt.Sprintf("finality tag offset stored=%d configured=%d", stored.Finality.TagOffset, configured.Finality.TagOffset))
	}
	if stored.Finality.SafeTag != configured.Finality.SafeTag {
		result = append(result, fmt.Sprintf("safe tag stored=%t configured=%t", stored.Finality.SafeTag, configured.Finality.SafeTag))
	}
	return result
}

func changedFields(stored storedChain, configured ConfiguredChain) []string {
	var result []string
	if stored.Selector != configured.Selector {
		result = append(result, "selector")
	}
	if stored.Name != configured.Name {
		result = append(result, "name")
	}
	if stored.DisplayName != configured.DisplayName {
		result = append(result, "display_name")
	}
	if stored.NetworkType != configured.NetworkType {
		result = append(result, "network_type")
	}
	if stored.DataSource != configured.DataSource {
		result = append(result, "data_source")
	}
	if stored.Finality.Mode != configured.Finality.Mode {
		result = append(result, "finality_mode")
	}
	if stored.Finality.Depth != configured.Finality.Depth {
		result = append(result, "finality_depth")
	}
	if stored.Finality.TagOffset != configured.Finality.TagOffset {
		result = append(result, "finality_tag_offset")
	}
	if stored.Finality.SafeTag != configured.Finality.SafeTag {
		result = append(result, "safe_tag")
	}
	return result
}

func insertConfiguredChain(ctx context.Context, tx pgx.Tx, chain ConfiguredChain, at time.Time) error {
	_, err := tx.Exec(ctx, `INSERT INTO chains (
chain_id, selector, name, display_name, family, network_type, data_source,
finality_mode, finality_depth, finality_tag_offset, safe_tag, enabled, updated_at
) VALUES ($1, $2::numeric, $3, $4, 'evm', $5, $6, $7, $8, $9, $10, TRUE, $11)`,
		chain.ChainID, chain.Selector.String(), chain.Name, chain.DisplayName, chain.NetworkType, chain.DataSource,
		chain.Finality.Mode, chain.Finality.Depth, chain.Finality.TagOffset, chain.Finality.SafeTag, at)
	return classifyStoreError(err)
}

func updateConfiguredChain(
	ctx context.Context,
	tx pgx.Tx,
	chain ConfiguredChain,
	keyChanged bool,
	at time.Time,
) error {
	query := `UPDATE chains SET
selector=$2::numeric, name=$3, display_name=$4, network_type=$5, data_source=$6,
finality_mode=$7, finality_depth=$8, finality_tag_offset=$9, safe_tag=$10,
enabled=TRUE, updated_at=$11
WHERE chain_id=$1`
	args := []any{chain.ChainID, chain.Selector.String(), chain.Name, chain.DisplayName,
		chain.NetworkType, chain.DataSource, chain.Finality.Mode, chain.Finality.Depth,
		chain.Finality.TagOffset, chain.Finality.SafeTag, at}
	if !keyChanged {
		query = `UPDATE chains SET
display_name=$2, network_type=$3, data_source=$4,
finality_mode=$5, finality_depth=$6, finality_tag_offset=$7, safe_tag=$8,
enabled=TRUE, updated_at=$9
WHERE chain_id=$1`
		args = []any{chain.ChainID, chain.DisplayName, chain.NetworkType, chain.DataSource,
			chain.Finality.Mode, chain.Finality.Depth, chain.Finality.TagOffset, chain.Finality.SafeTag, at}
	}
	_, err := tx.Exec(ctx, query, args...)
	return classifyStoreError(err)
}
