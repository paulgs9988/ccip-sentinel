package registry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestDiscoveryKeepsOriginalUnconfirmedAnchor(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 301, Selector: 100, Name: "anchor", DataSource: "simulated",
	})
	router, ramp := testAddress(1), testAddress(2)
	r := storeTestRegistry(pool, seed, router, &testLeaseManager{})
	lease := core.Lease{Name: "ingest/301", Holder: "holder", Token: 1}
	key := pairKey{role: RoleOffRamp, remote: 200, address: ramp}
	first := discoveryResult{
		block: headerForTest(2, 2), contracts: map[core.Address]contractRecord{
			ramp: {address: ramp, role: RoleOffRamp, family: core.Version16, supported: true},
		}, pairs: map[pairKey]pairRecord{
			key: {pairKey: key, active: true, named: headerForTest(2, 2).Ref()},
		},
	}
	if _, err := r.storeDiscovery(context.Background(), lease, first); err != nil {
		t.Fatal(err)
	}
	second := first
	second.block = headerForTest(5, 5)
	second.pairs = map[pairKey]pairRecord{
		key: {pairKey: key, active: true, named: second.block.Ref()},
	}
	if _, err := r.storeDiscovery(context.Background(), lease, second); err != nil {
		t.Fatal(err)
	}
	var number uint64
	var hash []byte
	if err := pool.QueryRow(context.Background(), `SELECT named_block_number, named_block_hash
FROM lane_contracts WHERE chain_id = $1 AND address = $2`, seed.ChainID, ramp.Bytes()).Scan(&number, &hash); err != nil {
		t.Fatal(err)
	}
	if number != 2 || !bytesEqual(hash, headerForTest(2, 2).Hash.Bytes()) {
		t.Fatalf("anchor = %d/%x, want block 2", number, hash)
	}
}

func TestConfirmedRampCannotBeDowngradedByLaterDiscovery(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 302, Selector: 100, Name: "fixed-classification", DataSource: "simulated",
	})
	router, ramp := testAddress(3), testAddress(4)
	r := storeTestRegistry(pool, seed, router, &testLeaseManager{})
	lease := core.Lease{Name: "ingest/302", Holder: "holder", Token: 1}
	key := pairKey{role: RoleOffRamp, remote: 200, address: ramp}
	found := discoveryForStore(router, ramp, key, true, headerForTest(2, 2))
	if _, err := r.storeDiscovery(context.Background(), lease, found); err != nil {
		t.Fatal(err)
	}
	if _, err := r.storeConfirmation(context.Background(), lease, confirmationPlan{
		confirmed: map[pairKey]contractRecord{}, byOwnBlock: map[pairKey]struct{}{key: {}},
		reanchored: map[pairKey]reanchoredPair{}, deleted: map[pairKey]struct{}{},
	}); err != nil {
		t.Fatal(err)
	}
	later := discoveryForStore(router, ramp, key, false, headerForTest(3, 3))
	if _, err := r.storeDiscovery(context.Background(), lease, later); err != nil {
		t.Fatal(err)
	}
	var supported bool
	var family string
	if err := pool.QueryRow(context.Background(), `SELECT supported, family FROM contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, ramp.Bytes()).Scan(&supported, &family); err != nil {
		t.Fatal(err)
	}
	filter, err := r.Filter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !supported || family != string(core.Version16) || len(filter.Addresses) != 1 || filter.Addresses[0] != ramp {
		t.Fatalf("confirmed ramp changed: supported=%v family=%q filter=%v", supported, family, filter.Addresses)
	}
}

func TestReadDiscoveryMatchesStoredDiscoveryAndResolvesDualRole(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 307, Selector: 100, Name: "dual-role", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("registry-dual-role"))
	chain.Mine(1)
	router, ramp := testAddress(19), testAddress(20)
	chain.HandleCall(router, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			return abiOffRamps([]ccip.OffRampRef{
				{SourceSelector: 209, Address: core.Address{}},
				{SourceSelector: 209, Address: ramp},
			}), nil
		case ccip.SelectorGetOnRamp:
			return abiAddress(ramp), nil
		case ccip.SelectorGetArmProxy:
			return nil, core.ErrCallReverted
		}
		return nil, core.ErrCallReverted
	})
	chain.HandleCall(ramp, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("OnRamp 1.6.2-beta-1"), nil
		case ccip.SelectorGetStaticConfig:
			return abiStatic(seed.Selector, core.Address{}, RoleOnRamp, core.Version16), nil
		case ccip.SelectorGetDynamicConfig:
			return nil, core.ErrCallReverted
		}
		return nil, core.ErrCallReverted
	})
	r := &Registry{pool: pool, pinner: testkit.NewPinner(chain.Client()), logger: discardLogger(),
		cfg: ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated, Watched: []core.ChainSelector{209}}}
	exported, err := ReadDiscovery(context.Background(), chain.Client(), discardLogger(), r.cfg)
	if err != nil {
		t.Fatal(err)
	}
	result, err := r.readDiscovery(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	contract := result.contracts[ramp]
	if len(result.pairs) != 1 || contract.role != RoleOnRamp || !contract.supported || contract.family != core.Version16 {
		t.Fatalf("dual-role discovery = pairs %v contract %#v", result.pairs, contract)
	}
	if len(exported.Contracts) != 1 {
		t.Fatalf("exported contracts = %#v", exported.Contracts)
	}
	exportedContract := exported.Contracts[0]
	if exported.RouterLanes != result.routerPairs || exportedContract.Role != contract.role ||
		exportedContract.Family != contract.family || exportedContract.Supported != contract.supported ||
		exportedContract.Reason != contract.reason || contract.typeAndVersion == nil ||
		exportedContract.TypeAndVersion != *contract.typeAndVersion ||
		len(exportedContract.Remotes) != 1 || exportedContract.Remotes[0] != 209 {
		t.Fatalf("exported discovery %#v lanes=%d differs from stored read %#v lanes=%d",
			exportedContract, exported.RouterLanes, contract, result.routerPairs)
	}
	for key := range result.pairs {
		if key.role != RoleOnRamp {
			t.Fatalf("kept pair role = %s, want OnRamp", key.role)
		}
	}
}

func TestReadDiscoveryReturnsStructuredProgressAndPreservesStoredError(t *testing.T) {
	chain := testkit.NewChain(t, 308, testkit.WithSeed("registry-discovery-progress"))
	chain.Mine(1)
	router := testAddress(21)
	stop := errors.New("scripted OnRamp failure")
	chain.HandleCall(router, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			return abiOffRamps([]ccip.OffRampRef{{SourceSelector: 209, Address: testAddress(22)}}), nil
		case ccip.SelectorGetOnRamp:
			if len(data) == 36 && data[35] == 209 {
				return abiAddress(core.Address{}), nil
			}
			return nil, stop
		}
		return nil, core.ErrCallReverted
	})
	cfg := ChainConfig{
		ChainID: 308, ChainName: "progress", Selector: 100, Router: router,
		DataSource: core.DataSimulated, Watched: []core.ChainSelector{210},
	}
	_, exportedErr := ReadDiscovery(context.Background(), chain.Client(), discardLogger(), cfg)
	var progress *DiscoveryError
	if !errors.As(exportedErr, &progress) {
		t.Fatalf("error = %T %v, want DiscoveryError", exportedErr, exportedErr)
	}
	if progress.LanesExamined != 1 || progress.LanesNamed != 2 ||
		progress.ContractsInspected != 0 || progress.ContractsFound != 0 || !errors.Is(progress, stop) {
		t.Fatalf("progress = %#v", progress)
	}
	r := &Registry{pinner: testkit.NewPinner(chain.Client()), logger: discardLogger(), cfg: cfg}
	_, storedErr := r.readDiscovery(context.Background())
	want := "read Router OnRamp for 210: Call: unknown: scripted OnRamp failure"
	if storedErr == nil || storedErr.Error() != want || exportedErr.Error() != want {
		t.Fatalf("stored error %q, exported cause %q, want %q", storedErr, exportedErr, want)
	}
}

func TestStoreConfirmationOwnBlockDeleteReclassificationAndFence(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 303, Selector: 100, Name: "confirmation-store", DataSource: "simulated",
	})
	router := testAddress(5)
	r := storeTestRegistry(pool, seed, router, &testLeaseManager{})
	lease := core.Lease{Name: "ingest/303", Holder: "holder", Token: 1}
	own, deleted, final, older := testAddress(6), testAddress(7), testAddress(8), testAddress(14)
	ownKey := pairKey{role: RoleOffRamp, remote: 201, address: own}
	deletedKey := pairKey{role: RoleOffRamp, remote: 202, address: deleted}
	finalKey := pairKey{role: RoleOffRamp, remote: 203, address: final}
	olderKey := pairKey{role: RoleOffRamp, remote: 206, address: older}
	result := discoveryResult{block: headerForTest(2, 2), contracts: map[core.Address]contractRecord{}, pairs: map[pairKey]pairRecord{}}
	for _, item := range []struct {
		address core.Address
		key     pairKey
	}{{own, ownKey}, {deleted, deletedKey}, {final, finalKey}, {older, olderKey}} {
		result.contracts[item.address] = contractRecord{address: item.address, role: RoleOffRamp,
			family: core.Version16, supported: true}
		result.pairs[item.key] = pairRecord{pairKey: item.key, active: true, named: result.block.Ref()}
	}
	if _, err := r.storeDiscovery(context.Background(), lease, result); err != nil {
		t.Fatal(err)
	}
	plan := confirmationPlan{
		confirmed: map[pairKey]contractRecord{
			finalKey: {address: final, role: RoleOffRamp, supported: false, reason: "unknown_version"},
			olderKey: {address: older, role: RoleOffRamp, supported: false, reason: "older_version"},
		},
		byOwnBlock: map[pairKey]struct{}{ownKey: {}}, reanchored: map[pairKey]reanchoredPair{},
		deleted: map[pairKey]struct{}{deletedKey: {}},
	}
	if _, err := r.storeConfirmation(context.Background(), lease, plan); err != nil {
		t.Fatal(err)
	}
	var ownConfirmed, finalConfirmed, finalSupported bool
	if err := pool.QueryRow(context.Background(), `SELECT confirmed FROM lane_contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, own.Bytes()).Scan(&ownConfirmed); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT lc.confirmed, c.supported
FROM lane_contracts lc JOIN contracts c USING (chain_id, address)
WHERE lc.chain_id = $1 AND lc.address = $2`, seed.ChainID, final.Bytes()).Scan(&finalConfirmed, &finalSupported); err != nil {
		t.Fatal(err)
	}
	var deletedExists bool
	if err := pool.QueryRow(context.Background(), `SELECT EXISTS (
SELECT 1 FROM lane_contracts WHERE chain_id = $1 AND address = $2)`, seed.ChainID, deleted.Bytes()).Scan(&deletedExists); err != nil {
		t.Fatal(err)
	}
	if !ownConfirmed || !finalConfirmed || finalSupported || deletedExists {
		t.Fatalf("stored confirmation own=%v final=%v/%v deleted=%v", ownConfirmed, finalConfirmed, finalSupported, deletedExists)
	}
	incidentStore := r.incidents.(*recordingIncidents)
	incidentStore.mu.Lock()
	opened := len(incidentStore.opened)
	incidentStore.mu.Unlock()
	if opened != 1 {
		t.Fatalf("confirmation opened %d incidents, want only unknown_version", opened)
	}

	fenced := storeTestRegistry(pool, seed, router, &testLeaseManager{checkErr: core.ErrFenced})
	if _, err := fenced.storeConfirmation(context.Background(), lease, confirmationPlan{
		confirmed: map[pairKey]contractRecord{}, byOwnBlock: map[pairKey]struct{}{},
		reanchored: map[pairKey]reanchoredPair{}, deleted: map[pairKey]struct{}{ownKey: {}},
	}); !errors.Is(err, core.ErrFenced) {
		t.Fatalf("fenced confirmation error = %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT confirmed FROM lane_contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, own.Bytes()).Scan(&ownConfirmed); err != nil || !ownConfirmed {
		t.Fatalf("fenced confirmation changed row: confirmed=%v err=%v", ownConfirmed, err)
	}
}

func TestStatusFailuresAreUnknownUnconfirmedSkippedAndWritesAreFenced(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 304, Selector: 100, Name: "status-store", DataSource: "simulated",
	})
	router, confirmed, pending := testAddress(9), testAddress(10), testAddress(11)
	arm := testAddress(13)
	r := storeTestRegistry(pool, seed, router, &testLeaseManager{})
	lease := core.Lease{Name: "ingest/304", Holder: "holder", Token: 1}
	confirmedKey := pairKey{role: RoleOffRamp, remote: 204, address: confirmed}
	pendingKey := pairKey{role: RoleOffRamp, remote: 205, address: pending}
	result := discoveryResult{block: headerForTest(2, 2), armProxy: &arm,
		contracts: map[core.Address]contractRecord{
			confirmed: {address: confirmed, role: RoleOffRamp, family: core.Version16, supported: true},
			pending:   {address: pending, role: RoleOffRamp, family: core.Version16, supported: true},
		}, pairs: map[pairKey]pairRecord{
			confirmedKey: {pairKey: confirmedKey, active: true, watched: true, named: headerForTest(2, 2).Ref()},
			pendingKey:   {pairKey: pendingKey, active: true, watched: true, named: headerForTest(2, 2).Ref()},
		}}
	if _, err := r.storeDiscovery(context.Background(), lease, result); err != nil {
		t.Fatal(err)
	}
	if _, err := r.storeConfirmation(context.Background(), lease, confirmationPlan{
		confirmed: map[pairKey]contractRecord{}, byOwnBlock: map[pairKey]struct{}{confirmedKey: {}},
		reanchored: map[pairKey]reanchoredPair{}, deleted: map[pairKey]struct{}{},
	}); err != nil {
		t.Fatal(err)
	}
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("status-unknown-store"))
	head := chain.Mine(1)[0]
	pendingCalls := 0
	for _, address := range []core.Address{confirmed, arm} {
		chain.HandleCall(address, func(context.Context, []byte, core.BlockRef) ([]byte, error) {
			return nil, core.ErrCallReverted
		})
	}
	chain.HandleCall(pending, func(context.Context, []byte, core.BlockRef) ([]byte, error) {
		pendingCalls++
		return nil, core.ErrCallReverted
	})
	targets, storedArm, err := r.loadStatusTargets(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	statuses := r.readStatuses(context.Background(), chain.Client(), head.Ref(), targets, storedArm)
	if pendingCalls != 0 {
		t.Fatalf("status read made %d calls to unconfirmed pair", pendingCalls)
	}
	statuses = append(statuses, statusResult{key: pendingKey, enabled: boolPointer(true),
		cursed: boolPointer(false), globallyCursed: boolPointer(false), routerCursed: boolPointer(false)})
	checkedAt := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)
	if err := r.storeStatuses(context.Background(), lease, &head, checkedAt, false, statuses); err != nil {
		t.Fatal(err)
	}
	var enabled, cursed *bool
	var statusBlock *uint64
	var statusError *string
	if err := pool.QueryRow(context.Background(), `SELECT enabled, cursed, status_block_number, status_error
FROM lane_contracts WHERE chain_id = $1 AND address = $2`, seed.ChainID, confirmed.Bytes()).Scan(
		&enabled, &cursed, &statusBlock, &statusError); err != nil {
		t.Fatal(err)
	}
	var pendingBlock *uint64
	if err := pool.QueryRow(context.Background(), `SELECT status_block_number FROM lane_contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, pending.Bytes()).Scan(&pendingBlock); err != nil {
		t.Fatal(err)
	}
	if enabled != nil || cursed != nil || statusBlock == nil || statusError == nil || pendingBlock != nil {
		t.Fatalf("unknown/pending status = enabled %v cursed %v block %v error %v pending %v",
			enabled, cursed, statusBlock, statusError, pendingBlock)
	}
	var rampsBlock *uint64
	if err := pool.QueryRow(context.Background(), `SELECT ramps_read_block_number FROM contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, router.Bytes()).Scan(&rampsBlock); err != nil {
		t.Fatal(err)
	}
	if rampsBlock != nil {
		t.Fatalf("incomplete list stored ramps block %v", rampsBlock)
	}

	fenced := storeTestRegistry(pool, seed, router, &testLeaseManager{checkErr: core.ErrFenced})
	if err := fenced.storeStatuses(context.Background(), lease, &head, checkedAt, true,
		[]statusResult{{key: confirmedKey, enabled: boolPointer(true)}}); !errors.Is(err, core.ErrFenced) {
		t.Fatalf("fenced status error = %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT enabled FROM lane_contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, confirmed.Bytes()).Scan(&enabled); err != nil || enabled != nil {
		t.Fatalf("fenced status changed gate: enabled=%v err=%v", enabled, err)
	}
}

func TestCheckStatusWithoutProviderClearsWatchedGatesToUnknown(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 305, Selector: 100, Name: "no-provider-status", DataSource: "simulated",
	})
	router, ramp := testAddress(15), testAddress(16)
	lease := core.Lease{Name: "ingest/305", Holder: "holder", Token: 1}
	leases := &testLeaseManager{}
	stored := storeTestRegistry(pool, seed, router, leases)
	key := pairKey{role: RoleOffRamp, remote: 207, address: ramp}
	result := discoveryForStore(router, ramp, key, true, headerForTest(2, 2))
	pair := result.pairs[key]
	pair.watched = true
	result.pairs[key] = pair
	if _, err := stored.storeDiscovery(context.Background(), lease, result); err != nil {
		t.Fatal(err)
	}
	if _, err := stored.storeConfirmation(context.Background(), lease, confirmationPlan{
		confirmed: map[pairKey]contractRecord{}, byOwnBlock: map[pairKey]struct{}{key: {}},
		reanchored: map[pairKey]reanchoredPair{}, deleted: map[pairKey]struct{}{},
	}); err != nil {
		t.Fatal(err)
	}
	head := headerForTest(3, 3)
	if err := stored.storeStatuses(context.Background(), lease, &head, stored.clock.Now(), false,
		[]statusResult{{key: key, enabled: boolPointer(true), cursed: boolPointer(false),
			globallyCursed: boolPointer(false), routerCursed: boolPointer(false)}}); err != nil {
		t.Fatal(err)
	}
	reg, err := New(pool, errorPinner{err: core.ErrNoProvider}, &fixedView{final: head}, leases,
		&recordingIncidents{}, &testWindow{}, stored.clock, discardLogger(), stored.cfg,
		prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.CheckStatus(context.Background(), lease); !errors.Is(err, core.ErrNoProvider) {
		t.Fatalf("status error = %v, want no provider", err)
	}
	var enabled, cursed *bool
	var block *uint64
	var reason *string
	if err := pool.QueryRow(context.Background(), `SELECT enabled, cursed, status_block_number, status_error
FROM lane_contracts WHERE chain_id = $1 AND address = $2`, seed.ChainID, ramp.Bytes()).Scan(
		&enabled, &cursed, &block, &reason); err != nil {
		t.Fatal(err)
	}
	if enabled != nil || cursed != nil || block != nil || reason == nil || !strings.Contains(*reason, "no_provider") {
		t.Fatalf("no-provider status = enabled %v cursed %v block %v reason %v", enabled, cursed, block, reason)
	}
}

func TestRunSchedulesBothIntervalsContinuesAfterFailureAndCancels(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 306, Selector: 100, Name: "run-loop", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("registry-run-loop"))
	chain.Mine(1)
	genesis, ok := chain.HeaderAt(0)
	if !ok {
		t.Fatal("genesis block is missing")
	}
	router, ramp := testAddress(17), testAddress(18)
	var mu sync.Mutex
	failList := false
	discoveries := make(chan struct{}, 8)
	chain.HandleCall(router, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
		if at.Number == 0 {
			return nil, core.E(core.KindUnsupported, "eth_call", errors.New("historical state unavailable"))
		}
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			discoveries <- struct{}{}
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			mu.Lock()
			fail := failList
			failList = false
			mu.Unlock()
			if fail {
				return nil, core.E(core.KindTransient, "eth_call", errors.New("temporary"))
			}
			return abiOffRamps([]ccip.OffRampRef{{SourceSelector: 208, Address: ramp}}), nil
		case ccip.SelectorGetOnRamp:
			return abiAddress(core.Address{}), nil
		case ccip.SelectorGetArmProxy:
			return nil, core.ErrCallReverted
		}
		return nil, core.ErrCallReverted
	})
	chain.HandleCall(ramp, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("OffRamp 1.6.0"), nil
		case ccip.SelectorGetStaticConfig:
			return abiStatic(seed.Selector, core.Address{}, RoleOffRamp, core.Version16), nil
		}
		return nil, core.ErrCallReverted
	})
	clock := testkit.NewClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))
	view := &countingView{final: genesis}
	logs := &recordingLogHandler{}
	reg, err := New(pool, testkit.NewPinner(chain.Client()), view, &testLeaseManager{},
		&recordingIncidents{}, &testWindow{}, clock, slog.New(logs),
		ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated, Watched: []core.ChainSelector{208},
			RefreshInterval: 2 * time.Minute, StatusInterval: 3 * time.Minute}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- reg.Run(ctx, core.Lease{Name: "ingest/306", Holder: "holder", Token: 1}) }()
	<-discoveries // initial discovery
	if err := clock.AwaitWaiters(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	failList = true
	mu.Unlock()
	view.failOnce(core.E(core.KindTransient, "observe", errors.New("temporary observation failure")))
	clock.Advance(2 * time.Minute) // refresh fails, but confirmation still runs immediately
	<-discoveries
	if err := clock.AwaitWaiters(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	view.mu.Lock()
	observationsAfterRefresh := view.observations
	view.mu.Unlock()
	if observationsAfterRefresh != 2 {
		t.Fatalf("observations after refresh = %d, want initial plus immediate confirmation", observationsAfterRefresh)
	}
	if got := logs.count("registry confirmation failed"); got != 1 {
		t.Fatalf("confirmation failure log count = %d, want 1", got)
	}

	clock.Advance(time.Minute) // status interval
	if err := clock.AwaitWaiters(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute) // the failed refresh was re-armed
	<-discoveries
	if err := clock.AwaitWaiters(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	view.mu.Lock()
	observations := view.observations
	view.mu.Unlock()
	if observations != 4 {
		t.Fatalf("confirmation observations = %d, want initial, failed refresh, status and successful refresh", observations)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run cancellation error = %v", err)
	}
}

type errorPinner struct {
	core.Pinner
	err error
}

func (p errorPinner) Pin(context.Context) (core.ChainClient, func(), error) {
	return nil, nil, p.err
}

type countingView struct {
	mu           sync.Mutex
	final        core.Header
	observations int
	errOnce      error
}

func (v *countingView) Observe(context.Context, core.ChainClient) (core.Observation, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.observations++
	if v.errOnce != nil {
		err := v.errOnce
		v.errOnce = nil
		return core.Observation{}, err
	}
	return core.Observation{Head: v.final, Finalized: v.final}, nil
}

func (v *countingView) failOnce(err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.errOnce = err
}

type recordingLogHandler struct {
	mu       sync.Mutex
	messages []string
}

func (*recordingLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingLogHandler) Handle(_ context.Context, record slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.messages = append(h.messages, record.Message)
	return nil
}

func (h *recordingLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingLogHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordingLogHandler) count(message string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	count := 0
	for _, value := range h.messages {
		if value == message {
			count++
		}
	}
	return count
}

func storeTestRegistry(pool *pgxpool.Pool, seed testkit.ChainSeed, router core.Address, leases core.LeaseManager) *Registry {
	return &Registry{
		pool: pool, leases: leases, incidents: &recordingIncidents{}, window: &testWindow{},
		clock: testkit.NewClock(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)), logger: discardLogger(),
		cfg: ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated},
	}
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func headerForTest(number uint64, marker byte) core.Header {
	var hash core.Hash
	hash[len(hash)-1] = marker
	return core.Header{Number: number, Hash: hash, Time: time.Unix(0, 0)}
}

func discoveryForStore(_ core.Address, ramp core.Address, key pairKey, supported bool, header core.Header) discoveryResult {
	record := contractRecord{address: ramp, role: key.role, family: core.Version16,
		supported: supported, reason: "unreadable"}
	if supported {
		record.reason = ""
	}
	return discoveryResult{block: header, contracts: map[core.Address]contractRecord{ramp: record},
		pairs: map[pairKey]pairRecord{key: {pairKey: key, active: true, named: header.Ref()}}}
}

func boolPointer(value bool) *bool { return &value }

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
