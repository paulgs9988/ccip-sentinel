package chain

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	dbstore "github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestSyncConfiguredChainsReconcilesEveryRowAndOnlyTouchesChangedRows(t *testing.T) {
	pool := testkit.NewDB(t)
	before := storeTestTime
	at := before.Add(time.Hour)
	testkit.SeedChain(t, pool, registrySeed(registryConfig(1, 101, "one"), before, true))
	testkit.SeedChain(t, pool, registrySeed(registryConfig(2, 102, "two"), before, false))
	testkit.SeedChain(t, pool, registrySeed(registryConfig(4, 104, "four"), before, false))
	testkit.SeedChain(t, pool, registrySeed(registryConfig(5, 105, "five"), before, false))

	one := registryConfig(1, 101, "one")
	one.DisplayName = "One Renamed"
	one.NetworkType = NetworkLocal
	one.DataSource = core.DataSimulated
	four := registryConfig(4, 104, "four")
	five := registryConfig(5, 105, "five")
	five.DisplayName = "Five Updated"
	three := registryConfig(3, 103, "three")

	changes := syncRegistry(t, pool, []ConfiguredChain{five, three, one, four}, false, at)
	wantKinds := []ChainChangeKind{ChainEnabled, ChainDisabled, ChainInserted, ChainUnchanged, ChainUpdated}
	if len(changes) != len(wantKinds) {
		t.Fatalf("changes = %#v, want %d results", changes, len(wantKinds))
	}
	for i, want := range wantKinds {
		if changes[i].ChainID != core.ChainID(i+1) || changes[i].Kind != want {
			t.Fatalf("changes[%d] = %#v, want chain %d kind %q", i, changes[i], i+1, want)
		}
	}
	if !slices.Contains(changes[0].Fields, "enabled") ||
		!slices.Contains(changes[0].Fields, "network_type") || !slices.Contains(changes[0].Fields, "data_source") {
		t.Fatalf("enabled chain fields = %v, want enabled and mutable metadata", changes[0].Fields)
	}

	rows := readRegistryRows(t, pool)
	for _, row := range rows {
		wantTime := at
		if row.ChainID == 4 {
			wantTime = before
		}
		if !row.UpdatedAt.Equal(wantTime) {
			t.Errorf("chain %s updated_at = %v, want %v", row.ChainID, row.UpdatedAt, wantTime)
		}
	}
	if rows[0].Name != one.Name || rows[0].DisplayName != one.DisplayName || rows[0].NetworkType != one.NetworkType ||
		rows[0].DataSource != one.DataSource || !rows[0].Enabled {
		t.Errorf("chain 1 = %#v, want re-enabled configuration %#v", rows[0], one)
	}
	if rows[1].Enabled {
		t.Error("chain 2 remains enabled although configuration omitted it")
	}
	if !rows[2].Enabled || rows[2].Name != three.Name {
		t.Errorf("inserted chain = %#v, want enabled chain %#v", rows[2], three)
	}
	if rows[4].DisplayName != five.DisplayName {
		t.Errorf("updated chain display name = %q, want %q", rows[4].DisplayName, five.DisplayName)
	}
}

func TestSyncConfiguredChainsRefusesIdentityAndFinalityChangesAtomically(t *testing.T) {
	pool := testkit.NewDB(t)
	stored := registryConfig(1, 101, "one")
	stored.Finality = core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: 2}
	testkit.SeedChain(t, pool, registrySeed(stored, storeTestTime, false))
	two := registryConfig(2, 102, "two")
	testkit.SeedChain(t, pool, registrySeed(two, storeTestTime, false))
	before := tableJSON(t, pool, `SELECT * FROM chains ORDER BY chain_id`)

	changed := stored
	changed.Name = "one-renamed"
	changed.Selector = 999
	changed.DisplayName = "Would Be Written"
	changed.Finality = core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 3, SafeTag: true}
	two.DisplayName = "Also Would Be Written"
	err := syncRegistryError(pool, []ConfiguredChain{changed, two}, false, storeTestTime.Add(time.Hour))
	if core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("SyncConfiguredChains() error = %v, want KindInvalidRequest", err)
	}
	for _, fragment := range []string{
		`chain "one-renamed" (id 1)`, `name stored="one" configured="one-renamed"`,
		"selector stored=101 configured=999",
		`finality mode stored="tag" configured="depth"`, "finality depth stored=0 configured=3",
		"finality tag offset stored=2 configured=0", "safe tag stored=false configured=true",
	} {
		if !strings.Contains(err.Error(), fragment) {
			t.Errorf("error %q does not contain %q", err, fragment)
		}
	}
	if after := tableJSON(t, pool, `SELECT * FROM chains ORDER BY chain_id`); after != before {
		t.Fatalf("rejected change wrote rows\nbefore: %s\nafter:  %s", before, after)
	}
}

func TestSyncConfiguredChainsStoresAcceptedIdentityAndFinalityChanges(t *testing.T) {
	pool := testkit.NewDB(t)
	stored := registryConfig(1, 101, "one")
	stored.Finality = core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: 2}
	testkit.SeedChain(t, pool, registrySeed(stored, storeTestTime, false))
	changed := stored
	changed.Name = "one-renamed"
	changed.Selector = 999
	changed.Finality = core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 3, SafeTag: true}
	at := storeTestTime.Add(time.Hour)

	changes := syncRegistry(t, pool, []ConfiguredChain{changed}, true, at)
	if len(changes) != 1 || changes[0].Kind != ChainUpdated {
		t.Fatalf("changes = %#v, want one updated row", changes)
	}
	row := readRegistryRows(t, pool)[0]
	if row.ConfiguredChain != changed || !row.Enabled || !row.UpdatedAt.Equal(at) {
		t.Fatalf("stored row = %#v, want accepted configuration %#v at %v", row, changed, at)
	}
}

func TestSyncConfiguredChainsRejectsValuesTheRegistryCannotStore(t *testing.T) {
	valid := registryConfig(1, 101, "one")
	tests := []struct {
		name   string
		chains []ConfiguredChain
	}{
		{name: "zero chain id", chains: withRegistryChange(valid, func(c *ConfiguredChain) { c.ChainID = 0 })},
		{name: "chain id above bigint", chains: withRegistryChange(valid, func(c *ConfiguredChain) { c.ChainID = math.MaxInt64 + 1 })},
		{name: "zero selector", chains: withRegistryChange(valid, func(c *ConfiguredChain) { c.Selector = 0 })},
		{name: "unknown network", chains: withRegistryChange(valid, func(c *ConfiguredChain) { c.NetworkType = "private" })},
		{name: "unknown source", chains: withRegistryChange(valid, func(c *ConfiguredChain) { c.DataSource = "other" })},
		{name: "local live", chains: withRegistryChange(valid, func(c *ConfiguredChain) { c.NetworkType = NetworkLocal })},
		{name: "zero depth", chains: withRegistryChange(valid, func(c *ConfiguredChain) {
			c.Finality = core.FinalityPolicy{Mode: core.FinalityByDepth}
		})},
		{name: "depth with offset", chains: withRegistryChange(valid, func(c *ConfiguredChain) {
			c.Finality = core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 1, TagOffset: 1}
		})},
		{name: "tag with depth", chains: withRegistryChange(valid, func(c *ConfiguredChain) {
			c.Finality = core.FinalityPolicy{Mode: core.FinalityByTag, Depth: 1}
		})},
		{name: "depth above bigint", chains: withRegistryChange(valid, func(c *ConfiguredChain) {
			c.Finality = core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: math.MaxInt64 + 1}
		})},
		{name: "offset above bigint", chains: withRegistryChange(valid, func(c *ConfiguredChain) {
			c.Finality = core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: math.MaxInt64 + 1}
		})},
		{name: "duplicate id selector and name", chains: []ConfiguredChain{valid, valid}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := testkit.NewDB(t)
			err := syncRegistryError(pool, tc.chains, false, storeTestTime)
			if core.KindOf(err) != core.KindInvalidRequest {
				t.Fatalf("SyncConfiguredChains() error = %v, want KindInvalidRequest", err)
			}
			if got := countRows(t, pool, `SELECT count(*) FROM chains`); got != 0 {
				t.Fatalf("invalid input stored %d chains", got)
			}
		})
	}
}

func TestSyncConfiguredChainsRejectsConflictsWithRetainedDisabledRows(t *testing.T) {
	pool := testkit.NewDB(t)
	retained := registryConfig(1, 101, "retained")
	testkit.SeedChain(t, pool, registrySeed(retained, storeTestTime, true))
	configured := registryConfig(2, 101, "configured")
	err := syncRegistryError(pool, []ConfiguredChain{configured}, false, storeTestTime.Add(time.Hour))
	if core.KindOf(err) != core.KindInvalidRequest || !strings.Contains(err.Error(), "already stored for chain 1") {
		t.Fatalf("SyncConfiguredChains() error = %v, want retained-selector conflict", err)
	}
}

func TestSyncConfiguredChainsRefusesEveryStoredNameAndSelectorTakeoverBeforeWriting(t *testing.T) {
	tests := []struct {
		name        string
		storedCount int
		change      func([]ConfiguredChain)
		reverse     bool
		want        string
	}{
		{
			name: "two name exchange", storedCount: 2,
			change: func(chains []ConfiguredChain) { chains[0].Name, chains[1].Name = chains[1].Name, chains[0].Name },
			want:   `chain "a" (id 1) cannot take stored name "b" from chain "b" (id 2)`,
		},
		{
			name: "two selector exchange", storedCount: 2,
			change: func(chains []ConfiguredChain) {
				chains[0].Selector, chains[1].Selector = chains[1].Selector, chains[0].Selector
			},
			want: `chain "a" (id 1) cannot take stored selector 102 from chain "b" (id 2)`,
		},
		{
			name: "three name rotation", storedCount: 3,
			change: func(chains []ConfiguredChain) {
				chains[0].Name, chains[1].Name, chains[2].Name = chains[1].Name, chains[2].Name, chains[0].Name
			},
			want: `chain "a" (id 1) cannot take stored name "b" from chain "b" (id 2)`,
		},
		{
			name: "three selector rotation", storedCount: 3,
			change: func(chains []ConfiguredChain) {
				chains[0].Selector, chains[1].Selector, chains[2].Selector =
					chains[1].Selector, chains[2].Selector, chains[0].Selector
			},
			want: `chain "a" (id 1) cannot take stored selector 102 from chain "b" (id 2)`,
		},
		{
			name: "takeover without cycle configured forward", storedCount: 2,
			change: func(chains []ConfiguredChain) { chains[0].Name, chains[1].Name = "b", "c" },
			want:   `chain "a" (id 1) cannot take stored name "b" from chain "b" (id 2)`,
		},
		{
			name: "takeover without cycle configured reverse", storedCount: 2, reverse: true,
			change: func(chains []ConfiguredChain) { chains[0].Name, chains[1].Name = "b", "c" },
			want:   `chain "a" (id 1) cannot take stored name "b" from chain "b" (id 2)`,
		},
	}
	for _, tc := range tests {
		for _, accept := range []bool{false, true} {
			t.Run(tc.name+fmt.Sprintf("/accept_%t", accept), func(t *testing.T) {
				pool := testkit.NewDB(t)
				stored := []ConfiguredChain{
					registryConfig(1, 101, "a"), registryConfig(2, 102, "b"), registryConfig(3, 103, "c"),
				}[:tc.storedCount]
				for _, chain := range stored {
					testkit.SeedChain(t, pool, registrySeed(chain, storeTestTime, false))
				}
				before := tableJSON(t, pool, `SELECT * FROM chains ORDER BY chain_id`)
				configured := slices.Clone(stored)
				tc.change(configured)
				if tc.reverse {
					slices.Reverse(configured)
				}

				err := syncRegistryError(pool, configured, accept, storeTestTime.Add(time.Hour))
				if core.KindOf(err) != core.KindInvalidRequest {
					t.Fatalf("SyncConfiguredChains() error = %v, want KindInvalidRequest", err)
				}
				for _, fragment := range []string{tc.want, "two steps"} {
					if !strings.Contains(err.Error(), fragment) {
						t.Errorf("error %q does not contain %q", err, fragment)
					}
				}
				if after := tableJSON(t, pool, `SELECT * FROM chains ORDER BY chain_id`); after != before {
					t.Fatalf("rejected key takeover wrote rows\nbefore: %s\nafter:  %s", before, after)
				}
			})
		}
	}
}

func TestSyncConfiguredChainsAcceptsPlainRenameToUnusedName(t *testing.T) {
	pool := testkit.NewDB(t)
	stored := registryConfig(1, 101, "a")
	testkit.SeedChain(t, pool, registrySeed(stored, storeTestTime, false))
	configured := stored
	configured.Name = "unused"

	changes := syncRegistry(t, pool, []ConfiguredChain{configured}, true, storeTestTime.Add(time.Hour))
	if len(changes) != 1 || changes[0].Kind != ChainUpdated || !slices.Contains(changes[0].Fields, "name") {
		t.Fatalf("accepted rename changes = %#v, want one name update", changes)
	}
	row := readRegistryRows(t, pool)[0]
	if row.Name != configured.Name {
		t.Fatalf("stored name = %q, want %q", row.Name, configured.Name)
	}
}

func TestSyncConfiguredChainsIsIdempotentIncludingUpdatedAt(t *testing.T) {
	pool := testkit.NewDB(t)
	configured := []ConfiguredChain{registryConfig(1, 101, "one"), registryConfig(2, 102, "two")}
	firstAt := storeTestTime
	secondAt := firstAt.Add(time.Hour)
	syncRegistry(t, pool, configured, false, firstAt)
	changes := syncRegistry(t, pool, configured, false, secondAt)
	for _, change := range changes {
		if change.Kind != ChainUnchanged || len(change.Fields) != 0 {
			t.Fatalf("second call change = %#v, want unchanged", change)
		}
	}
	for _, row := range readRegistryRows(t, pool) {
		if !row.UpdatedAt.Equal(firstAt) {
			t.Errorf("chain %s updated_at = %v, want first call time %v", row.ChainID, row.UpdatedAt, firstAt)
		}
	}
}

func TestSyncConfiguredChainsConcurrentIdenticalCallsBothSucceed(t *testing.T) {
	pool := testkit.NewDB(t)
	configured := []ConfiguredChain{registryConfig(1, 101, "one"), registryConfig(2, 102, "two")}
	start := make(chan struct{})
	type result struct {
		changes []ChainChange
		err     error
	}
	results := make(chan result, 2)
	var ready sync.WaitGroup
	ready.Add(2)
	for range 2 {
		go func() {
			ready.Done()
			<-start
			var changes []ChainChange
			err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
				var err error
				changes, err = SyncConfiguredChains(context.Background(), tx, configured, false, storeTestTime)
				return err
			})
			results <- result{changes: changes, err: err}
		}()
	}
	ready.Wait()
	close(start)
	insertedCalls := 0
	unchangedCalls := 0
	for range 2 {
		result := <-results
		if result.err != nil {
			t.Fatalf("concurrent SyncConfiguredChains(): %v", result.err)
		}
		if allRegistryChangesAre(result.changes, ChainInserted) {
			insertedCalls++
		}
		if allRegistryChangesAre(result.changes, ChainUnchanged) {
			unchangedCalls++
		}
	}
	if insertedCalls != 1 || unchangedCalls != 1 {
		t.Fatalf("concurrent results: inserted calls=%d unchanged calls=%d, want one each", insertedCalls, unchangedCalls)
	}
	if got := countRows(t, pool, `SELECT count(*) FROM chains`); got != 2 {
		t.Fatalf("stored chain count = %d, want 2", got)
	}
}

func TestSyncConfiguredChainsOverlappingCallsSerialize(t *testing.T) {
	pool := testkit.NewDB(t)
	configured := []ConfiguredChain{registryConfig(1, 101, "one"), registryConfig(2, 102, "two")}
	tx1, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("begin first transaction: %v", err)
	}
	defer func() { _ = tx1.Rollback(context.Background()) }()
	first, err := SyncConfiguredChains(context.Background(), tx1, configured, false, storeTestTime)
	if err != nil || !allRegistryChangesAre(first, ChainInserted) {
		t.Fatalf("first SyncConfiguredChains() = %#v, %v; want inserted rows", first, err)
	}

	type result struct {
		changes []ChainChange
		err     error
	}
	pid := make(chan int32, 1)
	done := make(chan result, 1)
	go func() {
		tx2, beginErr := pool.Begin(context.Background())
		if beginErr != nil {
			done <- result{err: beginErr}
			return
		}
		defer func() { _ = tx2.Rollback(context.Background()) }()
		var backendPID int32
		if scanErr := tx2.QueryRow(context.Background(), `SELECT pg_backend_pid()`).Scan(&backendPID); scanErr != nil {
			done <- result{err: scanErr}
			return
		}
		pid <- backendPID
		changes, syncErr := SyncConfiguredChains(context.Background(), tx2, configured, false, storeTestTime)
		if syncErr == nil {
			syncErr = tx2.Commit(context.Background())
		}
		done <- result{changes: changes, err: syncErr}
	}()
	backendPID := <-pid
	assertBackendWaitingForAdvisoryLock(t, pool, backendPID)
	if err := tx1.Commit(context.Background()); err != nil {
		t.Fatalf("commit first transaction: %v", err)
	}
	second := <-done
	if second.err != nil || !allRegistryChangesAre(second.changes, ChainUnchanged) {
		t.Fatalf("second SyncConfiguredChains() = %#v, %v; want unchanged rows", second.changes, second.err)
	}
}

func TestSyncConfiguredChainsDisablesAndReenablesChainWithReferencedRows(t *testing.T) {
	pool := testkit.NewDB(t)
	configured := registryConfig(1, 101, "one")
	testkit.SeedChain(t, pool, registrySeed(configured, storeTestTime, false))
	hashes := chainHeaders(t, configured.ChainID, 2)
	_, err := pool.Exec(context.Background(), `INSERT INTO blocks (
chain_id, hash, number, parent_hash, block_time, canonical, observed_at
) VALUES ($1, $2, $3, $4, $5, TRUE, $5)`, configured.ChainID, hashes[2].Hash.Bytes(),
		hashes[2].Number, hashes[2].ParentHash.Bytes(), hashes[2].Time)
	if err != nil {
		t.Fatalf("insert referenced block: %v", err)
	}
	_, err = pool.Exec(context.Background(), `INSERT INTO chain_state (
chain_id, status, head_number, head_hash, head_time, head_observed_at,
finalized_number, finalized_hash, finalized_time, finalized_observed_at, updated_at
) VALUES ($1, 'live', $2, $3, $4, $5, $6, $7, $8, $5, $5)`, configured.ChainID,
		hashes[2].Number, hashes[2].Hash.Bytes(), hashes[2].Time, storeTestTime,
		hashes[1].Number, hashes[1].Hash.Bytes(), hashes[1].Time)
	if err != nil {
		t.Fatalf("insert recorded position: %v", err)
	}

	disabled := syncRegistry(t, pool, nil, false, storeTestTime.Add(time.Hour))
	if len(disabled) != 1 || disabled[0].Kind != ChainDisabled {
		t.Fatalf("disable changes = %#v, want disabled", disabled)
	}
	enabled := syncRegistry(t, pool, []ConfiguredChain{configured}, false, storeTestTime.Add(2*time.Hour))
	if len(enabled) != 1 || enabled[0].Kind != ChainEnabled {
		t.Fatalf("enable changes = %#v, want enabled", enabled)
	}
	if got := countRows(t, pool, `SELECT count(*) FROM blocks WHERE chain_id=$1`, configured.ChainID); got != 1 {
		t.Fatalf("referenced block count = %d, want 1", got)
	}
	if got := countRows(t, pool, `SELECT count(*) FROM chain_state WHERE chain_id=$1`, configured.ChainID); got != 1 {
		t.Fatalf("recorded position count = %d, want 1", got)
	}
}

func TestSyncConfiguredChainsUpdatesDoNotWaitForForeignKeyKeyShare(t *testing.T) {
	pool := testkit.NewDB(t)
	stored := registryConfig(1, 101, "one")
	testkit.SeedChain(t, pool, registrySeed(stored, storeTestTime, true))
	release, waitHeld := holdTransaction(t, pool, func(tx pgx.Tx) error {
		return insertRawLog(tx, stored.ChainID, 77)
	})
	changed := stored
	changed.DisplayName = "One Updated"

	err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		if err := setLocalLockTimeout(tx); err != nil {
			return err
		}
		_, err := SyncConfiguredChains(context.Background(), tx, []ConfiguredChain{changed}, true, storeTestTime.Add(time.Hour))
		return err
	})
	if err != nil {
		t.Fatalf("SyncConfiguredChains() while foreign-key insert is open: %v", err)
	}
	release()
	if err := waitHeld(); err != nil {
		t.Fatalf("commit referencing transaction: %v", err)
	}
}

func TestSyncConfiguredChainsKeyUpdatesWaitForForeignKeyKeyShare(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ConfiguredChain)
		accept bool
	}{
		{name: "selector", accept: true, change: func(chain *ConfiguredChain) { chain.Selector = 999 }},
		{name: "name", accept: true, change: func(chain *ConfiguredChain) { chain.Name = "one-renamed" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := testkit.NewDB(t)
			stored := registryConfig(1, 101, "one")
			testkit.SeedChain(t, pool, registrySeed(stored, storeTestTime, false))
			_, waitHeld := holdTransaction(t, pool, func(tx pgx.Tx) error {
				return insertRawLog(tx, stored.ChainID, 78)
			})
			changed := stored
			tc.change(&changed)

			err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
				if _, err := tx.Exec(context.Background(), `SET LOCAL lock_timeout = '100ms'`); err != nil {
					return err
				}
				_, err := SyncConfiguredChains(context.Background(), tx, []ConfiguredChain{changed}, tc.accept,
					storeTestTime.Add(time.Hour))
				return err
			})
			if core.KindOf(err) != core.KindTransient {
				t.Fatalf("key update error = %v, want lock-timeout KindTransient", err)
			}
			if err := waitHeld(); err != nil {
				t.Fatalf("commit referencing transaction: %v", err)
			}
		})
	}
}

func assertBackendWaitingForAdvisoryLock(t *testing.T, pool *pgxpool.Pool, pid int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		var waitType, waitEvent *string
		err := pool.QueryRow(ctx, `SELECT wait_event_type, wait_event FROM pg_stat_activity WHERE pid=$1`, pid).
			Scan(&waitType, &waitEvent)
		if err != nil {
			t.Fatalf("inspect second synchronization: %v", err)
		}
		if waitType != nil && *waitType == "Lock" {
			if waitEvent == nil || *waitEvent != "advisory" {
				t.Fatalf("second synchronization waits on %v/%v, want Lock/advisory", waitType, waitEvent)
			}
			return
		}
	}
	t.Fatal("second synchronization did not wait for the registry advisory lock")
}

type registryRow struct {
	ConfiguredChain
	Enabled   bool
	UpdatedAt time.Time
}

func registryConfig(id core.ChainID, selector core.ChainSelector, name string) ConfiguredChain {
	return ConfiguredChain{
		ChainID: id, Selector: selector, Name: name, DisplayName: strings.ToUpper(name),
		NetworkType: NetworkMainnet, DataSource: core.DataLive,
		Finality: core.FinalityPolicy{Mode: core.FinalityByTag},
	}
}

func registrySeed(chain ConfiguredChain, at time.Time, disabled bool) testkit.ChainSeed {
	return testkit.ChainSeed{
		ChainID: chain.ChainID, Selector: chain.Selector, Name: chain.Name, DisplayName: chain.DisplayName,
		NetworkType: string(chain.NetworkType), DataSource: string(chain.DataSource),
		FinalityMode: chain.Finality.Mode, FinalityDepth: chain.Finality.Depth,
		FinalityTagOffset: chain.Finality.TagOffset, SafeTag: chain.Finality.SafeTag,
		Enabled: !disabled, Disabled: disabled, UpdatedAt: at,
	}
}

func syncRegistry(
	t *testing.T,
	pool *pgxpool.Pool,
	configured []ConfiguredChain,
	accept bool,
	at time.Time,
) []ChainChange {
	t.Helper()
	var changes []ChainChange
	err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		var err error
		changes, err = SyncConfiguredChains(context.Background(), tx, configured, accept, at)
		return err
	})
	if err != nil {
		t.Fatalf("SyncConfiguredChains(): %v", err)
	}
	return changes
}

func syncRegistryError(
	pool *pgxpool.Pool,
	configured []ConfiguredChain,
	accept bool,
	at time.Time,
) error {
	return dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		_, err := SyncConfiguredChains(context.Background(), tx, configured, accept, at)
		return err
	})
}

func readRegistryRows(t *testing.T, queryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}) []registryRow {
	t.Helper()
	rows, err := queryer.Query(context.Background(), `SELECT chain_id, selector::text, name, display_name,
network_type, data_source, finality_mode, finality_depth, finality_tag_offset, safe_tag, enabled, updated_at
FROM chains ORDER BY chain_id`)
	if err != nil {
		t.Fatalf("read chains: %v", err)
	}
	defer rows.Close()
	var result []registryRow
	for rows.Next() {
		var row registryRow
		var selector string
		var network, source, mode string
		if err := rows.Scan(&row.ChainID, &selector, &row.Name, &row.DisplayName, &network, &source, &mode,
			&row.Finality.Depth, &row.Finality.TagOffset, &row.Finality.SafeTag, &row.Enabled, &row.UpdatedAt); err != nil {
			t.Fatalf("scan chain: %v", err)
		}
		row.Selector, err = core.ParseChainSelector(selector)
		if err != nil {
			t.Fatalf("parse selector: %v", err)
		}
		row.NetworkType = NetworkType(network)
		row.DataSource = core.DataSource(source)
		row.Finality.Mode = core.FinalityMode(mode)
		row.UpdatedAt = row.UpdatedAt.UTC()
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read chains: %v", err)
	}
	return result
}

func withRegistryChange(chain ConfiguredChain, change func(*ConfiguredChain)) []ConfiguredChain {
	change(&chain)
	return []ConfiguredChain{chain}
}

func allRegistryChangesAre(changes []ChainChange, kind ChainChangeKind) bool {
	return len(changes) > 0 && !slices.ContainsFunc(changes, func(change ChainChange) bool { return change.Kind != kind })
}
