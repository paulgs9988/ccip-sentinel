package registry

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestUnsupportedConfirmedRampRecoversAndSupportedRampStaysClassified(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 401, Selector: 100, Name: "classification-recovery", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("classification-recovery"))
	head := chain.Mine(1)[0]
	chain.SetFinalized(head.Number)
	router, ramp := testAddress(101), testAddress(102)
	staticReadable := false
	chain.HandleCall(router, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			return abiOffRamps([]ccip.OffRampRef{{SourceSelector: 200, Address: ramp}}), nil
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
			if !staticReadable {
				return nil, core.ErrCallReverted
			}
			return abiStatic(seed.Selector, core.Address{}, RoleOffRamp, core.Version16), nil
		}
		return nil, core.ErrCallReverted
	})
	incidents := &recordingIncidents{}
	reg, err := New(pool, testkit.NewPinner(chain.Client()), &fixedView{final: head}, &testLeaseManager{},
		incidents, &testWindow{}, testkit.NewClock(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)),
		discardLogger(), ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	lease := core.Lease{Name: "ingest/401", Holder: "holder", Token: 1}
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Confirm(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	var confirmed, supported bool
	if err := pool.QueryRow(context.Background(), `SELECT lc.confirmed, c.supported
FROM lane_contracts lc JOIN contracts c USING (chain_id, address)
WHERE lc.chain_id = $1 AND lc.address = $2`, seed.ChainID, ramp.Bytes()).Scan(&confirmed, &supported); err != nil {
		t.Fatal(err)
	}
	if !confirmed || supported {
		t.Fatalf("initial contract = confirmed %v supported %v", confirmed, supported)
	}

	staticReadable = true
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	filter, err := reg.Filter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT supported FROM contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, ramp.Bytes()).Scan(&supported); err != nil {
		t.Fatal(err)
	}
	incidents.mu.Lock()
	resolved := len(incidents.resolved)
	incidents.mu.Unlock()
	if !supported || !slices.Equal(filter.Addresses, []core.Address{ramp}) || resolved == 0 {
		t.Fatalf("recovered contract = supported %v filter %v resolved %d", supported, filter.Addresses, resolved)
	}

	staticReadable = false
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	filter, err = reg.Filter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT supported FROM contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, ramp.Bytes()).Scan(&supported); err != nil {
		t.Fatal(err)
	}
	if !supported || !slices.Equal(filter.Addresses, []core.Address{ramp}) {
		t.Fatalf("supported classification was taken back: supported %v filter %v", supported, filter.Addresses)
	}
}

func TestConfiguredContractTransportFailureKeepsStoredFeeQuoter(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 402, Selector: 100, Name: "configured-transport", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("configured-transport"))
	chain.Mine(1)
	router, ramp, fee := testAddress(103), testAddress(104), testAddress(105)
	dynamicFails := false
	chain.HandleCall(router, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			return abiOffRamps(nil), nil
		case ccip.SelectorGetArmProxy:
			return nil, core.ErrCallReverted
		}
		return nil, core.ErrCallReverted
	})
	chain.HandleCall(ramp, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("OnRamp 2.0.0"), nil
		case ccip.SelectorGetStaticConfig:
			return abiStatic(seed.Selector, core.Address{}, RoleOnRamp, core.Version20), nil
		case ccip.SelectorGetDynamicConfig:
			if dynamicFails {
				return nil, core.E(core.KindTransient, "eth_call", errors.New("timed out"))
			}
			return abiWords(abiAddress(fee), abiBool(false), abiAddress(testAddress(106))), nil
		}
		return nil, core.ErrCallReverted
	})
	chain.HandleCall(fee, typeOnly("FeeQuoter 2.0.0"))
	reg, err := New(pool, testkit.NewPinner(chain.Client()), &fixedView{final: chain.Head()}, &testLeaseManager{},
		&recordingIncidents{}, &testWindow{}, testkit.NewClock(time.Date(2026, 5, 2, 0, 0, 0, 0, time.UTC)),
		discardLogger(), ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated, ExtraContracts: []ExtraContract{{Address: ramp,
				Role: RoleOnRamp, Family: core.Version20, RemoteSelector: 200}}}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	lease := core.Lease{Name: "ingest/402", Holder: "holder", Token: 1}
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	dynamicFails = true
	if _, err := reg.Discover(context.Background(), lease); core.KindOf(err) != core.KindTransient {
		t.Fatalf("configured transport error = %v", err)
	}
	var storedFee []byte
	if err := pool.QueryRow(context.Background(), `SELECT fee_quoter FROM contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, ramp.Bytes()).Scan(&storedFee); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(storedFee, fee.Bytes()) {
		t.Fatalf("stored FeeQuoter = %x, want %x", storedFee, fee.Bytes())
	}
}

func TestConfirmedOffRampLaterNamedOnlyAsOnRampDropsOtherRolePair(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 403, Selector: 100, Name: "role-change", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("role-change"))
	head := chain.Mine(1)[0]
	chain.SetFinalized(head.Number)
	router, ramp := testAddress(107), testAddress(108)
	namedAsOnRamp := false
	chain.HandleCall(router, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			if namedAsOnRamp {
				return abiOffRamps(nil), nil
			}
			return abiOffRamps([]ccip.OffRampRef{{SourceSelector: 200, Address: ramp}}), nil
		case ccip.SelectorGetOnRamp:
			if namedAsOnRamp {
				return abiAddress(ramp), nil
			}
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
	reg, err := New(pool, testkit.NewPinner(chain.Client()), &fixedView{final: head}, &testLeaseManager{},
		&recordingIncidents{}, &testWindow{}, testkit.NewClock(time.Date(2026, 5, 3, 0, 0, 0, 0, time.UTC)),
		discardLogger(), ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated, Watched: []core.ChainSelector{200}}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	lease := core.Lease{Name: "ingest/403", Holder: "holder", Token: 1}
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Confirm(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	namedAsOnRamp = true
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	var onPairs int
	var offActive bool
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM lane_contracts
WHERE chain_id = $1 AND address = $2 AND role = 'onramp'`, seed.ChainID, ramp.Bytes()).Scan(&onPairs); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT active FROM lane_contracts
WHERE chain_id = $1 AND address = $2 AND role = 'offramp'`, seed.ChainID, ramp.Bytes()).Scan(&offActive); err != nil {
		t.Fatal(err)
	}
	if onPairs != 0 || offActive {
		t.Fatalf("other-role naming stored onramp pairs %d, old offramp active %v", onPairs, offActive)
	}
}

func TestConfiguredExtraCannotChangeConfirmedRampRole(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 407, Selector: 100, Name: "configured-role-change", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("configured-role-change"))
	head := chain.Mine(1)[0]
	chain.SetFinalized(head.Number)
	router, ramp := testAddress(116), testAddress(117)
	removed := false
	chain.HandleCall(router, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			if removed {
				return abiOffRamps(nil), nil
			}
			return abiOffRamps([]ccip.OffRampRef{{SourceSelector: 200, Address: ramp}}), nil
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
			if removed {
				return abiStatic(seed.Selector, core.Address{}, RoleOnRamp, core.Version16), nil
			}
			return abiStatic(seed.Selector, core.Address{}, RoleOffRamp, core.Version16), nil
		case ccip.SelectorGetDynamicConfig:
			return abiWords(abiAddress(core.Address{}), abiBool(false), abiAddress(core.Address{})), nil
		}
		return nil, core.ErrCallReverted
	})
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	reg, err := New(pool, testkit.NewPinner(chain.Client()), &fixedView{final: head}, &testLeaseManager{},
		&recordingIncidents{}, &testWindow{}, testkit.NewClock(time.Date(2026, 5, 6, 0, 0, 0, 0, time.UTC)),
		logger, ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated, Watched: []core.ChainSelector{200},
			ExtraContracts: []ExtraContract{{Address: ramp, Role: RoleOnRamp,
				Family: core.Version16, RemoteSelector: 200}}}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	lease := core.Lease{Name: "ingest/407", Holder: "holder", Token: 1}
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Confirm(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	removed = true
	logs.Reset()
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	var onPairs int
	var offActive bool
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM lane_contracts
WHERE chain_id = $1 AND address = $2 AND role = 'onramp'`, seed.ChainID, ramp.Bytes()).Scan(&onPairs); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT active FROM lane_contracts
WHERE chain_id = $1 AND address = $2 AND role = 'offramp'`, seed.ChainID, ramp.Bytes()).Scan(&offActive); err != nil {
		t.Fatal(err)
	}
	if onPairs != 0 || offActive {
		t.Fatalf("configured role change stored onramp pairs %d, old offramp active %v", onPairs, offActive)
	}
	if !strings.Contains(logs.String(), "configured ramp has a different established role") {
		t.Fatalf("role conflict was not logged: %s", logs.String())
	}
}

func TestConfirmUsesOwnBlockAndReturnsFailedRediscoveryAfterWritingPlan(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 404, Selector: 100, Name: "own-block", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("own-block"))
	blocks := chain.Mine(2)
	final := blocks[0]
	router, ownRamp, replacedRamp := testAddress(109), testAddress(110), testAddress(111)
	chain.HandleCall(router, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
		if at.Number == final.Number {
			return nil, core.E(core.KindUnsupported, "eth_call", errors.New("historical state unavailable"))
		}
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			return nil, core.E(core.KindTransient, "eth_call", errors.New("temporary rediscovery failure"))
		}
		return nil, core.ErrCallReverted
	})
	reg, err := New(pool, testkit.NewPinner(chain.Client()), &fixedView{final: final}, &testLeaseManager{},
		&recordingIncidents{}, &testWindow{}, testkit.NewClock(time.Date(2026, 5, 4, 0, 0, 0, 0, time.UTC)),
		discardLogger(), ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	lease := core.Lease{Name: "ingest/404", Holder: "holder", Token: 1}
	ownKey := pairKey{role: RoleOffRamp, remote: 200, address: ownRamp}
	replacedKey := pairKey{role: RoleOffRamp, remote: 201, address: replacedRamp}
	fake := headerForTest(final.Number, 0xfe).Ref()
	result := discoveryResult{block: blocks[1], contracts: map[core.Address]contractRecord{
		ownRamp:      {address: ownRamp, role: RoleOffRamp, family: core.Version16, supported: true},
		replacedRamp: {address: replacedRamp, role: RoleOffRamp, family: core.Version16, supported: true},
	}, pairs: map[pairKey]pairRecord{
		ownKey:      {pairKey: ownKey, active: true, named: final.Ref()},
		replacedKey: {pairKey: replacedKey, active: true, named: fake},
	}}
	if _, err := reg.storeDiscovery(context.Background(), lease, result); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Confirm(context.Background(), lease); core.KindOf(err) != core.KindTransient {
		t.Fatalf("Confirm error = %v, want failed rediscovery", err)
	}
	var ownConfirmed, replacedConfirmed bool
	if err := pool.QueryRow(context.Background(), `SELECT confirmed FROM lane_contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, ownRamp.Bytes()).Scan(&ownConfirmed); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT confirmed FROM lane_contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, replacedRamp.Bytes()).Scan(&replacedConfirmed); err != nil {
		t.Fatal(err)
	}
	if !ownConfirmed || replacedConfirmed {
		t.Fatalf("confirmation results = own %v replaced %v", ownConfirmed, replacedConfirmed)
	}
}

func TestRecordUnknownIfEmptyChecksFence(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 405, Selector: 100, Name: "unknown-fence", DataSource: "simulated",
	})
	reg := storeTestRegistry(pool, seed, testAddress(112), &testLeaseManager{checkErr: core.ErrFenced})
	err := reg.recordUnknownIfEmpty(context.Background(), core.Lease{Name: "ingest/405", Holder: "holder", Token: 1})
	if !errors.Is(err, core.ErrFenced) {
		t.Fatalf("recordUnknownIfEmpty error = %v, want fenced", err)
	}
}

func TestUnknownReasonIsStableWhilePairAwaitsConfirmation(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 406, Selector: 100, Name: "stable-unknown", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("stable-unknown"))
	chain.Mine(1)
	genesis, ok := chain.HeaderAt(0)
	if !ok {
		t.Fatal("genesis block is missing")
	}
	router, ramp := testAddress(113), testAddress(114)
	statusCalls := 0
	chain.HandleCall(router, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
		if at.Number == genesis.Number {
			return nil, core.E(core.KindUnsupported, "eth_call", errors.New("historical state unavailable"))
		}
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			return abiOffRamps([]ccip.OffRampRef{{SourceSelector: 200, Address: ramp}}), nil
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
		default:
			statusCalls++
			return nil, core.ErrCallReverted
		}
	})
	window := &recordingWindow{}
	reg, err := New(pool, testkit.NewPinner(chain.Client()), &fixedView{final: genesis}, &testLeaseManager{},
		&recordingIncidents{}, window, testkit.NewClock(time.Date(2026, 5, 5, 0, 0, 0, 0, time.UTC)),
		discardLogger(), ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated, Watched: []core.ChainSelector{200}}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	lease := core.Lease{Name: "ingest/406", Holder: "holder", Token: 1}
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Confirm(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.CheckStatus(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	window.mu.Lock()
	reasons := slices.Clone(window.reasons)
	window.mu.Unlock()
	if len(reasons) != 3 || reasons[0] != "first pair not confirmed yet" || reasons[1] != reasons[0] || reasons[2] != reasons[0] {
		t.Fatalf("unknown reasons = %v", reasons)
	}
	if statusCalls != 0 {
		t.Fatalf("status made %d gate calls for an unconfirmed pair", statusCalls)
	}
}

type recordingWindow struct {
	core.BlockWindowWriter
	mu      sync.Mutex
	reasons []string
}

func (w *recordingWindow) SetStatus(
	_ context.Context,
	_ pgx.Tx,
	_ core.ChainID,
	_ core.ChainStatus,
	reason string,
	_ time.Time,
) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reasons = append(w.reasons, reason)
	return nil
}
