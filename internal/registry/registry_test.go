package registry

import (
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestRoleClassification(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		role      Role
		value     string
		supported bool
		family    core.MessageVersion
		reason    string
	}{
		{"onramp 1.6", RoleOnRamp, "OnRamp 1.6.0", true, core.Version16, ""},
		{"onramp suffix", RoleOnRamp, "OnRamp 1.6.2-dev", true, core.Version16, ""},
		{"onramp hyphenated suffix", RoleOnRamp, "OnRamp 1.6.2-beta-1", true, core.Version16, ""},
		{"offramp 1.6", RoleOffRamp, "OffRamp 1.6.0", true, core.Version16, ""},
		{"offramp hyphenated suffix", RoleOffRamp, "OffRamp 1.6.2-beta-1", true, core.Version16, ""},
		{"offramp 2.0", RoleOffRamp, "OffRamp 2.0.9", true, core.Version20, ""},
		{"onramp 2.0", RoleOnRamp, "OnRamp 2.0.9", true, core.Version20, ""},
		{"other role reverse", RoleOffRamp, "OnRamp 1.6.0", false, "", "unknown_version"},
		{"other role", RoleOnRamp, "OffRamp 1.6.0", false, "", "unknown_version"},
		{"legacy own role onramp", RoleOnRamp, "OnRamp 1.5.0", false, "", "older_version"},
		{"legacy own role", RoleOffRamp, "OffRamp 1.5.0", false, "", "older_version"},
		{"legacy evm own role", RoleOnRamp, "EVM2EVMOnRamp 1.2.0", false, "", "older_version"},
		{"legacy evm own role off", RoleOffRamp, "EVM2EVMOffRamp 1.2.0", false, "", "older_version"},
		{"evm at 1.6", RoleOnRamp, "EVM2EVMOnRamp 1.6.0", false, "", "unknown_version"},
		{"legacy evm other role", RoleOnRamp, "EVM2EVMOffRamp 1.5.0", false, "", "unknown_version"},
		{"future", RoleOffRamp, "OffRamp 2.1.0", false, "", "unknown_version"},
		{"future onramp", RoleOnRamp, "OnRamp 2.1.0", false, "", "unknown_version"},
		{"bad version", RoleOffRamp, "OffRamp 2.x.0", false, "", "unreadable"},
		{"bad version onramp", RoleOnRamp, "OnRamp 2.x.0", false, "", "unreadable"},
		{"leading zero major", RoleOnRamp, "OnRamp 01.6.0", false, "", "unreadable"},
		{"leading zero minor", RoleOffRamp, "OffRamp 1.06.0", false, "", "unreadable"},
		{"empty suffix", RoleOnRamp, "OnRamp 1.6.0-", false, "", "unreadable"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := classifyRamp(abiString(test.value), test.role)
			if got.supported != test.supported || got.family != test.family || got.reason != test.reason {
				t.Fatalf("classify %q as %s = supported %v family %q reason %q", test.value,
					test.role, got.supported, got.family, got.reason)
			}
		})
	}
	if got := classifyRamp([]byte{1}, RoleOnRamp); got.reason != "unreadable" {
		t.Fatalf("malformed return reason = %q", got.reason)
	}
	feeTests := []struct {
		name   string
		value  string
		family core.MessageVersion
		want   bool
	}{
		{"1.6 ramp with 1.6", "FeeQuoter 1.6.0", core.Version16, true},
		{"1.6 ramp with 2.0", "FeeQuoter 2.0.0", core.Version16, true},
		{"2.0 ramp with 2.0", "FeeQuoter 2.0.0", core.Version20, true},
		{"2.0 ramp with 1.6", "FeeQuoter 1.6.0", core.Version20, false},
		{"unknown FeeQuoter", "FeeQuoter 2.1.0", core.Version20, false},
		{"other contract", "OnRamp 2.0.0", core.Version20, false},
	}
	for _, test := range feeTests {
		t.Run("fee quoter "+test.name, func(t *testing.T) {
			if got := feeQuoterAccepted(abiString(test.value), test.family); got != test.want {
				t.Fatalf("feeQuoterAccepted(%q, %q) = %v, want %v", test.value, test.family, got, test.want)
			}
		})
	}
	roleTests := []struct {
		value string
		role  Role
		ok    bool
	}{
		{"EVM2EVMOnRamp 1.5.0", RoleOnRamp, true},
		{"EVM2EVMOffRamp 1.5.0", RoleOffRamp, true},
		{"OnRamp 2.1.0", RoleOnRamp, true},
		{"OffRamp 2.1.0", RoleOffRamp, true},
		{"EVM2EVMOnRamp 1.6.0", "", false},
		{"FooOnRamp 1.6.0", "", false},
	}
	for _, test := range roleTests {
		role, ok := roleNamedByDecoder(abiString(test.value))
		if role != test.role || ok != test.ok {
			t.Errorf("roleNamedByDecoder(%q) = %q, %v; want %q, %v", test.value, role, ok, test.role, test.ok)
		}
	}
}

func TestLaneStatusConclusion(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		answer SideAnswers
		config ConfigConclusion
		curse  CurseConclusion
	}{
		{"all clear onramp", SideAnswers{Role: RoleOnRamp, Enabled: TruthTrue, FeeQuoterEnabled: TruthTrue,
			Cursed: TruthFalse, GloballyCursed: TruthFalse, RouterCursed: TruthFalse}, ConfigEnabled, CurseClear},
		{"blocking answers decide", SideAnswers{Role: RoleOnRamp, Enabled: TruthFalse, FeeQuoterEnabled: TruthUnknown,
			Cursed: TruthTrue, GloballyCursed: TruthUnknown, RouterCursed: TruthUnknown}, ConfigDisabled, CurseActive},
		{"missing answers", SideAnswers{Role: RoleOnRamp, Enabled: TruthTrue, FeeQuoterEnabled: TruthUnknown,
			Cursed: TruthFalse, GloballyCursed: TruthUnknown, RouterCursed: TruthFalse}, ConfigUnknown, CurseUnknown},
		{"offramp has no fee gate", SideAnswers{Role: RoleOffRamp, Enabled: TruthTrue, FeeQuoterEnabled: TruthUnknown,
			Cursed: TruthFalse, GloballyCursed: TruthFalse, RouterCursed: TruthFalse}, ConfigEnabled, CurseClear},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config, curse := Conclusion(test.answer)
			if config != test.config || curse != test.curse {
				t.Fatalf("Conclusion() = %q, %q; want %q, %q", config, curse, test.config, test.curse)
			}
		})
	}
}

func TestDiscoveryConfirmationFilterAndFence(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 91, Selector: 100, Name: "registry-test", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("registry-discovery"))
	head := chain.Mine(2)[1]
	chain.SetFinalized(head.Number)

	router := testAddress(1)
	on20 := testAddress(2)
	off16a := testAddress(3)
	off20 := testAddress(4)
	off16b := testAddress(5)
	rmn := testAddress(6)
	fee20 := testAddress(7)
	arm := testAddress(8)
	extra := testAddress(11)
	offRamps := []ccip.OffRampRef{
		{SourceSelector: 200, Address: off16a},
		{SourceSelector: 200, Address: off20},
		{SourceSelector: 300, Address: off16b},
	}
	failOffRampRead := false
	var clock *testkit.Clock
	advanceListClock := false
	listClockAdvanced := false

	var callsMu sync.Mutex
	var callBlocks []core.BlockRef
	record := func(at core.BlockRef) {
		callsMu.Lock()
		callBlocks = append(callBlocks, at)
		callsMu.Unlock()
		if at != head.Ref() {
			t.Errorf("call at %v, want %v", at, head.Ref())
		}
	}
	chain.HandleCall(router, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
		record(at)
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.2.0"), nil
		case ccip.SelectorGetOffRamps:
			if advanceListClock && !listClockAdvanced {
				clock.Advance(time.Minute)
				listClockAdvanced = true
			}
			if failOffRampRead {
				return nil, core.ErrCallReverted
			}
			return abiOffRamps(offRamps), nil
		case ccip.SelectorGetOnRamp:
			remote := core.ChainSelector(binary.BigEndian.Uint64(data[28:36]))
			if remote == 200 {
				return abiAddress(on20), nil
			}
			return abiAddress(core.Address{}), nil
		case ccip.SelectorGetArmProxy:
			return abiAddress(arm), nil
		default:
			return nil, core.ErrCallReverted
		}
	})
	handleRamp := func(address core.Address, role Role, family core.MessageVersion, raw string) {
		chain.HandleCall(address, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
			record(at)
			switch selector(data) {
			case ccip.SelectorTypeAndVersion:
				return abiString(raw), nil
			case ccip.SelectorGetStaticConfig:
				return abiStatic(100, rmn, role, family), nil
			case ccip.SelectorGetDynamicConfig:
				if role == RoleOnRamp {
					return abiWords(abiAddress(fee20), abiBool(false), abiAddress(testAddress(40))), nil
				}
				return nil, core.ErrCallReverted
			default:
				return nil, core.ErrCallReverted
			}
		})
	}
	handleRamp(on20, RoleOnRamp, core.Version20, "OnRamp 2.0.0")
	handleRamp(off16a, RoleOffRamp, core.Version16, "OffRamp 1.6.2-dev")
	handleRamp(off20, RoleOffRamp, core.Version20, "OffRamp 2.0.0")
	handleRamp(off16b, RoleOffRamp, core.Version16, "OffRamp 1.6.0")
	chain.HandleCall(fee20, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
		record(at)
		return abiString("FeeQuoter 2.0.0"), nil
	})
	chain.HandleCall(extra, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
		record(at)
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("OffRamp 1.5.0"), nil
		case ccip.SelectorGetStaticConfig:
			return abiStatic(999, rmn, RoleOnRamp, core.Version16), nil
		}
		return nil, core.ErrCallReverted
	})

	clock = testkit.NewClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	leases := &testLeaseManager{}
	incidents := &recordingIncidents{}
	view := &fixedView{final: head}
	reg, err := New(pool, testkit.NewPinner(chain.Client()), view, leases, incidents,
		&testWindow{}, clock, slog.Default(),
		ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated, Watched: []core.ChainSelector{200},
			ExtraContracts: []ExtraContract{{Address: extra, Role: RoleOnRamp,
				Family: core.Version16, RemoteSelector: 600}}},
		prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	lease := core.Lease{Name: "ingest/91", Holder: "holder", Token: 1}
	changed, err := reg.Discover(context.Background(), lease)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("confirmed configured ramp did not change filter")
	}
	filter, err := reg.Filter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(filter.Addresses, []core.Address{extra}) || len(filter.Topic0) != 5 {
		t.Fatalf("initial filter = %#v", filter)
	}
	assertCounts(t, pool, 6, 5, 4)
	var storedArm []byte
	if err := pool.QueryRow(context.Background(), `SELECT arm_proxy FROM contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, router.Bytes()).Scan(&storedArm); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(storedArm, arm.Bytes()) {
		t.Fatalf("stored arm proxy = %x, want %x", storedArm, arm.Bytes())
	}
	callsMu.Lock()
	if len(callBlocks) == 0 || !slices.Equal(callBlocks, slices.Repeat([]core.BlockRef{head.Ref()}, len(callBlocks))) {
		t.Fatalf("discovery calls were not pinned to one block: %v", callBlocks)
	}
	callsMu.Unlock()

	changed, err = reg.Confirm(context.Background(), lease)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("confirmation did not signal filter change")
	}
	filter, err = reg.Filter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	wantAddresses := []core.Address{on20, off16a, off20, off16b, extra}
	slices.SortFunc(wantAddresses, compareAddress)
	if !slices.Equal(filter.Addresses, wantAddresses) || len(filter.Topic0) != 5 {
		t.Fatalf("confirmed filter = %#v", filter)
	}
	if changed, err = reg.Confirm(context.Background(), lease); err != nil || changed {
		t.Fatalf("second confirmation = changed %v, err %v", changed, err)
	}

	newOff := testAddress(9)
	offRamps = append(offRamps, ccip.OffRampRef{SourceSelector: 400, Address: newOff})
	handleRamp(newOff, RoleOffRamp, core.Version16, "OffRamp 1.6.0")
	readStartedAt := clock.Now()
	advanceListClock = true
	changed, err = reg.CheckStatus(context.Background(), lease)
	if err != nil {
		t.Fatal(err)
	}
	if changed {
		t.Fatal("new unconfirmed OffRamp changed the filter")
	}
	var rampsBlock uint64
	var rampsAt time.Time
	if err := pool.QueryRow(context.Background(), `
SELECT ramps_read_block_number, ramps_read_at FROM contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, router.Bytes()).Scan(&rampsBlock, &rampsAt); err != nil {
		t.Fatal(err)
	}
	if rampsBlock != head.Number || !rampsAt.Equal(readStartedAt) {
		t.Fatalf("ramps read record = block %d at %v", rampsBlock, rampsAt)
	}
	var newPair bool
	if err := pool.QueryRow(context.Background(), `SELECT EXISTS (
SELECT 1 FROM lane_contracts WHERE chain_id = $1 AND address = $2)`, seed.ChainID, newOff.Bytes()).Scan(&newPair); err != nil {
		t.Fatal(err)
	}
	if !newPair {
		t.Fatal("status OffRamp-list read did not trigger discovery")
	}
	var statusBefore time.Time
	if err := pool.QueryRow(context.Background(), `SELECT status_checked_at FROM lane_contracts
WHERE chain_id = $1 AND address = $2 AND remote_selector = 200`, seed.ChainID, on20.Bytes()).Scan(&statusBefore); err != nil {
		t.Fatal(err)
	}
	broken := testAddress(12)
	offRamps = append(offRamps, ccip.OffRampRef{SourceSelector: 401, Address: broken})
	chain.HandleCall(broken, func(context.Context, []byte, core.BlockRef) ([]byte, error) {
		return nil, core.E(core.KindTransient, "eth_call", errors.New("temporary ramp failure"))
	})
	clock.Advance(time.Minute)
	if _, err := reg.CheckStatus(context.Background(), lease); core.KindOf(err) != core.KindTransient {
		t.Fatalf("status-triggered discovery error = %v", err)
	}
	var rampsAfterBroken, statusAfter time.Time
	if err := pool.QueryRow(context.Background(), `SELECT ramps_read_at FROM contracts
WHERE chain_id = $1 AND address = $2`, seed.ChainID, router.Bytes()).Scan(&rampsAfterBroken); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT status_checked_at FROM lane_contracts
WHERE chain_id = $1 AND address = $2 AND remote_selector = 200`, seed.ChainID, on20.Bytes()).Scan(&statusAfter); err != nil {
		t.Fatal(err)
	}
	if !rampsAfterBroken.Equal(rampsAt) || !statusAfter.After(statusBefore) {
		t.Fatalf("failed discovery ramps/status times = %v/%v, previous %v/%v",
			rampsAfterBroken, statusAfter, rampsAt, statusBefore)
	}
	offRamps = offRamps[:len(offRamps)-1]
	clock.Advance(time.Minute)
	failOffRampRead = true
	if _, err := reg.CheckStatus(context.Background(), lease); err == nil {
		t.Fatal("failed OffRamp-list read succeeded")
	}
	var rampsAtAfter time.Time
	if err := pool.QueryRow(context.Background(), `
SELECT ramps_read_at FROM contracts WHERE chain_id = $1 AND address = $2`,
		seed.ChainID, router.Bytes()).Scan(&rampsAtAfter); err != nil {
		t.Fatal(err)
	}
	if !rampsAtAfter.Equal(rampsAt) {
		t.Fatalf("failed read changed ramps_read_at from %v to %v", rampsAt, rampsAtAfter)
	}
	var statusAfterListFailure time.Time
	if err := pool.QueryRow(context.Background(), `SELECT status_checked_at FROM lane_contracts
WHERE chain_id = $1 AND address = $2 AND remote_selector = 200`, seed.ChainID, on20.Bytes()).Scan(&statusAfterListFailure); err != nil {
		t.Fatal(err)
	}
	if !statusAfterListFailure.After(statusAfter) {
		t.Fatalf("failed list read did not refresh gates: before %v after %v", statusAfter, statusAfterListFailure)
	}
	failOffRampRead = false

	fencedOnly := testAddress(10)
	offRamps = append(offRamps, ccip.OffRampRef{SourceSelector: 500, Address: fencedOnly})
	handleRamp(fencedOnly, RoleOffRamp, core.Version16, "OffRamp 1.6.0")
	fenced := &testLeaseManager{checkErr: core.ErrFenced}
	regFenced, err := New(pool, testkit.NewPinner(chain.Client()), view, fenced, incidents,
		&testWindow{}, clock, slog.Default(),
		ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name + "-fenced", Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated, Watched: []core.ChainSelector{200}},
		prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := regFenced.Discover(context.Background(), lease); !errors.Is(err, core.ErrFenced) {
		t.Fatalf("fenced discovery error = %v", err)
	}
	var exists bool
	if err := pool.QueryRow(context.Background(), `SELECT EXISTS (
SELECT 1 FROM contracts WHERE chain_id = $1 AND address = $2)`, seed.ChainID, fencedOnly.Bytes()).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("fenced discovery stored the new ramp")
	}
}

func TestStatusReadsUnknownsAndThreshold(t *testing.T) {
	t.Parallel()
	chain := testkit.NewChain(t, 44, testkit.WithSeed("registry-status"))
	head := chain.Mine(1)[0]
	on := testAddress(20)
	off := testAddress(21)
	fee := testAddress(22)
	rmn := testAddress(23)
	arm := testAddress(24)
	on20 := testAddress(25)
	fee20 := testAddress(26)
	off20 := testAddress(27)
	chain.HandleCall(on, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		if selector(data) == ccip.SelectorGetDestChainConfig {
			return abiWords(abiUint(0), abiBool(false), abiAddress(testAddress(99))), nil
		}
		return nil, core.ErrCallReverted
	})
	chain.HandleCall(off, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorGetSourceChainConfig:
			return abiOffSource16(true, []byte{1, 2, 3}), nil
		case ccip.SelectorGetDynamicConfig:
			return abiWords(abiAddress(fee), abiUint(77), abiAddress(testAddress(98))), nil
		}
		return nil, core.ErrCallReverted
	})
	chain.HandleCall(fee, func(_ context.Context, _ []byte, _ core.BlockRef) ([]byte, error) {
		return abiUint(2), nil
	})
	chain.HandleCall(rmn, func(_ context.Context, _ []byte, _ core.BlockRef) ([]byte, error) {
		return abiBool(false), nil
	})
	chain.HandleCall(arm, func(_ context.Context, _ []byte, _ core.BlockRef) ([]byte, error) {
		return abiBool(true), nil
	})
	chain.HandleCall(on20, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		if selector(data) == ccip.SelectorGetDestChainConfig {
			return abiOnDest20(testAddress(97)), nil
		}
		return nil, core.ErrCallReverted
	})
	chain.HandleCall(fee20, func(_ context.Context, _ []byte, _ core.BlockRef) ([]byte, error) {
		return abiWords(abiBool(true), abiUint(9)), nil
	})
	chain.HandleCall(off20, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		if selector(data) == ccip.SelectorGetSourceChainConfig {
			return abiOffSource20(true, nil), nil
		}
		return nil, core.ErrCallReverted
	})
	r := &Registry{}
	results := r.readStatuses(context.Background(), chain.Client(), head.Ref(), []statusTarget{
		{pairRecord: pairRecord{pairKey: pairKey{role: RoleOnRamp, remote: 200, address: on}},
			family: core.Version16, rmnRemote: &rmn, feeQuoter: &fee},
		{pairRecord: pairRecord{pairKey: pairKey{role: RoleOffRamp, remote: 200, address: off}},
			family: core.Version16, rmnRemote: &rmn},
		{pairRecord: pairRecord{pairKey: pairKey{role: RoleOnRamp, remote: 201, address: on20}},
			family: core.Version20, rmnRemote: &rmn, feeQuoter: &fee20},
		{pairRecord: pairRecord{pairKey: pairKey{role: RoleOffRamp, remote: 201, address: off20}},
			family: core.Version20, rmnRemote: &rmn},
	}, &arm)
	if len(results) != 4 {
		t.Fatalf("got %d status results", len(results))
	}
	if results[0].enabled == nil || !*results[0].enabled || results[0].feeQuoterEnabled != nil ||
		results[0].error == nil {
		t.Fatalf("OnRamp status = %#v", results[0])
	}
	if results[0].routerCursed == nil || !*results[0].routerCursed {
		t.Fatal("Router curse was not read")
	}
	if results[1].enabled == nil || !*results[1].enabled || results[1].manualThreshold == nil ||
		*results[1].manualThreshold != 77 {
		t.Fatalf("OffRamp status = %#v", results[1])
	}
	if results[2].enabled == nil || !*results[2].enabled || results[2].feeQuoterEnabled == nil ||
		!*results[2].feeQuoterEnabled {
		t.Fatalf("2.0 OnRamp status = %#v", results[2])
	}
	if results[3].enabled == nil || *results[3].enabled {
		t.Fatalf("2.0 OffRamp with no OnRamps status = %#v", results[3])
	}
}

func TestReplacedDiscoveryIsReanchoredOrDeleted(t *testing.T) {
	for _, stillNamed := range []bool{true, false} {
		name := "deleted"
		if stillNamed {
			name = "reanchored"
		}
		t.Run(name, func(t *testing.T) {
			pool := testkit.NewDB(t)
			chain := testkit.NewChain(t, 55, testkit.WithSeed("registry-replaced-"+name))
			old := chain.Mine(2)[1]
			replacement := chain.Reorg(1, nil, nil)
			final := replacement[0]
			latest := replacement[1]
			chain.SetFinalized(final.Number)
			router := testAddress(80)
			ramp := testAddress(81)
			rmn := testAddress(82)
			chain.HandleCall(router, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
				if at.Number == final.Number {
					return nil, core.E(core.KindUnsupported, "eth_call", errors.New("historical state unavailable"))
				}
				switch selector(data) {
				case ccip.SelectorTypeAndVersion:
					return abiString("Router 1.2.0"), nil
				case ccip.SelectorGetOffRamps:
					if stillNamed {
						return abiOffRamps([]ccip.OffRampRef{{SourceSelector: 200, Address: ramp}}), nil
					}
					return abiOffRamps(nil), nil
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
					return abiStatic(100, rmn, RoleOffRamp, core.Version16), nil
				}
				return nil, core.ErrCallReverted
			})
			client := chain.Client()
			r := &Registry{
				pool:   pool,
				pinner: testkit.NewPinner(client),
				logger: slog.Default(),
				cfg: ChainConfig{ChainID: 55, ChainName: "replaced", Selector: 100,
					Router: router, DataSource: core.DataSimulated},
			}
			key := pairKey{role: RoleOffRamp, remote: 200, address: ramp}
			plan, err := r.planConfirmation(context.Background(), client, final, []pairRecord{{
				pairKey: key, named: old.Ref(),
			}})
			if err != nil {
				t.Fatal(err)
			}
			if stillNamed {
				got, ok := plan.reanchored[key]
				if !ok || got.block != latest.Ref() {
					t.Fatalf("reanchor = %#v, present %v; want %v", got, ok, latest.Ref())
				}
				if _, deleted := plan.deleted[key]; deleted {
					t.Fatal("still-named pair was deleted")
				}
			} else {
				if _, deleted := plan.deleted[key]; !deleted {
					t.Fatal("fork-only pair was not deleted")
				}
			}
		})
	}
}

func TestUnsupportedIncidentsAndFailedDiscovery(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 92, Selector: 100, Name: "registry-incidents", DataSource: "simulated",
	})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("registry-incidents"))
	chain.Mine(1)
	router := testAddress(90)
	unknown := testAddress(91)
	older := testAddress(92)
	unreadable := testAddress(93)
	mismatch := testAddress(94)
	ramps := []ccip.OffRampRef{
		{SourceSelector: 201, Address: unknown},
		{SourceSelector: 202, Address: older},
		{SourceSelector: 203, Address: unreadable},
		{SourceSelector: 204, Address: mismatch},
	}
	failList := false
	chain.HandleCall(router, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.2.0"), nil
		case ccip.SelectorGetOffRamps:
			if failList {
				return nil, core.ErrCallReverted
			}
			return abiOffRamps(ramps), nil
		case ccip.SelectorGetOnRamp:
			return abiAddress(core.Address{}), nil
		case ccip.SelectorGetArmProxy:
			return nil, core.ErrCallReverted
		}
		return nil, core.ErrCallReverted
	})
	chain.HandleCall(unknown, typeOnly("OffRamp 2.1.0"))
	chain.HandleCall(older, typeOnly("EVM2EVMOffRamp 1.5.0"))
	chain.HandleCall(unreadable, func(context.Context, []byte, core.BlockRef) ([]byte, error) {
		return nil, core.ErrCallReverted
	})
	chain.HandleCall(mismatch, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch selector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("OffRamp 1.6.0"), nil
		case ccip.SelectorGetStaticConfig:
			return abiStatic(999, testAddress(95), RoleOffRamp, core.Version16), nil
		}
		return nil, core.ErrCallReverted
	})
	clock := testkit.NewClock(time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC))
	incidents := &recordingIncidents{}
	reg, err := New(pool, testkit.NewPinner(chain.Client()), &fixedView{final: chain.Head()},
		&testLeaseManager{}, incidents, &testWindow{}, clock, slog.Default(),
		ChainConfig{ChainID: seed.ChainID, ChainName: seed.Name, Selector: seed.Selector,
			Router: router, DataSource: core.DataSimulated}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	lease := core.Lease{Name: "ingest/92", Holder: "holder", Token: 1}
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	incidents.mu.Lock()
	if len(incidents.opened) != 3 {
		incidents.mu.Unlock()
		t.Fatalf("opened %d incidents, want 3", len(incidents.opened))
	}
	reasons := make([]string, 0, 3)
	for _, incident := range incidents.opened {
		reasons = append(reasons, incident.Evidence[2].Value)
	}
	incidents.mu.Unlock()
	slices.Sort(reasons)
	if !slices.Equal(reasons, []string{"selector_mismatch", "unknown_version", "unreadable"}) {
		t.Fatalf("incident reasons = %v", reasons)
	}

	failList = true
	if _, err := reg.Discover(context.Background(), lease); err == nil {
		t.Fatal("failed discovery succeeded")
	}
	var active int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM lane_contracts WHERE chain_id = $1 AND active`,
		seed.ChainID).Scan(&active); err != nil {
		t.Fatal(err)
	}
	if active != 4 {
		t.Fatalf("failed discovery left %d active pairs, want 4", active)
	}

	failList = false
	ramps = nil
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	incidents.mu.Lock()
	resolved := len(incidents.resolved)
	incidents.mu.Unlock()
	if resolved != 3 {
		t.Fatalf("resolved %d incidents, want 3", resolved)
	}
	if _, err := reg.Discover(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	incidents.mu.Lock()
	resolvedAgain := len(incidents.resolved)
	incidents.mu.Unlock()
	if resolvedAgain != resolved {
		t.Fatalf("later discovery resolved %d incidents, want no more than %d", resolvedAgain, resolved)
	}
}

type fixedView struct{ final core.Header }

func (v *fixedView) Observe(context.Context, core.ChainClient) (core.Observation, error) {
	return core.Observation{Finalized: v.final, Head: v.final}, nil
}

type testLeaseManager struct{ checkErr error }

type testWindow struct{ core.BlockWindowWriter }

func (*testWindow) SetStatus(context.Context, pgx.Tx, core.ChainID, core.ChainStatus, string, time.Time) error {
	return nil
}

func (*testLeaseManager) Acquire(context.Context, string, string, time.Duration) (core.Lease, error) {
	return core.Lease{}, nil
}
func (*testLeaseManager) Renew(context.Context, core.Lease, time.Duration) (core.Lease, error) {
	return core.Lease{}, nil
}
func (*testLeaseManager) Release(context.Context, core.Lease) error { return nil }
func (m *testLeaseManager) CheckFence(context.Context, pgx.Tx, core.Lease) error {
	return m.checkErr
}
func (*testLeaseManager) Revoke(context.Context, pgx.Tx, string, time.Time) error { return nil }

type recordingIncidents struct {
	mu       sync.Mutex
	opened   []core.Incident
	resolved []string
}

func (s *recordingIncidents) Open(_ context.Context, _ pgx.Tx, value core.Incident) (int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opened = append(s.opened, value)
	return int64(len(s.opened)), true, nil
}
func (s *recordingIncidents) Resolve(_ context.Context, _ pgx.Tx, _ core.IncidentKind, key string,
	_ core.IncidentResolution, _ time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resolved = append(s.resolved, key)
	return true, nil
}

func assertCounts(t *testing.T, pool interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, contracts, pairs, unconfirmed int) {
	t.Helper()
	var gotContracts, gotPairs, gotUnconfirmed int
	err := pool.QueryRow(context.Background(), `SELECT
    (SELECT count(*) FROM contracts),
    (SELECT count(*) FROM lane_contracts),
    (SELECT count(*) FROM lane_contracts WHERE NOT confirmed)`).Scan(
		&gotContracts, &gotPairs, &gotUnconfirmed)
	if err != nil {
		t.Fatal(err)
	}
	if gotContracts != contracts || gotPairs != pairs || gotUnconfirmed != unconfirmed {
		t.Fatalf("counts = contracts %d pairs %d unconfirmed %d; want %d %d %d",
			gotContracts, gotPairs, gotUnconfirmed, contracts, pairs, unconfirmed)
	}
}

func testAddress(last byte) core.Address {
	var address core.Address
	address[len(address)-1] = last
	return address
}

func selector(data []byte) uint32 {
	if len(data) < 4 {
		return 0
	}
	return binary.BigEndian.Uint32(data[:4])
}

func typeOnly(value string) testkit.CallHandler {
	return func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		if selector(data) == ccip.SelectorTypeAndVersion {
			return abiString(value), nil
		}
		return nil, core.ErrCallReverted
	}
}

func abiUint(value uint64) []byte {
	word := make([]byte, 32)
	binary.BigEndian.PutUint64(word[24:], value)
	return word
}

func abiBool(value bool) []byte {
	if value {
		return abiUint(1)
	}
	return abiUint(0)
}

func abiAddress(address core.Address) []byte {
	word := make([]byte, 32)
	copy(word[12:], address[:])
	return word
}

func abiWords(words ...[]byte) []byte {
	var result []byte
	for _, word := range words {
		result = append(result, word...)
	}
	return result
}

func abiString(value string) []byte {
	padded := (len(value) + 31) &^ 31
	result := make([]byte, 64+padded)
	copy(result, abiUint(32))
	copy(result[32:], abiUint(uint64(len(value))))
	copy(result[64:], value)
	return result
}

func abiOffRamps(ramps []ccip.OffRampRef) []byte {
	result := abiWords(abiUint(32), abiUint(uint64(len(ramps))))
	for _, ramp := range ramps {
		result = append(result, abiUint(uint64(ramp.SourceSelector))...)
		result = append(result, abiAddress(ramp.Address)...)
	}
	return result
}

func abiStatic(selector core.ChainSelector, rmn core.Address, role Role, family core.MessageVersion) []byte {
	if role == RoleOnRamp {
		if family == core.Version16 {
			return abiWords(abiUint(uint64(selector)), abiAddress(rmn), abiAddress(testAddress(60)), abiAddress(testAddress(61)))
		}
		return abiWords(abiUint(uint64(selector)), abiAddress(rmn), abiUint(1), abiAddress(testAddress(61)))
	}
	if family == core.Version16 {
		return abiWords(abiUint(uint64(selector)), abiUint(1), abiAddress(rmn), abiAddress(testAddress(62)), abiAddress(testAddress(63)))
	}
	return abiWords(abiUint(uint64(selector)), abiUint(1), abiAddress(rmn), abiAddress(testAddress(62)), abiUint(1))
}

func abiOffSource16(enabled bool, onRamp []byte) []byte {
	result := make([]byte, 32+5*32+64)
	copy(result, abiUint(32))
	base := 32
	copy(result[base:], abiAddress(testAddress(70)))
	copy(result[base+32:], abiBool(enabled))
	copy(result[base+64:], abiUint(1))
	copy(result[base+96:], abiBool(false))
	copy(result[base+128:], abiUint(160))
	copy(result[base+160:], abiUint(uint64(len(onRamp))))
	copy(result[base+192:], onRamp)
	return result
}

func abiOnDest20(router core.Address) []byte {
	result := make([]byte, 32+14*32)
	copy(result, abiUint(32))
	base := 32
	copy(result[base:], abiAddress(router))
	copy(result[base+32:], abiUint(1))
	copy(result[base+64:], abiUint(20))
	copy(result[base+96:], abiBool(false))
	copy(result[base+128:], abiUint(1))
	copy(result[base+160:], abiUint(2))
	copy(result[base+192:], abiUint(3))
	copy(result[base+224:], abiAddress(testAddress(71)))
	copy(result[base+256:], abiUint(11*32))
	copy(result[base+288:], abiUint(12*32))
	copy(result[base+320:], abiUint(13*32))
	return result
}

func abiOffSource20(enabled bool, onRamp []byte) []byte {
	result := make([]byte, 32+11*32)
	copy(result, abiUint(32))
	base := 32
	copy(result[base:], abiAddress(testAddress(72)))
	copy(result[base+32:], abiBool(enabled))
	copy(result[base+64:], abiUint(5*32))
	copy(result[base+96:], abiUint(9*32))
	copy(result[base+128:], abiUint(10*32))
	array := base + 5*32
	if len(onRamp) == 0 {
		copy(result[array:], abiUint(0))
	} else {
		copy(result[array:], abiUint(1))
		copy(result[array+32:], abiUint(32))
		copy(result[array+64:], abiUint(uint64(len(onRamp))))
		copy(result[array+96:], onRamp)
	}
	return result
}
