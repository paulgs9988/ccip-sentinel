package registry

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type laneMetricPair struct {
	address                              core.Address
	role                                 Role
	remote                               uint64
	active, confirmed, watched           bool
	supported                            bool
	enabled, feeQuoterEnabled            *bool
	cursed, globallyCursed, routerCursed *bool
}

type laneMetricValues map[string]float64

func TestLaneSideStatusMetricReportsEveryConclusion(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 501, Selector: 100, Name: "lane-metric", DataSource: "simulated",
	})
	metrics := prometheus.NewRegistry()
	if err := metrics.Register(newLaneStatusCollector(pool, ChainConfig{
		ChainID: seed.ChainID, ChainName: seed.Name,
	})); err != nil {
		t.Fatal(err)
	}

	clear := func(address byte, role Role, remote uint64) laneMetricPair {
		return laneMetricPair{
			address: testAddress(address), role: role, remote: remote,
			active: true, confirmed: true, watched: true, supported: true,
			enabled: boolPointer(true), feeQuoterEnabled: boolPointer(true),
			cursed: boolPointer(false), globallyCursed: boolPointer(false), routerCursed: boolPointer(false),
		}
	}
	want := func(enabled, disabled, cursed, unknown float64) laneMetricValues {
		return laneMetricValues{"enabled": enabled, "disabled": disabled, "cursed": cursed, "unknown": unknown}
	}
	tests := []struct {
		name  string
		pairs []laneMetricPair
		want  map[string]laneMetricValues
	}{
		{
			name: "offramp enabled and clear",
			pairs: func() []laneMetricPair {
				pair := clear(1, RoleOffRamp, 201)
				pair.feeQuoterEnabled = nil
				pair.supported = false
				return []laneMetricPair{pair}
			}(),
			want: map[string]laneMetricValues{"offramp/201": want(1, 0, 0, 0)},
		},
		{
			name: "fee quoter gate applies only to onramp",
			pairs: func() []laneMetricPair {
				onRamp := clear(2, RoleOnRamp, 202)
				onRamp.feeQuoterEnabled = boolPointer(false)
				offRamp := clear(3, RoleOffRamp, 203)
				offRamp.feeQuoterEnabled = nil
				return []laneMetricPair{onRamp, offRamp}
			}(),
			want: map[string]laneMetricValues{
				"onramp/202":  want(0, 1, 0, 0),
				"offramp/203": want(1, 0, 0, 0),
			},
		},
		{
			name: "enabled and cursed",
			pairs: func() []laneMetricPair {
				pair := clear(4, RoleOnRamp, 204)
				pair.cursed = boolPointer(true)
				return []laneMetricPair{pair}
			}(),
			want: map[string]laneMetricValues{"onramp/204": want(1, 0, 1, 0)},
		},
		{
			name: "curse blocks despite unanswered gate",
			pairs: func() []laneMetricPair {
				pair := clear(5, RoleOffRamp, 205)
				pair.feeQuoterEnabled = nil
				pair.cursed = nil
				pair.globallyCursed = boolPointer(true)
				return []laneMetricPair{pair}
			}(),
			want: map[string]laneMetricValues{"offramp/205": want(1, 0, 1, 0)},
		},
		{
			name: "unanswered curse gate",
			pairs: func() []laneMetricPair {
				pair := clear(6, RoleOffRamp, 206)
				pair.feeQuoterEnabled = nil
				pair.cursed = nil
				return []laneMetricPair{pair}
			}(),
			want: map[string]laneMetricValues{"offramp/206": want(1, 0, 0, 1)},
		},
		{
			name: "unanswered configuration gate",
			pairs: func() []laneMetricPair {
				pair := clear(7, RoleOffRamp, 207)
				pair.feeQuoterEnabled = nil
				pair.enabled = nil
				return []laneMetricPair{pair}
			}(),
			want: map[string]laneMetricValues{"offramp/207": want(0, 0, 0, 1)},
		},
		{
			name: "disabled pair blocks unanswered pair",
			pairs: func() []laneMetricPair {
				disabled := clear(8, RoleOffRamp, 208)
				disabled.feeQuoterEnabled = nil
				disabled.enabled = boolPointer(false)
				unanswered := clear(9, RoleOffRamp, 208)
				unanswered.feeQuoterEnabled = nil
				unanswered.enabled = nil
				return []laneMetricPair{disabled, unanswered}
			}(),
			want: map[string]laneMetricValues{"offramp/208": want(0, 1, 0, 0)},
		},
		{
			name: "unanswered pair prevents enabled conclusion",
			pairs: func() []laneMetricPair {
				enabled := clear(10, RoleOffRamp, 209)
				enabled.feeQuoterEnabled = nil
				unanswered := clear(11, RoleOffRamp, 209)
				unanswered.feeQuoterEnabled = nil
				unanswered.enabled = nil
				return []laneMetricPair{enabled, unanswered}
			}(),
			want: map[string]laneMetricValues{"offramp/209": want(0, 0, 0, 1)},
		},
		{
			name: "inactive unconfirmed and unwatched pairs omitted",
			pairs: func() []laneMetricPair {
				inactive := clear(12, RoleOffRamp, 210)
				inactive.feeQuoterEnabled = nil
				inactive.active = false
				unconfirmed := clear(13, RoleOffRamp, 211)
				unconfirmed.feeQuoterEnabled = nil
				unconfirmed.confirmed = false
				unwatched := clear(14, RoleOnRamp, 212)
				unwatched.watched = false
				return []laneMetricPair{inactive, unconfirmed, unwatched}
			}(),
			want: map[string]laneMetricValues{},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			replaceLaneMetricPairs(t, pool, seed.ChainID, test.pairs)
			assertLaneMetricValues(t, metrics, seed.Name, test.want)
		})
	}

	t.Run("offramp ignores fee quoter answer", func(t *testing.T) {
		configuration, curse := Conclusion(SideAnswers{
			Role: RoleOffRamp, Enabled: TruthTrue, FeeQuoterEnabled: TruthFalse,
			Cursed: TruthFalse, GloballyCursed: TruthFalse, RouterCursed: TruthFalse,
		})
		if configuration != ConfigEnabled || curse != CurseClear {
			t.Fatalf("Conclusion() = %q, %q; want %q, %q", configuration, curse, ConfigEnabled, CurseClear)
		}
	})

	t.Run("stored answers flip every series", func(t *testing.T) {
		pair := clear(15, RoleOnRamp, 213)
		replaceLaneMetricPairs(t, pool, seed.ChainID, []laneMetricPair{pair})
		assertLaneMetricValues(t, metrics, seed.Name,
			map[string]laneMetricValues{"onramp/213": want(1, 0, 0, 0)})
		if _, err := pool.Exec(t.Context(), `
UPDATE lane_contracts SET enabled = FALSE, cursed = TRUE
WHERE chain_id = $1 AND role = 'onramp' AND remote_selector = 213`, seed.ChainID); err != nil {
			t.Fatal(err)
		}
		assertLaneMetricValues(t, metrics, seed.Name,
			map[string]laneMetricValues{"onramp/213": want(0, 1, 1, 0)})
	})
}

func replaceLaneMetricPairs(t *testing.T, pool *pgxpool.Pool, chainID core.ChainID, pairs []laneMetricPair) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), `DELETE FROM lane_contracts WHERE chain_id = $1`, chainID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `DELETE FROM contracts WHERE chain_id = $1`, chainID); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	for _, pair := range pairs {
		var namedNumber any
		var namedHash any
		if !pair.confirmed {
			namedNumber = int64(1)
			namedHash = make([]byte, 32)
		}
		if _, err := pool.Exec(t.Context(), `
INSERT INTO contracts (
 chain_id, address, role, family, supported, unsupported_reason, origin, first_seen_at, last_seen_at
) VALUES ($1, $2, $3, '2.0', $4, CASE WHEN $4 THEN NULL ELSE 'unknown_version' END,
          'configured', $5, $5)`,
			chainID, pair.address.Bytes(), pair.role, pair.supported, now); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(), `
INSERT INTO lane_contracts (
 chain_id, role, remote_selector, address, active, confirmed, watched,
 enabled, fee_quoter_enabled, cursed, globally_cursed, router_cursed,
 named_block_number, named_block_hash, first_seen_at, last_seen_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $15)`,
			chainID, pair.role, pair.remote, pair.address.Bytes(), pair.active, pair.confirmed, pair.watched,
			pair.enabled, pair.feeQuoterEnabled, pair.cursed, pair.globallyCursed, pair.routerCursed,
			namedNumber, namedHash, now); err != nil {
			t.Fatal(err)
		}
	}
}

func assertLaneMetricValues(
	t *testing.T,
	metrics *prometheus.Registry,
	chain string,
	want map[string]laneMetricValues,
) {
	t.Helper()
	families, err := metrics.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]laneMetricValues)
	series := 0
	for _, family := range families {
		if family.GetName() != "sentinel_lane_side_status" {
			continue
		}
		if family.GetHelp() != "Lane-status/v1 conclusions for a lane side; 1 means the labeled statement holds and 0 means it does not." {
			t.Errorf("metric help = %q", family.GetHelp())
		}
		for _, metric := range family.Metric {
			labels := make(map[string]string, len(metric.Label))
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["chain"] != chain {
				t.Errorf("chain label = %q, want %q", labels["chain"], chain)
			}
			key := labels["role"] + "/" + labels["remote"]
			if got[key] == nil {
				got[key] = make(laneMetricValues)
			}
			got[key][labels["status"]] = metric.GetGauge().GetValue()
			series++
		}
	}
	if series != len(want)*4 {
		t.Errorf("series count = %d, want %d", series, len(want)*4)
	}
	for side, values := range want {
		if len(got[side]) != 4 {
			t.Errorf("%s statuses = %v, want four", side, got[side])
		}
		for _, status := range []string{"enabled", "disabled", "cursed", "unknown"} {
			if got[side][status] != values[status] {
				t.Errorf("%s status %s = %v, want %v", side, status, got[side][status], values[status])
			}
		}
	}
	if len(got) != len(want) {
		t.Errorf("sides = %v, want %v", got, want)
	}
}
