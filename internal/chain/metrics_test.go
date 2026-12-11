package chain

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestStoreCollectorReportsCommittedPositionAndAllStatusValues(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 711, Name: "metric-chain"})
	registry := prometheus.NewRegistry()
	store, err := NewStore(pool, registry)
	if err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	headers := chainHeaders(t, seed.ChainID, 8)
	safe := headers[6].Ref()
	requireTx(t, pool, func(tx pgx.Tx) error {
		if err := store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: seed.ChainID, ObservedAt: storeTestTime,
			Head: headers[8], Safe: &safe, Finalized: headers[5],
		}); err != nil {
			return err
		}
		if err := store.SetVerified(context.Background(), tx, seed.ChainID, 4, storeTestTime); err != nil {
			return err
		}
		return store.SetStatus(context.Background(), tx, seed.ChainID, core.ChainLive, "", storeTestTime)
	})

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather(): %v", err)
	}
	byName := metricFamiliesByName(families)
	assertGaugeValue(t, byName["sentinel_chain_head_block"], "", 8)
	assertGaugeValue(t, byName["sentinel_chain_safe_block"], "", 6)
	assertGaugeValue(t, byName["sentinel_chain_finalized_block"], "", 5)
	assertGaugeValue(t, byName["sentinel_chain_verified_block"], "", 4)
	assertGaugeValue(t, byName["sentinel_chain_head_timestamp_seconds"], "",
		float64(headers[8].Time.Unix()))
	statusFamily := byName["sentinel_chain_status"]
	if statusFamily == nil || len(statusFamily.Metric) != len(chainStatuses) {
		t.Fatalf("status metrics = %#v, want %d samples", statusFamily, len(chainStatuses))
	}
	for _, status := range chainStatuses {
		want := 0.0
		if status == core.ChainLive {
			want = 1
		}
		assertGaugeValue(t, statusFamily, string(status), want)
	}
}

func TestStoreCollectorOmitsUnrecordedPositionValues(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 712, Name: "status-only"})
	registry := prometheus.NewRegistry()
	store, err := NewStore(pool, registry)
	if err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetStatus(context.Background(), tx, seed.ChainID, core.ChainSyncing, "", storeTestTime)
	})
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather(): %v", err)
	}
	byName := metricFamiliesByName(families)
	for _, name := range []string{
		"sentinel_chain_head_block", "sentinel_chain_safe_block", "sentinel_chain_finalized_block",
		"sentinel_chain_verified_block", "sentinel_chain_head_timestamp_seconds",
	} {
		if byName[name] != nil {
			t.Fatalf("unexpected metric family %s for an unrecorded value", name)
		}
	}
	if byName["sentinel_chain_status"] == nil {
		t.Fatal("missing status metrics")
	}
}

func TestStoreCollectorReportsQueryFailureAsInvalidMetric(t *testing.T) {
	pool := testkit.NewDB(t)
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 713})
	registry := prometheus.NewRegistry()
	if _, err := NewStore(pool, registry); err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	pool.Close()
	if _, err := registry.Gather(); err == nil {
		t.Fatal("Gather() error = nil, want invalid metric from failed query")
	}
}

func metricFamiliesByName(families []*dto.MetricFamily) map[string]*dto.MetricFamily {
	result := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result
}

func assertGaugeValue(t *testing.T, family *dto.MetricFamily, status string, want float64) {
	t.Helper()
	if family == nil {
		t.Fatalf("metric family is missing")
	}
	for _, metric := range family.Metric {
		if metricLabel(metric.Label, "chain") != "metric-chain" {
			continue
		}
		if status != "" && metricLabel(metric.Label, "status") != status {
			continue
		}
		if metric.GetGauge().GetValue() != want {
			t.Fatalf("metric %s{%q,%q} = %v, want %v",
				family.GetName(), "metric-chain", status, metric.GetGauge().GetValue(), want)
		}
		return
	}
	t.Fatalf("metric %s{%q,%q} not found", family.GetName(), "metric-chain", status)
}
