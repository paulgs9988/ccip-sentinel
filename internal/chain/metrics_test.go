package chain

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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

func TestNewStoreRejectsASecondCollectorOnTheSameRegistry(t *testing.T) {
	firstPool := testkit.NewDB(t)
	secondPool := testkit.NewDB(t)
	registry := prometheus.NewRegistry()
	if _, err := NewStore(firstPool, registry); err != nil {
		t.Fatalf("first NewStore(): %v", err)
	}
	if _, err := NewStore(secondPool, registry); core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("second NewStore() error = %v, want KindInvalidRequest", err)
	}
}

func TestStoreCollectorReportsEveryChain(t *testing.T) {
	pool := testkit.NewDB(t)
	first := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 714, Name: "metric-one"})
	second := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 715, Name: "metric-two"})
	registry := prometheus.NewRegistry()
	store, err := NewStore(pool, registry)
	if err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	for i, seed := range []testkit.ChainSeed{first, second} {
		headers := chainHeaders(t, seed.ChainID, 5+i)
		requireTx(t, pool, func(tx pgx.Tx) error {
			return store.SetPosition(context.Background(), tx, core.PositionUpdate{
				ChainID: seed.ChainID, ObservedAt: storeTestTime,
				Head: headers[5+i], Finalized: headers[2],
			})
		})
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather(): %v", err)
	}
	head := metricFamiliesByName(families)["sentinel_chain_head_block"]
	assertGaugeValueForChain(t, head, "metric-one", "", 5)
	assertGaugeValueForChain(t, head, "metric-two", "", 6)
}

func TestStoreCollectorBoundsAQueryBlockedByAHeldRowTransaction(t *testing.T) {
	pool, databaseURL := testkit.NewDBURL(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 716, Name: "blocked-metric"})
	store, err := NewStore(pool, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetStatus(context.Background(), tx, seed.ChainID, core.ChainSyncing, "", storeTestTime)
	})

	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatalf("ParseConfig(): %v", err)
	}
	config.MaxConns = 1
	limitedPool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatalf("NewWithConfig(): %v", err)
	}
	t.Cleanup(limitedPool.Close)
	registry := prometheus.NewRegistry()
	if _, err := NewStore(limitedPool, registry); err != nil {
		t.Fatalf("NewStore(limited): %v", err)
	}
	held, err := limitedPool.Begin(context.Background())
	if err != nil {
		t.Fatalf("Begin(): %v", err)
	}
	t.Cleanup(func() { _ = held.Rollback(context.Background()) })
	if _, err := held.Exec(context.Background(),
		`SELECT chain_id FROM chain_state WHERE chain_id = $1 FOR UPDATE`, seed.ChainID); err != nil {
		t.Fatalf("hold chain_state row: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, gatherErr := registry.Gather()
		done <- gatherErr
	}()
	bound, cancel := context.WithTimeout(context.Background(), stateCollectionTimeout+time.Second)
	defer cancel()
	select {
	case gatherErr := <-done:
		if gatherErr == nil {
			t.Fatal("Gather() error = nil, want invalid metric after collection deadline")
		}
	case <-bound.Done():
		t.Fatal("Collect did not return within its two-second query deadline")
	}
}

func TestStoreCollectorBoundsAQueryThatWaitsForATableLock(t *testing.T) {
	pool := testkit.NewDB(t)
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 717, Name: "locked-metric"})
	registry := prometheus.NewRegistry()
	if _, err := NewStore(pool, registry); err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	// A row lock does not make a plain read wait. An exclusive lock on the
	// table does, so here the collector's query itself cannot finish.
	held, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("Begin(): %v", err)
	}
	t.Cleanup(func() { _ = held.Rollback(context.Background()) })
	if _, err := held.Exec(context.Background(), `LOCK TABLE chain_state IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatalf("lock chain_state: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, gatherErr := registry.Gather()
		done <- gatherErr
	}()
	bound, cancel := context.WithTimeout(context.Background(), stateCollectionTimeout+time.Second)
	defer cancel()
	select {
	case gatherErr := <-done:
		if gatherErr == nil {
			t.Fatal("Gather() error = nil, want invalid metric after collection deadline")
		}
	case <-bound.Done():
		t.Fatal("Collect did not return within its two-second query deadline")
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
	assertGaugeValueForChain(t, family, "metric-chain", status, want)
}

func assertGaugeValueForChain(
	t *testing.T,
	family *dto.MetricFamily,
	chain string,
	status string,
	want float64,
) {
	t.Helper()
	if family == nil {
		t.Fatalf("metric family is missing")
	}
	for _, metric := range family.Metric {
		if metricLabel(metric.Label, "chain") != chain {
			continue
		}
		if status != "" && metricLabel(metric.Label, "status") != status {
			continue
		}
		if metric.GetGauge().GetValue() != want {
			t.Fatalf("metric %s{%q,%q} = %v, want %v",
				family.GetName(), chain, status, metric.GetGauge().GetValue(), want)
		}
		return
	}
	t.Fatalf("metric %s{%q,%q} not found", family.GetName(), chain, status)
}
