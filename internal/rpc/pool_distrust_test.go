package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

func TestPoolDistrustMetrics(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	pool := newDistrustTestPool(t, registry, clock, "chain", "provider-one", "provider-two")

	client, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	other, releaseOther, err := pool.PinOther(context.Background(), client)
	if err != nil {
		t.Fatal(err)
	}
	releaseOther()
	release()

	otherRegistry := prometheus.NewRegistry()
	otherPool := newDistrustTestPool(t, otherRegistry, clock, "other-chain", "other-provider")
	foreign, releaseForeign, err := otherPool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	releaseForeign()

	pool.Distrust(foreign, errors.New("foreign contradiction"))
	pool.Distrust(pool, errors.New("plain client contradiction"))
	if _, found := metricSample(t, registry, "sentinel_rpc_provider_distrusted_total", map[string]string{
		"chain": "chain", "provider": "provider-one",
	}); found {
		t.Fatal("distrust counter appeared before a provider was distrusted")
	}
	if _, found := metricSample(t, otherRegistry, "sentinel_rpc_provider_distrusted_total", map[string]string{
		"chain": "other-chain", "provider": "other-provider",
	}); found {
		t.Fatal("foreign pool distrust counter changed")
	}

	pool.Distrust(client, errors.New("first contradiction"))
	assertDistrustMetric(t, registry, "chain", "provider-one", 1)
	assertDistrustMetric(t, registry, "chain", providerName(other), 0)

	pool.Distrust(client, errors.New("second contradiction"))
	assertDistrustMetric(t, registry, "chain", "provider-one", 2)
}

func TestPoolDistrustLogsWarningWithoutProviderURL(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	defer slog.SetDefault(previous)

	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	pathMarker := "recognisable-provider-path-marker"
	server := testServer(t, defaultScript(1, poolTestStart))
	pool, err := NewPool(1, PoolConfig{}, []ProviderConfig{{
		Name: "safe-provider", URL: server.URL + "/" + pathMarker,
	}}, nil, clock, seededJitter(1, 2), registry, "chain")
	if err != nil {
		t.Fatal(err)
	}
	client, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()

	pool.Distrust(pool, errors.New("plain client contradiction"))
	pool.Distrust(client, errors.New("recorded block contradicted"))
	pool.Distrust(client, nil)

	if strings.Contains(output.String(), pathMarker) || strings.Contains(output.String(), server.URL) {
		t.Fatalf("provider URL leaked in log: %s", output.String())
	}
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("log lines=%d output=%s", len(lines), output.String())
	}
	wantReasons := []string{"recorded block contradicted", "no reason given"}
	for i, line := range lines {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode log line %d: %v", i, err)
		}
		for key, want := range map[string]string{
			"level": "WARN", "msg": "RPC provider distrusted", "chain": "chain",
			"provider": "safe-provider", "reason": wantReasons[i],
		} {
			if got := record[key]; got != want {
				t.Errorf("log line %d %s=%v, want %q", i, key, got, want)
			}
		}
	}
}

func newDistrustTestPool(
	t *testing.T,
	registry *prometheus.Registry,
	clock *testkit.Clock,
	chainName string,
	providerNames ...string,
) *Pool {
	t.Helper()
	configs := make([]ProviderConfig, len(providerNames))
	for i, name := range providerNames {
		server := testServer(t, defaultScript(1, poolTestStart))
		configs[i] = ProviderConfig{Name: name, URL: server.URL}
	}
	pool, err := NewPool(1, PoolConfig{}, configs, nil, clock, seededJitter(1, 2), registry, chainName)
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func assertDistrustMetric(t *testing.T, registry *prometheus.Registry, chain, provider string, want float64) {
	t.Helper()
	got := metricValue(t, registry, "sentinel_rpc_provider_distrusted_total", map[string]string{
		"chain": chain, "provider": provider,
	})
	if got != want {
		t.Fatalf("distrust counter for %s=%v, want %v", provider, got, want)
	}
}
