package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

var providerGaugeNames = []string{
	"sentinel_rpc_circuit_state",
	"sentinel_rpc_provider_head_block",
	"sentinel_rpc_provider_healthy",
	"sentinel_rpc_method_unavailable",
}

func TestProviderGaugeLifecycleT1NeverRun(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	pool := newLifecyclePool(t, registry, clock, 1, "chain-one", "provider-one", defaultScript(10, poolTestStart), PoolConfig{})
	if _, err := pool.HeaderByNumber(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if statuses := pool.ProviderStatuses(); len(statuses) != 1 || statuses[0].Name != "provider-one" {
		t.Fatalf("provider statuses=%+v", statuses)
	}
	assertNoProviderGauges(t, registry)
	if value, found := metricSample(t, registry, "sentinel_rpc_requests_total", map[string]string{
		"chain": "chain-one", "provider": "provider-one", "method": "eth_getBlockByNumber", "outcome": "ok",
	}); !found || value != 1 {
		t.Fatalf("request counter: value=%v found=%t", value, found)
	}
}

func TestProviderGaugeLifecycleT2ActiveRunTracksCircuit(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	pool := newLifecyclePool(t, registry, clock, 1, "chain-one", "provider-one", defaultScript(10, poolTestStart),
		PoolConfig{FailureThreshold: 1, ProbeInterval: time.Minute})
	cancel, done := startLifecycleRun(t, clock, pool, 1)

	labels := map[string]string{"chain": "chain-one", "provider": "provider-one"}
	if value, found := metricSample(t, registry, "sentinel_rpc_circuit_state", labels); !found || value != 0 {
		t.Fatalf("closed circuit gauge: value=%v found=%t", value, found)
	}
	if value, found := metricSample(t, registry, "sentinel_rpc_provider_head_block", labels); !found || value != 10 {
		t.Fatalf("head gauge: value=%v found=%t", value, found)
	}
	if _, found := metricSample(t, registry, "sentinel_rpc_provider_healthy", labels); !found {
		t.Fatal("healthy gauge is absent")
	}
	pool.providers[0].makeMethodUnavailable("eth_getLogs")
	methodLabels := map[string]string{"chain": "chain-one", "provider": "provider-one", "method": "eth_getLogs"}
	if value, found := metricSample(t, registry, "sentinel_rpc_method_unavailable", methodLabels); !found || value != 1 {
		t.Fatalf("method gauge: value=%v found=%t", value, found)
	}
	pool.providers[0].observe("eth_call", 0, &core.Error{Kind: core.KindTransient})
	if value, found := metricSample(t, registry, "sentinel_rpc_circuit_state", labels); !found || value != 2 {
		t.Fatalf("open circuit gauge: value=%v found=%t", value, found)
	}

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error=%v", err)
	}
}

func TestProviderGaugeLifecycleT3ReturnedRunRejectsLateRequestGauge(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseRequest := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseRequest)
	script := defaultScript(10, poolTestStart)
	pool := newLifecyclePool(t, registry, clock, 1, "chain-one", "provider-one", script,
		PoolConfig{FailureThreshold: 1, MaxAttempts: 1, ProbeInterval: time.Minute})
	if err := pool.providers[0].ensureVerified(context.Background()); err != nil {
		t.Fatal(err)
	}
	pool.providers[0].mu.Lock()
	pool.providers[0].lastHeadAt = clock.Now()
	pool.providers[0].mu.Unlock()
	script.handle = func(w http.ResponseWriter, call rpcCall) bool {
		if call.Method != "eth_getBlockByNumber" {
			return false
		}
		close(entered)
		<-release
		_ = json.NewEncoder(w).Encode(response(call.ID, headerAt(11, poolTestStart)))
		return true
	}
	cancel, runDone := startLifecycleRun(t, clock, pool, 1)
	requestDone := make(chan error, 1)
	go func() {
		_, err := pool.HeaderByTag(context.Background(), core.TagLatest)
		requestDone <- err
	}()
	<-entered
	cancel()
	if err := <-runDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error=%v", err)
	}
	assertNoProviderGauges(t, registry)
	releaseRequest()
	if err := <-requestDone; err != nil {
		t.Fatal(err)
	}
	assertNoProviderGauges(t, registry)
	if value, found := metricSample(t, registry, "sentinel_rpc_requests_total", map[string]string{
		"chain": "chain-one", "provider": "provider-one", "method": "eth_getBlockByNumber", "outcome": "ok",
	}); !found || value != 1 {
		t.Fatalf("request counter: value=%v found=%t", value, found)
	}
}

func TestProviderGaugeLifecycleT4SecondRunRestoresCurrentState(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	pool := newLifecyclePool(t, registry, clock, 1, "chain-one", "provider-one", defaultScript(10, poolTestStart),
		PoolConfig{FailureThreshold: 1, ProbeInterval: time.Minute})
	cancelFirst, firstDone := startLifecycleRun(t, clock, pool, 1)
	cancelFirst()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("first Run error=%v", err)
	}
	pool.providers[0].observe("eth_call", 0, &core.Error{Kind: core.KindTransient})
	assertNoProviderGauges(t, registry)

	cancelSecond, secondDone := startLifecycleRun(t, clock, pool, 1)
	labels := map[string]string{"chain": "chain-one", "provider": "provider-one"}
	if value, found := metricSample(t, registry, "sentinel_rpc_circuit_state", labels); !found || value != 2 {
		t.Fatalf("restored circuit gauge: value=%v found=%t", value, found)
	}
	cancelSecond()
	if err := <-secondDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("second Run error=%v", err)
	}
}

func TestProviderGaugeLifecycleT5RunEndIsPoolScoped(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	first := newLifecyclePool(t, registry, clock, 1, "chain-one", "provider-one", defaultScript(10, poolTestStart),
		PoolConfig{ProbeInterval: time.Minute})
	secondScript := defaultScript(20, poolTestStart)
	secondScript.chainID = 2
	second := newLifecyclePool(t, registry, clock, 2, "chain-two", "provider-two", secondScript,
		PoolConfig{ProbeInterval: time.Minute})
	cancelFirst, firstDone := startLifecycleRun(t, clock, first, 1)
	cancelSecond, secondDone := startLifecycleRun(t, clock, second, 2)

	cancelFirst()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("first Run error=%v", err)
	}
	assertNoProviderGauges(t, registry)
	if _, found := metricSample(t, registry, "sentinel_rpc_circuit_state", map[string]string{
		"chain": "chain-two", "provider": "provider-two",
	}); !found {
		t.Fatal("second pool gauge was removed")
	}

	cancelSecond()
	if err := <-secondDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("second Run error=%v", err)
	}
}

func newLifecyclePool(
	t *testing.T,
	registry *prometheus.Registry,
	clock *testkit.Clock,
	chain core.ChainID,
	chainName, providerName string,
	script *scriptedRPC,
	config PoolConfig,
) *Pool {
	t.Helper()
	server := testServer(t, script)
	pool, err := NewPool(chain, config, []ProviderConfig{{Name: providerName, URL: server.URL,
		RatePerSecond: 1_000_000, Burst: 100, MaxConcurrency: 10}}, nil, clock,
		seededJitter(uint64(chain), uint64(chain)+1), registry, chainName)
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func startLifecycleRun(t *testing.T, clock *testkit.Clock, pool *Pool, waiters int) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- pool.Run(ctx) }()
	if err := clock.AwaitWaiters(context.Background(), waiters); err != nil {
		cancel()
		t.Fatal(err)
	}
	return cancel, done
}

func assertNoProviderGauges(t *testing.T, registry *prometheus.Registry) {
	t.Helper()
	for _, name := range providerGaugeNames {
		if _, found := metricSample(t, registry, name, map[string]string{"chain": "chain-one"}); found {
			t.Errorf("%s still has a sample for chain-one", name)
		}
	}
}

func metricSample(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.Metric {
			matched := true
			for key, value := range labels {
				found := false
				for _, pair := range metric.Label {
					if pair.GetName() == key && pair.GetValue() == value {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if matched {
				switch {
				case metric.Gauge != nil:
					return metric.Gauge.GetValue(), true
				case metric.Counter != nil:
					return metric.Counter.GetValue(), true
				}
			}
		}
	}
	return 0, false
}
