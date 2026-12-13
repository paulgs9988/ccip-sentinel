package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

func TestPoolConcurrencyLimitUnderParallelCallers(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	entered := make(chan struct{}, 4)
	waiting := make(chan struct{}, 2)
	ready := make(chan struct{}, 4)
	start := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	var active, maximum atomic.Int32
	script := defaultScript(10, poolTestStart)
	script.handle = func(w http.ResponseWriter, call rpcCall) bool {
		if call.Method != "eth_getBlockByNumber" {
			return false
		}
		now := active.Add(1)
		for {
			old := maximum.Load()
			if now <= old || maximum.CompareAndSwap(old, now) {
				break
			}
		}
		entered <- struct{}{}
		<-release
		active.Add(-1)
		_ = json.NewEncoder(w).Encode(response(call.ID, headerAt(7, poolTestStart)))
		return true
	}
	server := testServer(t, script)
	// Registered after the server so that it runs first: closing the server
	// waits for handlers, and a failed test would otherwise leave them held.
	t.Cleanup(releaseAll)
	pool, err := NewPool(1, PoolConfig{}, []ProviderConfig{{Name: "p", URL: server.URL, RatePerSecond: 1000,
		Burst: 20, MaxConcurrency: 2}}, nil, clock, seededJitter(1, 2), prometheus.NewRegistry(), "chain")
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.providers[0].ensureVerified(context.Background()); err != nil {
		t.Fatal(err)
	}
	pool.providers[0].onConcurrencyWait = func() { waiting <- struct{}{} }
	done := make(chan error, 4)
	for range 4 {
		go func() {
			ready <- struct{}{}
			<-start
			_, callErr := pool.HeaderByNumber(context.Background(), 7)
			done <- callErr
		}()
	}
	for range 4 {
		<-ready
	}
	close(start)
	<-entered
	<-entered
	for range 2 {
		select {
		case <-waiting:
		case <-entered:
			t.Fatal("server admitted a caller beyond the concurrency limit")
		}
	}
	if got := maximum.Load(); got != 2 {
		t.Fatalf("maximum concurrency before release=%d", got)
	}
	releaseAll()
	for range 4 {
		if callErr := <-done; callErr != nil {
			t.Fatal(callErr)
		}
	}
	if maximum.Load() != 2 {
		t.Fatalf("maximum concurrency=%d", maximum.Load())
	}
}

func TestPoolFullJitterBoundsAndMaxAttempts(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxAttempts: 4, BaseBackoff: time.Second, MaxBackoff: 8 * time.Second,
		FailureThreshold: 100}, defaultScript(1, poolTestStart))
	for attempt := 1; attempt <= 4; attempt++ {
		delay := pool.retryDelay(attempt, errors.New("failed"))
		if upper := doubled(time.Second, attempt, 8*time.Second); delay < 0 || delay > upper {
			t.Fatalf("attempt %d delay=%s upper=%s", attempt, delay, upper)
		}
	}
	if err := pool.providers[0].ensureVerified(context.Background()); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	done := make(chan error, 1)
	go func() {
		_, err := executePool(context.Background(), pool, requestRequirement{method: "eth_call"}, nil,
			func(context.Context, *Endpoint) (struct{}, error) {
				calls.Add(1)
				return struct{}{}, &core.Error{Kind: core.KindTransient, Op: "eth_call"}
			})
		done <- err
	}()
	for range 3 {
		if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		clock.Advance(8 * time.Second)
	}
	if err := <-done; core.KindOf(err) != core.KindTransient {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
	if calls.Load() != 4 {
		t.Fatalf("attempts=%d", calls.Load())
	}
}

func TestPoolNoRetryForTerminalKinds(t *testing.T) {
	for _, kind := range []core.ErrorKind{core.KindRangeTooLarge, core.KindResponseTooLarge, core.KindInvalidRequest, core.KindFatal} {
		t.Run(kind.String(), func(t *testing.T) {
			clock := testkit.NewClock(poolTestStart)
			pool := newTestPool(t, clock, PoolConfig{}, defaultScript(1, poolTestStart))
			if err := pool.providers[0].ensureVerified(context.Background()); err != nil {
				t.Fatal(err)
			}
			calls := 0
			_, err := executePool(context.Background(), pool, requestRequirement{method: "eth_call"}, nil,
				func(context.Context, *Endpoint) (struct{}, error) {
					calls++
					return struct{}{}, &core.Error{Kind: kind}
				})
			if core.KindOf(err) != kind || calls != 1 {
				t.Fatalf("kind=%s calls=%d err=%v", core.KindOf(err), calls, err)
			}
		})
	}
}

func TestPoolUnsupportedFailsOverUnpinnedAndReturnsPinned(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	unsupported := defaultScript(10, poolTestStart)
	unsupported.handle = func(w http.ResponseWriter, call rpcCall) bool {
		if call.Method != "eth_getBlockByNumber" {
			return false
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID,
			"error": map[string]any{"code": -32601, "message": "method not found"}})
		return true
	}
	pool := newTestPool(t, clock, PoolConfig{}, unsupported, defaultScript(10, poolTestStart))
	if _, err := pool.HeaderByNumber(context.Background(), 7); err != nil {
		t.Fatal(err)
	}
	pinned, release, err := newPinnedClient(pool, pool.providers[0])
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := pinned.HeaderByNumber(context.Background(), 7); core.KindOf(err) != core.KindUnsupported {
		t.Fatalf("pinned kind=%s err=%v", core.KindOf(err), err)
	}
}

func TestPoolMethodUnavailabilityCooldownDoublingAndCap(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MethodFailureThreshold: 2, MethodCooldown: time.Minute,
		MaxMethodCooldown: 2 * time.Minute, FailureThreshold: 100}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	failure := &core.Error{Kind: core.KindUnsupported}
	for range 2 {
		p.observe("eth_getLogs", 0, failure)
	}
	h := p.methods["eth_getLogs"]
	if got := h.unavailableUntil.Sub(clock.Now()); got != time.Minute {
		t.Fatalf("first cooldown=%s", got)
	}
	clock.Advance(time.Minute)
	if !p.usable(requestRequirement{method: "eth_getLogs"}, clock.Now()) {
		t.Fatal("method did not cool down")
	}
	for range 2 {
		p.observe("eth_getLogs", 0, failure)
	}
	if got := h.unavailableUntil.Sub(clock.Now()); got != 2*time.Minute {
		t.Fatalf("second cooldown=%s", got)
	}
	clock.Advance(2 * time.Minute)
	_ = p.usable(requestRequirement{method: "eth_getLogs"}, clock.Now())
	for range 2 {
		p.observe("eth_getLogs", 0, failure)
	}
	if got := h.unavailableUntil.Sub(clock.Now()); got != 2*time.Minute {
		t.Fatalf("capped cooldown=%s", got)
	}
}

func TestPoolSingleBlockRangeLimitMakesMethodUnavailable(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	script := defaultScript(100, poolTestStart)
	script.handle = func(w http.ResponseWriter, call rpcCall) bool {
		if call.Method != "eth_getLogs" {
			return false
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID,
			"error": map[string]any{"code": -32005, "message": "maximum block range is 100"}})
		return true
	}
	pool := newTestPool(t, clock, PoolConfig{}, script)
	address, parseErr := core.ParseAddress(addressHex(1))
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	_, _, err := pool.Logs(context.Background(), core.LogFilter{Addresses: []core.Address{address}}, 50, 50)
	if core.KindOf(err) != core.KindUnsupported {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
	if pool.providers[0].usable(requestRequirement{method: "eth_getLogs"}, clock.Now()) {
		t.Fatal("single-block refusal did not make method unavailable")
	}
}

func TestPoolHistoryFloorRememberedAndNearHeadRefusalIsNotFloor(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{HistoryFloorSlack: 10}, defaultScript(100, poolTestStart), defaultScript(100, poolTestStart))
	oldProvider, nearProvider := pool.providers[0], pool.providers[1]
	oldProvider.recordHead(core.Header{Number: 100, Time: poolTestStart})
	nearProvider.recordHead(core.Header{Number: 100, Time: poolTestStart})
	refusal := &core.Error{Kind: core.KindUnsupported, Err: errAccessRefusal}
	pool.handleRequestSpecificFailure(oldProvider, requestRequirement{method: "eth_getLogs", from: 1, to: 50, hasRange: true}, refusal)
	if oldProvider.usable(requestRequirement{method: "eth_getLogs", from: 1, to: 50, hasRange: true}, clock.Now()) {
		t.Fatal("history floor did not exclude old range")
	}
	if !oldProvider.usable(requestRequirement{method: "eth_getLogs", from: 90, to: 100, hasRange: true}, clock.Now()) {
		t.Fatal("history floor excluded newer range")
	}
	oldRequest := requestRequirement{method: "eth_getLogs", from: 1, to: 50, hasRange: true}
	if selected := pool.selectProvider(oldRequest, nil); selected != nearProvider {
		t.Fatalf("old request selected %v instead of alternate provider", selected)
	}
	pool.handleRequestSpecificFailure(nearProvider, requestRequirement{method: "eth_getLogs", from: 95, to: 95, hasRange: true}, refusal)
	h := nearProvider.methods["eth_getLogs"]
	if h.historyKnown || h.unavailableUntil.IsZero() {
		t.Fatalf("near-head state=%+v", h)
	}
}

func TestPoolChainIDMismatchDisablesProvider(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	wrong := defaultScript(1, poolTestStart)
	wrong.chainID = 2
	pool := newTestPool(t, clock, PoolConfig{}, wrong)
	_, err := pool.HeaderByNumber(context.Background(), 1)
	if core.KindOf(err) != core.KindFatal {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
	if !pool.providers[0].disabled || pool.selectProvider(requestRequirement{}, nil) != nil {
		t.Fatal("mismatched provider remained selectable")
	}
}

func TestPoolProbesStandbyProviderAndClosesCircuit(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	standby := defaultScript(20, poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{OpenFor: time.Minute, MaxOpenFor: time.Minute},
		defaultScript(20, poolTestStart), standby)
	pool.providers[0].recordHead(core.Header{Number: 20, Time: poolTestStart})
	pool.providers[1].mu.Lock()
	pool.providers[1].openCircuitLocked(clock.Now())
	pool.providers[1].mu.Unlock()
	clock.Advance(time.Minute)
	pool.providers[0].mu.Lock()
	pool.providers[0].lastHeadAt = clock.Now()
	pool.providers[0].mu.Unlock()
	pool.probeDue(context.Background())
	if pool.providers[1].circuit != core.CircuitClosed {
		t.Fatalf("circuit=%s", pool.providers[1].circuit)
	}
	standby.mu.Lock()
	headCalls := standby.calls["eth_getBlockByNumber"]
	standby.mu.Unlock()
	if headCalls != 1 {
		t.Fatalf("standby head probes=%d", headCalls)
	}
}

func TestPoolProviderStatusEveryField(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{StatusWindow: 5 * time.Minute}, defaultScript(10, poolTestStart), defaultScript(12, poolTestStart))
	p := pool.providers[0]
	p.recordHead(core.Header{Number: 10, Time: poolTestStart})
	pool.providers[1].recordHead(core.Header{Number: 12, Time: poolTestStart})
	p.recordFinalizedSuccess()
	p.observe("eth_call", time.Millisecond, nil)
	p.observe("eth_call", 3*time.Millisecond, &core.Error{Kind: core.KindRateLimited, RetryAfter: time.Second})
	statuses := pool.ProviderStatuses()
	got := statuses[0]
	if got.ChainID != 1 || got.Name != "provider-1" || !strings.HasPrefix(got.Host, "http://127.0.0.1:") ||
		got.State != core.ProviderRateLimited || got.Circuit != core.CircuitClosed || got.LatencyP50 != time.Millisecond ||
		got.LatencyP95 != 3*time.Millisecond || got.SuccessRate != .5 || got.RequestsPerMinute != .4 ||
		got.RateLimited != 1 || got.HeadNumber != 10 || !got.HeadKnown || got.HeadLagBlocks != 2 || !got.SupportsFinalized ||
		got.LastSuccessAt.IsZero() || got.LastErrorKind != core.KindRateLimited || got.LastErrorMessage == "" ||
		got.LastErrorAt.IsZero() || got.Window != 5*time.Minute || got.UpdatedAt != clock.Now() {
		t.Fatalf("status=%+v", got)
	}
}

func TestPoolMetricsAfterScriptedSequence(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	server := testServer(t, defaultScript(10, poolTestStart))
	pool, err := NewPool(1, PoolConfig{FailureThreshold: 1}, []ProviderConfig{{Name: "p", URL: server.URL,
		RatePerSecond: 1000, Burst: 20, MaxConcurrency: 2}}, nil, clock,
		seededJitter(1, 2), registry, "chain")
	if err != nil {
		t.Fatal(err)
	}
	pool.activateGauges()
	defer pool.deactivateGauges()
	if _, err := pool.HeaderByTag(context.Background(), core.TagLatest); err != nil {
		t.Fatal(err)
	}
	pool.metrics.retries.WithLabelValues("chain", "eth_call").Inc()
	pool.metrics.rateWait.WithLabelValues("chain", "p").Observe(.25)
	pool.providers[0].makeMethodUnavailable("eth_getLogs")
	pool.providers[0].observe("eth_call", time.Millisecond, &core.Error{Kind: core.KindTransient})
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for _, family := range families {
		seen[family.GetName()] = true
	}
	for _, name := range []string{"sentinel_rpc_requests_total", "sentinel_rpc_request_duration_seconds",
		"sentinel_rpc_retries_total", "sentinel_rpc_rate_limit_wait_seconds", "sentinel_rpc_circuit_state",
		"sentinel_rpc_circuit_transitions_total", "sentinel_rpc_provider_head_block", "sentinel_rpc_provider_healthy",
		"sentinel_rpc_method_unavailable"} {
		if !seen[name] {
			t.Errorf("missing metric %s", name)
		}
	}
}

func TestPoolSecretsNeverLeakFromStatusErrorsOrMetrics(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	secret := "secret-key-value"
	server := testServer(t, defaultScript(1, poolTestStart))
	registry := prometheus.NewRegistry()
	pool, err := NewPool(1, PoolConfig{}, []ProviderConfig{{Name: "safe", URL: server.URL + "/" + secret + "?token=" + secret,
		HideHost: true}},
		nil, clock, seededJitter(1, 2), registry, "chain")
	if err != nil {
		t.Fatal(err)
	}
	pool.activateGauges()
	defer pool.deactivateGauges()
	_, callErr := pool.HeaderByNumber(context.Background(), 1)
	statuses := pool.ProviderStatuses()
	families, gatherErr := registry.Gather()
	if gatherErr != nil {
		t.Fatal(gatherErr)
	}
	text := callErrString(callErr) + statuses[0].Host + statuses[0].LastErrorMessage
	for _, family := range families {
		text += family.String()
	}
	if strings.Contains(text, secret) || strings.Contains(text, server.URL) {
		t.Fatalf("secret leaked: %s", text)
	}
}

func callErrString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestPoolRunReturnsOnCancelWithoutPendingLoop(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{ProbeInterval: time.Minute}, defaultScript(1, poolTestStart))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- pool.Run(ctx) }()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error=%v", err)
	}
	if pool.running.Load() {
		t.Fatal("Run remained active")
	}
}
