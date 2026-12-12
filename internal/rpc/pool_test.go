package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

var poolTestStart = time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

type scriptedRPC struct {
	chainID  uint64
	head     uint64
	headTime time.Time
	mu       sync.Mutex
	calls    map[string]int
	handle   func(http.ResponseWriter, rpcCall) bool
}

func (s *scriptedRPC) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	calls := decodeRequestsNoTest(r)
	answers := make([]any, len(calls))
	for i, call := range calls {
		s.mu.Lock()
		if s.calls == nil {
			s.calls = make(map[string]int)
		}
		s.calls[call.Method]++
		s.mu.Unlock()
		if s.handle != nil && s.handle(w, call) {
			return
		}
		switch call.Method {
		case "eth_chainId":
			answers[i] = response(call.ID, quantity(s.chainID))
		case "eth_getBlockByNumber":
			params, _ := call.Params.([]any)
			n := s.head
			if len(params) > 0 && params[0] != "latest" && params[0] != "safe" && params[0] != "finalized" {
				n, _ = decodeQuantity(params[0].(string), 64)
			}
			answers[i] = response(call.ID, headerAt(n, s.headTime))
		case "eth_getLogs":
			answers[i] = response(call.ID, []any{})
		default:
			answers[i] = map[string]any{"jsonrpc": "2.0", "id": call.ID,
				"error": map[string]any{"code": -32601, "message": "method not found"}}
		}
	}
	if len(answers) == 1 {
		_ = json.NewEncoder(w).Encode(answers[0])
	} else {
		_ = json.NewEncoder(w).Encode(answers)
	}
}

func decodeRequestsNoTest(r *http.Request) []rpcCall {
	var raw json.RawMessage
	_ = json.NewDecoder(r.Body).Decode(&raw)
	if len(raw) > 0 && raw[0] == '[' {
		var calls []rpcCall
		_ = json.Unmarshal(raw, &calls)
		return calls
	}
	var call rpcCall
	_ = json.Unmarshal(raw, &call)
	return []rpcCall{call}
}

func headerAt(number uint64, at time.Time) map[string]any {
	// #nosec G115 -- test timestamps are fixed, positive Unix times.
	return map[string]any{"number": quantity(number), "hash": hashHex(byte(number%250 + 1)),
		"parentHash": hashHex(byte(number%250 + 2)), "timestamp": quantity(uint64(at.Unix()))}
}

func seededJitter(seed1, seed2 uint64) *rand.Rand {
	// #nosec G404 -- retry jitter is non-cryptographic and deliberately deterministic in tests.
	return rand.New(rand.NewPCG(seed1, seed2))
}

func newTestPool(t *testing.T, clock *testkit.Clock, config PoolConfig, scripts ...*scriptedRPC) *Pool {
	t.Helper()
	configs := make([]ProviderConfig, len(scripts))
	for i, script := range scripts {
		server := testServer(t, script)
		configs[i] = ProviderConfig{Name: fmt.Sprintf("provider-%d", i+1), URL: server.URL,
			RatePerSecond: 1_000_000, Burst: 100, MaxConcurrency: 10}
	}
	pool, err := NewPool(1, config, configs, nil, clock,
		seededJitter(11, 29), prometheus.NewRegistry(), "test-chain")
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func defaultScript(head uint64, at time.Time) *scriptedRPC {
	return &scriptedRPC{chainID: 1, head: head, headTime: at}
}

func providerName(client core.ChainClient) string {
	return client.(*pinnedClient).provider.name
}

func TestPoolConfigDefaultsValidationAndProviderOverrides(t *testing.T) {
	config := DefaultPoolConfig()
	if config.Timeout != 10*time.Second || config.MaxAttempts != 4 || config.BaseBackoff != 200*time.Millisecond ||
		config.MaxBackoff != 10*time.Second || config.MaxRetryAfter != 30*time.Second || config.RatePerSecond != 10 ||
		config.Burst != 20 || config.MaxConcurrency != 4 || config.FailureThreshold != 5 ||
		config.OpenFor != 30*time.Second || config.MaxOpenFor != 5*time.Minute || config.MaxHeadLag != 30*time.Second ||
		config.ProbeInterval != 30*time.Second || config.MaxBatch != 10 || config.MaxRange != 0 ||
		config.MethodFailureThreshold != 5 || config.MethodCooldown != 10*time.Minute ||
		config.MaxMethodCooldown != 6*time.Hour || config.HistoryFloorSlack != 1000 ||
		config.MaxResponseBytes != 64<<20 || config.StatusWindow != 5*time.Minute {
		t.Fatalf("defaults=%+v", config)
	}
	if err := config.Validate(); err != nil {
		t.Fatal(err)
	}
	provider := applyPoolDefaults(ProviderConfig{Name: "p", URL: "http://127.0.0.1:1", RatePerSecond: 2,
		Burst: 3, MaxConcurrency: 1, MaxBatch: 2, MaxRange: 50}, config)
	if provider.RatePerSecond != 2 || provider.Burst != 3 || provider.MaxConcurrency != 1 ||
		provider.MaxBatch != 2 || provider.MaxRange != 50 {
		t.Fatalf("provider overrides=%+v", provider)
	}
}

func TestPoolSelectionOrder(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{}, defaultScript(10, poolTestStart), defaultScript(11, poolTestStart))
	p1, p2 := pool.providers[0], pool.providers[1]
	p1.recordHead(core.Header{Number: 10, Time: poolTestStart})
	p2.recordHead(core.Header{Number: 11, Time: poolTestStart})
	if got := pool.selectProvider(requestRequirement{}, nil); got != p2 {
		t.Fatalf("head selection = %s", got.name)
	}
	p1.recordHead(core.Header{Number: 11, Time: poolTestStart})
	p1.observe("eth_chainId", time.Millisecond, nil)
	p2.observe("eth_chainId", 2*time.Millisecond, nil)
	if got := pool.selectProvider(requestRequirement{}, nil); got != p1 {
		t.Fatalf("latency selection = %s", got.name)
	}
	p1.mu.Lock()
	p1.openCircuitLocked(clock.Now())
	p1.mu.Unlock()
	if got := pool.selectProvider(requestRequirement{}, nil); got != p2 {
		t.Fatalf("usable selection = %s", got.name)
	}
}

func TestPoolLaggingProviderSkippedByTimestampAndUsedWhenAlone(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxHeadLag: 30 * time.Second},
		defaultScript(90, poolTestStart), defaultScript(100, poolTestStart.Add(-time.Minute)))
	current, lagging := pool.providers[0], pool.providers[1]
	current.recordHead(core.Header{Number: 90, Time: poolTestStart})
	lagging.recordHead(core.Header{Number: 100, Time: poolTestStart.Add(-time.Minute)})
	if got := pool.selectProvider(requestRequirement{}, nil); got != current {
		t.Fatalf("selected %s", got.name)
	}
	current.mu.Lock()
	current.openCircuitLocked(clock.Now())
	current.mu.Unlock()
	if got := pool.selectProvider(requestRequirement{}, nil); got != lagging {
		t.Fatalf("only lagging provider was not used: %v", got)
	}
}

func TestPoolStickyPinSurvivesHealthierRivalAndMovesWhenUnusable(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxHeadLag: 30 * time.Second}, defaultScript(10, poolTestStart), defaultScript(11, poolTestStart))
	first, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	pool.providers[0].recordHead(core.Header{Number: 10, Time: poolTestStart})
	pool.providers[1].recordHead(core.Header{Number: 11, Time: poolTestStart.Add(20 * time.Second)})
	again, releaseAgain, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	releaseAgain()
	if providerName(first) != providerName(again) {
		t.Fatalf("sticky pin moved from %s to %s", providerName(first), providerName(again))
	}
	pool.providers[0].mu.Lock()
	pool.providers[0].openCircuitLocked(clock.Now())
	pool.providers[0].mu.Unlock()
	moved, movedRelease, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer movedRelease()
	if providerName(moved) != "provider-2" {
		t.Fatalf("pin did not move from open provider: %s", providerName(moved))
	}
}

func TestPoolStickyPinMovesWhenProviderLags(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxHeadLag: 30 * time.Second},
		defaultScript(10, poolTestStart), defaultScript(11, poolTestStart))
	first, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	pool.providers[0].recordHead(core.Header{Number: 10, Time: poolTestStart.Add(-time.Minute)})
	pool.providers[1].recordHead(core.Header{Number: 11, Time: poolTestStart})
	moved, movedRelease, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer movedRelease()
	if providerName(first) == providerName(moved) || providerName(moved) != "provider-2" {
		t.Fatalf("lagging sticky pin did not move: %s -> %s", providerName(first), providerName(moved))
	}
}

func TestPoolPinOtherAvoidsAndExhausts(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{}, defaultScript(1, poolTestStart), defaultScript(1, poolTestStart))
	first, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	other, releaseOther, err := pool.PinOther(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	defer releaseOther()
	if providerName(first) == providerName(other) {
		t.Fatal("PinOther returned avoided provider")
	}
	again, releaseAgain, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	releaseAgain()
	if providerName(again) != providerName(first) {
		t.Fatal("PinOther changed the sticky provider")
	}
	if _, _, err := pool.PinOther(context.Background(), first, other); !errors.Is(err, core.ErrNoProvider) {
		t.Fatalf("exhausted PinOther error = %v", err)
	}
	releaseOther()
	releaseOther()
}

func TestPoolDistrustWaitsForPassingProbe(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{OpenFor: time.Minute, MaxOpenFor: time.Minute},
		defaultScript(2, poolTestStart), defaultScript(2, poolTestStart))
	client, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	pool.Distrust(client, errors.New("contradiction"))
	if pool.providers[0].usable(requestRequirement{}, clock.Now()) {
		t.Fatal("distrusted provider remained usable")
	}
	clock.Advance(time.Minute)
	pool.probeDue(context.Background())
	if !pool.providers[0].usable(requestRequirement{}, clock.Now()) {
		t.Fatal("passing probe did not restore provider")
	}
}

func TestPoolBreakerThreshold(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{FailureThreshold: 2, OpenFor: time.Minute, MaxOpenFor: 4 * time.Minute}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	failure := &core.Error{Kind: core.KindTransient}
	p.observe("eth_call", time.Millisecond, failure)
	if p.circuit != core.CircuitClosed {
		t.Fatal("circuit opened before threshold")
	}
	p.observe("eth_call", time.Millisecond, failure)
	if p.circuit != core.CircuitOpen || p.openUntil.Sub(clock.Now()) != time.Minute {
		t.Fatalf("circuit=%s open=%s", p.circuit, p.openUntil.Sub(clock.Now()))
	}
	clock.Advance(time.Minute - time.Nanosecond)
	if p.transitionHalfOpen(clock.Now()) {
		t.Fatal("circuit entered half-open early")
	}
}

func TestPoolBreakerOpenPeriod(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{OpenFor: time.Minute, MaxOpenFor: time.Minute}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.mu.Lock()
	p.openCircuitLocked(clock.Now())
	p.mu.Unlock()
	clock.Advance(time.Minute - time.Nanosecond)
	if p.transitionHalfOpen(clock.Now()) {
		t.Fatal("circuit entered half-open before its period")
	}
	clock.Advance(time.Nanosecond)
	if !p.transitionHalfOpen(clock.Now()) {
		t.Fatal("circuit did not enter half-open after its period")
	}
}

func TestPoolBreakerSingleHalfOpenTrial(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{OpenFor: time.Minute, MaxOpenFor: 4 * time.Minute}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.mu.Lock()
	p.openCircuitLocked(clock.Now())
	p.mu.Unlock()
	clock.Advance(time.Minute)
	if !p.transitionHalfOpen(clock.Now()) || p.transitionHalfOpen(clock.Now()) {
		t.Fatal("half-open did not admit exactly one transition")
	}
}

func TestPoolBreakerSuccessCloses(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{OpenFor: time.Minute, MaxOpenFor: 4 * time.Minute}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.mu.Lock()
	p.openCircuitLocked(clock.Now())
	p.mu.Unlock()
	clock.Advance(time.Minute)
	if !p.transitionHalfOpen(clock.Now()) {
		t.Fatal("circuit did not half-open")
	}
	p.finishHalfOpen(true)
	if p.circuit != core.CircuitClosed || p.circuitTrips != 1 {
		t.Fatalf("circuit=%s trips=%d", p.circuit, p.circuitTrips)
	}
}

func TestPoolBreakerFailureReopensDoubledAndCapped(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{OpenFor: time.Minute, MaxOpenFor: 2 * time.Minute}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.mu.Lock()
	p.openCircuitLocked(clock.Now())
	p.mu.Unlock()
	for i := range 3 {
		clock.Set(p.openUntil)
		if !p.transitionHalfOpen(clock.Now()) {
			t.Fatalf("trip %d did not half-open", i)
		}
		p.finishHalfOpen(false)
		if got := p.openUntil.Sub(clock.Now()); got != 2*time.Minute {
			t.Fatalf("trip %d open=%s", i, got)
		}
	}
}

func TestPoolRequestKindsAndRateLimitsDoNotTrip(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{FailureThreshold: 1}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	for _, kind := range []core.ErrorKind{core.KindInvalidRequest, core.KindRangeTooLarge, core.KindResponseTooLarge,
		core.KindNotFound, core.KindCanceled, core.KindRateLimited} {
		p.observe("eth_call", 0, &core.Error{Kind: kind, RetryAfter: time.Second})
		if p.circuit != core.CircuitClosed {
			t.Fatalf("kind %s tripped circuit", kind)
		}
	}
}

func TestPoolRateLimitRetryAfterCapped(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxRetryAfter: 5 * time.Second}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	err := &core.Error{Kind: core.KindRateLimited, RetryAfter: time.Minute}
	p.observe("eth_call", 0, err)
	if got := p.pausedUntil.Sub(clock.Now()); got != 5*time.Second {
		t.Fatalf("pause=%s", got)
	}
	if got := pool.retryDelay(1, err); got > 2*pool.config.BaseBackoff {
		t.Fatalf("retry delay=%s exceeds ordinary jitter bound", got)
	}
}

func TestPoolBucketWaitReleasedByClockAndCanceledByContext(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.gateMu.Lock()
	p.tokens, p.rate, p.burst = 0, 1, 1
	p.lastRefill = clock.Now()
	p.gateMu.Unlock()
	done := make(chan error, 1)
	go func() { done <- p.acquireTokens(context.Background(), 1) }()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	p.gateMu.Lock()
	p.tokens, p.lastRefill = 0, clock.Now()
	p.gateMu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	go func() { done <- p.acquireTokens(ctx, 1) }()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; core.KindOf(err) != core.KindCanceled {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
}

func TestPoolBatchConsumesOneTokenPerCall(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	var mu sync.Mutex
	var weights []int
	script := defaultScript(10, poolTestStart)
	server := testServer(t, script)
	pool, err := NewPool(1, PoolConfig{}, []ProviderConfig{{Name: "p", URL: server.URL, RatePerSecond: 1000,
		Burst: 20, MaxConcurrency: 2, Gate: func(_ context.Context, calls int) error {
			mu.Lock()
			defer mu.Unlock()
			weights = append(weights, calls)
			return nil
		}}}, nil, clock, seededJitter(1, 2), prometheus.NewRegistry(), "test-chain")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.HeadersByNumbers(context.Background(), []uint64{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(weights, []int{1, 3}) {
		t.Fatalf("request weights=%v", weights)
	}
}

func TestPinnedClientsNameTheirProvider(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{}, defaultScript(1, poolTestStart), defaultScript(1, poolTestStart))
	first, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	other, releaseOther, err := pool.PinOther(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	defer releaseOther()
	firstNamer, ok := first.(core.ProviderNamer)
	if !ok {
		t.Fatal("a pinned client does not name its provider")
	}
	otherNamer, ok := other.(core.ProviderNamer)
	if !ok {
		t.Fatal("a second opinion does not name its provider")
	}
	if firstNamer.ProviderName() == "" || firstNamer.ProviderName() == otherNamer.ProviderName() {
		t.Fatalf("provider names = %q and %q, want two different configured names",
			firstNamer.ProviderName(), otherNamer.ProviderName())
	}
	if firstNamer.ProviderName() != providerName(first) {
		t.Fatalf("ProviderName = %q, want the configured name %q", firstNamer.ProviderName(), providerName(first))
	}
}
