package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

func TestWholeBatchFailureIsOneProviderAndMethodFault(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	script := defaultScript(20, poolTestStart)
	script.handle = func(w http.ResponseWriter, call rpcCall) bool {
		if call.Method != "eth_getBlockByNumber" {
			return false
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
	registry := prometheus.NewRegistry()
	server := testServer(t, script)
	pool, err := NewPool(1, PoolConfig{MaxAttempts: 1, FailureThreshold: 2, MethodFailureThreshold: 2},
		[]ProviderConfig{{Name: "batch", URL: server.URL, RatePerSecond: 1000, Burst: 20, MaxConcurrency: 2}},
		nil, clock, seededJitter(1, 2), registry, "chain")
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.HeadersByNumbers(context.Background(), []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
	if core.KindOf(err) != core.KindTransient {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
	p := pool.providers[0]
	p.mu.Lock()
	faults := p.consecutiveFailures
	methodFaults := p.method("eth_getBlockByNumber").failures
	circuit := p.circuit
	p.mu.Unlock()
	if faults != 1 || methodFaults != 1 || circuit != core.CircuitClosed {
		t.Fatalf("provider faults=%d method faults=%d circuit=%s", faults, methodFaults, circuit)
	}
	if got := metricValue(t, registry, "sentinel_rpc_requests_total", map[string]string{
		"chain": "chain", "provider": "batch", "method": "eth_getBlockByNumber", "outcome": "transient",
	}); got != 1 {
		t.Fatalf("request metric=%v", got)
	}
}

func TestAnchoredWholeBatchRateLimitDoesNotObserveAnchor(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	script := defaultScript(20, poolTestStart)
	script.handle = func(w http.ResponseWriter, call rpcCall) bool {
		if call.Method != "eth_getLogs" {
			return false
		}
		w.WriteHeader(http.StatusTooManyRequests)
		return true
	}
	pool := newTestPool(t, clock, PoolConfig{MaxAttempts: 1, MethodFailureThreshold: 10}, script)
	address, err := core.ParseAddress(addressHex(1))
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		_, _, callErr := pool.Logs(context.Background(), core.LogFilter{Addresses: []core.Address{address}}, 1, 2)
		if core.KindOf(callErr) != core.KindRateLimited {
			t.Fatalf("kind=%s err=%v", core.KindOf(callErr), callErr)
		}
		clock.Set(pool.providers[0].pausedUntil)
	}
	p := pool.providers[0]
	p.mu.Lock()
	anchor := p.method("eth_getBlockByNumber")
	p.mu.Unlock()
	if anchor.failures != 0 {
		t.Fatalf("anchor failures=%d", anchor.failures)
	}
	client, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	if client == nil {
		t.Fatal("Pin returned no client")
	}
}

func TestDistrustActsOnReleasedClient(t *testing.T) {
	pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{}, defaultScript(1, poolTestStart))
	client, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	pool.Distrust(client, errors.New("inconsistent result"))
	if pool.providers[0].circuit != core.CircuitOpen {
		t.Fatalf("circuit=%s", pool.providers[0].circuit)
	}
}

func TestUnpinnedChainMismatchMovesToNextProvider(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	wrong := defaultScript(10, poolTestStart)
	wrong.chainID = 2
	good := defaultScript(10, poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxAttempts: 2}, wrong, good)
	if _, err := pool.HeaderByNumber(context.Background(), 7); err != nil {
		t.Fatal(err)
	}
	if !pool.providers[0].disabled {
		t.Fatal("wrong-chain provider was not disabled")
	}
	good.mu.Lock()
	goodCalls := good.calls["eth_getBlockByNumber"]
	good.mu.Unlock()
	if goodCalls != 1 {
		t.Fatalf("good provider calls=%d", goodCalls)
	}
}

func TestHalfOpenAdmitsOnlyProbe(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{OpenFor: time.Minute, MaxOpenFor: time.Minute}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.mu.Lock()
	p.openCircuitLocked(clock.Now())
	p.mu.Unlock()
	clock.Advance(time.Minute)
	if !p.transitionHalfOpen(clock.Now()) {
		t.Fatal("provider did not enter half-open")
	}
	if selected := pool.selectProvider(requestRequirement{method: "eth_getBlockByNumber"}, nil); selected != nil {
		t.Fatalf("ordinary selection admitted half-open provider %s", selected.name)
	}
	pool.probeProvider(context.Background(), p, true)
	if p.circuit != core.CircuitClosed {
		t.Fatalf("probe left circuit=%s", p.circuit)
	}
}

func TestKindUnsupportedIsNotCircuitFault(t *testing.T) {
	pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{FailureThreshold: 1}, defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.observe("eth_call", 0, &core.Error{Kind: core.KindUnsupported})
	if p.circuit != core.CircuitClosed || p.consecutiveFailures != 0 {
		t.Fatalf("circuit=%s failures=%d", p.circuit, p.consecutiveFailures)
	}
}

func TestRateLimitCountsMethodHealthButNotCircuitHealth(t *testing.T) {
	pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{FailureThreshold: 1, MethodFailureThreshold: 2},
		defaultScript(1, poolTestStart))
	p := pool.providers[0]
	for range 2 {
		p.observe("eth_call", 0, &core.Error{Kind: core.KindRateLimited, RetryAfter: time.Second})
	}
	p.mu.Lock()
	unavailable := !p.method("eth_call").unavailableUntil.IsZero()
	circuit := p.circuit
	p.mu.Unlock()
	if !unavailable || circuit != core.CircuitClosed {
		t.Fatalf("method unavailable=%v circuit=%s", unavailable, circuit)
	}
}

func TestRetrySwitchesProvider(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxAttempts: 2, FailureThreshold: 100},
		defaultScript(1, poolTestStart), defaultScript(1, poolTestStart))
	var first, second atomic.Int32
	done := make(chan error, 1)
	go func() {
		_, err := executePool(context.Background(), pool, requestRequirement{method: "eth_call"}, nil,
			func(_ context.Context, endpoint *Endpoint) (struct{}, error) {
				if endpoint == pool.providers[0].endpoint {
					first.Add(1)
					return struct{}{}, &core.Error{Kind: core.KindTransient, Op: "eth_call"}
				}
				second.Add(1)
				return struct{}{}, nil
			})
		done <- err
	}()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(pool.config.MaxBackoff)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if first.Load() != 1 || second.Load() != 1 {
		t.Fatalf("first=%d second=%d", first.Load(), second.Load())
	}
}

func TestBackoffCappedAtMaxBackoff(t *testing.T) {
	pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{BaseBackoff: time.Second, MaxBackoff: 2 * time.Second},
		defaultScript(1, poolTestStart))
	for attempt := 10; attempt < 20; attempt++ {
		if delay := pool.retryDelay(attempt, errors.New("failed")); delay > 2*time.Second {
			t.Fatalf("attempt %d delay=%s", attempt, delay)
		}
	}
}

func TestDelayJitteredBelowBound(t *testing.T) {
	pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{BaseBackoff: time.Second, MaxBackoff: 8 * time.Second},
		defaultScript(1, poolTestStart))
	below := false
	for range 8 {
		if delay := pool.retryDelay(2, errors.New("failed")); delay < 4*time.Second {
			below = true
		}
	}
	if !below {
		t.Fatal("fixed-seed draws all equaled the full-jitter upper bound")
	}
}

func TestPinnedUnsupportedNotRetried(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxAttempts: 4}, defaultScript(1, poolTestStart))
	var calls atomic.Int32
	_, err := executePool(context.Background(), pool, requestRequirement{method: "eth_call"}, pool.providers[0],
		func(context.Context, *Endpoint) (struct{}, error) {
			calls.Add(1)
			return struct{}{}, &core.Error{Kind: core.KindUnsupported, Op: "eth_call"}
		})
	if core.KindOf(err) != core.KindUnsupported || calls.Load() != 1 {
		t.Fatalf("kind=%s calls=%d err=%v", core.KindOf(err), calls.Load(), err)
	}
}

func TestPinnedNotFoundOpenCircuitAndUnavailableMethodReturnAtOnce(t *testing.T) {
	t.Run("not found", func(t *testing.T) {
		pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{MaxAttempts: 4}, defaultScript(1, poolTestStart))
		var calls atomic.Int32
		_, err := executePool(context.Background(), pool, requestRequirement{method: "eth_call"}, pool.providers[0],
			func(context.Context, *Endpoint) (struct{}, error) {
				calls.Add(1)
				return struct{}{}, &core.Error{Kind: core.KindNotFound}
			})
		if core.KindOf(err) != core.KindNotFound || calls.Load() != 1 {
			t.Fatalf("kind=%s calls=%d", core.KindOf(err), calls.Load())
		}
	})
	for _, test := range []struct {
		name            string
		makeUnavailable func(*provider)
		want            core.ErrorKind
	}{
		{name: "open circuit", makeUnavailable: func(p *provider) {
			p.mu.Lock()
			p.openCircuitLocked(p.pool.clock.Now())
			p.mu.Unlock()
		}, want: core.KindTransient},
		{name: "unavailable method", makeUnavailable: func(p *provider) { p.makeMethodUnavailable("eth_call") }, want: core.KindUnsupported},
	} {
		t.Run(test.name, func(t *testing.T) {
			pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{MaxAttempts: 4}, defaultScript(1, poolTestStart))
			test.makeUnavailable(pool.providers[0])
			var calls atomic.Int32
			_, err := executePool(context.Background(), pool, requestRequirement{method: "eth_call"}, pool.providers[0],
				func(context.Context, *Endpoint) (struct{}, error) { calls.Add(1); return struct{}{}, nil })
			if core.KindOf(err) != test.want || calls.Load() != 0 {
				t.Fatalf("kind=%s calls=%d err=%v", core.KindOf(err), calls.Load(), err)
			}
		})
	}
}

func TestPinSkipsUnavailableEssentialMethods(t *testing.T) {
	for _, method := range []string{"eth_getLogs", "eth_getBlockByNumber"} {
		t.Run(method, func(t *testing.T) {
			pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{},
				defaultScript(1, poolTestStart), defaultScript(1, poolTestStart))
			pool.providers[0].makeMethodUnavailable(method)
			client, release, err := pool.Pin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			if providerName(client) != pool.providers[1].name {
				t.Fatalf("selected %s", providerName(client))
			}
		})
	}
}

func TestHalfOpenProbeRechecksChainID(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	script := defaultScript(1, poolTestStart)
	script.chainID = 2
	pool := newTestPool(t, clock, PoolConfig{OpenFor: time.Minute, MaxOpenFor: time.Minute}, script)
	p := pool.providers[0]
	p.verifyMu.Lock()
	p.verified = true
	p.verifyMu.Unlock()
	p.mu.Lock()
	p.openCircuitLocked(clock.Now())
	p.mu.Unlock()
	clock.Advance(time.Minute)
	pool.probeDue(context.Background())
	if !p.disabled {
		t.Fatal("half-open probe did not disable wrong-chain provider")
	}
}

func TestBatchClippedToBurstAndDoesNotDegrade(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	server := testServer(t, defaultScript(3, poolTestStart))
	pool, err := NewPool(1, PoolConfig{}, []ProviderConfig{{Name: "one", URL: server.URL, Burst: 1,
		RatePerSecond: 1000, MaxBatch: 10, MaxConcurrency: 1}}, nil, clock, seededJitter(1, 2), prometheus.NewRegistry(), "chain")
	if err != nil {
		t.Fatal(err)
	}
	if pool.providers[0].endpoint.maxBatch != 1 {
		t.Fatalf("max batch=%d", pool.providers[0].endpoint.maxBatch)
	}
	pool.providers[0].verifyMu.Lock()
	pool.providers[0].verified = true
	pool.providers[0].verifyMu.Unlock()
	if _, err := pool.HeaderByNumber(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if got := pool.ProviderStatuses()[0].State; got != core.ProviderHealthy {
		t.Fatalf("state=%s", got)
	}
	t.Run("configured max batch one", func(t *testing.T) {
		clock := testkit.NewClock(poolTestStart)
		server := testServer(t, defaultScript(3, poolTestStart))
		pool, err := NewPool(1, PoolConfig{}, []ProviderConfig{{Name: "single", URL: server.URL, Burst: 20,
			RatePerSecond: 1000, MaxBatch: 1, MaxConcurrency: 1}}, nil, clock, seededJitter(1, 2), prometheus.NewRegistry(), "chain")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.HeaderByNumber(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		if got := pool.ProviderStatuses()[0].State; got != core.ProviderHealthy {
			t.Fatalf("state=%s", got)
		}
	})
}

func TestPinOtherRejectsReleasedAvoid(t *testing.T) {
	pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{},
		defaultScript(1, poolTestStart), defaultScript(1, poolTestStart))
	client, release, err := pool.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	if _, _, err := pool.PinOther(context.Background(), client); !errors.Is(err, core.ErrNoProvider) {
		t.Fatalf("error=%v", err)
	}
}

func TestIdleProvidersProbedEveryInterval(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	script := defaultScript(1, poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{ProbeInterval: time.Minute}, script)
	pool.probeDue(context.Background())
	clock.Advance(time.Minute)
	pool.probeDue(context.Background())
	script.mu.Lock()
	headCalls := script.calls["eth_getBlockByNumber"]
	script.mu.Unlock()
	if headCalls != 2 {
		t.Fatalf("head probes=%d", headCalls)
	}
}

func TestAllPausedWaitsForShortestPauseAndCancellation(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxAttempts: 2},
		defaultScript(1, poolTestStart), defaultScript(1, poolTestStart))
	for _, p := range pool.providers {
		p.verifyMu.Lock()
		p.verified = true
		p.verifyMu.Unlock()
	}
	pool.providers[0].pausedUntil = clock.Now().Add(5 * time.Second)
	pool.providers[1].pausedUntil = clock.Now().Add(2 * time.Second)
	done := make(chan error, 1)
	go func() {
		_, err := pool.HeaderByNumber(context.Background(), 1)
		done <- err
	}()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	pool.config.MaxAttempts = 4
	pool.providers[0].pausedUntil = clock.Now().Add(time.Minute)
	pool.providers[1].pausedUntil = clock.Now().Add(time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		_, err := pool.HeaderByNumber(ctx, 1)
		done <- err
	}()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; core.KindOf(err) != core.KindCanceled {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
}

func TestProbesOfDifferentProvidersRunConcurrently(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	scripts := []*scriptedRPC{defaultScript(1, poolTestStart), defaultScript(1, poolTestStart)}
	for _, script := range scripts {
		script.handle = func(w http.ResponseWriter, call rpcCall) bool {
			if call.Method != "eth_getBlockByNumber" {
				return false
			}
			entered <- struct{}{}
			<-release
			_ = json.NewEncoder(w).Encode(response(call.ID, headerAt(1, poolTestStart)))
			return true
		}
	}
	pool := newTestPool(t, clock, PoolConfig{}, scripts...)
	done := make(chan struct{})
	go func() { pool.probeDue(context.Background()); close(done) }()
	<-entered
	<-entered
	close(release)
	<-done
}

func TestHeadLagSubtractsObservationTimeDifference(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxHeadLag: 30 * time.Second},
		defaultScript(1, poolTestStart), defaultScript(1, poolTestStart))
	standby, newest := pool.providers[0], pool.providers[1]
	standby.recordHead(core.Header{Number: 90, Time: poolTestStart})
	clock.Advance(25 * time.Second)
	newest.recordHead(core.Header{Number: 100, Time: poolTestStart.Add(50 * time.Second)})
	if selected := pool.selectProvider(requestRequirement{}, nil); selected != newest {
		t.Fatalf("selection=%s", selected.name)
	}
	newest.mu.Lock()
	newest.openCircuitLocked(clock.Now())
	newest.mu.Unlock()
	if selected := pool.selectProvider(requestRequirement{}, nil); selected != standby {
		t.Fatalf("standby was incorrectly lagging: %v", selected)
	}
}

func TestHistoryFloorsArePerProviderAndMethodForNamedBlocks(t *testing.T) {
	pool := newTestPool(t, testkit.NewClock(poolTestStart), PoolConfig{HistoryFloorSlack: 10, MethodFailureThreshold: 1},
		defaultScript(100, poolTestStart))
	p := pool.providers[0]
	p.recordHead(core.Header{Number: 100, Time: poolTestStart})
	refusal := &core.Error{Kind: core.KindUnsupported, Err: errAccessRefusal}
	for _, req := range []requestRequirement{
		{method: "eth_call", hasBlock: true, blockLow: 40, blockHigh: 40},
		{method: "eth_getBlockByNumber", hasBlock: true, blockLow: 50, blockHigh: 50},
	} {
		p.observe(req.method, 0, refusal)
		pool.handleRequestSpecificFailure(p, req, refusal)
		h := p.methods[req.method]
		if !h.historyKnown || h.historyFloor != req.blockHigh || h.failures != 0 || !h.unavailableUntil.IsZero() {
			t.Fatalf("method=%s health=%+v", req.method, h)
		}
		if p.usable(req, pool.clock.Now()) {
			t.Fatalf("method=%s old block remained usable", req.method)
		}
	}
}

func TestFinalizedTagCooldownAndPinRequirement(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	script := defaultScript(10, poolTestStart)
	script.handle = func(w http.ResponseWriter, call rpcCall) bool {
		if call.Method != "eth_getBlockByNumber" {
			return false
		}
		params := call.Params.([]any)
		if params[0] != string(core.TagFinalized) {
			return false
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID,
			"error": map[string]any{"code": -32602, "message": "unsupported block tag"}})
		return true
	}
	pool := newTestPool(t, clock, PoolConfig{MaxAttempts: 1, RequireFinalizedTag: true, MethodFailureThreshold: 1,
		MethodCooldown: time.Minute, MaxMethodCooldown: 2 * time.Minute}, script)
	if _, err := pool.HeaderByTag(context.Background(), core.TagFinalized); core.KindOf(err) != core.KindUnsupported {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
	p := pool.providers[0]
	p.mu.Lock()
	methodFailures := p.method("eth_getBlockByNumber").failures
	p.mu.Unlock()
	if methodFailures != 0 {
		t.Fatal("tag refusal counted against eth_getBlockByNumber")
	}
	if _, _, err := pool.Pin(context.Background()); !errors.Is(err, core.ErrNoProvider) {
		t.Fatalf("Pin error=%v", err)
	}
	if pool.ProviderStatuses()[0].SupportsFinalized {
		t.Fatal("status claims finalized support")
	}
	clock.Advance(time.Minute)
	client, release, err := pool.Pin(context.Background())
	if err != nil || client == nil {
		t.Fatalf("Pin after cooldown client=%v err=%v", client, err)
	}
	release()
}

func TestBlockTagCooldownIsPerTagAndDoubles(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MethodCooldown: time.Minute, MaxMethodCooldown: 2 * time.Minute},
		defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.makeTagUnavailable(core.TagSafe)
	if !p.tagUnavailableLockedForTest(core.TagSafe, clock.Now()) || p.tagUnavailableLockedForTest(core.TagFinalized, clock.Now()) {
		t.Fatal("tag cooldown leaked across tags")
	}
	clock.Advance(time.Minute)
	p.makeTagUnavailable(core.TagSafe)
	p.mu.Lock()
	remaining := p.tag(core.TagSafe).unavailableUntil.Sub(clock.Now())
	p.mu.Unlock()
	if remaining != 2*time.Minute {
		t.Fatalf("second cooldown=%s", remaining)
	}
}

func TestRateLimitPauseWithoutRetryAfterAndFinalRemainingDelay(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxAttempts: 1, BaseBackoff: time.Second, MaxBackoff: 8 * time.Second},
		defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.observe("eth_call", 0, &core.Error{Kind: core.KindRateLimited})
	if got := p.pausedUntil.Sub(clock.Now()); got != 2*time.Second {
		t.Fatalf("first pause=%s", got)
	}
	clock.Set(p.pausedUntil)
	p.observe("eth_call", 0, &core.Error{Kind: core.KindRateLimited})
	if got := p.pausedUntil.Sub(clock.Now()); got != 4*time.Second {
		t.Fatalf("second pause=%s", got)
	}
	_, err := pool.HeaderByNumber(context.Background(), 1)
	if core.KindOf(err) != core.KindRateLimited {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
	if delay, ok := core.RetryAfter(err); !ok || delay != 4*time.Second {
		t.Fatalf("remaining delay=%s ok=%v", delay, ok)
	}
}

func TestRateLimitSwitchHonorsCappedRetryAfter(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{MaxAttempts: 2, MaxRetryAfter: 5 * time.Second, MethodFailureThreshold: 10},
		defaultScript(1, poolTestStart), defaultScript(1, poolTestStart))
	start := clock.Now()
	done := make(chan error, 1)
	go func() {
		_, err := executePool(context.Background(), pool, requestRequirement{method: "eth_call"}, nil,
			func(_ context.Context, endpoint *Endpoint) (struct{}, error) {
				if endpoint == pool.providers[0].endpoint {
					err := &core.Error{Kind: core.KindRateLimited, RetryAfter: time.Minute}
					pool.providers[0].observe("eth_call", 0, err)
					return struct{}{}, err
				}
				return struct{}{}, nil
			})
		done <- err
	}()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(5 * time.Second)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if elapsed := clock.Now().Sub(start); elapsed != 5*time.Second {
		t.Fatalf("retry delay=%s", elapsed)
	}
}

func TestBreakerFaultRunAndConsecutiveTrips(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	pool := newTestPool(t, clock, PoolConfig{FailureThreshold: 2, OpenFor: time.Minute, MaxOpenFor: 4 * time.Minute},
		defaultScript(1, poolTestStart))
	p := pool.providers[0]
	p.observe("eth_call", 0, &core.Error{Kind: core.KindTransient})
	for _, kind := range []core.ErrorKind{core.KindCanceled, core.KindInvalidRequest, core.KindUnsupported} {
		p.observe("eth_call", 0, &core.Error{Kind: kind})
	}
	if p.consecutiveFailures != 1 {
		t.Fatalf("fault run=%d", p.consecutiveFailures)
	}
	p.observe("eth_call", 0, &core.Error{Kind: core.KindNotFound})
	if p.consecutiveFailures != 0 {
		t.Fatalf("not-found did not reset fault run: %d", p.consecutiveFailures)
	}
	p.observe("eth_call", 0, &core.Error{Kind: core.KindTransient})
	p.observe("eth_call", 0, &core.Error{Kind: core.KindTransient})
	clock.Set(p.openUntil)
	if !p.transitionHalfOpen(clock.Now()) {
		t.Fatal("did not half-open")
	}
	p.finishHalfOpen(true)
	clock.Advance(time.Minute)
	p.observe("eth_call", 0, &core.Error{Kind: core.KindTransient})
	p.observe("eth_call", 0, &core.Error{Kind: core.KindTransient})
	if got := p.openUntil.Sub(clock.Now()); got != 2*time.Minute {
		t.Fatalf("consecutive open period=%s", got)
	}
	clock.Set(p.openUntil)
	if !p.transitionHalfOpen(clock.Now()) {
		t.Fatal("second trip did not half-open")
	}
	p.finishHalfOpen(true)
	clock.Advance(pool.config.MaxOpenFor)
	p.observe("eth_call", 0, &core.Error{Kind: core.KindTransient})
	p.observe("eth_call", 0, &core.Error{Kind: core.KindTransient})
	if got := p.openUntil.Sub(clock.Now()); got != time.Minute {
		t.Fatalf("non-consecutive open period=%s", got)
	}
}

func TestRetriesMetricRequiresAnotherInvocation(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	server := testServer(t, defaultScript(1, poolTestStart))
	pool, err := NewPool(1, PoolConfig{MaxAttempts: 1}, []ProviderConfig{{Name: "only", URL: server.URL,
		RatePerSecond: 1000, Burst: 20, MaxConcurrency: 2}}, nil, clock, seededJitter(1, 2), registry, "chain")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = executePool(context.Background(), pool, requestRequirement{method: "eth_call"}, nil,
		func(context.Context, *Endpoint) (struct{}, error) {
			return struct{}{}, &core.Error{Kind: core.KindTransient}
		})
	if got := metricValue(t, registry, "sentinel_rpc_retries_total", map[string]string{"chain": "chain", "method": "eth_call"}); got != 0 {
		t.Fatalf("retries=%v", got)
	}
}

func TestProviderHealthyRefreshesWhenPauseAndCooldownEnd(t *testing.T) {
	clock := testkit.NewClock(poolTestStart)
	registry := prometheus.NewRegistry()
	server := testServer(t, defaultScript(1, poolTestStart))
	pool, err := NewPool(1, PoolConfig{MethodCooldown: time.Minute}, []ProviderConfig{{Name: "provider", URL: server.URL,
		RatePerSecond: 1000, Burst: 20, MaxConcurrency: 2}}, nil, clock, seededJitter(1, 2), registry, "chain")
	if err != nil {
		t.Fatal(err)
	}
	p := pool.providers[0]
	p.observe("eth_call", 0, nil)
	p.observe("eth_call", 0, &core.Error{Kind: core.KindRateLimited, RetryAfter: time.Minute})
	clock.Advance(time.Minute)
	_ = pool.ProviderStatuses()
	labels := map[string]string{"chain": "chain", "provider": "provider"}
	if got := metricValue(t, registry, "sentinel_rpc_provider_healthy", labels); got != 1 {
		t.Fatalf("healthy after pause=%v", got)
	}
	p.makeMethodUnavailable("eth_getLogs")
	clock.Advance(time.Minute)
	_ = pool.ProviderStatuses()
	if got := metricValue(t, registry, "sentinel_rpc_provider_healthy", labels); got != 1 {
		t.Fatalf("healthy after cooldown=%v", got)
	}
}

func TestStatusWindowBelowOneSecondIsInvalid(t *testing.T) {
	if err := (PoolConfig{StatusWindow: time.Millisecond}).Validate(); err == nil {
		t.Fatal("sub-second status window was accepted")
	}
}

func (p *provider) tagUnavailableLockedForTest(tag core.BlockTag, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tagUnavailableLocked(tag, now)
}

func metricValue(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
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
					}
				}
				matched = matched && found
			}
			if matched {
				if metric.Counter != nil {
					return metric.Counter.GetValue()
				}
				if metric.Gauge != nil {
					return metric.Gauge.GetValue()
				}
			}
		}
	}
	return 0
}
