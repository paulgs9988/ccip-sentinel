package rpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/prometheus/client_golang/prometheus"
)

// Pool routes one chain's reads across independently limited providers.
type Pool struct {
	chain     core.ChainID
	chainName string
	config    PoolConfig
	clock     core.Clock
	random    *rand.Rand
	randomMu  sync.Mutex
	metrics   *poolMetrics
	providers []*provider

	stickyMu sync.Mutex
	sticky   *provider
	running  atomic.Bool
	gaugeMu  sync.RWMutex
	gaugesOn bool
}

var (
	_ core.ChainClient      = (*Pool)(nil)
	_ core.Pinner           = (*Pool)(nil)
	_ core.ProviderReporter = (*Pool)(nil)
)

// NewPool builds a provider pool without starting background work.
func NewPool(
	chain core.ChainID,
	config PoolConfig,
	providerConfigs []ProviderConfig,
	client *http.Client,
	clock core.Clock,
	random *rand.Rand,
	registerer prometheus.Registerer,
	chainName string,
) (*Pool, error) {
	if chain == 0 {
		return nil, fmt.Errorf("rpc pool: chain id is required")
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if len(providerConfigs) == 0 {
		return nil, fmt.Errorf("rpc pool: at least one provider is required")
	}
	if clock == nil {
		return nil, fmt.Errorf("rpc pool: clock is required")
	}
	if random == nil {
		return nil, fmt.Errorf("rpc pool: jitter source is required")
	}
	if chainName == "" {
		return nil, fmt.Errorf("rpc pool: chain name is required")
	}
	config = config.withDefaults()
	metrics, err := newPoolMetrics(registerer)
	if err != nil {
		return nil, err
	}
	pool := &Pool{chain: chain, chainName: chainName, config: config, clock: clock, random: random, metrics: metrics}
	names := make(map[string]struct{}, len(providerConfigs))
	for i, original := range providerConfigs {
		cfg := applyPoolDefaults(original, config)
		if err := cfg.Validate(); err != nil {
			return nil, err
		}
		cfg.MaxBatch = min(cfg.MaxBatch, cfg.Burst)
		if _, duplicate := names[cfg.Name]; duplicate {
			return nil, fmt.Errorf("rpc pool: duplicate provider name %q", cfg.Name)
		}
		names[cfg.Name] = struct{}{}
		p := &provider{pool: pool, name: cfg.Name, host: cfg.Host(), index: i, tokens: float64(cfg.Burst),
			lastRefill: clock.Now(), rate: cfg.RatePerSecond, burst: float64(cfg.Burst),
			concurrency: make(chan struct{}, cfg.MaxConcurrency), circuit: core.CircuitClosed,
			methods: make(map[string]*methodHealth), tags: make(map[core.BlockTag]*methodHealth),
			batchConfiguredOff: cfg.MaxBatch == 1}
		for range cfg.MaxConcurrency {
			p.concurrency <- struct{}{}
		}
		outerGate, outerObserver := cfg.Gate, cfg.Observer
		cfg.Gate = func(ctx context.Context, calls int) error {
			if err := p.acquireTokens(ctx, calls); err != nil {
				return err
			}
			if outerGate != nil {
				return outerGate(ctx, calls)
			}
			return nil
		}
		cfg.Observer = func(method string, duration time.Duration, err error) {
			p.observe(method, duration, err)
			if outerObserver != nil {
				outerObserver(method, duration, err)
			}
		}
		endpoint, endpointErr := NewEndpoint(chain, cfg, client, clock)
		if endpointErr != nil {
			return nil, endpointErr
		}
		p.endpoint = endpoint
		pool.providers = append(pool.providers, p)
	}
	return pool, nil
}

func applyPoolDefaults(provider ProviderConfig, pool PoolConfig) ProviderConfig {
	if provider.Timeout == 0 {
		provider.Timeout = pool.Timeout
	}
	if provider.MaxBatch == 0 {
		provider.MaxBatch = pool.MaxBatch
	}
	if provider.MaxRange == 0 {
		provider.MaxRange = pool.MaxRange
	}
	if provider.MaxResponseBytes == 0 {
		provider.MaxResponseBytes = pool.MaxResponseBytes
	}
	if provider.RatePerSecond == 0 {
		provider.RatePerSecond = pool.RatePerSecond
	}
	if provider.Burst == 0 {
		provider.Burst = pool.Burst
	}
	if provider.MaxConcurrency == 0 {
		provider.MaxConcurrency = pool.MaxConcurrency
	}
	return provider
}

// ChainID returns the configured identity, which every provider verifies.
func (p *Pool) ChainID() core.ChainID { return p.chain }

func (p *Pool) HeaderByNumber(ctx context.Context, number uint64) (core.Header, error) {
	value, err := executePool(ctx, p, requestRequirement{method: "eth_getBlockByNumber", hasBlock: true,
		blockLow: number, blockHigh: number}, nil,
		func(ctx context.Context, endpoint *Endpoint) (core.Header, error) {
			return endpoint.HeaderByNumber(ctx, number)
		})
	return value, err
}

func (p *Pool) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	return executePool(ctx, p, requestRequirement{method: "eth_getBlockByNumber", tag: tag, recordHead: tag == core.TagLatest}, nil,
		func(ctx context.Context, endpoint *Endpoint) (core.Header, error) {
			return endpoint.HeaderByTag(ctx, tag)
		})
}

func (p *Pool) HeadersByNumbers(ctx context.Context, numbers []uint64) ([]core.Header, error) {
	req := blocksRequirement("eth_getBlockByNumber", numbers)
	return executePool(ctx, p, req, nil,
		func(ctx context.Context, endpoint *Endpoint) ([]core.Header, error) {
			return endpoint.HeadersByNumbers(ctx, numbers)
		})
}

type logsResult struct {
	logs   []core.Log
	anchor core.Header
}

func (p *Pool) Logs(ctx context.Context, filter core.LogFilter, from, to uint64) ([]core.Log, core.Header, error) {
	req := requestRequirement{method: "eth_getLogs", from: from, to: to, hasRange: true,
		blockLow: from, blockHigh: to, hasBlock: true}
	result, err := executePool(ctx, p, req, nil, func(ctx context.Context, endpoint *Endpoint) (logsResult, error) {
		logs, anchor, callErr := endpoint.Logs(ctx, filter, from, to)
		return logsResult{logs: logs, anchor: anchor}, callErr
	})
	return result.logs, result.anchor, err
}

func (p *Pool) TransactionByHash(ctx context.Context, hash core.Hash) (core.Transaction, error) {
	return executePool(ctx, p, requestRequirement{method: "eth_getTransactionByHash"}, nil,
		func(ctx context.Context, endpoint *Endpoint) (core.Transaction, error) {
			return endpoint.TransactionByHash(ctx, hash)
		})
}

func (p *Pool) Call(ctx context.Context, to core.Address, data []byte, at core.BlockRef) ([]byte, error) {
	return executePool(ctx, p, requestRequirement{method: "eth_call", hasBlock: true,
		blockLow: at.Number, blockHigh: at.Number}, nil,
		func(ctx context.Context, endpoint *Endpoint) ([]byte, error) { return endpoint.Call(ctx, to, data, at) })
}

type pinnedClient struct {
	pool     *Pool
	provider *provider
	released atomic.Bool
}

var _ core.ChainClient = (*pinnedClient)(nil)

func (c *pinnedClient) ChainID() core.ChainID { return c.pool.chain }

var _ core.ProviderNamer = (*pinnedClient)(nil)

// ProviderName returns the configured name of the provider this client is
// bound to.
func (c *pinnedClient) ProviderName() string { return c.provider.name }

func (c *pinnedClient) HeaderByNumber(ctx context.Context, number uint64) (core.Header, error) {
	return executePool(ctx, c.pool, requestRequirement{method: "eth_getBlockByNumber", hasBlock: true,
		blockLow: number, blockHigh: number}, c.provider,
		func(ctx context.Context, endpoint *Endpoint) (core.Header, error) {
			return endpoint.HeaderByNumber(ctx, number)
		})
}

func (c *pinnedClient) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	return executePool(ctx, c.pool, requestRequirement{method: "eth_getBlockByNumber", tag: tag, recordHead: tag == core.TagLatest}, c.provider,
		func(ctx context.Context, endpoint *Endpoint) (core.Header, error) {
			return endpoint.HeaderByTag(ctx, tag)
		})
}

func (c *pinnedClient) HeadersByNumbers(ctx context.Context, numbers []uint64) ([]core.Header, error) {
	return executePool(ctx, c.pool, blocksRequirement("eth_getBlockByNumber", numbers), c.provider,
		func(ctx context.Context, endpoint *Endpoint) ([]core.Header, error) {
			return endpoint.HeadersByNumbers(ctx, numbers)
		})
}

func (c *pinnedClient) Logs(ctx context.Context, filter core.LogFilter, from, to uint64) ([]core.Log, core.Header, error) {
	result, err := executePool(ctx, c.pool, requestRequirement{method: "eth_getLogs", from: from, to: to, hasRange: true,
		blockLow: from, blockHigh: to, hasBlock: true},
		c.provider, func(ctx context.Context, endpoint *Endpoint) (logsResult, error) {
			logs, anchor, callErr := endpoint.Logs(ctx, filter, from, to)
			return logsResult{logs: logs, anchor: anchor}, callErr
		})
	return result.logs, result.anchor, err
}

func (c *pinnedClient) TransactionByHash(ctx context.Context, hash core.Hash) (core.Transaction, error) {
	return executePool(ctx, c.pool, requestRequirement{method: "eth_getTransactionByHash"}, c.provider,
		func(ctx context.Context, endpoint *Endpoint) (core.Transaction, error) {
			return endpoint.TransactionByHash(ctx, hash)
		})
}

func (c *pinnedClient) Call(ctx context.Context, to core.Address, data []byte, at core.BlockRef) ([]byte, error) {
	return executePool(ctx, c.pool, requestRequirement{method: "eth_call", hasBlock: true,
		blockLow: at.Number, blockHigh: at.Number}, c.provider,
		func(ctx context.Context, endpoint *Endpoint) ([]byte, error) { return endpoint.Call(ctx, to, data, at) })
}

func blocksRequirement(method string, numbers []uint64) requestRequirement {
	req := requestRequirement{method: method}
	for i, number := range numbers {
		if i == 0 {
			req.blockLow, req.blockHigh, req.hasBlock = number, number, true
			continue
		}
		req.blockLow = min(req.blockLow, number)
		req.blockHigh = max(req.blockHigh, number)
	}
	return req
}

func executePool[T any](
	ctx context.Context,
	pool *Pool,
	req requestRequirement,
	pinned *provider,
	call func(context.Context, *Endpoint) (T, error),
) (T, error) {
	var zero T
	used := make(map[*provider]struct{}, len(pool.providers))
	excluded := make(map[*provider]struct{}, len(pool.providers))
	var lastErr error
	invocations := 0
	for attempt := 0; attempt < pool.config.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, pool.canceled(req.method, err, pinned)
		}
		selected := pinned
		if selected != nil {
			if wait, paused := selected.pauseRemaining(req, pool.clock.Now()); paused {
				lastErr = &core.Error{Kind: core.KindRateLimited, Op: req.method, ChainID: pool.chain, Provider: selected.name,
					RetryAfter: wait, Err: errors.New("provider is rate limited")}
				if attempt+1 >= pool.config.MaxAttempts {
					return zero, lastErr
				}
				if sleepErr := pool.clock.Sleep(ctx, wait); sleepErr != nil {
					return zero, pool.canceled(req.method, sleepErr, selected)
				}
				continue
			}
		}
		if selected == nil {
			selected = pool.selectProvider(req, used)
			if selected == nil && len(used) > 0 {
				for provider := range used {
					if _, permanent := excluded[provider]; !permanent {
						delete(used, provider)
					}
				}
				selected = pool.selectProvider(req, used)
			}
		}
		if selected == nil {
			if wait, paused := pool.shortestPause(req, pinned); paused {
				lastErr = &core.Error{Kind: core.KindRateLimited, Op: req.method, ChainID: pool.chain,
					RetryAfter: wait, Err: errors.New("all providers are rate limited")}
				if attempt+1 >= pool.config.MaxAttempts {
					return zero, lastErr
				}
				if sleepErr := pool.clock.Sleep(ctx, wait); sleepErr != nil {
					return zero, pool.canceled(req.method, sleepErr, pinned)
				}
				continue
			}
			if lastErr != nil {
				return zero, lastErr
			}
			return zero, pool.noProviderError(req)
		}
		if invocations > 0 {
			pool.metrics.retries.WithLabelValues(pool.chainName, req.method).Inc()
		}
		value, err := invokeProvider(ctx, pool, selected, req, call)
		invocations++
		if err == nil {
			return value, nil
		}
		lastErr = err
		pool.handleRequestSpecificFailure(selected, req, err)
		kind := core.KindOf(err)
		if kind == core.KindRangeTooLarge || kind == core.KindResponseTooLarge || kind == core.KindInvalidRequest ||
			kind == core.KindCanceled {
			return zero, err
		}
		if kind == core.KindFatal {
			if pinned != nil {
				return zero, err
			}
			used[selected] = struct{}{}
			excluded[selected] = struct{}{}
			continue
		}
		if kind == core.KindUnsupported {
			if pinned != nil {
				return zero, err
			}
			used[selected] = struct{}{}
			excluded[selected] = struct{}{}
			continue
		}
		if pinned != nil && (kind == core.KindNotFound || errors.Is(err, errCircuitNotClosed) || errors.Is(err, errMethodUnavailable)) {
			return zero, err
		}
		if pinned != nil && !pinnedRetryable(kind) {
			return zero, err
		}
		if !kind.Retryable() || attempt+1 >= pool.config.MaxAttempts {
			if kind == core.KindRateLimited {
				if pausedErr := selected.availabilityError(req); core.KindOf(pausedErr) == core.KindRateLimited {
					return zero, pausedErr
				}
			}
			return zero, err
		}
		used[selected] = struct{}{}
		delay := time.Duration(0)
		if kind != core.KindRateLimited || (pinned == nil && pool.selectProvider(req, used) != nil) {
			delay = pool.retryDelay(attempt+1, err)
		}
		if delay > 0 {
			if sleepErr := pool.clock.Sleep(ctx, delay); sleepErr != nil {
				return zero, pool.canceled(req.method, sleepErr, selected)
			}
		}
	}
	return zero, lastErr
}

// noProviderError is the error of a call that is not pinned and has no
// provider to go to. When every provider is ruled out by its own standing
// refusal (it is disabled, the method or the block tag is unavailable there,
// or the request lies at or below its history floor) the kind is
// KindUnsupported: no provider of the chain serves this request, and a caller
// that tried again would only get the same answer. When at least one provider
// is out for a reason that passes by itself, such as an open circuit, the
// kind is KindTransient.
func (p *Pool) noProviderError(req requestRequirement) error {
	now := p.clock.Now()
	kind := core.KindUnsupported
	for _, provider := range p.providers {
		if !provider.refuses(req, now) {
			kind = core.KindTransient
			break
		}
	}
	return &core.Error{Kind: kind, Op: req.method, ChainID: p.chain, Err: core.ErrNoProvider}
}

func pinnedRetryable(kind core.ErrorKind) bool {
	return kind == core.KindTransient || kind == core.KindRateLimited || kind == core.KindUnknown || kind == core.KindInconsistent
}

func (p *Pool) shortestPause(req requestRequirement, pinned *provider) (time.Duration, bool) {
	now := p.clock.Now()
	providers := p.providers
	if pinned != nil {
		providers = []*provider{pinned}
	}
	var shortest time.Duration
	found := false
	for _, provider := range providers {
		remaining, paused := provider.pauseRemaining(req, now)
		if paused && (!found || remaining < shortest) {
			shortest, found = remaining, true
		}
	}
	return shortest, found
}

func invokeProvider[T any](
	ctx context.Context,
	pool *Pool,
	selected *provider,
	req requestRequirement,
	call func(context.Context, *Endpoint) (T, error),
) (T, error) {
	var zero T
	if !selected.usable(req, pool.clock.Now()) {
		return zero, selected.availabilityError(req)
	}
	release, err := selected.acquireConcurrency(ctx, req.method)
	if err != nil {
		return zero, err
	}
	defer release()
	if !selected.usable(req, pool.clock.Now()) {
		return zero, selected.availabilityError(req)
	}
	if err := selected.ensureVerified(ctx); err != nil {
		return zero, err
	}
	value, err := call(ctx, selected.endpoint)
	if err == nil {
		if req.recordHead {
			if header, ok := any(value).(core.Header); ok {
				selected.recordHead(header)
			}
		}
		if req.tag != "" {
			selected.recordTagSuccess(req.tag)
		}
		return value, nil
	}
	return zero, err
}

func (p *provider) ensureVerified(ctx context.Context) error {
	for {
		p.verifyMu.Lock()
		if p.verified {
			p.verifyMu.Unlock()
			return nil
		}
		if p.verifying != nil {
			wait := p.verifying
			p.verifyMu.Unlock()
			select {
			case <-ctx.Done():
				return p.localError(core.KindCanceled, "eth_chainId", ctx.Err())
			case <-wait:
				continue
			}
		}
		p.verifying = make(chan struct{})
		wait := p.verifying
		p.verifyMu.Unlock()

		err := p.endpoint.VerifyChainID(ctx)
		p.verifyMu.Lock()
		if err == nil {
			p.verified = true
		}
		close(wait)
		p.verifying = nil
		p.verifyMu.Unlock()
		return err
	}
}

func (p *provider) verifyAgain(ctx context.Context) error {
	p.verifyMu.Lock()
	p.verified = false
	p.verifyMu.Unlock()
	return p.ensureVerified(ctx)
}

func (p *Pool) retryDelay(attempt int, _ error) time.Duration {
	upper := doubled(p.config.BaseBackoff, attempt, p.config.MaxBackoff)
	var delay time.Duration
	if upper > 0 {
		p.randomMu.Lock()
		delay = time.Duration(p.random.Int64N(int64(upper) + 1))
		p.randomMu.Unlock()
	}
	return delay
}

func (p *Pool) canceled(method string, err error, provider *provider) error {
	name := ""
	if provider != nil {
		name = provider.name
	}
	return &core.Error{Kind: core.KindCanceled, Op: method, ChainID: p.chain, Provider: name, Err: err}
}

func (p *Pool) handleRequestSpecificFailure(provider *provider, req requestRequirement, err error) {
	if core.KindOf(err) != core.KindUnsupported {
		return
	}
	if (req.tag == core.TagSafe || req.tag == core.TagFinalized) && errors.Is(err, errBlockTagRefusal) {
		provider.makeTagUnavailable(req.tag)
		return
	}
	if req.method == "eth_getLogs" && req.hasRange && req.from == req.to && errors.Is(err, errSingleBlockRange) {
		provider.makeMethodUnavailable(req.method)
		return
	}
	if !errors.Is(err, errAccessRefusal) {
		return
	}
	provider.mu.Lock()
	head, known := provider.head.Number, provider.headKnown
	provider.mu.Unlock()
	high, namesBlock := req.blockHigh, req.hasBlock
	if !namesBlock && req.hasRange {
		high, namesBlock = req.to, true
	}
	if namesBlock && known && high < head && head-high > p.config.HistoryFloorSlack {
		provider.rememberHistoryFloor(req.method, high)
		return
	}
	provider.makeMethodUnavailable(req.method)
}

func (p *Pool) selectProvider(req requestRequirement, avoid map[*provider]struct{}) *provider {
	now := p.clock.Now()
	snapshots := make([]providerSelectionSnapshot, 0, len(p.providers))
	for _, provider := range p.providers {
		provider.mu.Lock()
		snapshot := providerSelectionSnapshot{provider: provider, usable: provider.usableLocked(req, now, false),
			head: provider.head, headKnown: provider.headKnown, headReadAt: provider.lastHeadAt,
			latency: provider.latencyLocked(), index: provider.index}
		provider.mu.Unlock()
		snapshots = append(snapshots, snapshot)
	}
	candidates := make([]providerSelectionSnapshot, 0, len(snapshots))
	for _, snapshot := range snapshots {
		_, skip := avoid[snapshot.provider]
		if snapshot.usable && !skip {
			candidates = append(candidates, snapshot)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	if req.hasRange {
		capable := candidates[:0]
		span, overflow := inclusiveSpan(req.from, req.to)
		for _, candidate := range candidates {
			limit := candidate.provider.endpoint.LearnedMaxRange()
			if limit == 0 || (!overflow && span <= limit) {
				capable = append(capable, candidate)
			}
		}
		if len(capable) > 0 {
			candidates = capable
		}
	}
	var newest providerSelectionSnapshot
	for _, snapshot := range snapshots {
		if snapshot.headKnown && (!newest.headKnown || snapshot.head.Time.After(newest.head.Time)) {
			newest = snapshot
		}
	}
	current := candidates[:0]
	for _, candidate := range candidates {
		if !candidate.headKnown || !newest.headKnown || adjustedHeadLag(newest, candidate) <= p.config.MaxHeadLag {
			current = append(current, candidate)
		}
	}
	if len(current) > 0 {
		candidates = current
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		left, right := candidates[i], candidates[j]
		if left.headKnown != right.headKnown {
			return left.headKnown
		}
		if left.head.Number != right.head.Number {
			return left.head.Number > right.head.Number
		}
		if left.latency != right.latency {
			if left.latency == 0 {
				return false
			}
			if right.latency == 0 {
				return true
			}
			return left.latency < right.latency
		}
		return left.index < right.index
	})
	return candidates[0].provider
}

type providerSelectionSnapshot struct {
	provider   *provider
	usable     bool
	head       core.Header
	headKnown  bool
	headReadAt time.Time
	latency    time.Duration
	index      int
}

func adjustedHeadLag(newest, candidate providerSelectionSnapshot) time.Duration {
	lag := newest.head.Time.Sub(candidate.head.Time) - newest.headReadAt.Sub(candidate.headReadAt)
	return max(lag, 0)
}

func (p *provider) latencyLocked() time.Duration {
	if len(p.samples) == 0 {
		return 0
	}
	values := make([]time.Duration, len(p.samples))
	for i, sample := range p.samples {
		values[i] = sample.duration
	}
	slices.Sort(values)
	return percentile(values, 0.50)
}

// Pin returns the sticky current provider while it remains usable and current.
func (p *Pool) Pin(context.Context) (core.ChainClient, func(), error) {
	req := requestRequirement{forPin: true}
	p.stickyMu.Lock()
	selected := p.sticky
	if selected != nil && !p.isSelectableChoice(selected, req, nil) {
		selected = nil
	}
	if selected == nil {
		selected = p.selectProvider(req, nil)
		p.sticky = selected
	}
	p.stickyMu.Unlock()
	if selected == nil {
		return nil, nil, core.ErrNoProvider
	}
	return newPinnedClient(p, selected)
}

func (p *Pool) isSelectableChoice(provider *provider, req requestRequirement, avoid map[*provider]struct{}) bool {
	if _, skipped := avoid[provider]; skipped {
		return false
	}
	selected := p.selectProvider(req, avoid)
	if selected == nil {
		return false
	}
	if selected == provider {
		return true
	}
	now := p.clock.Now()
	provider.mu.Lock()
	pinned := providerSelectionSnapshot{provider: provider, usable: provider.usableLocked(req, now, false), head: provider.head,
		headKnown: provider.headKnown, headReadAt: provider.lastHeadAt}
	provider.mu.Unlock()
	var newest providerSelectionSnapshot
	for _, candidate := range p.providers {
		candidate.mu.Lock()
		snapshot := providerSelectionSnapshot{provider: candidate, head: candidate.head, headKnown: candidate.headKnown,
			headReadAt: candidate.lastHeadAt}
		candidate.mu.Unlock()
		if snapshot.headKnown && (!newest.headKnown || snapshot.head.Time.After(newest.head.Time)) {
			newest = snapshot
		}
	}
	return pinned.usable && (!pinned.headKnown || !newest.headKnown || adjustedHeadLag(newest, pinned) <= p.config.MaxHeadLag)
}

// PinOther returns a usable provider other than the live pinned clients in avoid.
func (p *Pool) PinOther(_ context.Context, avoid ...core.ChainClient) (core.ChainClient, func(), error) {
	excluded := make(map[*provider]struct{}, len(avoid))
	for _, client := range avoid {
		pinned, ok := client.(*pinnedClient)
		if !ok || pinned.pool != p || pinned.released.Load() {
			return nil, nil, core.ErrNoProvider
		}
		excluded[pinned.provider] = struct{}{}
	}
	selected := p.selectProvider(requestRequirement{forPin: true}, excluded)
	if selected == nil {
		return nil, nil, core.ErrNoProvider
	}
	return newPinnedClient(p, selected)
}

func newPinnedClient(pool *Pool, provider *provider) (core.ChainClient, func(), error) {
	client := &pinnedClient{pool: pool, provider: provider}
	return client, func() { client.released.CompareAndSwap(false, true) }, nil
}

// Distrust directly opens the selected provider's circuit.
func (p *Pool) Distrust(client core.ChainClient, reason error) {
	pinned, ok := client.(*pinnedClient)
	if !ok || pinned.pool != p {
		return
	}
	now := p.clock.Now()
	pinned.provider.mu.Lock()
	pinned.provider.lastErrorKind = core.KindInconsistent
	pinned.provider.lastErrorMessage = "provider distrusted after inconsistent data"
	pinned.provider.lastErrorAt = now
	pinned.provider.openCircuitLocked(now)
	pinned.provider.updateHealthMetricLocked(now)
	pinned.provider.mu.Unlock()
	p.metrics.distrusted.WithLabelValues(p.chainName, pinned.provider.name).Inc()
	reasonText := "no reason given"
	if reason != nil {
		reasonText = reason.Error()
	}
	slog.Default().Warn("RPC provider distrusted",
		"chain", p.chainName,
		"provider", pinned.provider.name,
		"reason", reasonText,
	)
}

// ProviderStatuses returns one current, secret-safe snapshot per provider.
func (p *Pool) ProviderStatuses() []core.ProviderStatus {
	now := p.clock.Now()
	best := uint64(0)
	for _, provider := range p.providers {
		provider.mu.Lock()
		if provider.headKnown {
			best = max(best, provider.head.Number)
		}
		provider.mu.Unlock()
	}
	statuses := make([]core.ProviderStatus, len(p.providers))
	for i, provider := range p.providers {
		statuses[i] = provider.status(now, best)
	}
	return statuses
}
