package rpc

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2" //nolint:depguard // The pool contract requires an injected rand/v2 source for jitter.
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
			methods: make(map[string]*methodHealth)}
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
		metrics.circuitState.WithLabelValues(chainName, p.name).Set(0)
		metrics.healthy.WithLabelValues(chainName, p.name).Set(0)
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
	value, err := executePool(ctx, p, requestRequirement{method: "eth_getBlockByNumber"}, nil,
		func(ctx context.Context, endpoint *Endpoint) (core.Header, error) {
			return endpoint.HeaderByNumber(ctx, number)
		})
	return value, err
}

func (p *Pool) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	return executePool(ctx, p, requestRequirement{method: "eth_getBlockByNumber", recordHead: tag == core.TagLatest,
		recordFinalized: tag == core.TagFinalized}, nil,
		func(ctx context.Context, endpoint *Endpoint) (core.Header, error) {
			return endpoint.HeaderByTag(ctx, tag)
		})
}

func (p *Pool) HeadersByNumbers(ctx context.Context, numbers []uint64) ([]core.Header, error) {
	return executePool(ctx, p, requestRequirement{method: "eth_getBlockByNumber"}, nil,
		func(ctx context.Context, endpoint *Endpoint) ([]core.Header, error) {
			return endpoint.HeadersByNumbers(ctx, numbers)
		})
}

type logsResult struct {
	logs   []core.Log
	anchor core.Header
}

func (p *Pool) Logs(ctx context.Context, filter core.LogFilter, from, to uint64) ([]core.Log, core.Header, error) {
	req := requestRequirement{method: "eth_getLogs", from: from, to: to, hasRange: true}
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
	return executePool(ctx, p, requestRequirement{method: "eth_call"}, nil,
		func(ctx context.Context, endpoint *Endpoint) ([]byte, error) { return endpoint.Call(ctx, to, data, at) })
}

type pinnedClient struct {
	pool     *Pool
	provider *provider
	released atomic.Bool
}

var _ core.ChainClient = (*pinnedClient)(nil)

func (c *pinnedClient) ChainID() core.ChainID { return c.pool.chain }

func (c *pinnedClient) HeaderByNumber(ctx context.Context, number uint64) (core.Header, error) {
	return executePool(ctx, c.pool, requestRequirement{method: "eth_getBlockByNumber"}, c.provider,
		func(ctx context.Context, endpoint *Endpoint) (core.Header, error) {
			return endpoint.HeaderByNumber(ctx, number)
		})
}

func (c *pinnedClient) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	return executePool(ctx, c.pool, requestRequirement{method: "eth_getBlockByNumber", recordHead: tag == core.TagLatest,
		recordFinalized: tag == core.TagFinalized}, c.provider,
		func(ctx context.Context, endpoint *Endpoint) (core.Header, error) {
			return endpoint.HeaderByTag(ctx, tag)
		})
}

func (c *pinnedClient) HeadersByNumbers(ctx context.Context, numbers []uint64) ([]core.Header, error) {
	return executePool(ctx, c.pool, requestRequirement{method: "eth_getBlockByNumber"}, c.provider,
		func(ctx context.Context, endpoint *Endpoint) ([]core.Header, error) {
			return endpoint.HeadersByNumbers(ctx, numbers)
		})
}

func (c *pinnedClient) Logs(ctx context.Context, filter core.LogFilter, from, to uint64) ([]core.Log, core.Header, error) {
	result, err := executePool(ctx, c.pool, requestRequirement{method: "eth_getLogs", from: from, to: to, hasRange: true},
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
	return executePool(ctx, c.pool, requestRequirement{method: "eth_call"}, c.provider,
		func(ctx context.Context, endpoint *Endpoint) ([]byte, error) { return endpoint.Call(ctx, to, data, at) })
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
	var lastErr error
	for attempt := 0; attempt < pool.config.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, pool.canceled(req.method, err, pinned)
		}
		selected := pinned
		if selected == nil {
			selected = pool.selectProvider(req, used)
			if selected == nil && len(used) > 0 {
				if core.KindOf(lastErr) == core.KindUnsupported {
					return zero, lastErr
				}
				clear(used)
				selected = pool.selectProvider(req, used)
			}
		}
		if selected == nil {
			if lastErr != nil {
				return zero, lastErr
			}
			return zero, &core.Error{Kind: core.KindTransient, Op: req.method, ChainID: pool.chain, Err: core.ErrNoProvider}
		}
		value, err := invokeProvider(ctx, pool, selected, req, pinned != nil, call)
		if err == nil {
			return value, nil
		}
		lastErr = err
		pool.handleRequestSpecificFailure(selected, req, err)
		kind := core.KindOf(err)
		if kind == core.KindRangeTooLarge || kind == core.KindResponseTooLarge || kind == core.KindInvalidRequest ||
			kind == core.KindFatal || kind == core.KindCanceled {
			return zero, err
		}
		if kind == core.KindUnsupported {
			if pinned != nil {
				return zero, err
			}
			used[selected] = struct{}{}
			if attempt+1 < pool.config.MaxAttempts {
				pool.metrics.retries.WithLabelValues(pool.chainName, req.method).Inc()
			}
			continue
		}
		if !kind.Retryable() || attempt+1 >= pool.config.MaxAttempts {
			return zero, err
		}
		used[selected] = struct{}{}
		pool.metrics.retries.WithLabelValues(pool.chainName, req.method).Inc()
		delay := pool.retryDelay(attempt+1, err)
		if delay > 0 {
			if sleepErr := pool.clock.Sleep(ctx, delay); sleepErr != nil {
				return zero, pool.canceled(req.method, sleepErr, selected)
			}
		}
	}
	return zero, lastErr
}

func invokeProvider[T any](
	ctx context.Context,
	pool *Pool,
	selected *provider,
	req requestRequirement,
	pinned bool,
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
		if req.recordFinalized {
			selected.recordFinalizedSuccess()
		}
		return value, nil
	}
	if pinned && !selected.usable(req, pool.clock.Now()) {
		return zero, selected.availabilityError(req)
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

func (p *Pool) retryDelay(attempt int, err error) time.Duration {
	upper := doubled(p.config.BaseBackoff, attempt, p.config.MaxBackoff)
	var delay time.Duration
	if upper > 0 {
		p.randomMu.Lock()
		delay = time.Duration(p.random.Int64N(int64(upper) + 1))
		p.randomMu.Unlock()
	}
	if requested, ok := core.RetryAfter(err); ok {
		delay = max(delay, min(requested, p.config.MaxRetryAfter))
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
	if req.method != "eth_getLogs" || core.KindOf(err) != core.KindUnsupported {
		return
	}
	if req.hasRange && req.from == req.to && errors.Is(err, errSingleBlockRange) {
		provider.makeMethodUnavailable(req.method)
		return
	}
	if !errors.Is(err, errAccessRefusal) {
		return
	}
	provider.mu.Lock()
	head, known := provider.head.Number, provider.headKnown
	provider.mu.Unlock()
	if req.hasRange && known && req.to < head && head-req.to > p.config.HistoryFloorSlack {
		provider.rememberHistoryFloor(req.method, req.to)
		return
	}
	provider.makeMethodUnavailable(req.method)
}

func (p *Pool) selectProvider(req requestRequirement, avoid map[*provider]struct{}) *provider {
	now := p.clock.Now()
	candidates := make([]*provider, 0, len(p.providers))
	for _, provider := range p.providers {
		if _, skip := avoid[provider]; !skip && provider.usable(req, now) {
			candidates = append(candidates, provider)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	if req.hasRange {
		capable := candidates[:0]
		span, overflow := inclusiveSpan(req.from, req.to)
		for _, provider := range candidates {
			limit := provider.endpoint.LearnedMaxRange()
			if limit == 0 || (!overflow && span <= limit) {
				capable = append(capable, provider)
			}
		}
		if len(capable) > 0 {
			candidates = capable
		}
	}
	newestTime := time.Time{}
	for _, provider := range p.providers {
		provider.mu.Lock()
		if provider.headKnown && provider.head.Time.After(newestTime) {
			newestTime = provider.head.Time
		}
		provider.mu.Unlock()
	}
	current := candidates[:0]
	for _, provider := range candidates {
		provider.mu.Lock()
		known, headTime := provider.headKnown, provider.head.Time
		provider.mu.Unlock()
		if !known || newestTime.IsZero() || newestTime.Sub(headTime) <= p.config.MaxHeadLag {
			current = append(current, provider)
		}
	}
	if len(current) > 0 {
		candidates = current
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		left, right := candidates[i], candidates[j]
		left.mu.Lock()
		lh, lknown := left.head.Number, left.headKnown
		ll := left.latencyLocked()
		left.mu.Unlock()
		right.mu.Lock()
		rh, rknown := right.head.Number, right.headKnown
		rl := right.latencyLocked()
		right.mu.Unlock()
		if lknown != rknown {
			return lknown
		}
		if lh != rh {
			return lh > rh
		}
		if ll != rl {
			if ll == 0 {
				return false
			}
			if rl == 0 {
				return true
			}
			return ll < rl
		}
		return left.index < right.index
	})
	return candidates[0]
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
	provider.mu.Lock()
	pinnedHead, known := provider.head, provider.headKnown
	provider.mu.Unlock()
	selected.mu.Lock()
	bestHead, bestKnown := selected.head, selected.headKnown
	selected.mu.Unlock()
	return provider.usable(req, p.clock.Now()) && (!known || !bestKnown || bestHead.Time.Sub(pinnedHead.Time) <= p.config.MaxHeadLag)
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
func (p *Pool) Distrust(client core.ChainClient, _ error) {
	pinned, ok := client.(*pinnedClient)
	if !ok || pinned.pool != p || pinned.released.Load() {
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
