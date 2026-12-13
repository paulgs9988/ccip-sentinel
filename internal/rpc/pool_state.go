package rpc

import (
	"context"
	"errors"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

var (
	errCircuitNotClosed  = errors.New("provider circuit is not closed")
	errMethodUnavailable = errors.New("provider method is unavailable")
)

type statusSample struct {
	at       time.Time
	duration time.Duration
	kind     core.ErrorKind
	success  bool
}

type methodHealth struct {
	failures         int
	unavailableUntil time.Time
	cooldownTrips    int
	historyFloor     uint64
	historyKnown     bool
	historyUntil     time.Time
}

type provider struct {
	pool     *Pool
	endpoint *Endpoint
	name     string
	host     string
	index    int

	gateMu             sync.Mutex
	tokens             float64
	lastRefill         time.Time
	rate               float64
	burst              float64
	concurrency        chan struct{}
	onConcurrencyWait  func()
	batchConfiguredOff bool

	verifyMu  sync.Mutex
	verified  bool
	verifying chan struct{}

	mu                  sync.Mutex
	disabled            bool
	circuit             core.CircuitState
	openUntil           time.Time
	circuitTrips        int
	closedAt            time.Time
	consecutiveFailures int
	pausedUntil         time.Time
	rateLimitErrors     int
	head                core.Header
	headKnown           bool
	lastHeadAt          time.Time
	supportsFinalized   bool
	methods             map[string]*methodHealth
	tags                map[core.BlockTag]*methodHealth
	samples             []statusSample
	lastSuccessAt       time.Time
	lastErrorKind       core.ErrorKind
	lastErrorMessage    string
	lastErrorAt         time.Time
}

func (p *provider) method(method string) *methodHealth {
	h := p.methods[method]
	if h == nil {
		h = &methodHealth{}
		p.methods[method] = h
	}
	return h
}

func (p *provider) tag(tag core.BlockTag) *methodHealth {
	h := p.tags[tag]
	if h == nil {
		h = &methodHealth{}
		p.tags[tag] = h
	}
	return h
}

func (p *provider) acquireTokens(ctx context.Context, calls int) error {
	start := p.pool.clock.Now()
	for {
		if err := ctx.Err(); err != nil {
			return p.localError(core.KindCanceled, "", err)
		}
		now := p.pool.clock.Now()
		p.gateMu.Lock()
		elapsed := now.Sub(p.lastRefill).Seconds()
		if elapsed > 0 {
			p.tokens = math.Min(p.burst, p.tokens+elapsed*p.rate)
			p.lastRefill = now
		}
		if p.tokens >= float64(calls) {
			p.tokens -= float64(calls)
			p.gateMu.Unlock()
			waited := p.pool.clock.Now().Sub(start)
			if waited > 0 {
				p.pool.metrics.rateWait.WithLabelValues(p.pool.chainName, p.name).Observe(waited.Seconds())
			}
			return nil
		}
		missing := float64(calls) - p.tokens
		wait := time.Duration(math.Ceil(missing / p.rate * float64(time.Second)))
		p.gateMu.Unlock()
		if err := p.pool.clock.Sleep(ctx, wait); err != nil {
			return p.localError(core.KindCanceled, "", err)
		}
	}
}

func (p *provider) acquireConcurrency(ctx context.Context, method string) (func(), error) {
	select {
	case <-ctx.Done():
		return nil, p.localError(core.KindCanceled, method, ctx.Err())
	case <-p.concurrency:
		var once sync.Once
		return func() { once.Do(func() { p.concurrency <- struct{}{} }) }, nil
	default:
	}
	if p.onConcurrencyWait != nil {
		p.onConcurrencyWait()
	}
	select {
	case <-ctx.Done():
		return nil, p.localError(core.KindCanceled, method, ctx.Err())
	case <-p.concurrency:
		var once sync.Once
		return func() { once.Do(func() { p.concurrency <- struct{}{} }) }, nil
	}
}

func (p *provider) localError(kind core.ErrorKind, method string, cause error) *core.Error {
	return &core.Error{Kind: kind, Op: method, ChainID: p.pool.chain, Provider: p.name, Err: cause}
}

func (p *provider) observe(method string, duration time.Duration, err error) {
	now := p.pool.clock.Now()
	kind := core.KindOf(err)
	success := err == nil
	p.pool.metrics.duration.WithLabelValues(p.pool.chainName, p.name, method).Observe(duration.Seconds())
	outcome := "ok"
	if !success {
		outcome = kind.String()
	}
	p.pool.metrics.requests.WithLabelValues(p.pool.chainName, p.name, method, outcome).Inc()

	p.mu.Lock()
	p.pruneSamplesLocked(now)
	p.samples = append(p.samples, statusSample{at: now, duration: duration, kind: kind, success: success})
	if success {
		p.lastSuccessAt = now
		p.consecutiveFailures = 0
		p.rateLimitErrors = 0
		h := p.method(method)
		h.failures = 0
		h.cooldownTrips = 0
	} else {
		p.lastErrorKind = kind
		p.lastErrorMessage = safeErrorMessage(kind)
		p.lastErrorAt = now
		if kind == core.KindFatal {
			p.disabled = true
		}
		if kind == core.KindRateLimited {
			p.rateLimitErrors++
			delay, ok := core.RetryAfter(err)
			if ok && delay > 0 {
				delay = min(delay, p.pool.config.MaxRetryAfter)
			} else {
				delay = doubled(p.pool.config.BaseBackoff, p.rateLimitErrors, p.pool.config.MaxBackoff)
			}
			p.pausedUntil = later(p.pausedUntil, now.Add(delay))
		}
		if isProviderFault(kind) {
			p.consecutiveFailures++
			if p.circuit == core.CircuitClosed && p.consecutiveFailures >= p.pool.config.FailureThreshold {
				p.openCircuitLocked(now)
			}
		} else if kind == core.KindNotFound {
			p.consecutiveFailures = 0
		}
		requestSpecific := errors.Is(err, errAccessRefusal) || errors.Is(err, errBlockTagRefusal)
		if isMethodFailure(kind) && !requestSpecific {
			h := p.method(method)
			h.failures++
			if h.failures >= p.pool.config.MethodFailureThreshold {
				p.makeMethodUnavailableLocked(method, now)
			}
		} else if !requestSpecific {
			p.method(method).failures = 0
		}
	}
	p.updateHealthMetricLocked(now)
	p.mu.Unlock()
	if p.endpoint != nil && !p.endpoint.BatchSupported() && !p.batchConfiguredOff {
		p.mu.Lock()
		p.lastErrorKind = core.KindUnsupported
		p.lastErrorMessage = "batch requests are unavailable"
		p.lastErrorAt = now
		p.mu.Unlock()
	}
}

func safeErrorMessage(kind core.ErrorKind) string {
	return "provider request failed: " + kind.String()
}

func isProviderFault(kind core.ErrorKind) bool {
	return kind == core.KindTransient || kind == core.KindUnknown || kind == core.KindInconsistent
}

func isMethodFailure(kind core.ErrorKind) bool {
	switch kind {
	case core.KindTransient, core.KindUnknown, core.KindRateLimited, core.KindUnsupported, core.KindInconsistent:
		return true
	case core.KindRangeTooLarge, core.KindResponseTooLarge, core.KindNotFound, core.KindInvalidRequest,
		core.KindFatal, core.KindCanceled:
		return false
	}
	return false
}

func (p *provider) openCircuitLocked(now time.Time) {
	if p.circuit == core.CircuitHalfOpen || (p.circuitTrips > 0 && !p.closedAt.IsZero() && now.Sub(p.closedAt) < p.pool.config.MaxOpenFor) {
		p.circuitTrips++
	} else {
		p.circuitTrips = 1
	}
	d := doubled(p.pool.config.OpenFor, p.circuitTrips-1, p.pool.config.MaxOpenFor)
	p.openUntil = now.Add(d)
	p.circuit = core.CircuitOpen
	p.pool.setCircuitGauge(p.name, 2)
	p.pool.metrics.circuitTransitions.WithLabelValues(p.pool.chainName, p.name, string(core.CircuitOpen)).Inc()
}

func (p *provider) transitionHalfOpen(now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.disabled || p.circuit != core.CircuitOpen || now.Before(p.openUntil) {
		return false
	}
	p.circuit = core.CircuitHalfOpen
	p.pool.setCircuitGauge(p.name, 1)
	p.pool.metrics.circuitTransitions.WithLabelValues(p.pool.chainName, p.name, string(core.CircuitHalfOpen)).Inc()
	return true
}

func (p *provider) finishHalfOpen(success bool) {
	now := p.pool.clock.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.circuit != core.CircuitHalfOpen {
		return
	}
	if success {
		p.circuit = core.CircuitClosed
		p.openUntil = time.Time{}
		p.closedAt = now
		p.consecutiveFailures = 0
		p.pool.setCircuitGauge(p.name, 0)
		p.pool.metrics.circuitTransitions.WithLabelValues(p.pool.chainName, p.name, string(core.CircuitClosed)).Inc()
		p.updateHealthMetricLocked(now)
		return
	}
	p.openCircuitLocked(now)
}

func (p *provider) makeMethodUnavailableLocked(method string, now time.Time) {
	h := p.method(method)
	h.cooldownTrips++
	h.unavailableUntil = now.Add(doubled(p.pool.config.MethodCooldown, h.cooldownTrips-1, p.pool.config.MaxMethodCooldown))
	h.failures = 0
	p.lastErrorKind = core.KindUnsupported
	p.lastErrorMessage = "method unavailable: " + method
	p.lastErrorAt = now
	p.pool.setMethodUnavailableGauge(p.name, method, 1)
}

func (p *provider) makeMethodUnavailable(method string) {
	p.mu.Lock()
	p.makeMethodUnavailableLocked(method, p.pool.clock.Now())
	p.updateHealthMetricLocked(p.pool.clock.Now())
	p.mu.Unlock()
}

func (p *provider) rememberHistoryFloor(method string, floor uint64) {
	now := p.pool.clock.Now()
	p.mu.Lock()
	h := p.method(method)
	h.cooldownTrips++
	if !h.historyKnown || floor > h.historyFloor {
		h.historyFloor = floor
		h.historyKnown = true
	}
	h.historyUntil = now.Add(doubled(p.pool.config.MethodCooldown, h.cooldownTrips-1, p.pool.config.MaxMethodCooldown))
	p.lastErrorKind = core.KindUnsupported
	p.lastErrorMessage = "provider history is unavailable"
	p.lastErrorAt = now
	p.updateHealthMetricLocked(now)
	p.mu.Unlock()
}

func (p *provider) recordHead(header core.Header) {
	now := p.pool.clock.Now()
	p.mu.Lock()
	p.head, p.headKnown, p.lastHeadAt = header, true, now
	p.updateHealthMetricLocked(now)
	p.mu.Unlock()
	p.pool.setHeadGauge(p.name, header.Number)
}

func (p *provider) recordTagSuccess(tag core.BlockTag) {
	p.mu.Lock()
	if tag == core.TagFinalized {
		p.supportsFinalized = true
	}
	h := p.tag(tag)
	h.failures = 0
	h.cooldownTrips = 0
	h.unavailableUntil = time.Time{}
	p.mu.Unlock()
}

func (p *provider) recordFinalizedSuccess() { p.recordTagSuccess(core.TagFinalized) }

func (p *provider) makeTagUnavailable(tag core.BlockTag) {
	now := p.pool.clock.Now()
	p.mu.Lock()
	h := p.tag(tag)
	h.cooldownTrips++
	h.unavailableUntil = now.Add(doubled(p.pool.config.MethodCooldown, h.cooldownTrips-1, p.pool.config.MaxMethodCooldown))
	if tag == core.TagFinalized {
		p.supportsFinalized = false
	}
	p.lastErrorKind = core.KindUnsupported
	p.lastErrorMessage = "block tag unavailable: " + string(tag)
	p.lastErrorAt = now
	p.updateHealthMetricLocked(now)
	p.mu.Unlock()
}

type requestRequirement struct {
	method     string
	from       uint64
	to         uint64
	hasRange   bool
	blockLow   uint64
	blockHigh  uint64
	hasBlock   bool
	tag        core.BlockTag
	forPin     bool
	recordHead bool
}

func (p *provider) usable(req requestRequirement, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.usableLocked(req, now, false)
}

func (p *provider) usableLocked(req requestRequirement, now time.Time, ignorePause bool) bool {
	if p.disabled || (!ignorePause && now.Before(p.pausedUntil)) {
		return false
	}
	if p.circuit != core.CircuitClosed {
		return false
	}
	if req.forPin {
		for _, method := range []string{"eth_getLogs", "eth_getBlockByNumber"} {
			if p.methodUnavailableLocked(method, now) {
				return false
			}
		}
		if p.pool.config.RequireFinalizedTag && p.tagUnavailableLocked(core.TagFinalized, now) {
			return false
		}
	}
	if req.method != "" && p.methodUnavailableLocked(req.method, now) {
		return false
	}
	if req.tag != "" && p.tagUnavailableLocked(req.tag, now) {
		return false
	}
	if p.requestBelowHistoryFloorLocked(req, now) {
		return false
	}
	return true
}

// refuses reports whether the provider is ruled out for the request by a
// standing refusal of its own, as opposed to a fault or a pause that ends by
// itself.
func (p *provider) refuses(req requestRequirement, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.disabled {
		return true
	}
	if req.method != "" && p.methodUnavailableLocked(req.method, now) {
		return true
	}
	if req.tag != "" && p.tagUnavailableLocked(req.tag, now) {
		return true
	}
	return p.requestBelowHistoryFloorLocked(req, now)
}

func (p *provider) pauseRemaining(req requestRequirement, now time.Time) (time.Duration, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !now.Before(p.pausedUntil) || !p.usableLocked(req, now, true) {
		return 0, false
	}
	return p.pausedUntil.Sub(now), true
}

func (p *provider) tagUnavailableLocked(tag core.BlockTag, now time.Time) bool {
	h := p.tag(tag)
	if h.unavailableUntil.IsZero() {
		return false
	}
	if now.Before(h.unavailableUntil) {
		return true
	}
	h.unavailableUntil = time.Time{}
	return false
}

func (p *provider) methodUnavailableLocked(method string, now time.Time) bool {
	h := p.method(method)
	if h.unavailableUntil.IsZero() {
		return false
	}
	if now.Before(h.unavailableUntil) {
		return true
	}
	h.unavailableUntil = time.Time{}
	p.pool.setMethodUnavailableGauge(p.name, method, 0)
	return false
}

func (p *provider) availabilityError(req requestRequirement) error {
	now := p.pool.clock.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case p.disabled:
		return p.localError(core.KindFatal, req.method, core.ErrChainMismatch)
	case p.circuit != core.CircuitClosed:
		return p.localError(core.KindTransient, req.method, errCircuitNotClosed)
	case req.method != "" && p.methodUnavailableLocked(req.method, now):
		return p.localError(core.KindUnsupported, req.method, errMethodUnavailable)
	case req.tag != "" && p.tagUnavailableLocked(req.tag, now):
		return p.localError(core.KindUnsupported, req.method, errors.New("block tag is unavailable"))
	case p.requestBelowHistoryFloorLocked(req, now):
		return p.localError(core.KindUnsupported, req.method, errors.New("provider history is unavailable"))
	case now.Before(p.pausedUntil):
		return &core.Error{Kind: core.KindRateLimited, Op: req.method, ChainID: p.pool.chain, Provider: p.name,
			RetryAfter: p.pausedUntil.Sub(now), Err: errors.New("provider is rate limited")}
	default:
		return p.localError(core.KindUnsupported, req.method, errors.New("provider cannot serve request"))
	}
}

func (p *provider) requestBelowHistoryFloorLocked(req requestRequirement, now time.Time) bool {
	if !req.hasBlock && !req.hasRange {
		return false
	}
	low := req.blockLow
	if !req.hasBlock {
		low = req.from
	}
	h := p.method(req.method)
	if h.historyKnown && !now.Before(h.historyUntil) {
		h.historyKnown = false
		h.historyFloor = 0
		h.historyUntil = time.Time{}
		return false
	}
	return h.historyKnown && now.Before(h.historyUntil) && low <= h.historyFloor
}

func (p *provider) pruneSamplesLocked(now time.Time) {
	cutoff := now.Add(-p.pool.config.StatusWindow)
	first := 0
	for first < len(p.samples) && p.samples[first].at.Before(cutoff) {
		first++
	}
	if first > 0 {
		p.samples = slices.Clone(p.samples[first:])
	}
}

func (p *provider) status(now time.Time, bestHead uint64) core.ProviderStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pruneSamplesLocked(now)
	status := core.ProviderStatus{ChainID: p.pool.chain, Name: p.name, Host: p.host, Circuit: p.circuit,
		ConsecutiveFailures: p.consecutiveFailures, HeadNumber: p.head.Number, HeadKnown: p.headKnown,
		SupportsFinalized: p.supportsFinalized, LastSuccessAt: p.lastSuccessAt, LastErrorKind: p.lastErrorKind,
		LastErrorMessage: p.lastErrorMessage, LastErrorAt: p.lastErrorAt, Window: p.pool.config.StatusWindow, UpdatedAt: now}
	if p.headKnown && bestHead > p.head.Number {
		status.HeadLagBlocks = bestHead - p.head.Number
	}
	latencies := make([]time.Duration, 0, len(p.samples))
	successes := 0
	for _, sample := range p.samples {
		latencies = append(latencies, sample.duration)
		if sample.success {
			successes++
		}
		if sample.kind == core.KindRateLimited {
			status.RateLimited++
		}
	}
	if len(p.samples) > 0 {
		status.SuccessRate = float64(successes) / float64(len(p.samples))
		status.RequestsPerMinute = float64(len(p.samples)) / p.pool.config.StatusWindow.Minutes()
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		status.LatencyP50 = percentile(latencies, 0.50)
		status.LatencyP95 = percentile(latencies, 0.95)
	}
	status.State = p.stateLocked(now)
	healthy := 0.0
	if status.State == core.ProviderHealthy {
		healthy = 1
	}
	p.pool.setHealthyGauge(p.name, healthy)
	return status
}

func (p *provider) stateLocked(now time.Time) core.ProviderState {
	switch {
	case p.disabled:
		return core.ProviderDegraded
	case p.circuit != core.CircuitClosed:
		return core.ProviderCircuitOpen
	case now.Before(p.pausedUntil):
		return core.ProviderRateLimited
	case p.pool.config.RequireFinalizedTag && p.tagUnavailableLocked(core.TagFinalized, now):
		return core.ProviderDegraded
	case p.endpoint != nil && !p.endpoint.BatchSupported() && !p.batchConfiguredOff:
		return core.ProviderDegraded
	case len(p.samples) == 0 && !p.headKnown:
		return core.ProviderUnknown
	}
	for method := range p.methods {
		if p.methodUnavailableLocked(method, now) {
			return core.ProviderDegraded
		}
	}
	return core.ProviderHealthy
}

func (p *provider) updateHealthMetricLocked(now time.Time) {
	healthy := 0.0
	if p.stateLocked(now) == core.ProviderHealthy {
		healthy = 1
	}
	p.pool.setHealthyGauge(p.name, healthy)
}

func (p *provider) publishGauges(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pool.setCircuitGauge(p.name, float64(circuitMetricValue(p.circuit)))
	if p.headKnown {
		p.pool.setHeadGauge(p.name, p.head.Number)
	}
	for method := range p.methods {
		unavailable := 0.0
		if p.methodUnavailableLocked(method, now) {
			unavailable = 1
		}
		p.pool.setMethodUnavailableGauge(p.name, method, unavailable)
	}
	p.updateHealthMetricLocked(now)
}

func circuitMetricValue(state core.CircuitState) int {
	switch state {
	case core.CircuitClosed:
		return 0
	case core.CircuitHalfOpen:
		return 1
	case core.CircuitOpen:
		return 2
	}
	return 0
}

func percentile(values []time.Duration, fraction float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	index := int(math.Ceil(float64(len(values))*fraction)) - 1
	index = max(0, min(index, len(values)-1))
	return values[index]
}

func doubled(base time.Duration, exponent int, capValue time.Duration) time.Duration {
	result := base
	for range exponent {
		if result >= capValue || result > capValue/2 {
			return capValue
		}
		result *= 2
	}
	return min(result, capValue)
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
