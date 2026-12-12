package alert

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	incidentpkg "github.com/paulgs9988/ccip-sentinel/internal/incident"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestEvaluatorIntervalsUseClockAndStopJoins(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(ruleTestTime)
	rule := &countingRule{kind: core.IncidentHeadStalled, calls: make(chan struct{}, 4)}
	runner := staticRunner{lease: core.Lease{Name: evaluatorLease, Holder: "one", Token: 1}}
	evaluator, err := NewEvaluatorWithRules(pool, runner, fakeLeaseManager{}, &recordingIncidentStore{}, clock,
		Config{}, []Rule{rule}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- evaluator.Run(ctx) }()
	waitSignal(t, rule.calls)
	waitCtx, waitCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer waitCancel()
	if err := clock.AwaitWaiters(waitCtx, 1); err != nil {
		t.Fatalf("wait for interval: %v", err)
	}
	clock.Advance(evaluator.cfg.EvaluateInterval)
	waitSignal(t, rule.calls)
	cancel()
	waitDone(t, done, context.Canceled)
}

func TestEvaluatorSingletonSecondHolderWaits(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(ruleTestTime)
	leaseCfg := coord.DefaultConfig()
	leaseCfg.Rand = rand.New(rand.NewPCG(1, 2)) // #nosec G404 -- deterministic coordination jitter in a test.
	leases, err := coord.NewLeases(pool, clock, leaseCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	runnerOne, err := coord.NewRunner(leases, clock, "holder-one", leaseCfg, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	leaseCfg.Rand = rand.New(rand.NewPCG(3, 4)) // #nosec G404 -- deterministic coordination jitter in a test.
	runnerTwo, err := coord.NewRunner(leases, clock, "holder-two", leaseCfg, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	calls := make(chan struct{}, 4)
	newEvaluator := func(runner core.LeaseRunner) *Evaluator {
		evaluator, err := NewEvaluatorWithRules(pool, runner, leases, &recordingIncidentStore{}, clock,
			Config{}, []Rule{&countingRule{kind: core.IncidentHeadStalled, calls: calls}}, prometheus.NewRegistry())
		if err != nil {
			t.Fatal(err)
		}
		return evaluator
	}
	one, two := newEvaluator(runnerOne), newEvaluator(runnerTwo)
	ctx, cancel := context.WithCancel(t.Context())
	doneOne, doneTwo := make(chan error, 1), make(chan error, 1)
	go func() { doneOne <- one.Run(ctx) }()
	waitSignal(t, calls)
	go func() { doneTwo <- two.Run(ctx) }()

	waitCtx, waitCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer waitCancel()
	if err := clock.AwaitWaiters(waitCtx, 4); err != nil {
		t.Fatalf("wait for standby: %v", err)
	}
	select {
	case <-calls:
		t.Fatal("second evaluator ran while the first held the lease")
	default:
	}
	cancel()
	waitDone(t, doneOne, context.Canceled)
	waitDone(t, doneTwo, context.Canceled)
}

func TestEvaluatorLostFenceCommitsNothing(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(ruleTestTime)
	cfg := coord.DefaultConfig()
	leases, err := coord.NewLeases(pool, clock, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	stale, err := leases.Acquire(t.Context(), evaluatorLease, "stale", cfg.LeaseTTL)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(cfg.LeaseTTL + time.Second)
	if _, err := leases.Acquire(t.Context(), evaluatorLease, "new", cfg.LeaseTTL); err != nil {
		t.Fatal(err)
	}
	incidents := &recordingIncidentStore{}
	rule := &fixedRule{kind: core.IncidentHeadStalled, results: []Result{{
		Key: "2", State: ResultFinding,
		Incident: core.Incident{Kind: core.IncidentHeadStalled, Key: "2"},
	}}}
	evaluator, err := NewEvaluatorWithRules(pool, staticRunner{}, leases, incidents, clock,
		Config{}, []Rule{rule}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	_, err = evaluator.evaluateRule(t.Context(), stale, rule)
	if !errors.Is(err, core.ErrFenced) {
		t.Fatalf("error = %v, want fenced", err)
	}
	if incidents.opened() != 0 {
		t.Fatalf("opened %d incidents after losing fence", incidents.opened())
	}
}

func TestEvaluatorCheckFenceIsFirstStatementBeforeRuleEvaluation(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(ruleTestTime)
	var checked atomic.Bool
	leases := fakeLeaseManager{checked: &checked}
	rule := &fenceOrderRule{checked: &checked}
	evaluator, err := NewEvaluatorWithRules(pool, staticRunner{}, leases, &recordingIncidentStore{}, clock,
		Config{}, []Rule{rule}, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := evaluator.evaluateRule(t.Context(), core.Lease{}, rule); err != nil {
		t.Fatal(err)
	}
}

func TestEvaluatorFailingRuleDoesNotStopOthersAndIsCounted(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(ruleTestTime)
	registry := prometheus.NewRegistry()
	goodCalls := make(chan struct{}, 1)
	rules := []Rule{
		&fixedRule{kind: core.IncidentMessagesDelayed, err: errors.New("query failed")},
		&countingRule{kind: core.IncidentHeadStalled, calls: goodCalls},
	}
	evaluator, err := NewEvaluatorWithRules(pool, staticRunner{}, fakeLeaseManager{}, &recordingIncidentStore{}, clock,
		Config{}, rules, registry)
	if err != nil {
		t.Fatal(err)
	}
	lease := core.Lease{Name: evaluatorLease, Holder: "holder", Token: 1}
	if err := evaluator.evaluateAll(t.Context(), lease); err != nil {
		t.Fatal(err)
	}
	waitSignal(t, goodCalls)
	if got := gatheredMetric(t, registry, "sentinel_alert_evaluations_total",
		map[string]string{"rule": string(core.IncidentMessagesDelayed), "outcome": "error"}); got != 1 {
		t.Fatalf("error evaluations = %v, want 1", got)
	}
	if got := gatheredMetric(t, registry, "sentinel_alert_evaluations_total",
		map[string]string{"rule": string(core.IncidentHeadStalled), "outcome": "ok"}); got != 1 {
		t.Fatalf("successful evaluations = %v, want 1", got)
	}
}

func TestEvaluatorAppliesClearedAndExpiredResolution(t *testing.T) {
	for _, resolution := range []core.IncidentResolution{core.ResolutionCleared, core.ResolutionExpired} {
		t.Run(string(resolution), func(t *testing.T) {
			pool := testkit.NewDB(t)
			clock := testkit.NewClock(ruleTestTime)
			outbox := coord.NewOutbox(pool, clock, nil)
			incidents := incidentpkg.NewStore(pool, outbox, nil)
			insertOpenIncident(t, pool, core.IncidentMessagesDelayed, "100-200")
			rule := &fixedRule{kind: core.IncidentMessagesDelayed, results: []Result{{
				Key: "100-200", State: ResultClear, Expired: resolution == core.ResolutionExpired,
			}}}
			evaluator, err := NewEvaluatorWithRules(pool, staticRunner{}, fakeLeaseManager{}, incidents, clock,
				Config{}, []Rule{rule}, prometheus.NewRegistry())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := evaluator.evaluateRule(t.Context(), core.Lease{}, rule); err != nil {
				t.Fatal(err)
			}
			var got string
			if err := pool.QueryRow(t.Context(), `SELECT resolution FROM incidents WHERE kind = $1 AND dedup_key = $2`,
				core.IncidentMessagesDelayed, "100-200").Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != string(resolution) {
				t.Fatalf("resolution = %s, want %s", got, resolution)
			}
		})
	}
}

type countingRule struct {
	kind  core.IncidentKind
	calls chan struct{}
}

func (r *countingRule) Kind() core.IncidentKind { return r.kind }
func (r *countingRule) Evaluate(context.Context, pgx.Tx, time.Time) ([]Result, error) {
	r.calls <- struct{}{}
	return nil, nil
}

type fixedRule struct {
	kind    core.IncidentKind
	results []Result
	err     error
}

type fenceOrderRule struct{ checked *atomic.Bool }

func (r *fenceOrderRule) Kind() core.IncidentKind { return core.IncidentHeadStalled }
func (r *fenceOrderRule) Evaluate(context.Context, pgx.Tx, time.Time) ([]Result, error) {
	if !r.checked.Load() {
		return nil, errors.New("rule evaluated before fence check")
	}
	return nil, nil
}

func (r *fixedRule) Kind() core.IncidentKind { return r.kind }
func (r *fixedRule) Evaluate(context.Context, pgx.Tx, time.Time) ([]Result, error) {
	return r.results, r.err
}

type staticRunner struct{ lease core.Lease }

func (r staticRunner) Run(ctx context.Context, _ string, fn func(context.Context, core.Lease) error) error {
	return fn(ctx, r.lease)
}

type fakeLeaseManager struct {
	fenceErr error
	checked  *atomic.Bool
}

func (f fakeLeaseManager) Acquire(context.Context, string, string, time.Duration) (core.Lease, error) {
	return core.Lease{}, errors.New("not implemented")
}
func (f fakeLeaseManager) Renew(context.Context, core.Lease, time.Duration) (core.Lease, error) {
	return core.Lease{}, errors.New("not implemented")
}
func (f fakeLeaseManager) Release(context.Context, core.Lease) error {
	return errors.New("not implemented")
}
func (f fakeLeaseManager) CheckFence(context.Context, pgx.Tx, core.Lease) error {
	if f.checked != nil {
		f.checked.Store(true)
	}
	return f.fenceErr
}
func (f fakeLeaseManager) Revoke(context.Context, pgx.Tx, string, time.Time) error {
	return errors.New("not implemented")
}

type recordingIncidentStore struct {
	mu    sync.Mutex
	opens int
}

func (s *recordingIncidentStore) Open(context.Context, pgx.Tx, core.Incident) (int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opens++
	return int64(s.opens), true, nil
}
func (s *recordingIncidentStore) Resolve(context.Context, pgx.Tx, core.IncidentKind, string, core.IncidentResolution, time.Time) (bool, error) {
	return true, nil
}
func (s *recordingIncidentStore) opened() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opens
}

func waitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatalf("wait for signal: %v", ctx.Err())
	}
}

func waitDone(t *testing.T, done <-chan error, want error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case err := <-done:
		if !errors.Is(err, want) {
			t.Fatalf("run error = %v, want %v", err, want)
		}
	case <-ctx.Done():
		t.Fatalf("wait for evaluator stop: %v", ctx.Err())
	}
}

func gatheredMetric(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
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
			matches := true
			for key, want := range labels {
				found := false
				for _, pair := range metric.Label {
					if pair.GetName() == key && pair.GetValue() == want {
						found = true
					}
				}
				matches = matches && found
			}
			if matches {
				return metric.GetCounter().GetValue()
			}
		}
	}
	t.Fatalf("metric %s with labels %v not found", name, labels)
	return 0
}

var _ core.LeaseRunner = staticRunner{}
var _ core.LeaseManager = fakeLeaseManager{}
var _ core.IncidentStore = (*recordingIncidentStore)(nil)
