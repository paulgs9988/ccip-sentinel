package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	rand "math/rand/v2"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/ingest"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestProviderTransportDoesNotCapProviderTimeouts(t *testing.T) {
	t.Parallel()
	transport := newProviderTransport(2)
	if transport.ResponseHeaderTimeout != 0 || transport.TLSHandshakeTimeout != 0 {
		t.Fatalf("shared transport timeouts = header %s TLS %s, want request-context deadlines only",
			transport.ResponseHeaderTimeout, transport.TLSHandshakeTimeout)
	}
	if transport.IdleConnTimeout != providerIdleConnTimeout {
		t.Fatalf("idle connection timeout = %s, want %s", transport.IdleConnTimeout, providerIdleConnTimeout)
	}
}

func TestRoleSupervisorCountsAndBacksOffBeforeRestart(t *testing.T) {
	t.Parallel()
	clock := testkit.NewClock(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC))
	registry := prometheus.NewRegistry()
	restarts := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_role_restarts_total"}, []string{"name"})
	registry.MustRegister(restarts)
	supervisor := roleSupervisor{clock: clock, delay: 3 * time.Second,
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)), restarts: restarts}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	attempts := make(chan struct{}, 3)
	go func() {
		supervisor.run(ctx, "ingest/11", func(context.Context) error {
			attempts <- struct{}{}
			return core.Errorf(core.KindTransient, "test.role", "stopped")
		})
		close(done)
	}()
	receiveWithin(t, attempts, "first role start")
	waitForClockWaiter(t, clock)
	if got := metricSum(t, registry, "sentinel_role_restarts_total"); got != 1 {
		t.Fatalf("restart counter after first failure = %v, want 1", got)
	}
	clock.Advance(3 * time.Second)
	receiveWithin(t, attempts, "second role start")
	waitForClockWaiter(t, clock)
	clock.Advance(6 * time.Second)
	receiveWithin(t, attempts, "third role start")
	waitForClockWaiter(t, clock)
	if got := metricSum(t, registry, "sentinel_role_restarts_total"); got != 3 {
		t.Fatalf("restart counter after three failures = %v, want 3", got)
	}
	cancel()
	receiveWithin(t, done, "role supervisor completion")
}

func TestAlertsRoleRestartsOneComponentWithoutStoppingTheOther(t *testing.T) {
	t.Parallel()
	clock := testkit.NewClock(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC))
	restarts := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_role_restarts_total"}, []string{"name"})
	role := alertsRole{
		supervisor: roleSupervisor{clock: clock, delay: time.Second,
			logger: slog.New(slog.NewTextHandler(io.Discard, nil)), restarts: restarts},
	}
	evaluatorStarted := make(chan struct{}, 2)
	deliveryStarted := make(chan struct{})
	deliveryExited := make(chan struct{})
	role.evaluator = func(context.Context) error {
		evaluatorStarted <- struct{}{}
		return errors.New("evaluation failed")
	}
	role.delivery = func(ctx context.Context) error {
		close(deliveryStarted)
		<-ctx.Done()
		close(deliveryExited)
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- role.Run(ctx) }()
	receiveWithin(t, deliveryStarted, "delivery start")
	receiveWithin(t, evaluatorStarted, "evaluator start")
	waitForClockWaiter(t, clock)
	select {
	case <-deliveryExited:
		t.Fatal("delivery stopped when the evaluator failed")
	default:
	}
	clock.Advance(time.Second)
	receiveWithin(t, evaluatorStarted, "evaluator restart")
	cancel()
	if err := receiveWithin(t, done, "alerts role completion"); !errors.Is(err, context.Canceled) {
		t.Fatalf("alerts role error = %v, want cancellation", err)
	}
}

func TestIndexerRoleRestartsFailingChainWithoutStoppingOthers(t *testing.T) {
	t.Parallel()
	clock := testkit.NewClock(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC))
	restarts := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_role_restarts_total"}, []string{"name"})
	supervisor := roleSupervisor{clock: clock, delay: time.Second,
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)), restarts: restarts}
	runner := leaseRunnerFunc(func(ctx context.Context, name string, held func(context.Context, core.Lease) error) error {
		return held(ctx, core.Lease{Name: name, Holder: "test", Token: 1})
	})
	failingStarts := make(chan struct{}, 2)
	steadyStarted := make(chan struct{}, 1)
	steadyExited := make(chan struct{})
	failing := &chainWorker{chainID: 11, runner: runner, runOnce: func(context.Context, core.Lease) error {
		failingStarts <- struct{}{}
		return core.Errorf(core.KindTransient, "test.chain", "failed")
	}}
	steady := &chainWorker{chainID: 12, runner: runner, runOnce: func(ctx context.Context, _ core.Lease) error {
		steadyStarted <- struct{}{}
		<-ctx.Done()
		close(steadyExited)
		return ctx.Err()
	}}
	role := indexerRole{
		supervisor: supervisor,
		chains:     []*chainWorker{failing, steady},
		retention: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		},
		closeIdle: func() {},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- role.Run(ctx) }()
	receiveWithin(t, steadyStarted, "healthy chain start")
	receiveWithin(t, failingStarts, "failing chain start")
	waitForClockWaiter(t, clock)
	select {
	case <-steadyExited:
		t.Fatal("healthy chain stopped when another chain failed")
	default:
	}
	clock.Advance(time.Second)
	receiveWithin(t, failingStarts, "failing chain restart")
	cancel()
	if err := receiveWithin(t, done, "indexer role completion"); !errors.Is(err, context.Canceled) {
		t.Fatalf("indexer role error = %v, want cancellation", err)
	}
}

func TestIndexerRoleStartsAndJoinsRetentionJob(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	cancelled := make(chan struct{})
	release := make(chan struct{})
	role := indexerRole{
		supervisor: roleSupervisor{},
		retention: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			close(cancelled)
			<-release
			return ctx.Err()
		},
		closeIdle: func() {},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- role.Run(ctx) }()
	receiveWithin(t, started, "retention job start")
	cancel()
	receiveWithin(t, cancelled, "retention job cancellation")
	probe, probeCancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer probeCancel()
	select {
	case err := <-done:
		t.Fatalf("indexer returned before the retention job exited: %v", err)
	case <-probe.Done():
	}
	close(release)
	if err := receiveWithin(t, done, "retention job join"); !errors.Is(err, context.Canceled) {
		t.Fatalf("indexer error = %v, want cancellation", err)
	}
}

func TestFilterChangeKeepsLeaseAndDoesNotCountLeaseLoss(t *testing.T) {
	t.Parallel()
	clock := testkit.NewClock(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC))
	manager := &recordingLeaseManager{clock: clock}
	registry := prometheus.NewRegistry()
	cfg := coord.DefaultConfig()
	cfg.Rand = rand.New(rand.NewPCG(1, 2)) //nolint:gosec // Deterministic scheduling makes the lease test reproducible.
	runner, err := coord.NewRunner(manager, clock, "holder", cfg, registry)
	if err != nil {
		t.Fatal(err)
	}
	worker := chainWorker{chainID: 11, runner: runner}
	var calls atomic.Int64
	second := make(chan core.Lease, 1)
	worker.runOnce = func(ctx context.Context, lease core.Lease) error {
		if calls.Add(1) == 1 {
			return errFilterChanged
		}
		second <- lease
		<-ctx.Done()
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	lease := receiveWithin(t, second, "filter-change restart")
	cancel()
	if err := receiveWithin(t, done, "chain worker completion"); !errors.Is(err, context.Canceled) {
		t.Fatalf("chain worker error = %v, want cancellation", err)
	}
	if lease.Token != 1 || manager.acquireCount() != 1 || calls.Load() != 2 {
		t.Fatalf("filter restart lease=%#v acquires=%d calls=%d, want token 1 from one acquisition and two runs",
			lease, manager.acquireCount(), calls.Load())
	}
	if got := metricSum(t, registry, "sentinel_lease_lost_total"); got != 0 {
		t.Fatalf("lost lease counter = %v, want 0", got)
	}
}

func TestRetentionTasksIncludeEachOwnerWithItsConfiguredRetention(t *testing.T) {
	t.Parallel()
	configured := &config.Config{Maintenance: config.MaintenanceConfig{
		OrphanedLogRetention:  37 * time.Hour,
		ReconcileRunRetention: 39 * time.Hour,
		OutboxRetention:       41 * time.Hour,
	}}
	prune := func(context.Context, pgx.Tx, time.Time, time.Time, int) (int, error) { return 0, nil }
	tasks := retentionTasks(configured, prune)
	if len(tasks) != 4 {
		t.Fatalf("retention tasks = %d, want every table owner", len(tasks))
	}
	want := map[string]struct {
		retention time.Duration
		prune     core.PruneFunc
	}{
		"message_events":      {retention: 37 * time.Hour, prune: prune},
		"raw_logs":            {retention: 37 * time.Hour, prune: ingest.PruneOrphanedLogs},
		"reconciliation_runs": {retention: 39 * time.Hour, prune: ingest.PruneReconciliationRuns},
		"outbox":              {retention: 41 * time.Hour, prune: coord.PruneOutbox},
	}
	for _, task := range tasks {
		expected, ok := want[task.Table]
		if !ok || task.Retention != expected.retention ||
			reflect.ValueOf(task.Prune).Pointer() != reflect.ValueOf(expected.prune).Pointer() {
			t.Fatalf("retention task = %#v, want %#v", task, expected)
		}
		delete(want, task.Table)
	}
	if len(want) != 0 {
		t.Fatalf("missing retention tasks: %#v", want)
	}
}

func waitForClockWaiter(t *testing.T, clock *testkit.Clock) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := clock.AwaitWaiters(ctx, 1); err != nil {
		t.Fatalf("wait for clock sleeper: %v", err)
	}
}

func metricSum(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var result float64
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.Metric {
			if metric.Counter != nil {
				result += metric.Counter.GetValue()
			}
			if metric.Gauge != nil {
				result += metric.Gauge.GetValue()
			}
		}
	}
	return result
}

type recordingLeaseManager struct {
	mu       sync.Mutex
	clock    core.Clock
	acquires int
}

type leaseRunnerFunc func(context.Context, string, func(context.Context, core.Lease) error) error

func (f leaseRunnerFunc) Run(
	ctx context.Context,
	name string,
	held func(context.Context, core.Lease) error,
) error {
	return f(ctx, name, held)
}

func (m *recordingLeaseManager) Acquire(_ context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acquires++
	return core.Lease{Name: name, Holder: holder, Token: int64(m.acquires), ExpiresAt: m.clock.Now().Add(ttl)}, nil
}

func (m *recordingLeaseManager) Renew(_ context.Context, lease core.Lease, ttl time.Duration) (core.Lease, error) {
	lease.ExpiresAt = m.clock.Now().Add(ttl)
	return lease, nil
}

func (*recordingLeaseManager) Release(context.Context, core.Lease) error               { return nil }
func (*recordingLeaseManager) CheckFence(context.Context, pgx.Tx, core.Lease) error    { return nil }
func (*recordingLeaseManager) Revoke(context.Context, pgx.Tx, string, time.Time) error { return nil }

func (m *recordingLeaseManager) acquireCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.acquires
}
