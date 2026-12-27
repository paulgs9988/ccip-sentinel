package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/chain"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/ingest"
	"github.com/paulgs9988/ccip-sentinel/internal/lifecycle"
	"github.com/paulgs9988/ccip-sentinel/internal/maintenance"
	"github.com/paulgs9988/ccip-sentinel/internal/registry"
	"github.com/paulgs9988/ccip-sentinel/internal/rpc"
)

var errFilterChanged = errors.New("registry filter changed")

const (
	providerIdleConnTimeout = 90 * time.Second
	maximumRoleRestartDelay = time.Minute
)

type roleSupervisor struct {
	clock    core.Clock
	delay    time.Duration
	logger   *slog.Logger
	restarts *prometheus.CounterVec
}

type indexerRole struct {
	supervisor roleSupervisor
	chains     []*chainWorker
	retention  func(context.Context) error
	closeIdle  func()
}

type chainWorker struct {
	name      string
	chainID   core.ChainID
	clock     core.Clock
	runner    core.LeaseRunner
	pool      *rpc.Pool
	status    *rpc.StatusWriter
	registry  *registry.Registry
	engine    *ingest.Engine
	projector *lifecycle.Projector
	leases    core.LeaseManager
	logger    *slog.Logger
	runOnce   func(context.Context, core.Lease) error
}

type alertsRole struct {
	supervisor roleSupervisor
	evaluator  func(context.Context) error
	delivery   func(context.Context) error
}

type projectorSink struct {
	projector *lifecycle.Projector
	logger    *slog.Logger
}

type ingestionRuntime struct {
	window    *chain.Store
	shared    *coordination
	projector *lifecycle.Projector
	sink      projectorSink
}

func (s projectorSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	err := s.projector.Project(ctx, tx, change)
	if err != nil && ctx.Err() == nil {
		s.logger.ErrorContext(ctx, "project lifecycle change", "error", err)
	}
	return err
}

func (s projectorSink) RetryLogs(ctx context.Context, tx pgx.Tx, retry core.LogRetry) (bool, error) {
	more, err := s.projector.RetryLogs(ctx, tx, retry)
	if err != nil && ctx.Err() == nil {
		s.logger.ErrorContext(ctx, "retry lifecycle logs", "chain", retry.ChainID, "error", err)
	}
	return more, err
}

func (a application) newIngestionRuntime(
	configured *config.Config,
	pool *pgxpool.Pool,
	metrics *sharedRegistry,
	logger *slog.Logger,
) (*ingestionRuntime, error) {
	window, err := chain.NewStore(pool, metrics)
	if err != nil {
		return nil, err
	}
	shared, err := a.newCoordination(configured, pool, metrics)
	if err != nil {
		return nil, err
	}
	projector, err := lifecycle.New(
		configured.LifecycleProjector(), configured.LifecycleChains(), pool,
		shared.incidents, a.clock, metrics,
	)
	if err != nil {
		return nil, err
	}
	sink := projectorSink{projector: projector, logger: logger}
	return &ingestionRuntime{
		window: window, shared: shared, projector: projector, sink: sink,
	}, nil
}

func (a application) newConfiguredProviderPool(
	configured *config.Config,
	configuredChain config.ChainConfig,
	providers []rpc.ProviderConfig,
	httpClient *http.Client,
	metrics prometheus.Registerer,
) (*rpc.Pool, error) {
	poolConfig, err := configured.RPCPool(configuredChain.Selector)
	if err != nil {
		return nil, err
	}
	random, err := newRandom()
	if err != nil {
		return nil, err
	}
	providerPool, err := rpc.NewPool(
		configuredChain.ChainID, poolConfig, providers, httpClient, a.clock,
		random, metrics, configuredChain.Name,
	)
	if err != nil {
		return nil, fmt.Errorf("chain %s provider pool: %w", configuredChain.Name, err)
	}
	return providerPool, nil
}

func (a application) newIndexer(
	configured *config.Config,
	pool *pgxpool.Pool,
	runtime *ingestionRuntime,
	metrics *sharedRegistry,
	logger *slog.Logger,
	restarts *prometheus.CounterVec,
) (*indexerRole, error) {
	transport := newProviderTransport(len(configured.Chains))
	httpClient := &http.Client{Transport: transport}
	result := &indexerRole{
		supervisor: roleSupervisor{
			clock: a.clock, delay: configured.Coordination.StandbyInterval,
			logger: logger, restarts: restarts,
		},
		closeIdle: transport.CloseIdleConnections,
	}
	for _, configuredChain := range configured.Chains {
		providers, err := configured.Providers(configuredChain.Selector)
		if err != nil {
			return nil, err
		}
		providerPool, err := a.newConfiguredProviderPool(
			configured, configuredChain, providers, httpClient, metrics,
		)
		if err != nil {
			return nil, err
		}
		statusWriter, err := rpc.NewStatusWriter(
			pool, providerPool, a.clock, configured.RPC.ProbeInterval, runtime.shared.holder,
		)
		if err != nil {
			return nil, err
		}
		view, err := chain.NewView(
			configuredChain.ChainID, configuredChain.Finality, runtime.window, a.clock,
			configured.ChainObservation(configuredChain), metrics,
		)
		if err != nil {
			return nil, fmt.Errorf("chain %s view: %w", configuredChain.Name, err)
		}
		contractRegistry, err := registry.New(
			pool, providerPool, view, runtime.shared.leases, runtime.shared.incidents, runtime.window,
			a.clock, logger, configured.RegistryFor(configuredChain), metrics,
		)
		if err != nil {
			return nil, fmt.Errorf("chain %s registry: %w", configuredChain.Name, err)
		}
		engine, err := ingest.NewEngine(
			configuredChain.ChainID, configured.Ingestion(configuredChain), ingest.Dependencies{
				Pinner: providerPool, View: view, Window: runtime.window, Leases: runtime.shared.leases,
				Incidents: runtime.shared.incidents, Sink: runtime.sink, Clock: a.clock,
			}, pool, metrics,
		)
		if err != nil {
			return nil, fmt.Errorf("chain %s engine: %w", configuredChain.Name, err)
		}
		result.chains = append(result.chains, &chainWorker{
			name: configuredChain.Name, chainID: configuredChain.ChainID, clock: a.clock,
			runner: runtime.shared.runner, pool: providerPool, status: statusWriter,
			registry: contractRegistry, engine: engine, projector: runtime.projector,
			leases: runtime.shared.leases, logger: logger,
		})
	}
	retention, err := maintenance.New(
		pool, runtime.shared.runner, runtime.shared.leases, a.clock, configured.MaintenanceJob(),
		retentionTasks(configured, runtime.projector.PruneOrphaned), metrics,
	)
	if err != nil {
		return nil, err
	}
	result.retention = retention.Run
	return result, nil
}

func retentionTasks(configured *config.Config, pruneOrphaned core.PruneFunc) []maintenance.Task {
	return []maintenance.Task{
		{Table: "message_events", Retention: configured.Maintenance.OrphanedLogRetention, Prune: pruneOrphaned},
		{Table: "raw_logs", Retention: configured.Maintenance.OrphanedLogRetention, Prune: ingest.PruneOrphanedLogs},
		{Table: "reconciliation_runs", Retention: configured.Maintenance.ReconcileRunRetention, Prune: ingest.PruneReconciliationRuns},
		{Table: "outbox", Retention: configured.Maintenance.OutboxRetention, Prune: coord.PruneOutbox},
	}
}

func newProviderTransport(chainCount int) *http.Transport {
	return &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{}).DialContext,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        max(32, chainCount*8),
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     providerIdleConnTimeout,
	}
}

func (r *indexerRole) Run(ctx context.Context) error {
	defer r.closeIdle()
	var group sync.WaitGroup
	group.Add(len(r.chains) + 1)
	for _, worker := range r.chains {
		go func() {
			defer group.Done()
			r.supervisor.run(ctx, "ingest/"+worker.chainID.String(), worker.Run)
		}()
	}
	go func() {
		defer group.Done()
		r.supervisor.run(ctx, "maintenance/retention", r.retention)
	}()
	group.Wait()
	return ctx.Err()
}

func (s roleSupervisor) run(ctx context.Context, name string, run func(context.Context) error) {
	attempt := 0
	for {
		err := run(ctx)
		if ctx.Err() != nil {
			return
		}
		s.restarts.WithLabelValues(name).Inc()
		s.logger.Error("role stopped; restarting", "name", name, "kind", core.KindOf(err).String(), "error", err)
		if err := s.clock.Sleep(ctx, roleRestartDelay(s.delay, attempt)); err != nil {
			return
		}
		attempt++
	}
}

func roleRestartDelay(initial time.Duration, attempt int) time.Duration {
	delay := initial
	for range min(attempt, 30) {
		if delay >= maximumRoleRestartDelay/2 {
			return maximumRoleRestartDelay
		}
		delay *= 2
	}
	return min(delay, maximumRoleRestartDelay)
}

func (w *chainWorker) Run(ctx context.Context) error {
	return w.runner.Run(ctx, "ingest/"+w.chainID.String(), w.runHeld)
}

func (w *chainWorker) runHeld(ctx context.Context, lease core.Lease) error {
	for {
		err := w.runHeldOnce(ctx, lease)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errFilterChanged) || errors.Is(err, ingest.ErrStaleFilter) {
			continue
		}
		return err
	}
}

func (w *chainWorker) runHeldOnce(ctx context.Context, lease core.Lease) error {
	if w.runOnce != nil {
		return w.runOnce(ctx, lease)
	}
	drain(w.registry.FilterChanges())
	filter, err := w.registry.Filter(ctx)
	if err != nil {
		return fmt.Errorf("load registry filter: %w", err)
	}
	components := []namedComponent{
		{name: "provider probes", run: w.pool.Run},
		{name: "provider status", run: w.status.Run},
		{name: "contract registry", run: func(runCtx context.Context) error {
			return w.registry.Run(runCtx, lease)
		}},
		{name: "execution enrichment", run: func(runCtx context.Context) error {
			return w.projector.Enrich(runCtx, w.chainID, w.pool, w.leases, lease)
		}},
		{name: "registry filter watch", run: func(runCtx context.Context) error {
			select {
			case <-runCtx.Done():
				return runCtx.Err()
			case <-w.registry.FilterChanges():
				return errFilterChanged
			}
		}},
	}
	if len(filter.Addresses) != 0 {
		components = append(components, namedComponent{name: "ingestion engine", run: func(runCtx context.Context) error {
			return w.engine.Run(runCtx, lease, filter)
		}})
	}
	return runJoined(ctx, components)
}

func drain(channel <-chan struct{}) {
	for {
		select {
		case <-channel:
		default:
			return
		}
	}
}

func (r *alertsRole) Run(ctx context.Context) error {
	var group sync.WaitGroup
	group.Add(2)
	// Panics are intentionally not recovered; docs/spec/ARCHITECTURE.md sections 4 and 11
	// require a process defect to end the process.
	go func() {
		defer group.Done()
		r.supervisor.run(ctx, "alerts/evaluator", r.evaluator)
	}()
	go func() {
		defer group.Done()
		r.supervisor.run(ctx, "alerts/delivery", r.delivery)
	}()
	group.Wait()
	return ctx.Err()
}

func runJoined(parent context.Context, components []namedComponent) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	type result struct {
		name string
		err  error
	}
	results := make(chan result, len(components))
	for _, component := range components {
		// Panics are intentionally not recovered; docs/spec/ARCHITECTURE.md sections 4 and 11
		// require a process defect to end the process.
		go func() { results <- result{name: component.name, err: component.run(ctx)} }()
	}
	first := <-results
	cancel()
	for completed := 1; completed < len(components); completed++ {
		<-results
	}
	if parent.Err() != nil {
		return parent.Err()
	}
	if first.err == nil {
		return fmt.Errorf("%s stopped unexpectedly", first.name)
	}
	return fmt.Errorf("%s: %w", first.name, first.err)
}
