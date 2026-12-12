package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/alert"
	"github.com/paulgs9988/ccip-sentinel/internal/alert/delivery"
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

type indexerRole struct {
	clock     core.Clock
	delay     config.CoordConfig
	logger    *slog.Logger
	chains    []*chainWorker
	retention *maintenance.Job
	closeIdle func()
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
}

type alertsRole struct {
	evaluator *alert.Evaluator
	delivery  *delivery.Service
}

type projectorSink struct {
	projector *lifecycle.Projector
	logger    *slog.Logger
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

func (a application) newIndexer(
	configured *config.Config,
	pool *pgxpool.Pool,
	shared *coordination,
	metrics *sharedRegistry,
	logger *slog.Logger,
) (*indexerRole, error) {
	window, err := chain.NewStore(pool, metrics)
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
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          max(32, len(configured.Chains)*8),
		MaxIdleConnsPerHost:   8,
		ResponseHeaderTimeout: configured.RPC.Timeout,
		TLSHandshakeTimeout:   configured.RPC.Timeout,
		IdleConnTimeout:       configured.RPC.StatusWindow,
	}
	httpClient := &http.Client{Transport: transport}
	result := &indexerRole{
		clock: a.clock, delay: configured.Coordination, logger: logger,
		closeIdle: transport.CloseIdleConnections,
	}
	for _, configuredChain := range configured.Chains {
		poolConfig, err := configured.RPCPool(configuredChain.Selector)
		if err != nil {
			return nil, err
		}
		providers, err := configured.Providers(configuredChain.Selector)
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
		statusWriter, err := rpc.NewStatusWriter(
			pool, providerPool, a.clock, configured.RPC.ProbeInterval, shared.holder,
		)
		if err != nil {
			return nil, err
		}
		view, err := chain.NewView(
			configuredChain.ChainID, configuredChain.Finality, window, a.clock,
			configured.ChainObservation(configuredChain), metrics,
		)
		if err != nil {
			return nil, fmt.Errorf("chain %s view: %w", configuredChain.Name, err)
		}
		contractRegistry, err := registry.New(
			pool, providerPool, view, shared.leases, shared.incidents, window,
			a.clock, logger, configured.RegistryFor(configuredChain), metrics,
		)
		if err != nil {
			return nil, fmt.Errorf("chain %s registry: %w", configuredChain.Name, err)
		}
		engine, err := ingest.NewEngine(
			configuredChain.ChainID, configured.Ingestion(configuredChain), ingest.Dependencies{
				Pinner: providerPool, View: view, Window: window, Leases: shared.leases,
				Incidents: shared.incidents, Sink: sink, Clock: a.clock,
			}, pool, metrics,
		)
		if err != nil {
			return nil, fmt.Errorf("chain %s engine: %w", configuredChain.Name, err)
		}
		result.chains = append(result.chains, &chainWorker{
			name: configuredChain.Name, chainID: configuredChain.ChainID, clock: a.clock,
			runner: shared.runner, pool: providerPool, status: statusWriter,
			registry: contractRegistry, engine: engine, projector: projector,
			leases: shared.leases, logger: logger,
		})
	}
	result.retention, err = maintenance.New(
		pool, shared.runner, shared.leases, a.clock, configured.MaintenanceJob(),
		[]maintenance.Task{
			{Table: "message_events", Retention: configured.Maintenance.OrphanedLogRetention, Prune: projector.PruneOrphaned},
			{Table: "outbox", Retention: configured.Maintenance.OutboxRetention, Prune: coord.PruneOutbox},
		}, metrics,
	)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (r *indexerRole) Run(ctx context.Context) error {
	defer r.closeIdle()
	var group sync.WaitGroup
	group.Add(len(r.chains) + 1)
	for _, worker := range r.chains {
		go func() {
			defer group.Done()
			r.supervise(ctx, "chain "+worker.name, worker.Run)
		}()
	}
	go func() {
		defer group.Done()
		r.supervise(ctx, "retention", r.retention.Run)
	}()
	group.Wait()
	return ctx.Err()
}

func (r *indexerRole) supervise(ctx context.Context, name string, run func(context.Context) error) {
	for {
		err := run(ctx)
		if ctx.Err() != nil {
			return
		}
		r.logger.Error("indexer component stopped", "component", name, "error", err)
		if err := r.clock.Sleep(ctx, r.delay.StandbyInterval); err != nil {
			return
		}
	}
}

func (w *chainWorker) Run(ctx context.Context) error {
	return w.runner.Run(ctx, "ingest/"+w.chainID.String(), w.runHeld)
}

func (w *chainWorker) runHeld(ctx context.Context, lease core.Lease) error {
	drain(w.registry.FilterChanges())
	filter, err := w.registry.Filter(ctx)
	if err != nil {
		return w.restart(ctx, "load registry filter", err)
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
	err = runJoined(ctx, components)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return w.restart(ctx, "leased chain run", err)
}

func (w *chainWorker) restart(ctx context.Context, operation string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, core.ErrFenced) || errors.Is(err, core.ErrLeaseLost) {
		return err
	}
	if !errors.Is(err, errFilterChanged) && !errors.Is(err, ingest.ErrStaleFilter) {
		w.logger.Error("restart chain role", "chain", w.name, "operation", operation, "error", err)
	}
	// LeaseRunner treats ErrFenced as a joined restart: it releases this lease,
	// waits its standby interval and acquires a new fencing token.
	return core.ErrFenced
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
	return runJoined(ctx, []namedComponent{
		{name: "alert evaluator", run: r.evaluator.Run},
		{name: "alert delivery", run: r.delivery.Run},
	})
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
