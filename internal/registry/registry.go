package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Registry manages discovery and lane status for one configured chain.
type Registry struct {
	pool      *pgxpool.Pool
	pinner    core.Pinner
	view      core.ChainView
	leases    core.LeaseManager
	incidents core.IncidentStore
	window    core.BlockWindowWriter
	clock     core.Clock
	logger    *slog.Logger
	cfg       ChainConfig
	metrics   *registryMetrics

	opMu    sync.Mutex
	changes chan struct{}
}

// New constructs a per-chain registry and registers its five protocol
// metrics. The ChainView is used only by confirmation.
func New(
	pool *pgxpool.Pool,
	pinner core.Pinner,
	view core.ChainView,
	leases core.LeaseManager,
	incidents core.IncidentStore,
	window core.BlockWindowWriter,
	clock core.Clock,
	logger *slog.Logger,
	cfg ChainConfig,
	registerer prometheus.Registerer,
) (*Registry, error) {
	var err error
	cfg, err = cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if pool == nil || pinner == nil || view == nil || leases == nil || incidents == nil || window == nil || clock == nil || logger == nil {
		return nil, fmt.Errorf("registry: pool, pinner, ChainView, lease manager, incident store, block-window writer, clock and logger are required")
	}
	metrics, err := newRegistryMetrics(pool, clock, cfg, registerer)
	if err != nil {
		return nil, err
	}
	return &Registry{
		pool: pool, pinner: pinner, view: view, leases: leases, incidents: incidents, window: window,
		clock: clock, logger: logger, cfg: cfg, metrics: metrics, changes: make(chan struct{}, 1),
	}, nil
}

// FilterChanges is a coalescing wake-up signal. The boolean returned by each
// mutating method is the exact per-transaction change result.
func (r *Registry) FilterChanges() <-chan struct{} { return r.changes }

func (r *Registry) signalFilterChange() {
	select {
	case r.changes <- struct{}{}:
	default:
	}
}

// Run performs initial discovery and confirmation, then schedules discovery
// at RefreshInterval and status plus confirmation at StatusInterval. A
// transient read failure is retried on the next interval. Fencing failures
// stop the run so the lease runner can reacquire.
func (r *Registry) Run(ctx context.Context, lease core.Lease) error {
	if _, err := r.Discover(ctx, lease); fatalLoopError(err) {
		return err
	}
	if err := r.confirmForRun(ctx, lease); fatalLoopError(err) {
		return err
	}
	if _, err := r.CheckStatus(ctx, lease); fatalLoopError(err) {
		return err
	}

	refresh := r.clock.NewTimer(r.cfg.RefreshInterval)
	status := r.clock.NewTimer(r.cfg.StatusInterval)
	defer refresh.Stop()
	defer status.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-refresh.C():
			_, discoverErr := r.Discover(ctx, lease)
			if fatalLoopError(discoverErr) {
				return discoverErr
			}
			if err := r.confirmForRun(ctx, lease); fatalLoopError(err) {
				return err
			}
			refresh.Reset(r.cfg.RefreshInterval)
		case <-status.C():
			if _, err := r.CheckStatus(ctx, lease); fatalLoopError(err) {
				return err
			}
			if err := r.confirmForRun(ctx, lease); fatalLoopError(err) {
				return err
			}
			status.Reset(r.cfg.StatusInterval)
		}
	}
}

func (r *Registry) confirmForRun(ctx context.Context, lease core.Lease) error {
	_, err := r.Confirm(ctx, lease)
	if err != nil && !fatalLoopError(err) {
		r.logFailure("confirmation", err)
	}
	return err
}

func fatalLoopError(err error) bool {
	return errors.Is(err, core.ErrFenced) || errors.Is(err, core.ErrLeaseLost) ||
		core.KindOf(err) == core.KindCanceled
}
