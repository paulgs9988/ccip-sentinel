// Package maintenance runs bounded, fenced retention work.
package maintenance

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

const (
	defaultRetentionBatch    = 5_000
	defaultRetentionInterval = 10 * time.Minute
	retentionLeaseName       = "maintenance/retention"
)

// Config controls the size and frequency of retention passes. Zero-valued
// fields take the documented defaults when a Job is constructed.
type Config struct {
	RetentionBatch    int
	RetentionInterval time.Duration
}

// DefaultConfig returns the retention defaults from the architecture
// specification.
func DefaultConfig() Config {
	return Config{
		RetentionBatch:    defaultRetentionBatch,
		RetentionInterval: defaultRetentionInterval,
	}
}

// Validate reports invalid retention settings.
func (c Config) Validate() error {
	if c.RetentionBatch <= 0 {
		return fmt.Errorf("maintenance: retention batch must be positive")
	}
	if c.RetentionInterval <= 0 {
		return fmt.Errorf("maintenance: retention interval must be positive")
	}
	return nil
}

// Task describes one table owner's retention function.
type Task struct {
	Table     string
	Retention time.Duration
	Prune     core.PruneFunc
}

// Job runs retention passes while it holds the retention lease.
type Job struct {
	pool   *pgxpool.Pool
	runner core.LeaseRunner
	leases core.LeaseManager
	clock  core.Clock
	cfg    Config
	tasks  []Task

	deleted *prometheus.CounterVec
	errors  *prometheus.CounterVec
}

// New constructs a retention job.
func New(
	pool *pgxpool.Pool,
	runner core.LeaseRunner,
	leases core.LeaseManager,
	clock core.Clock,
	cfg Config,
	tasks []Task,
	reg prometheus.Registerer,
) (*Job, error) {
	var err error
	cfg, err = configWithDefaults(cfg)
	if err != nil {
		return nil, err
	}
	if pool == nil {
		return nil, fmt.Errorf("maintenance: pool is required")
	}
	if runner == nil {
		return nil, fmt.Errorf("maintenance: lease runner is required")
	}
	if leases == nil {
		return nil, fmt.Errorf("maintenance: lease manager is required")
	}
	if clock == nil {
		return nil, fmt.Errorf("maintenance: clock is required")
	}
	ownedTasks := append([]Task(nil), tasks...)
	for i, task := range ownedTasks {
		if task.Table == "" {
			return nil, fmt.Errorf("maintenance: task %d table is required", i)
		}
		if task.Retention <= 0 {
			return nil, fmt.Errorf("maintenance: task %q retention must be positive", task.Table)
		}
		if task.Prune == nil {
			return nil, fmt.Errorf("maintenance: task %q prune function is required", task.Table)
		}
	}

	j := &Job{
		pool:   pool,
		runner: runner,
		leases: leases,
		clock:  clock,
		cfg:    cfg,
		tasks:  ownedTasks,
		deleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_retention_deleted_rows_total",
			Help: "Rows deleted by retention work.",
		}, []string{"table"}),
		errors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_retention_errors_total",
			Help: "Retention batches that failed.",
		}, []string{"table"}),
	}
	if reg != nil {
		if err := reg.Register(j.deleted); err != nil {
			return nil, fmt.Errorf("register retention deleted rows metric: %w", err)
		}
		if err := reg.Register(j.errors); err != nil {
			return nil, fmt.Errorf("register retention errors metric: %w", err)
		}
	}
	return j, nil
}

// Run waits for and holds the singleton retention lease until ctx ends.
func (j *Job) Run(ctx context.Context) error {
	return j.runner.Run(ctx, retentionLeaseName, j.runHeld)
}

func (j *Job) runHeld(ctx context.Context, lease core.Lease) error {
	for {
		if err := j.clock.Sleep(ctx, j.cfg.RetentionInterval); err != nil {
			return err
		}
		if err := j.pass(ctx, lease); err != nil {
			return err
		}
	}
}

func (j *Job) pass(ctx context.Context, lease core.Lease) error {
	for _, task := range j.tasks {
		for {
			deleted := 0
			err := store.InTx(ctx, j.pool, func(tx pgx.Tx) error {
				if err := j.leases.CheckFence(ctx, tx, lease); err != nil {
					return err
				}
				now := j.clock.Now()
				var err error
				deleted, err = task.Prune(ctx, tx, now, now.Add(-task.Retention), j.cfg.RetentionBatch)
				return err
			})
			if err != nil {
				// A lost lease and a cancelled context end the pass. Neither
				// is a failure of the task, so neither is counted as one.
				if errors.Is(err, core.ErrFenced) || errors.Is(err, core.ErrLeaseLost) || ctx.Err() != nil {
					return err
				}
				j.errors.WithLabelValues(task.Table).Inc()
				break
			}
			j.deleted.WithLabelValues(task.Table).Add(float64(deleted))
			if deleted < j.cfg.RetentionBatch {
				break
			}
		}
	}
	return nil
}

func configWithDefaults(c Config) (Config, error) {
	defaults := DefaultConfig()
	if c.RetentionBatch == 0 {
		c.RetentionBatch = defaults.RetentionBatch
	}
	if c.RetentionInterval == 0 {
		c.RetentionInterval = defaults.RetentionInterval
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}
