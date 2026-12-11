// Package coord implements database-backed leases, lease execution and the
// transactional outbox.
package coord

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

// renewRollbackTimeout bounds the rollback of a renewal that did not commit.
const renewRollbackTimeout = 2 * time.Second

// Leases stores lease ownership and fencing tokens in PostgreSQL.
type Leases struct {
	pool  *pgxpool.Pool
	clock core.Clock
	cfg   Config

	acquisitions *prometheus.CounterVec
	fenced       *prometheus.CounterVec
}

var _ core.LeaseManager = (*Leases)(nil)

// NewLeases constructs a database-backed lease manager.
func NewLeases(pool *pgxpool.Pool, clock core.Clock, cfg Config, reg prometheus.Registerer) (*Leases, error) {
	var err error
	cfg, err = configWithDefaults(cfg)
	if err != nil {
		return nil, err
	}
	l := &Leases{
		pool:  pool,
		clock: clock,
		cfg:   cfg,
		acquisitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_lease_acquisitions_total",
			Help: "Successful lease acquisitions and takeovers.",
		}, []string{"name"}),
		fenced: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_fenced_writes_total",
			Help: "Protected writes rejected by a fencing check.",
		}, []string{"name"}),
	}
	if reg != nil {
		if err := reg.Register(l.acquisitions); err != nil {
			return nil, fmt.Errorf("register lease acquisitions metric: %w", err)
		}
		if err := reg.Register(l.fenced); err != nil {
			return nil, fmt.Errorf("register fenced writes metric: %w", err)
		}
	}
	return l, nil
}

// Acquire takes a free or expired lease and issues a new fencing token.
func (l *Leases) Acquire(ctx context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
	now := l.clock.Now()
	lease := core.Lease{}
	err := l.pool.QueryRow(ctx, `
UPDATE leases
SET holder = $2,
    fencing_token = fencing_token + 1,
    acquired_at = $3,
    renewed_at = $3,
    expires_at = $4
WHERE name = $1 AND expires_at <= $3
RETURNING name, holder, fencing_token, expires_at`, name, holder, now, now.Add(ttl)).Scan(
		&lease.Name, &lease.Holder, &lease.Token, &lease.ExpiresAt)
	if err == nil {
		l.acquisitions.WithLabelValues(name).Inc()
		return lease, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return core.Lease{}, store.Classify(err)
	}

	var exists bool
	if err := l.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM leases WHERE name = $1)`, name).Scan(&exists); err != nil {
		return core.Lease{}, store.Classify(err)
	}
	if exists {
		return core.Lease{}, core.ErrLeaseHeld
	}

	err = l.pool.QueryRow(ctx, `
INSERT INTO leases (name, holder, fencing_token, acquired_at, renewed_at, expires_at)
VALUES ($1, $2, 1, $3, $3, $4)
ON CONFLICT (name) DO NOTHING
RETURNING name, holder, fencing_token, expires_at`, name, holder, now, now.Add(ttl)).Scan(
		&lease.Name, &lease.Holder, &lease.Token, &lease.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return core.Lease{}, core.ErrLeaseHeld
	}
	if err != nil {
		return core.Lease{}, store.Classify(err)
	}
	l.acquisitions.WithLabelValues(name).Inc()
	return lease, nil
}

// Renew extends a lease whose holder and fencing token are still current.
func (l *Leases) Renew(ctx context.Context, lease core.Lease, ttl time.Duration) (core.Lease, error) {
	remaining := lease.ExpiresAt.Sub(l.clock.Now())
	if remaining <= 0 {
		return core.Lease{}, core.ErrLeaseLost
	}
	callCtx, cancel := context.WithTimeout(ctx, remaining)
	defer cancel()

	tx, err := l.pool.Begin(callCtx)
	if err != nil {
		return core.Lease{}, store.Classify(err)
	}
	// The rollback must still run when the caller's context has ended, and it
	// must end when the server has stopped answering.
	defer func() {
		rollbackCtx, cancelRollback := context.WithTimeout(
			context.WithoutCancel(ctx), min(l.cfg.TxStatementTimeout, renewRollbackTimeout))
		defer cancelRollback()
		_ = tx.Rollback(rollbackCtx)
	}()

	remaining = lease.ExpiresAt.Sub(l.clock.Now())
	if remaining <= 0 {
		return core.Lease{}, core.ErrLeaseLost
	}
	setting := postgresTimeoutSetting(min(l.cfg.TxStatementTimeout, remaining))
	if _, err := tx.Exec(callCtx, `
SELECT set_config('lock_timeout', $1, true),
       set_config('statement_timeout', $1, true)`, setting); err != nil {
		return core.Lease{}, store.Classify(err)
	}

	now := l.clock.Now()
	if !now.Before(lease.ExpiresAt) {
		return core.Lease{}, core.ErrLeaseLost
	}
	renewed := core.Lease{}
	err = tx.QueryRow(callCtx, `
UPDATE leases
SET renewed_at = $4, expires_at = $5
WHERE name = $1 AND holder = $2 AND fencing_token = $3
RETURNING name, holder, fencing_token, expires_at`,
		lease.Name, lease.Holder, lease.Token, now, now.Add(ttl)).Scan(
		&renewed.Name, &renewed.Holder, &renewed.Token, &renewed.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return core.Lease{}, core.ErrLeaseLost
	}
	if err != nil {
		return core.Lease{}, store.Classify(err)
	}
	if !l.clock.Now().Before(lease.ExpiresAt) {
		return core.Lease{}, core.ErrLeaseLost
	}
	if err := tx.Commit(callCtx); err != nil {
		return core.Lease{}, store.Classify(err)
	}
	return renewed, nil
}

// Release expires a lease without removing its fencing-token history.
func (l *Leases) Release(ctx context.Context, lease core.Lease) error {
	command, err := l.pool.Exec(ctx, `
UPDATE leases SET expires_at = $4
WHERE name = $1 AND holder = $2 AND fencing_token = $3`,
		lease.Name, lease.Holder, lease.Token, l.clock.Now())
	if err != nil {
		return store.Classify(err)
	}
	if command.RowsAffected() == 0 {
		return core.ErrLeaseLost
	}
	return nil
}

// CheckFence locks and verifies the lease row inside the protected transaction.
func (l *Leases) CheckFence(ctx context.Context, tx pgx.Tx, lease core.Lease) error {
	setting := postgresTimeoutSetting(l.cfg.TxStatementTimeout)
	if _, err := tx.Exec(ctx, `
SELECT set_config('statement_timeout', $1, true),
       set_config('idle_in_transaction_session_timeout', $1, true)`, setting); err != nil {
		return store.Classify(err)
	}
	var holder string
	var token int64
	err := tx.QueryRow(ctx, `
SELECT holder, fencing_token FROM leases WHERE name = $1 FOR SHARE`, lease.Name).Scan(&holder, &token)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && (holder != lease.Holder || token != lease.Token) {
		l.fenced.WithLabelValues(lease.Name).Inc()
		return core.ErrFenced
	}
	if err != nil {
		return store.Classify(err)
	}
	return nil
}

// Revoke invalidates a lease in the caller's transaction. Unknown names are
// deliberately ignored.
func (l *Leases) Revoke(ctx context.Context, tx pgx.Tx, name string, at time.Time) error {
	_, err := tx.Exec(ctx, `
UPDATE leases
SET fencing_token = fencing_token + 1, expires_at = $2
WHERE name = $1`, name, at)
	return store.Classify(err)
}

func postgresTimeoutSetting(duration time.Duration) string {
	milliseconds := duration / time.Millisecond
	if duration%time.Millisecond != 0 {
		milliseconds++
	}
	return fmt.Sprintf("%dms", max(time.Duration(1), milliseconds))
}
