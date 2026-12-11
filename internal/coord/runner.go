package coord

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	randv2 "math/rand/v2" //nolint:depguard // The v2 seeded generator is the injected jitter source required by section 12.
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Runner runs roles only while their lease is locally confirmed.
type Runner struct {
	leases core.LeaseManager
	clock  core.Clock
	holder string
	cfg    Config

	rngMu sync.Mutex
	rng   *randv2.Rand
	held  *prometheus.GaugeVec
	lost  *prometheus.CounterVec
}

var _ core.LeaseRunner = (*Runner)(nil)

const (
	renewRetryBackoff = time.Second
	renewRetryFloor   = 100 * time.Millisecond
)

type roleResult struct{ err error }

type renewResult struct {
	lease core.Lease
	err   error
}

// NewRunner constructs a lease runner.
func NewRunner(
	leases core.LeaseManager,
	clock core.Clock,
	holder string,
	cfg Config,
	reg prometheus.Registerer,
) (*Runner, error) {
	var err error
	cfg, err = configWithDefaults(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.Rand == nil {
		return nil, fmt.Errorf("coord: runner random source is required")
	}
	r := &Runner{
		leases: leases,
		clock:  clock,
		holder: holder,
		cfg:    cfg,
		rng:    cfg.Rand,
		held: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "sentinel_lease_held",
			Help: "Whether this process currently runs the named leased role.",
		}, []string{"name"}),
		lost: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_lease_lost_total",
			Help: "Leases lost through fencing, takeover, or local expiry.",
		}, []string{"name"}),
	}
	if reg != nil {
		if err := reg.Register(r.held); err != nil {
			return nil, fmt.Errorf("register lease held metric: %w", err)
		}
		if err := reg.Register(r.lost); err != nil {
			return nil, fmt.Errorf("register lease lost metric: %w", err)
		}
	}
	return r, nil
}

// NewHolder returns a cryptographically random identity for one process run.
func NewHolder() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return "holder-" + hex.EncodeToString(value[:]), nil
}

// Run waits for a lease and runs fn until the role finishes or loses the lease.
func (r *Runner) Run(ctx context.Context, name string, fn func(context.Context, core.Lease) error) error {
	r.held.WithLabelValues(name).Set(0)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lease, err := r.leases.Acquire(ctx, name, r.holder, r.cfg.LeaseTTL)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !errors.Is(err, core.ErrLeaseHeld) && !core.KindOf(err).Retryable() {
				return err
			}
			if err := r.waitStandby(ctx); err != nil {
				return ctx.Err()
			}
			continue
		}
		if !r.clock.Now().Before(lease.ExpiresAt) {
			r.lost.WithLabelValues(name).Inc()
			_ = r.release(lease)
			if err := r.waitStandby(ctx); err != nil {
				return ctx.Err()
			}
			continue
		}

		r.held.WithLabelValues(name).Set(1)
		retry, parentEnded, result := r.runHeld(ctx, lease, fn)
		r.held.WithLabelValues(name).Set(0)
		releaseErr := r.release(lease)
		if parentEnded || ctx.Err() != nil {
			return ctx.Err()
		}
		if !retry && errors.Is(releaseErr, core.ErrLeaseLost) {
			r.lost.WithLabelValues(name).Inc()
			retry = true
		}
		if retry {
			if err := r.waitStandby(ctx); err != nil {
				return ctx.Err()
			}
			continue
		}
		return result
	}
}

func (r *Runner) runHeld(
	ctx context.Context,
	lease core.Lease,
	fn func(context.Context, core.Lease) error,
) (retry, parentEnded bool, result error) {
	roleCtx, cancelRole := context.WithCancel(ctx)
	done := make(chan roleResult, 1)
	go func(roleLease core.Lease) { done <- roleResult{err: fn(roleCtx, roleLease)} }(lease)

	remaining := lease.ExpiresAt.Sub(r.clock.Now())
	renewTimer := r.clock.NewTimer(firstRenewalDelay(r.cfg.LeaseTTL, remaining))
	expiryTimer := r.clock.NewTimer(remaining)
	var renewDone <-chan renewResult
	var cancelRenew context.CancelFunc
	defer func() {
		cancelRole()
		if cancelRenew != nil {
			cancelRenew()
		}
		renewTimer.Stop()
		expiryTimer.Stop()
	}()

	for {
		select {
		case <-ctx.Done():
			cancelRole()
			if cancelRenew != nil {
				cancelRenew()
			}
			<-done
			if renewDone != nil {
				<-renewDone
			}
			return false, true, nil
		case role := <-done:
			if cancelRenew != nil {
				cancelRenew()
				<-renewDone
			}
			err := role.err
			if ctx.Err() != nil {
				return false, true, nil
			}
			if !r.clock.Now().Before(lease.ExpiresAt) {
				r.lost.WithLabelValues(lease.Name).Inc()
				return true, false, nil
			}
			if errors.Is(err, core.ErrFenced) || errors.Is(err, core.ErrLeaseLost) {
				r.lost.WithLabelValues(lease.Name).Inc()
				return true, false, nil
			}
			return false, false, err
		case <-expiryTimer.C():
			cancelRole()
			if cancelRenew != nil {
				cancelRenew()
			}
			<-done
			if renewDone != nil {
				<-renewDone
			}
			r.lost.WithLabelValues(lease.Name).Inc()
			return true, ctx.Err() != nil, nil
		case <-renewTimer.C():
			if !r.clock.Now().Before(lease.ExpiresAt) {
				cancelRole()
				<-done
				r.lost.WithLabelValues(lease.Name).Inc()
				return true, ctx.Err() != nil, nil
			}
			renewCtx, cancel := context.WithCancel(ctx)
			cancelRenew = cancel
			result := make(chan renewResult, 1)
			renewDone = result
			go func(current core.Lease) {
				renewed, err := r.leases.Renew(renewCtx, current, r.cfg.LeaseTTL)
				result <- renewResult{lease: renewed, err: err}
			}(lease)
		case renewed := <-renewDone:
			cancelRenew()
			cancelRenew = nil
			renewDone = nil
			if ctx.Err() != nil {
				cancelRole()
				<-done
				return false, true, nil
			}
			now := r.clock.Now()
			if !now.Before(lease.ExpiresAt) {
				cancelRole()
				<-done
				r.lost.WithLabelValues(lease.Name).Inc()
				return true, false, nil
			}
			if renewed.err == nil {
				if !now.Before(renewed.lease.ExpiresAt) {
					cancelRole()
					<-done
					r.lost.WithLabelValues(lease.Name).Inc()
					return true, false, nil
				}
				lease = renewed.lease
				remaining = lease.ExpiresAt.Sub(now)
				expiryTimer.Reset(remaining)
				renewTimer.Reset(firstRenewalDelay(r.cfg.LeaseTTL, remaining))
				continue
			}
			if errors.Is(renewed.err, core.ErrLeaseLost) {
				cancelRole()
				<-done
				r.lost.WithLabelValues(lease.Name).Inc()
				return true, false, nil
			}
			remaining = lease.ExpiresAt.Sub(now)
			delay := max(renewRetryFloor, min(renewRetryBackoff, remaining/2))
			if delay > 0 {
				renewTimer.Reset(delay)
			}
		}
	}
}

func (r *Runner) standbyDelay() time.Duration {
	r.rngMu.Lock()
	fraction := r.rng.Float64()
	r.rngMu.Unlock()
	factor := 0.9 + 0.2*fraction
	return time.Duration(float64(r.cfg.StandbyInterval) * factor)
}

func (r *Runner) waitStandby(ctx context.Context) error {
	return r.clock.Sleep(ctx, r.standbyDelay())
}

func firstRenewalDelay(ttl, remaining time.Duration) time.Duration {
	return min(ttl/3, remaining/2)
}

func (r *Runner) release(lease core.Lease) error {
	timeout := min(r.cfg.TxStatementTimeout, 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return r.leases.Release(ctx, lease)
}
