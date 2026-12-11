package coord

import (
	"context"
	"errors"
	randv2 "math/rand/v2" //nolint:depguard // Tests inject the seeded v2 source required by the runner contract.
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type leaseManagerFuncs struct {
	acquire func(context.Context, string, string, time.Duration) (core.Lease, error)
	renew   func(context.Context, core.Lease, time.Duration) (core.Lease, error)
	release func(context.Context, core.Lease) error
}

func (f *leaseManagerFuncs) Acquire(ctx context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
	return f.acquire(ctx, name, holder, ttl)
}

func (f *leaseManagerFuncs) Renew(ctx context.Context, lease core.Lease, ttl time.Duration) (core.Lease, error) {
	if f.renew == nil {
		return lease, nil
	}
	return f.renew(ctx, lease, ttl)
}

func (f *leaseManagerFuncs) Release(ctx context.Context, lease core.Lease) error {
	if f.release == nil {
		return nil
	}
	return f.release(ctx, lease)
}

func (f *leaseManagerFuncs) CheckFence(context.Context, pgx.Tx, core.Lease) error { return nil }

func (f *leaseManagerFuncs) Revoke(context.Context, pgx.Tx, string, time.Time) error { return nil }

func fakeLease(clock core.Clock, name, holder string, token int64, ttl time.Duration) core.Lease {
	return core.Lease{Name: name, Holder: holder, Token: token, ExpiresAt: clock.Now().Add(ttl)}
}

// detachedNowClock can move its reported time without firing timers. That
// models a process which resumes after its local expiry while timer delivery
// is still pending.
type detachedNowClock struct {
	timers *testkit.Clock
	mu     sync.Mutex
	now    time.Time
}

func newDetachedNowClock(start time.Time) *detachedNowClock {
	return &detachedNowClock{timers: testkit.NewClock(start), now: start}
}

func (c *detachedNowClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *detachedNowClock) Sleep(ctx context.Context, duration time.Duration) error {
	return c.timers.Sleep(ctx, duration)
}

func (c *detachedNowClock) NewTimer(duration time.Duration) core.Timer {
	return c.timers.NewTimer(duration)
}

func (c *detachedNowClock) Advance(duration time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(duration)
	c.mu.Unlock()
	c.timers.Advance(duration)
}

func (c *detachedNowClock) MoveNow(duration time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(duration)
	c.mu.Unlock()
}

func (c *detachedNowClock) AwaitWaiters(ctx context.Context, count int) error {
	return c.timers.AwaitWaiters(ctx, count)
}

func newTestRunner(t *testing.T, manager core.LeaseManager, clock core.Clock, cfg Config) *Runner {
	t.Helper()
	if cfg.Rand == nil {
		cfg.Rand = randv2.New(randv2.NewPCG(1, 2)) //nolint:gosec // Deterministic test jitter.
	}
	runner, err := NewRunner(manager, clock, "process", cfg, nil)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	return runner
}

func TestRunnerRunsRoleOnceAcquiredAndReturnsItsResult(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	want := errors.New("role complete")
	var releases atomic.Int32
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
			return fakeLease(clock, name, holder, 1, ttl), nil
		},
		release: func(context.Context, core.Lease) error {
			releases.Add(1)
			return nil
		},
	}
	runner := newTestRunner(t, manager, clock, Config{})
	err := runner.Run(context.Background(), "job", func(_ context.Context, lease core.Lease) error {
		if lease.Token != 1 {
			t.Errorf("role token = %d", lease.Token)
		}
		return want
	})
	if !errors.Is(err, want) || releases.Load() != 1 {
		t.Fatalf("Run error=%v releases=%d", err, releases.Load())
	}
}

func TestRunnerWaitsWhileAnotherHolderHasLeaseAndTakesOverAfterExpiry(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	otherExpires := clock.Now().Add(time.Second)
	var acquires atomic.Int32
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
			acquires.Add(1)
			if clock.Now().Before(otherExpires) {
				return core.Lease{}, core.ErrLeaseHeld
			}
			return fakeLease(clock, name, holder, 2, ttl), nil
		},
	}
	want := errors.New("done")
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{StandbyInterval: time.Second}).Run(
			context.Background(), "job", func(context.Context, core.Lease) error { return want })
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := clock.AwaitWaiters(ctx, 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	if err := awaitTestValue(t, done, "standby runner result"); !errors.Is(err, want) || acquires.Load() != 2 {
		t.Fatalf("Run error=%v acquires=%d", err, acquires.Load())
	}
}

func TestRunnerRenewsAtOneThirdTTLOverSimulatedMinutes(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	const ttl = 30 * time.Second
	var renews atomic.Int32
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
			return fakeLease(clock, name, holder, 1, ttl), nil
		},
		renew: func(_ context.Context, lease core.Lease, _ time.Duration) (core.Lease, error) {
			renews.Add(1)
			lease.ExpiresAt = clock.Now().Add(ttl)
			return lease, nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl, StandbyInterval: time.Second}).Run(
			ctx, "job", func(ctx context.Context, _ core.Lease) error {
				<-ctx.Done()
				return ctx.Err()
			})
	}()
	if err := clock.Run(ctx, 119*time.Second, 2); err != nil {
		t.Fatal(err)
	}
	if renews.Load() != 11 {
		t.Fatalf("renews = %d, want 11", renews.Load())
	}
	cancel()
	if err := awaitTestValue(t, done, "renewing runner to stop"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
}

func TestRunnerEndsRoleContextOnLeaseLostAndStartsWithNewToken(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	const ttl = 30 * time.Second
	var acquires atomic.Int32
	var renews atomic.Int32
	firstReleased := make(chan struct{})
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
			token := int64(acquires.Add(1))
			return fakeLease(clock, name, holder, token, ttl), nil
		},
		renew: func(_ context.Context, lease core.Lease, _ time.Duration) (core.Lease, error) {
			if renews.Add(1) == 1 {
				return core.Lease{}, core.ErrLeaseLost
			}
			lease.ExpiresAt = clock.Now().Add(ttl)
			return lease, nil
		},
		release: func(context.Context, core.Lease) error {
			if acquires.Load() == 1 {
				close(firstReleased)
			}
			return nil
		},
	}
	want := errors.New("second role complete")
	var calls atomic.Int32
	firstEnded := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl, StandbyInterval: time.Second}).Run(
			context.Background(), "job", func(ctx context.Context, lease core.Lease) error {
				if calls.Add(1) == 1 {
					if lease.Token != 1 {
						t.Errorf("first token = %d", lease.Token)
					}
					<-ctx.Done()
					close(firstEnded)
					return ctx.Err()
				}
				if lease.Token != 2 {
					t.Errorf("second token = %d", lease.Token)
				}
				return want
			})
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := clock.AwaitWaiters(ctx, 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(ttl / 3)
	awaitTestValue(t, firstEnded, "first role to end after lease loss")
	awaitTestValue(t, firstReleased, "first lost lease to be released")
	if err := clock.AwaitWaiters(ctx, 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	if err := awaitTestValue(t, done, "second-token role result"); !errors.Is(err, want) || calls.Load() != 2 {
		t.Fatalf("Run error=%v calls=%d", err, calls.Load())
	}
}

func TestRunnerEndsAtLocalExpiryWhenRenewalsFail(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	const ttl = 30 * time.Second
	var acquires atomic.Int32
	var renews atomic.Int32
	renewAttempted := make(chan struct{}, 1)
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
			if acquires.Add(1) > 1 {
				return core.Lease{}, core.ErrLeaseHeld
			}
			return fakeLease(clock, name, holder, 1, ttl), nil
		},
		renew: func(context.Context, core.Lease, time.Duration) (core.Lease, error) {
			renews.Add(1)
			renewAttempted <- struct{}{}
			return core.Lease{}, errors.New("database unavailable")
		},
	}
	roleEnded := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl}).Run(
			ctx, "job", func(ctx context.Context, _ core.Lease) error {
				<-ctx.Done()
				close(roleEnded)
				return ctx.Err()
			})
	}()
	if err := clock.AwaitWaiters(ctx, 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(ttl / 3)
	awaitTestValue(t, renewAttempted, "failed renewal attempt")
	if err := clock.AwaitWaiters(ctx, 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(ttl - ttl/3)
	awaitTestValue(t, roleEnded, "role to end at local expiry")
	if renews.Load() < 1 {
		t.Fatalf("renew attempts = %d, want at least 1 before expiry", renews.Load())
	}
	cancel()
	if err := awaitTestValue(t, done, "expired runner to stop"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
}

func TestRunnerWaitsStandbyThenStartsWithNewTokenAfterRoleReturnsFenced(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	var acquires atomic.Int32
	released := make(chan struct{}, 1)
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
			token := int64(acquires.Add(1))
			return fakeLease(clock, name, holder, token, ttl), nil
		},
		release: func(context.Context, core.Lease) error {
			released <- struct{}{}
			return nil
		},
	}
	want := errors.New("done")
	var calls atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{StandbyInterval: time.Second}).Run(
			context.Background(), "job", func(_ context.Context, lease core.Lease) error {
				call := calls.Add(1)
				if lease.Token != int64(call) {
					t.Errorf("call %d token = %d", call, lease.Token)
				}
				if call == 1 {
					return core.ErrFenced
				}
				return want
			})
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	awaitTestValue(t, released, "fenced lease release")
	if err := clock.AwaitWaiters(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if acquires.Load() != 1 {
		t.Fatalf("acquires before standby elapsed = %d", acquires.Load())
	}
	clock.Advance(2 * time.Second)
	err := awaitTestValue(t, done, "post-fence role result")
	if !errors.Is(err, want) || calls.Load() != 2 {
		t.Fatalf("Run error=%v calls=%d", err, calls.Load())
	}
}

func TestRunnerReturnsContextErrorAfterRoleReturnsOnCancellation(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
			return fakeLease(clock, name, holder, 1, ttl), nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	roleStarted := make(chan struct{})
	roleReturned := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{}).Run(ctx, "job", func(ctx context.Context, _ core.Lease) error {
			close(roleStarted)
			<-ctx.Done()
			close(roleReturned)
			return errors.New("role observed cancellation")
		})
	}()
	awaitTestValue(t, roleStarted, "role to start")
	cancel()
	awaitTestValue(t, roleReturned, "role to return after cancellation")
	if err := awaitTestValue(t, done, "canceled runner result"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
}

func TestRunnerReleasesOnEveryWayOut(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	var releases atomic.Int32
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
			return fakeLease(clock, name, holder, 1, ttl), nil
		},
		release: func(context.Context, core.Lease) error {
			releases.Add(1)
			return nil
		},
	}
	if err := newTestRunner(t, manager, clock, Config{}).Run(
		context.Background(), "job", func(context.Context, core.Lease) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if releases.Load() != 1 {
		t.Fatalf("releases = %d", releases.Load())
	}
}

func TestRunnerLeavesNoGoroutineBehind(t *testing.T) {
	before := runtime.NumGoroutine()
	clock := testkit.NewClock(leaseTestStart)
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
			return fakeLease(clock, name, holder, 1, ttl), nil
		},
	}
	if err := newTestRunner(t, manager, clock, Config{}).Run(
		context.Background(), "job", func(context.Context, core.Lease) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for range 100 {
		if runtime.NumGoroutine() <= before {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("goroutines before=%d after=%d", before, runtime.NumGoroutine())
}

func TestNewHolderReturnsUniqueProcessStartNames(t *testing.T) {
	first, err := NewHolder()
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewHolder()
	if err != nil {
		t.Fatal(err)
	}
	if first == "" || second == "" || first == second {
		t.Fatalf("holders = %q, %q", first, second)
	}
}

func TestRunnerExpiryTimerEndsRoleWhileRenewIsBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := testkit.NewClock(leaseTestStart)
		const ttl = 9 * time.Second
		renewStarted := make(chan struct{})
		renewCanceled := make(chan struct{})
		allowRenewReturn := make(chan struct{})
		var releases atomic.Int32
		manager := &leaseManagerFuncs{
			acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
				return fakeLease(clock, name, holder, 1, ttl), nil
			},
			renew: func(ctx context.Context, _ core.Lease, _ time.Duration) (core.Lease, error) {
				close(renewStarted)
				<-ctx.Done()
				close(renewCanceled)
				<-allowRenewReturn
				return core.Lease{}, ctx.Err()
			},
			release: func(context.Context, core.Lease) error {
				releases.Add(1)
				return nil
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl}).Run(ctx, "job", func(ctx context.Context, _ core.Lease) error {
				<-ctx.Done()
				return errors.New("expired role result")
			})
		}()
		if err := clock.AwaitWaiters(ctx, 2); err != nil {
			t.Fatal(err)
		}
		clock.Advance(ttl / 3)
		awaitTestValue(t, renewStarted, "renewal to start")
		clock.Advance(ttl - ttl/3)
		synctest.Wait()
		select {
		case <-renewCanceled:
		default:
			t.Fatal("expiry did not cancel the renewal")
		}
		select {
		case err := <-done:
			t.Fatalf("Run returned before the canceled renewal exited: %v", err)
		default:
		}
		if releases.Load() != 0 {
			t.Fatalf("release ran before renewal returned: %d", releases.Load())
		}
		cancel()
		close(allowRenewReturn)
		synctest.Wait()
		if err := awaitTestValue(t, done, "Run after renewal returned"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if releases.Load() != 1 {
			t.Fatalf("releases = %d, want 1", releases.Load())
		}
	})
}

func TestRunnerContextCancellationWaitsForRoleBeforeReturning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := testkit.NewClock(leaseTestStart)
		roleStarted := make(chan struct{})
		allowRoleReturn := make(chan struct{})
		var roleWaiting atomic.Bool
		var releases atomic.Int32
		manager := &leaseManagerFuncs{
			acquire: func(_ context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
				return fakeLease(clock, name, holder, 1, ttl), nil
			},
			release: func(context.Context, core.Lease) error {
				releases.Add(1)
				return nil
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- newTestRunner(t, manager, clock, Config{}).Run(ctx, "job", func(ctx context.Context, _ core.Lease) error {
				close(roleStarted)
				<-ctx.Done()
				roleWaiting.Store(true)
				<-allowRoleReturn
				return nil
			})
		}()
		awaitTestValue(t, roleStarted, "role to start")
		cancel()
		synctest.Wait()
		if !roleWaiting.Load() {
			t.Fatal("role did not observe cancellation")
		}
		select {
		case err := <-done:
			t.Fatalf("Run returned before fn: %v", err)
		default:
		}
		if releases.Load() != 0 {
			t.Fatalf("release ran before fn returned: %d", releases.Load())
		}
		close(allowRoleReturn)
		synctest.Wait()
		if err := awaitTestValue(t, done, "Run after role returned"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if releases.Load() != 1 {
			t.Fatalf("releases = %d, want 1", releases.Load())
		}
	})
}

func TestRunnerLeaseLostWaitsForRoleBeforeReacquiring(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := testkit.NewClock(leaseTestStart)
		const ttl = 9 * time.Second
		var acquires atomic.Int32
		var roleWaiting atomic.Bool
		var releases atomic.Int32
		allowRoleReturn := make(chan struct{})
		manager := &leaseManagerFuncs{
			acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
				token := int64(acquires.Add(1))
				return fakeLease(clock, name, holder, token, ttl), nil
			},
			renew: func(context.Context, core.Lease, time.Duration) (core.Lease, error) {
				return core.Lease{}, core.ErrLeaseLost
			},
			release: func(context.Context, core.Lease) error {
				releases.Add(1)
				return nil
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl, StandbyInterval: time.Second}).Run(
				ctx, "job", func(roleCtx context.Context, _ core.Lease) error {
					<-roleCtx.Done()
					roleWaiting.Store(true)
					<-allowRoleReturn
					return roleCtx.Err()
				})
		}()
		if err := clock.AwaitWaiters(ctx, 2); err != nil {
			t.Fatal(err)
		}
		clock.Advance(ttl / 3)
		synctest.Wait()
		if !roleWaiting.Load() {
			t.Fatal("role did not observe lease loss")
		}
		if acquires.Load() != 1 || releases.Load() != 0 {
			t.Fatalf("before role return: acquires=%d releases=%d", acquires.Load(), releases.Load())
		}
		select {
		case err := <-done:
			t.Fatalf("Run returned before fn: %v", err)
		default:
		}
		cancel()
		close(allowRoleReturn)
		synctest.Wait()
		if err := awaitTestValue(t, done, "Run after lease-lost role returned"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if acquires.Load() != 1 || releases.Load() != 1 {
			t.Fatalf("after role return: acquires=%d releases=%d", acquires.Load(), releases.Load())
		}
	})
}

func TestRunnerLocalExpiryWaitsForRoleBeforeReturning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := testkit.NewClock(leaseTestStart)
		const ttl = 9 * time.Second
		var roleWaiting atomic.Bool
		var releases atomic.Int32
		allowRoleReturn := make(chan struct{})
		renewStarted := make(chan struct{})
		manager := &leaseManagerFuncs{
			acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
				return fakeLease(clock, name, holder, 1, ttl), nil
			},
			renew: func(renewCtx context.Context, _ core.Lease, _ time.Duration) (core.Lease, error) {
				close(renewStarted)
				<-renewCtx.Done()
				return core.Lease{}, renewCtx.Err()
			},
			release: func(context.Context, core.Lease) error {
				releases.Add(1)
				return nil
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl}).Run(ctx, "job", func(roleCtx context.Context, _ core.Lease) error {
				<-roleCtx.Done()
				roleWaiting.Store(true)
				<-allowRoleReturn
				return errors.New("late role result")
			})
		}()
		if err := clock.AwaitWaiters(ctx, 2); err != nil {
			t.Fatal(err)
		}
		clock.Advance(ttl / 3)
		awaitTestValue(t, renewStarted, "renewal before expiry")
		clock.Advance(ttl - ttl/3)
		synctest.Wait()
		if !roleWaiting.Load() {
			t.Fatal("role did not observe local expiry")
		}
		if releases.Load() != 0 {
			t.Fatalf("release ran before fn returned: %d", releases.Load())
		}
		select {
		case err := <-done:
			t.Fatalf("Run returned before fn: %v", err)
		default:
		}
		cancel()
		close(allowRoleReturn)
		synctest.Wait()
		if err := awaitTestValue(t, done, "Run after expired role returned"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if releases.Load() != 1 {
			t.Fatalf("releases = %d, want 1", releases.Load())
		}
	})
}

func TestRunnerRenewalSuccessAfterOldExpiryDoesNotReviveLease(t *testing.T) {
	clock := newDetachedNowClock(leaseTestStart)
	const ttl = 9 * time.Second
	renewStarted := make(chan struct{})
	allowRenewReturn := make(chan struct{})
	roleCanceled := make(chan struct{})
	var acquires atomic.Int32
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
			acquires.Add(1)
			return fakeLease(clock, name, holder, 1, ttl), nil
		},
		renew: func(_ context.Context, lease core.Lease, _ time.Duration) (core.Lease, error) {
			close(renewStarted)
			<-allowRenewReturn
			lease.ExpiresAt = clock.Now().Add(ttl)
			return lease, nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl}).Run(ctx, "job", func(roleCtx context.Context, _ core.Lease) error {
			<-roleCtx.Done()
			close(roleCanceled)
			return roleCtx.Err()
		})
	}()
	if err := clock.AwaitWaiters(ctx, 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(ttl / 3)
	awaitTestValue(t, renewStarted, "renewal to start")
	clock.MoveNow(ttl - ttl/3 + time.Nanosecond)
	close(allowRenewReturn)
	awaitTestValue(t, roleCanceled, "late renewal success to cancel the role")
	if acquires.Load() != 1 {
		t.Fatalf("acquires after late renewal = %d, want 1 before standby", acquires.Load())
	}
	cancel()
	if err := awaitTestValue(t, done, "Run after late renewal success"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
}

func TestRunnerDropsDoneResultObservedAfterLocalExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := newDetachedNowClock(leaseTestStart)
		const ttl = 9 * time.Second
		expiredResult := errors.New("result after expiry")
		roleStarted := make(chan struct{})
		allowRoleReturn := make(chan struct{})
		var releases atomic.Int32
		manager := &leaseManagerFuncs{
			acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
				return fakeLease(clock, name, holder, 1, ttl), nil
			},
			release: func(context.Context, core.Lease) error {
				releases.Add(1)
				return nil
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl}).Run(ctx, "job", func(context.Context, core.Lease) error {
				close(roleStarted)
				<-allowRoleReturn
				return expiredResult
			})
		}()
		awaitTestValue(t, roleStarted, "role to start")
		clock.MoveNow(ttl)
		close(allowRoleReturn)
		synctest.Wait()
		if releases.Load() != 1 {
			t.Fatalf("releases = %d, want 1", releases.Load())
		}
		select {
		case err := <-done:
			t.Fatalf("Run returned expired role result: %v", err)
		default:
		}
		cancel()
		synctest.Wait()
		if err := awaitTestValue(t, done, "Run after dropping expired role result"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
	})
}

func TestRunnerDropsRoleResultAfterLocalExpiry(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	const ttl = 9 * time.Second
	var acquires atomic.Int32
	renewAttempted := make(chan struct{}, 1)
	firstReleased := make(chan struct{})
	expiredResult := errors.New("result after expiry")
	want := errors.New("fresh role result")
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
			token := int64(acquires.Add(1))
			return fakeLease(clock, name, holder, token, ttl), nil
		},
		renew: func(context.Context, core.Lease, time.Duration) (core.Lease, error) {
			renewAttempted <- struct{}{}
			return core.Lease{}, errors.New("database unavailable")
		},
		release: func(context.Context, core.Lease) error {
			if acquires.Load() == 1 {
				close(firstReleased)
			}
			return nil
		},
	}
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl, StandbyInterval: time.Second}).Run(
			context.Background(), "job", func(ctx context.Context, lease core.Lease) error {
				if lease.Token == 1 {
					<-ctx.Done()
					return expiredResult
				}
				return want
			})
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := clock.AwaitWaiters(ctx, 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(ttl / 3)
	awaitTestValue(t, renewAttempted, "renewal before local expiry")
	if err := clock.AwaitWaiters(ctx, 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(ttl - ttl/3)
	awaitTestValue(t, firstReleased, "expired lease release")
	if err := clock.AwaitWaiters(ctx, 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	if err := awaitTestValue(t, done, "fresh role result after expiry"); !errors.Is(err, want) || errors.Is(err, expiredResult) {
		t.Fatalf("Run error = %v, want fresh role result", err)
	}
}

func TestRunnerReleaseLeaseLostStartsOverAfterStandby(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	var acquires atomic.Int32
	var releases atomic.Int32
	firstReleased := make(chan struct{})
	want := errors.New("second role result")
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, ttl time.Duration) (core.Lease, error) {
			token := int64(acquires.Add(1))
			return fakeLease(clock, name, holder, token, ttl), nil
		},
		release: func(context.Context, core.Lease) error {
			if releases.Add(1) == 1 {
				close(firstReleased)
				return core.ErrLeaseLost
			}
			return nil
		},
	}
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{StandbyInterval: time.Second}).Run(
			context.Background(), "job", func(_ context.Context, lease core.Lease) error {
				if lease.Token == 1 {
					return nil
				}
				return want
			})
	}()
	awaitTestValue(t, firstReleased, "lease-lost release")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := clock.AwaitWaiters(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if acquires.Load() != 1 {
		t.Fatalf("acquires before standby = %d", acquires.Load())
	}
	clock.Advance(2 * time.Second)
	if err := awaitTestValue(t, done, "role result after release loss"); !errors.Is(err, want) || acquires.Load() != 2 {
		t.Fatalf("Run error=%v acquires=%d", err, acquires.Load())
	}
}

func TestRunnerDoesNotStartRoleForLeaseAlreadyExpiredOnAcquire(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	released := make(chan struct{})
	var roles atomic.Int32
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
			return core.Lease{Name: name, Holder: holder, Token: 1, ExpiresAt: clock.Now()}, nil
		},
		release: func(context.Context, core.Lease) error {
			close(released)
			return nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{}).Run(ctx, "job", func(context.Context, core.Lease) error {
			roles.Add(1)
			return nil
		})
	}()
	awaitTestValue(t, released, "already-expired lease release")
	cancel()
	if err := awaitTestValue(t, done, "runner with expired acquisition to stop"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	if roles.Load() != 0 {
		t.Fatalf("role calls = %d, want 0", roles.Load())
	}
}

func TestRunnerFirstRenewalUsesHalfRemainingWhenSoonerThanThirdTTL(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	renewed := make(chan struct{}, 1)
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
			return fakeLease(clock, name, holder, 1, 6*time.Second), nil
		},
		renew: func(_ context.Context, lease core.Lease, ttl time.Duration) (core.Lease, error) {
			renewed <- struct{}{}
			lease.ExpiresAt = clock.Now().Add(ttl)
			return lease, nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{LeaseTTL: 30 * time.Second}).Run(ctx, "job", func(ctx context.Context, _ core.Lease) error {
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	if err := clock.AwaitWaiters(ctx, 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(3*time.Second - time.Nanosecond)
	select {
	case <-renewed:
		t.Fatal("renewal ran before half the remaining lifetime")
	default:
	}
	clock.Advance(time.Nanosecond)
	awaitTestValue(t, renewed, "first half-remaining renewal")
	cancel()
	if err := awaitTestValue(t, done, "half-remaining runner to stop"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
}

func TestRunnerFailedRenewalRetriesAtHalfRemainingWhenSoonerThanBackoff(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	attempts := make(chan time.Time, 2)
	manager := &leaseManagerFuncs{
		acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
			return fakeLease(clock, name, holder, 1, 3*time.Second), nil
		},
		renew: func(context.Context, core.Lease, time.Duration) (core.Lease, error) {
			attempts <- clock.Now()
			return core.Lease{}, errors.New("database unavailable")
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- newTestRunner(t, manager, clock, Config{LeaseTTL: 30 * time.Second}).Run(ctx, "job", func(ctx context.Context, _ core.Lease) error {
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	if err := clock.AwaitWaiters(ctx, 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(1500 * time.Millisecond)
	first := awaitTestValue(t, attempts, "first failed renewal")
	if err := clock.AwaitWaiters(ctx, 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(750*time.Millisecond - time.Nanosecond)
	select {
	case <-attempts:
		t.Fatal("failed renewal retried before half the remaining lifetime")
	default:
	}
	clock.Advance(time.Nanosecond)
	second := awaitTestValue(t, attempts, "failed renewal retry")
	if second.Sub(first) != 750*time.Millisecond {
		t.Fatalf("retry delay = %v, want 750ms", second.Sub(first))
	}
	cancel()
	if err := awaitTestValue(t, done, "retrying runner to stop"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
}

// A failed renewal with 150 ms of lease left is retried after the 100 ms floor,
// not after half of what is left.
func TestRunnerFailedRenewalUsesRetryFloorNearExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := testkit.NewClock(leaseTestStart)
		var attempts atomic.Int32
		manager := &leaseManagerFuncs{
			acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
				return fakeLease(clock, name, holder, 1, 300*time.Millisecond), nil
			},
			renew: func(context.Context, core.Lease, time.Duration) (core.Lease, error) {
				attempts.Add(1)
				return core.Lease{}, errors.New("database unavailable")
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- newTestRunner(t, manager, clock, Config{LeaseTTL: 30 * time.Second}).Run(ctx, "job", func(roleCtx context.Context, _ core.Lease) error {
				<-roleCtx.Done()
				return roleCtx.Err()
			})
		}()
		defer func() {
			cancel()
			synctest.Wait()
		}()
		synctest.Wait()
		clock.Advance(150 * time.Millisecond)
		synctest.Wait()
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts after the first renewal time = %d, want 1", got)
		}
		clock.Advance(100*time.Millisecond - time.Nanosecond)
		synctest.Wait()
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts just before the retry floor = %d, want 1", got)
		}
		clock.Advance(time.Nanosecond)
		synctest.Wait()
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts at the retry floor = %d, want 2", got)
		}
	})
}

// When Run's context is cancelled while a renewal is in flight, Run neither
// releases the lease nor returns before the renewal has returned: a renewal
// that lands after the release would extend a lease nobody holds.
func TestRunnerContextCancellationWaitsForRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := testkit.NewClock(leaseTestStart)
		const ttl = 9 * time.Second
		renewStarted := make(chan struct{})
		allowRenewReturn := make(chan struct{})
		var releases atomic.Int32
		manager := &leaseManagerFuncs{
			acquire: func(_ context.Context, name, holder string, _ time.Duration) (core.Lease, error) {
				return fakeLease(clock, name, holder, 1, ttl), nil
			},
			renew: func(renewCtx context.Context, _ core.Lease, _ time.Duration) (core.Lease, error) {
				close(renewStarted)
				<-renewCtx.Done()
				<-allowRenewReturn
				return core.Lease{}, renewCtx.Err()
			},
			release: func(context.Context, core.Lease) error {
				releases.Add(1)
				return nil
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- newTestRunner(t, manager, clock, Config{LeaseTTL: ttl}).Run(ctx, "job", func(roleCtx context.Context, _ core.Lease) error {
				<-roleCtx.Done()
				return roleCtx.Err()
			})
		}()
		released := false
		defer func() {
			cancel()
			if !released {
				close(allowRenewReturn)
			}
			synctest.Wait()
		}()
		synctest.Wait()
		clock.Advance(ttl / 3)
		synctest.Wait()
		select {
		case <-renewStarted:
		default:
			t.Fatal("renewal did not start")
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("Run returned before the cancelled renewal exited: %v", err)
		default:
		}
		if releases.Load() != 0 {
			t.Fatalf("release ran before the renewal returned: %d", releases.Load())
		}
		released = true
		close(allowRenewReturn)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context.Canceled", err)
			}
		default:
			t.Fatal("Run did not return after the renewal returned")
		}
		if releases.Load() != 1 {
			t.Fatalf("releases = %d, want 1", releases.Load())
		}
	})
}

func TestRunnerReturnsNonRetryableAcquireError(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	want := core.E(core.KindInvalidRequest, "lease.acquire", errors.New("undefined table"))
	manager := &leaseManagerFuncs{
		acquire: func(context.Context, string, string, time.Duration) (core.Lease, error) {
			return core.Lease{}, want
		},
	}
	err := newTestRunner(t, manager, clock, Config{}).Run(context.Background(), "job", func(context.Context, core.Lease) error {
		t.Fatal("role ran after failed acquisition")
		return nil
	})
	if !errors.Is(err, want) {
		t.Fatalf("Run error = %v, want acquisition error", err)
	}
}

func TestRunnerLeaseHeldMetricExistsAtZeroBeforeFirstAcquisition(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	acquireStarted := make(chan struct{})
	manager := &leaseManagerFuncs{
		acquire: func(ctx context.Context, _ string, _ string, _ time.Duration) (core.Lease, error) {
			close(acquireStarted)
			<-ctx.Done()
			return core.Lease{}, ctx.Err()
		},
	}
	cfg := DefaultConfig()
	cfg.Rand = randv2.New(randv2.NewPCG(3, 4)) //nolint:gosec // Deterministic test jitter.
	reg := prometheus.NewRegistry()
	runner, err := NewRunner(manager, clock, "process", cfg, reg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx, "job", func(context.Context, core.Lease) error { return nil }) }()
	awaitTestValue(t, acquireStarted, "metric runner acquisition")
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, family := range families {
		if family.GetName() == "sentinel_lease_held" {
			found = true
			if len(family.Metric) != 1 || family.Metric[0].GetGauge().GetValue() != 0 {
				t.Fatalf("lease held metric = %+v", family.Metric)
			}
		}
	}
	if !found {
		t.Fatal("sentinel_lease_held series was absent before acquisition")
	}
	cancel()
	if err := awaitTestValue(t, done, "metric runner to stop"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
}

func TestRunnerJitterRepeatsForSameSeedAndDiffersForDifferentSeeds(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	manager := &leaseManagerFuncs{acquire: func(context.Context, string, string, time.Duration) (core.Lease, error) {
		return core.Lease{}, core.ErrLeaseHeld
	}}
	newSeeded := func(seed1, seed2 uint64) *Runner {
		cfg := DefaultConfig()
		cfg.Rand = randv2.New(randv2.NewPCG(seed1, seed2)) //nolint:gosec // Deterministic test jitter.
		runner, err := NewRunner(manager, clock, "process", cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		return runner
	}
	first := newSeeded(10, 20)
	repeated := newSeeded(10, 20)
	different := newSeeded(30, 40)
	for i := range 5 {
		a := first.standbyDelay()
		b := repeated.standbyDelay()
		c := different.standbyDelay()
		if a != b {
			t.Fatalf("same-seed delay %d differs: %v != %v", i, a, b)
		}
		if a == c {
			t.Fatalf("different-seed delay %d unexpectedly matched: %v", i, a)
		}
	}
}

func TestNewRunnerRejectsMissingRandomSourceAndInvalidConfig(t *testing.T) {
	clock := testkit.NewClock(leaseTestStart)
	manager := &leaseManagerFuncs{acquire: func(context.Context, string, string, time.Duration) (core.Lease, error) {
		return core.Lease{}, core.ErrLeaseHeld
	}}
	if _, err := NewRunner(manager, clock, "process", Config{}, nil); err == nil {
		t.Fatal("NewRunner accepted a missing random source")
	}
	cfg := DefaultConfig()
	cfg.Rand = randv2.New(randv2.NewPCG(1, 2)) //nolint:gosec // Deterministic test jitter.
	cfg.DeliveryTimeout = cfg.OutboxVisibility
	if _, err := NewRunner(manager, clock, "process", cfg, nil); err == nil {
		t.Fatal("NewRunner accepted delivery timeout greater than half visibility")
	}
}
