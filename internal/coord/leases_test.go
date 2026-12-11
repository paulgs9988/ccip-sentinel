package coord

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

var leaseTestStart = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func newTestLeases(t *testing.T, cfg Config) (*Leases, *pgxpool.Pool, *testkit.Clock) {
	t.Helper()
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(leaseTestStart)
	leases, err := NewLeases(pool, clock, cfg, nil)
	if err != nil {
		t.Fatalf("NewLeases: %v", err)
	}
	return leases, pool, clock
}

func awaitTestValue[T any](t *testing.T, values <-chan T, description string) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case value := <-values:
		return value
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s", description)
		panic("unreachable")
	}
}

func TestLeasesAcquireHeldTakeoverRenewLossReleaseAndTokenHistory(t *testing.T) {
	leases, _, clock := newTestLeases(t, Config{})
	ctx := context.Background()
	ttl := time.Minute

	first, err := leases.Acquire(ctx, "ingest/1", "one", ttl)
	if err != nil {
		t.Fatalf("Acquire first: %v", err)
	}
	if first.Token != 1 || !first.ExpiresAt.Equal(leaseTestStart.Add(ttl)) {
		t.Fatalf("first lease = %+v", first)
	}
	if _, err := leases.Acquire(ctx, first.Name, "two", ttl); !errors.Is(err, core.ErrLeaseHeld) {
		t.Fatalf("Acquire held error = %v, want ErrLeaseHeld", err)
	}

	renewed, err := leases.Renew(ctx, first, 2*ttl)
	if err != nil {
		t.Fatalf("Renew: %v", err)
	}
	if renewed.Token != first.Token || !renewed.ExpiresAt.Equal(clock.Now().Add(2*ttl)) {
		t.Fatalf("renewed lease = %+v", renewed)
	}

	clock.Advance(2 * ttl)
	second, err := leases.Acquire(ctx, first.Name, "two", ttl)
	if err != nil {
		t.Fatalf("Acquire takeover: %v", err)
	}
	if second.Token <= first.Token {
		t.Fatalf("takeover token = %d, want > %d", second.Token, first.Token)
	}
	if _, err := leases.Renew(ctx, first, ttl); !errors.Is(err, core.ErrLeaseLost) {
		t.Fatalf("stale Renew error = %v, want ErrLeaseLost", err)
	}
	if err := leases.Release(ctx, second); err != nil {
		t.Fatalf("Release: %v", err)
	}
	third, err := leases.Acquire(ctx, first.Name, "three", ttl)
	if err != nil {
		t.Fatalf("Acquire after release: %v", err)
	}
	if third.Token <= second.Token {
		t.Fatalf("reacquire token = %d, want > %d", third.Token, second.Token)
	}
	if err := leases.Release(ctx, second); !errors.Is(err, core.ErrLeaseLost) {
		t.Fatalf("stale Release error = %v, want ErrLeaseLost", err)
	}
}

func TestCheckFencePassesAfterExpiryUntilTakeover(t *testing.T) {
	leases, pool, clock := newTestLeases(t, Config{})
	lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Hour)
	if err := store.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		return leases.CheckFence(context.Background(), tx, lease)
	}); err != nil {
		t.Fatalf("CheckFence after expiry: %v", err)
	}
}

func TestCheckFenceFailsAfterTakeoverRevokeAndHolderMismatch(t *testing.T) {
	t.Run("takeover", func(t *testing.T) {
		leases, pool, clock := newTestLeases(t, Config{})
		old, err := leases.Acquire(context.Background(), "job", "old", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		clock.Advance(time.Minute)
		if _, err := leases.Acquire(context.Background(), "job", "new", time.Minute); err != nil {
			t.Fatal(err)
		}
		assertFenced(t, leases, pool, old)
	})

	t.Run("revoke", func(t *testing.T) {
		leases, pool, _ := newTestLeases(t, Config{})
		lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.InTx(context.Background(), pool, func(tx pgx.Tx) error {
			return leases.Revoke(context.Background(), tx, lease.Name, leaseTestStart)
		}); err != nil {
			t.Fatal(err)
		}
		assertFenced(t, leases, pool, lease)
	})

	t.Run("same token other holder", func(t *testing.T) {
		leases, pool, _ := newTestLeases(t, Config{})
		lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		lease.Holder = "impostor"
		assertFenced(t, leases, pool, lease)
	})
}

func assertFenced(t *testing.T, leases *Leases, pool *pgxpool.Pool, lease core.Lease) {
	t.Helper()
	err := store.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		return leases.CheckFence(context.Background(), tx, lease)
	})
	if !errors.Is(err, core.ErrFenced) {
		t.Fatalf("CheckFence error = %v, want ErrFenced", err)
	}
}

func TestTakeoverWaitsForTransactionThatPassedFence(t *testing.T) {
	leases, pool, clock := newTestLeases(t, Config{})
	lease, err := leases.Acquire(context.Background(), "job", "old", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)

	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if err := leases.CheckFence(context.Background(), tx, lease); err != nil {
		t.Fatal(err)
	}

	type result struct {
		lease core.Lease
		err   error
	}
	done := make(chan result, 1)
	go func() {
		got, acquireErr := leases.Acquire(context.Background(), "job", "new", time.Minute)
		done <- result{lease: got, err: acquireErr}
	}()
	waitForBlockedLeaseQuery(t, pool)
	select {
	case got := <-done:
		t.Fatalf("takeover completed while fence transaction was open: %+v", got)
	default:
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := awaitTestValue(t, done, "takeover after the fence transaction committed")
	if got.err != nil || got.lease.Token <= lease.Token {
		t.Fatalf("takeover after commit = %+v", got)
	}
}

func waitForBlockedLeaseQuery(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for {
		var blocked bool
		err := pool.QueryRow(ctx, `
SELECT EXISTS (
    SELECT 1 FROM pg_stat_activity
    WHERE datname = current_database()
      AND query LIKE '%UPDATE leases%'
      AND wait_event_type = 'Lock'
)`).Scan(&blocked)
		if err != nil {
			t.Fatalf("inspect blocked takeover: %v", err)
		}
		if blocked {
			return
		}
	}
}

func TestRenewBlockedByFenceFailsWithinRemainingLifetime(t *testing.T) {
	leases, pool, _ := newTestLeases(t, Config{TxStatementTimeout: time.Second})
	lease, err := leases.Acquire(context.Background(), "job", "holder", 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := leases.CheckFence(context.Background(), tx, lease); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, renewErr := leases.Renew(context.Background(), lease, time.Hour)
		done <- renewErr
	}()
	if err := awaitTestValue(t, done, "blocked renewal to reach its deadline"); err == nil || errors.Is(err, core.ErrLeaseLost) {
		t.Fatalf("Renew behind lock error = %v, want database lock timeout", err)
	}
}

func TestRevokeOfNeverLeasedNameIsNoop(t *testing.T) {
	leases, pool, _ := newTestLeases(t, Config{})
	if err := store.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		return leases.Revoke(context.Background(), tx, "missing", leaseTestStart)
	}); err != nil {
		t.Fatalf("Revoke missing: %v", err)
	}
}

func TestTwentyConcurrentAcquirersHaveExactlyOneWinner(t *testing.T) {
	leases, _, _ := newTestLeases(t, Config{})
	const count = 20
	start := make(chan struct{})
	var successes atomic.Int32
	var unexpected atomic.Int32
	var wait sync.WaitGroup
	for i := range count {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			_, err := leases.Acquire(context.Background(), "job", fmt.Sprintf("holder-%d", i), time.Minute)
			switch {
			case err == nil:
				successes.Add(1)
			case errors.Is(err, core.ErrLeaseHeld):
			default:
				unexpected.Add(1)
			}
		}()
	}
	close(start)
	wait.Wait()
	if successes.Load() != 1 || unexpected.Load() != 0 {
		t.Fatalf("successes=%d unexpected=%d", successes.Load(), unexpected.Load())
	}
}

func TestStaleHolderEqualCursorIsFencedAndCommitsNothing(t *testing.T) {
	leases, pool, clock := newTestLeases(t, Config{})
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE TABLE protected_cursor (id integer PRIMARY KEY, height integer, fork text)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO protected_cursor VALUES (1, 100, 'old')`); err != nil {
		t.Fatal(err)
	}
	stale, err := leases.Acquire(ctx, "ingest/1", "process-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	current, err := leases.Acquire(ctx, stale.Name, "process-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.InTx(ctx, pool, func(tx pgx.Tx) error {
		if err := leases.CheckFence(ctx, tx, current); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE protected_cursor SET height = 100, fork = 'new' WHERE id = 1`)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	err = store.InTx(ctx, pool, func(tx pgx.Tx) error {
		if err := leases.CheckFence(ctx, tx, stale); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE protected_cursor SET fork = 'stale' WHERE id = 1 AND height = 100`)
		return err
	})
	if !errors.Is(err, core.ErrFenced) {
		t.Fatalf("stale transaction error = %v, want ErrFenced", err)
	}
	var height int
	var fork string
	if err := pool.QueryRow(ctx, `SELECT height, fork FROM protected_cursor WHERE id = 1`).Scan(&height, &fork); err != nil {
		t.Fatal(err)
	}
	if height != 100 || fork != "new" {
		t.Fatalf("protected row = (%d, %q), want (100, new)", height, fork)
	}
}

func TestRenewExpiredByCallerClockDoesNotTouchDatabase(t *testing.T) {
	leases, pool, clock := newTestLeases(t, Config{})
	lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `DROP TABLE leases CASCADE`); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	if _, err := leases.Renew(context.Background(), lease, time.Minute); !errors.Is(err, core.ErrLeaseLost) {
		t.Fatalf("Renew expired lease = %v, want ErrLeaseLost", err)
	}
}

func TestPostgresTimeoutSettingRoundsUpToNonzeroWholeMilliseconds(t *testing.T) {
	tests := []struct {
		duration time.Duration
		want     string
	}{
		{duration: -time.Second, want: "1ms"},
		{duration: 0, want: "1ms"},
		{duration: 499 * time.Microsecond, want: "1ms"},
		{duration: time.Millisecond, want: "1ms"},
		{duration: time.Millisecond + time.Microsecond, want: "2ms"},
	}
	for _, test := range tests {
		if got := postgresTimeoutSetting(test.duration); got != test.want {
			t.Errorf("postgresTimeoutSetting(%v) = %q, want %q", test.duration, got, test.want)
		}
	}
}

func TestCheckFenceSetsTransactionTimeoutsRoundedUp(t *testing.T) {
	leases, pool, _ := newTestLeases(t, Config{TxStatementTimeout: 2*time.Second + 500*time.Microsecond})
	lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if err := leases.CheckFence(context.Background(), tx, lease); err != nil {
		t.Fatal(err)
	}
	var statement, idle string
	if err := tx.QueryRow(context.Background(), `SHOW statement_timeout`).Scan(&statement); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(context.Background(), `SHOW idle_in_transaction_session_timeout`).Scan(&idle); err != nil {
		t.Fatal(err)
	}
	if statement != "2001ms" || idle != "2001ms" {
		t.Fatalf("timeouts = (%q, %q), want (2001ms, 2001ms)", statement, idle)
	}
}

func TestCheckFenceStatementTimeoutCancelsSlowStatement(t *testing.T) {
	leases, pool, _ := newTestLeases(t, Config{TxStatementTimeout: 200 * time.Millisecond})
	lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if err := leases.CheckFence(context.Background(), tx, lease); err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(context.Background(), `SELECT pg_sleep(10)`)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "57014" {
		t.Fatalf("slow statement error = %v, want SQLSTATE 57014", err)
	}
}

func TestCheckFenceTimeoutsAreLocalToTheTransaction(t *testing.T) {
	basePool, databaseURL := testkit.NewDBURL(t)
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	basePool.Close()
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}

	var initialStatement, initialIdle string
	if err := pool.QueryRow(context.Background(), `SHOW statement_timeout`).Scan(&initialStatement); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SHOW idle_in_transaction_session_timeout`).Scan(&initialIdle); err != nil {
		t.Fatal(err)
	}
	clock := testkit.NewClock(leaseTestStart)
	leases, err := NewLeases(pool, clock, Config{TxStatementTimeout: 3 * time.Second}, nil)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if err := leases.CheckFence(context.Background(), tx, lease); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}

	var statement, idle string
	if err := pool.QueryRow(context.Background(), `SHOW statement_timeout`).Scan(&statement); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SHOW idle_in_transaction_session_timeout`).Scan(&idle); err != nil {
		t.Fatal(err)
	}
	if statement != initialStatement || idle != initialIdle {
		t.Fatalf("timeouts after commit = (%q, %q), want initial (%q, %q)", statement, idle, initialStatement, initialIdle)
	}
}

func TestRenewOnExhaustedPoolReturnsWithinLeaseRemainingLifetime(t *testing.T) {
	leases, pool, _ := newTestLeases(t, Config{TxStatementTimeout: time.Second})
	lease, err := leases.Acquire(context.Background(), "job", "holder", 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	connections := make([]*pgxpool.Conn, 0, pool.Config().MaxConns)
	for range pool.Config().MaxConns {
		connection, acquireErr := pool.Acquire(context.Background())
		if acquireErr != nil {
			t.Fatal(acquireErr)
		}
		connections = append(connections, connection)
	}
	defer func() {
		for _, connection := range connections {
			connection.Release()
		}
	}()

	callerCtx, cancelCaller := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCaller()
	done := make(chan error, 1)
	go func() {
		_, renewErr := leases.Renew(callerCtx, lease, time.Minute)
		done <- renewErr
	}()
	deadline, cancelDeadline := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelDeadline()
	select {
	case renewErr := <-done:
		if !errors.Is(renewErr, context.DeadlineExceeded) {
			t.Fatalf("Renew on exhausted pool = %v, want deadline exceeded", renewErr)
		}
	case <-deadline.Done():
		t.Fatal("Renew on exhausted pool outlived the lease's remaining lifetime")
	}
}

func TestRevokeExpiresLeaseAndIncrementsToken(t *testing.T) {
	leases, pool, clock := newTestLeases(t, Config{})
	lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	at := clock.Now()
	if err := store.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		return leases.Revoke(context.Background(), tx, lease.Name, at)
	}); err != nil {
		t.Fatal(err)
	}
	var token int64
	var expiresAt time.Time
	if err := pool.QueryRow(context.Background(), `SELECT fencing_token, expires_at FROM leases WHERE name = $1`, lease.Name).Scan(&token, &expiresAt); err != nil {
		t.Fatal(err)
	}
	if token != lease.Token+1 || !expiresAt.Equal(at) {
		t.Fatalf("revoked row token=%d expires=%v", token, expiresAt)
	}
}

func TestRenewComparesHolderAsWellAsToken(t *testing.T) {
	leases, _, _ := newTestLeases(t, Config{})
	lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	lease.Holder = "other-holder"
	if _, err := leases.Renew(context.Background(), lease, time.Minute); !errors.Is(err, core.ErrLeaseLost) {
		t.Fatalf("Renew with wrong holder = %v, want ErrLeaseLost", err)
	}
}

func TestReleaseComparesHolderAndToken(t *testing.T) {
	leases, _, _ := newTestLeases(t, Config{})
	lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	wrongHolder := lease
	wrongHolder.Holder = "other-holder"
	if err := leases.Release(context.Background(), wrongHolder); !errors.Is(err, core.ErrLeaseLost) {
		t.Fatalf("Release with wrong holder = %v, want ErrLeaseLost", err)
	}
	wrongToken := lease
	wrongToken.Token++
	if err := leases.Release(context.Background(), wrongToken); !errors.Is(err, core.ErrLeaseLost) {
		t.Fatalf("Release with wrong token = %v, want ErrLeaseLost", err)
	}
	if err := leases.Release(context.Background(), lease); err != nil {
		t.Fatalf("Release current lease: %v", err)
	}
}

func TestAcquireLiveLeaseDoesNotWaitForFenceLock(t *testing.T) {
	leases, pool, _ := newTestLeases(t, Config{})
	lease, err := leases.Acquire(context.Background(), "job", "holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if err := leases.CheckFence(context.Background(), tx, lease); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, acquireErr := leases.Acquire(context.Background(), lease.Name, "other", time.Minute)
		done <- acquireErr
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	select {
	case err := <-done:
		if !errors.Is(err, core.ErrLeaseHeld) {
			t.Fatalf("Acquire live locked lease = %v, want ErrLeaseHeld", err)
		}
	case <-ctx.Done():
		t.Fatal("Acquire waited for the live lease's fence lock")
	}
}

func TestLeaseConstructorsRejectInvalidConfig(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(leaseTestStart)
	invalid := DefaultConfig()
	invalid.DeliveryTimeout = invalid.OutboxVisibility
	if _, err := NewLeases(pool, clock, invalid, nil); err == nil {
		t.Fatal("NewLeases accepted delivery timeout greater than half visibility")
	}
}
