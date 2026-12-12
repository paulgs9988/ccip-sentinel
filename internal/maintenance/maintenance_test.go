package maintenance

import (
	"context"
	"errors"
	"fmt"
	rand "math/rand/v2"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

var retentionTestTime = time.Date(2025, 4, 5, 6, 7, 8, 0, time.UTC)

type directRunner struct {
	lease core.Lease
}

func (r directRunner) Run(ctx context.Context, _ string, fn func(context.Context, core.Lease) error) error {
	return fn(ctx, r.lease)
}

type fenceManager struct {
	check func(context.Context, pgx.Tx, core.Lease) error
}

func (m fenceManager) Acquire(context.Context, string, string, time.Duration) (core.Lease, error) {
	panic("unexpected Acquire")
}

func (m fenceManager) Renew(context.Context, core.Lease, time.Duration) (core.Lease, error) {
	panic("unexpected Renew")
}

func (m fenceManager) Release(context.Context, core.Lease) error { panic("unexpected Release") }

func (m fenceManager) CheckFence(ctx context.Context, tx pgx.Tx, lease core.Lease) error {
	if m.check == nil {
		return nil
	}
	return m.check(ctx, tx, lease)
}

func (m fenceManager) Revoke(context.Context, pgx.Tx, string, time.Time) error {
	panic("unexpected Revoke")
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.RetentionBatch != 5_000 || cfg.RetentionInterval != 10*time.Minute {
		t.Fatalf("DefaultConfig() = %+v", cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config: %v", err)
	}
	for _, cfg := range []Config{
		{RetentionBatch: -1, RetentionInterval: time.Second},
		{RetentionBatch: 1, RetentionInterval: -1},
	} {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("Validate accepted %+v", cfg)
		}
	}
}

func TestPassDrainsBatchesInOrderRollsBackAndCounts(t *testing.T) {
	pool := testkit.NewDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, `
CREATE TABLE retention_test_rows (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task text NOT NULL,
    created_at timestamptz NOT NULL
);
CREATE TABLE retention_test_audit (value text NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	for task, count := range map[string]int{"first": 7, "last": 4} {
		for range count {
			if _, err := pool.Exec(ctx, `INSERT INTO retention_test_rows (task, created_at) VALUES ($1, $2)`, task, retentionTestTime.Add(-time.Hour)); err != nil {
				t.Fatal(err)
			}
		}
	}

	var mu sync.Mutex
	var calls []string
	failedOnce := false
	prune := func(name string) core.PruneFunc {
		return func(ctx context.Context, tx pgx.Tx, now, cutoff time.Time, limit int) (int, error) {
			mu.Lock()
			calls = append(calls, name)
			mu.Unlock()
			// docs/spec/ARCHITECTURE.md 9.4: now is the job's clock at the
			// call, and cutoff is now less the task's retention period.
			if !now.Equal(retentionTestTime) || !cutoff.Equal(retentionTestTime.Add(-time.Minute)) {
				return 0, fmt.Errorf("prune %s called with now %v and cutoff %v", name, now, cutoff)
			}
			command, err := tx.Exec(ctx, `
DELETE FROM retention_test_rows
WHERE id IN (
    SELECT id FROM retention_test_rows
    WHERE task = $1 AND created_at < $2
    ORDER BY id
    LIMIT $3
)`, name, cutoff, limit)
			return int(command.RowsAffected()), err
		}
	}
	failing := func(ctx context.Context, tx pgx.Tx, _, _ time.Time, _ int) (int, error) {
		mu.Lock()
		calls = append(calls, "failing")
		mu.Unlock()
		if !failedOnce {
			failedOnce = true
			if _, err := tx.Exec(ctx, `INSERT INTO retention_test_audit (value) VALUES ('rolled back')`); err != nil {
				return 0, err
			}
			return 0, errors.New("prune failed")
		}
		return 0, nil
	}

	registry := prometheus.NewRegistry()
	clock := testkit.NewClock(retentionTestTime)
	lease := core.Lease{Name: retentionLeaseName, Holder: "holder", Token: 1}
	job, err := New(pool, directRunner{lease: lease}, fenceManager{}, clock,
		Config{RetentionBatch: 3, RetentionInterval: time.Minute},
		[]Task{
			{Table: "first", Retention: time.Minute, Prune: prune("first")},
			{Table: "failing", Retention: time.Minute, Prune: failing},
			{Table: "last", Retention: time.Minute, Prune: prune("last")},
		}, registry)
	if err != nil {
		t.Fatal(err)
	}
	if err := job.pass(ctx, lease); err != nil {
		t.Fatalf("first pass: %v", err)
	}
	wantFirstPass := []string{"first", "first", "first", "failing", "last", "last"}
	if !reflect.DeepEqual(calls, wantFirstPass) {
		t.Fatalf("first pass calls = %v, want %v", calls, wantFirstPass)
	}
	var auditRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM retention_test_audit`).Scan(&auditRows); err != nil {
		t.Fatal(err)
	}
	if auditRows != 0 {
		t.Fatalf("failed transaction committed %d audit rows", auditRows)
	}
	if got := counterValue(t, job.deleted.WithLabelValues("first")); got != 7 {
		t.Fatalf("first deleted counter = %v, want 7", got)
	}
	if got := counterValue(t, job.deleted.WithLabelValues("last")); got != 4 {
		t.Fatalf("last deleted counter = %v, want 4", got)
	}
	if got := counterValue(t, job.errors.WithLabelValues("failing")); got != 1 {
		t.Fatalf("error counter = %v, want 1", got)
	}

	if err := job.pass(ctx, lease); err != nil {
		t.Fatalf("second pass: %v", err)
	}
	wantAll := []string{"first", "first", "first", "failing", "last", "last", "first", "failing", "last"}
	if !reflect.DeepEqual(calls, wantAll) {
		t.Fatalf("all calls = %v, want %v", calls, wantAll)
	}
}

func counterValue(t *testing.T, counter prometheus.Counter) float64 {
	t.Helper()
	metric := &dto.Metric{}
	if err := counter.Write(metric); err != nil {
		t.Fatal(err)
	}
	return metric.GetCounter().GetValue()
}

func TestFenceFailurePreventsPrune(t *testing.T) {
	pool := testkit.NewDB(t)
	called := false
	manager := fenceManager{check: func(context.Context, pgx.Tx, core.Lease) error {
		return core.ErrFenced
	}}
	lease := core.Lease{Name: retentionLeaseName, Holder: "stale", Token: 1}
	job, err := New(pool, directRunner{lease: lease}, manager, testkit.NewClock(retentionTestTime),
		Config{RetentionBatch: 1, RetentionInterval: time.Minute},
		[]Task{{Table: "rows", Retention: time.Hour, Prune: func(context.Context, pgx.Tx, time.Time, time.Time, int) (int, error) {
			called = true
			return 1, nil
		}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := job.pass(t.Context(), lease); !errors.Is(err, core.ErrFenced) {
		t.Fatalf("pass error = %v, want ErrFenced", err)
	}
	if called {
		t.Fatal("prune called after fence failure")
	}
	if got := counterValue(t, job.errors.WithLabelValues("rows")); got != 0 {
		t.Fatalf("errors counter = %v after a lost lease, want 0: the task did not fail", got)
	}
}

func TestSecondJobWaitsWhileFirstHoldsRetentionLease(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(retentionTestTime)
	coordCfg := coord.DefaultConfig()
	leases, err := coord.NewLeases(pool, clock, coordCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	coordCfg.Rand = rand.New(rand.NewPCG(1, 2)) //nolint:gosec // Deterministic test jitter.
	firstRunner, err := coord.NewRunner(leases, clock, "first-holder", coordCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	coordCfg.Rand = rand.New(rand.NewPCG(3, 4)) //nolint:gosec // Deterministic test jitter.
	secondRunner, err := coord.NewRunner(leases, clock, "second-holder", coordCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	firstCalls := make(chan struct{}, 1)
	secondCalls := make(chan struct{}, 1)
	makeJob := func(runner core.LeaseRunner, calls chan<- struct{}) *Job {
		job, err := New(pool, runner, leases, clock,
			Config{RetentionBatch: 1, RetentionInterval: time.Second},
			[]Task{{Table: "rows", Retention: time.Hour, Prune: func(context.Context, pgx.Tx, time.Time, time.Time, int) (int, error) {
				calls <- struct{}{}
				return 0, nil
			}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	first := makeJob(firstRunner, firstCalls)
	second := makeJob(secondRunner, secondCalls)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 2)
	go func() { done <- first.Run(ctx) }()
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelWait()
	if err := clock.AwaitWaiters(waitCtx, 3); err != nil {
		t.Fatalf("first job did not acquire lease: %v", err)
	}
	go func() { done <- second.Run(ctx) }()
	if err := clock.AwaitWaiters(waitCtx, 4); err != nil {
		t.Fatalf("second job did not enter standby: %v", err)
	}
	clock.Advance(time.Second)
	select {
	case <-firstCalls:
	case <-waitCtx.Done():
		t.Fatal("first holder did not run retention")
	}
	select {
	case <-secondCalls:
		t.Fatal("second job ran while the first held the lease")
	default:
	}
	cancel()
	for range 2 {
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context cancellation", err)
			}
		case <-waitCtx.Done():
			t.Fatal("jobs did not join after cancellation")
		}
	}
}

func TestRunUsesClockIntervalAndJoinsCancellation(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(retentionTestTime)
	lease := core.Lease{Name: retentionLeaseName, Holder: "holder", Token: 1}
	pruned := make(chan struct{}, 1)
	job, err := New(pool, directRunner{lease: lease}, fenceManager{}, clock,
		Config{RetentionBatch: 1, RetentionInterval: time.Minute},
		[]Task{{Table: "rows", Retention: time.Hour, Prune: func(context.Context, pgx.Tx, time.Time, time.Time, int) (int, error) {
			pruned <- struct{}{}
			return 0, nil
		}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancelRun := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- job.Run(runCtx) }()
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelWait()
	if err := clock.AwaitWaiters(waitCtx, 1); err != nil {
		t.Fatalf("await interval: %v", err)
	}
	clock.Advance(time.Minute - time.Nanosecond)
	select {
	case <-pruned:
		t.Fatal("pass ran before the retention interval")
	default:
	}
	clock.Advance(time.Nanosecond)
	select {
	case <-pruned:
	case <-waitCtx.Done():
		t.Fatal("pass did not run after the retention interval")
	}
	cancelRun()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context cancellation", err)
		}
	case <-waitCtx.Done():
		t.Fatal("Run did not join after cancellation")
	}
}

func TestCancellationDuringPassReturnsPromptly(t *testing.T) {
	pool := testkit.NewDB(t)
	lease := core.Lease{Name: retentionLeaseName, Holder: "holder", Token: 1}
	started := make(chan struct{})
	job, err := New(pool, directRunner{lease: lease}, fenceManager{}, testkit.NewClock(retentionTestTime),
		Config{RetentionBatch: 1, RetentionInterval: time.Minute},
		[]Task{{Table: "rows", Retention: time.Hour, Prune: func(ctx context.Context, _ pgx.Tx, _, _ time.Time, _ int) (int, error) {
			close(started)
			<-ctx.Done()
			return 0, ctx.Err()
		}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- job.pass(ctx, lease) }()
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelWait()
	select {
	case <-started:
	case <-waitCtx.Done():
		t.Fatal("prune did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("pass error = %v, want context cancellation", err)
		}
	case <-waitCtx.Done():
		t.Fatal("pass did not return after cancellation")
	}
	if got := counterValue(t, job.errors.WithLabelValues("rows")); got != 0 {
		t.Fatalf("errors counter = %v after a cancellation, want 0: the task did not fail", got)
	}
}
