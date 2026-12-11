package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit/faultproxy"
)

func TestInTxRollsBackOnPanic(t *testing.T) {
	pool := openTestDatabase(t)
	const table = "panic_rollback_probe"
	func() {
		defer func() {
			if recovered := recover(); recovered != "boom" {
				t.Fatalf("recovered %v, want boom", recovered)
			}
		}()
		_ = InTx(context.Background(), pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(context.Background(), `CREATE TABLE `+table+` (id INTEGER)`); err != nil {
				t.Fatal(err)
			}
			panic("boom")
		})
	}()
	var exists bool
	if err := pool.QueryRow(context.Background(), `SELECT to_regclass($1) IS NOT NULL`, table).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("table created by panicking transaction still exists")
	}
}

// waitLimit bounds how long a test waits for something that must happen.
const waitLimit = 30 * time.Second

// A rollback over a connection that no longer answers ends after the bound
// InTx gives it; InTx then returns the function's own error, of its own kind,
// with a report of the rollback, and the pool goes on working.
func TestInTxBoundsTheRollbackOfAConnectionThatStoppedAnswering(t *testing.T) {
	proxy, pool := openThroughProxy(t, openTestDatabase(t))
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()

	failure := errors.New("the function failed")
	done := make(chan error, 1)
	go func() {
		done <- inTx(context.Background(), pool, 200*time.Millisecond, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SELECT 1`); err != nil {
				return err
			}
			proxy.Hold()
			return failure
		})
	}()

	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
		t.Fatal("InTx did not return: the rollback is not bounded")
	}
	if !errors.Is(err, failure) {
		t.Fatalf("error %v does not wrap the function's error", err)
	}
	if !strings.Contains(err.Error(), "rollback transaction") {
		t.Fatalf("error %q does not report the failed rollback", err)
	}
	if errors.Is(err, context.DeadlineExceeded) || core.KindOf(err) != core.KindUnknown {
		t.Fatalf("error %v has kind %q: the rollback's timeout decided the kind", err, core.KindOf(err))
	}

	proxy.Restore()
	var one int
	if err := pool.QueryRow(ctx, `SELECT 1`).Scan(&one); err != nil || one != 1 {
		t.Fatalf("pool after the abandoned rollback: %d, %v", one, err)
	}
}

// The same bound holds when the function panics: the panic comes back, with
// the report of the rollback that could not finish.
func TestInTxBoundsTheRollbackAfterAPanic(t *testing.T) {
	proxy, pool := openThroughProxy(t, openTestDatabase(t))
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()

	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		_ = inTx(context.Background(), pool, 200*time.Millisecond, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SELECT 1`); err != nil {
				return err
			}
			proxy.Hold()
			panic("boom")
		})
	}()

	var recovered any
	select {
	case recovered = <-done:
	case <-ctx.Done():
		t.Fatal("InTx did not return: the rollback is not bounded")
	}
	proxy.Restore()
	err, ok := recovered.(error)
	if !ok {
		t.Fatalf("recovered %v, want an error that reports the rollback", recovered)
	}
	if !strings.Contains(err.Error(), "boom") || !strings.Contains(err.Error(), "rollback transaction") {
		t.Fatalf("recovered %q, want the panic and the failed rollback", err)
	}
}

// openThroughProxy opens a second pool on the database of direct whose
// connections pass through a fault proxy.
func openThroughProxy(t *testing.T, direct *pgxpool.Pool) (*faultproxy.Proxy, *pgxpool.Pool) {
	t.Helper()
	conn := direct.Config().ConnConfig
	proxy := faultproxy.New(t, net.JoinHostPort(conn.Host, fmt.Sprint(conn.Port)))
	target := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(conn.User, conn.Password),
		Host:     proxy.Addr(),
		Path:     "/" + conn.Database,
		RawQuery: "sslmode=disable",
	}
	pool, err := pgxpool.New(context.Background(), target.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	// Registered last, so it runs first: a test that fails while the proxy
	// holds bytes must let them through, or closing the pool would wait for
	// a connection that never comes back.
	t.Cleanup(proxy.Restore)
	return proxy, pool
}

func TestClassify(t *testing.T) {
	plain := errors.New("bad query")
	tests := []struct {
		name string
		err  error
		kind core.ErrorKind
	}{
		{name: "nil", err: nil, kind: core.KindUnknown},
		{name: "serialization", err: &pgconn.PgError{Code: "40001"}, kind: core.KindTransient},
		{name: "deadlock", err: &pgconn.PgError{Code: "40P01"}, kind: core.KindTransient},
		{name: "connection loss", err: &pgconn.PgError{Code: "08006"}, kind: core.KindTransient},
		{name: "shutdown", err: &pgconn.PgError{Code: "57P01"}, kind: core.KindTransient},
		{name: "idle in transaction timeout", err: &pgconn.PgError{Code: "25P03"}, kind: core.KindTransient},
		{name: "connection slots exhausted", err: &pgconn.PgError{Code: "53300"}, kind: core.KindTransient},
		{name: "statement timeout", err: &pgconn.PgError{Code: "57014"}, kind: core.KindTransient},
		{name: "lock timeout", err: &pgconn.PgError{Code: "55P03"}, kind: core.KindTransient},
		{name: "read-only during failover", err: &pgconn.PgError{Code: "25006"}, kind: core.KindTransient},
		{name: "io error", err: &pgconn.PgError{Code: "58030"}, kind: core.KindTransient},
		{name: "constraint", err: &pgconn.PgError{Code: "23505"}, kind: core.KindInvalidRequest},
		{name: "undefined table", err: &pgconn.PgError{Code: "42P01"}, kind: core.KindInvalidRequest},
		{name: "connection cut mid-reply", err: fmt.Errorf("receive message failed: %w", io.ErrUnexpectedEOF), kind: core.KindTransient},
		{name: "closed connection", err: net.ErrClosed, kind: core.KindTransient},
		{name: "network", err: &net.DNSError{IsTemporary: true}, kind: core.KindTransient},
		{name: "deadline", err: context.DeadlineExceeded, kind: core.KindTransient},
		{name: "canceled", err: context.Canceled, kind: core.KindCanceled},
		{name: "plain", err: plain, kind: core.KindUnknown},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := Classify(test.err)
			if test.err == nil {
				if got != nil {
					t.Fatalf("Classify(nil) = %v", got)
				}
				return
			}
			if kind := core.KindOf(got); kind != test.kind {
				t.Fatalf("kind = %v, want %v", kind, test.kind)
			}
			if !errors.Is(got, test.err) {
				t.Fatalf("classified error does not retain cause %v", test.err)
			}
		})
	}
}

func TestIsStatementTimeout(t *testing.T) {
	t.Parallel()
	timeout := &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "statement timeout", err: timeout, want: true},
		{name: "wrapped", err: fmt.Errorf("apply batch: %w", timeout), want: true},
		{name: "classified", err: Classify(timeout), want: true},
		{name: "lock timeout", err: &pgconn.PgError{Code: "55P03"}, want: false},
		{name: "caller deadline", err: context.DeadlineExceeded, want: false},
		{name: "caller cancel", err: context.Canceled, want: false},
		{name: "plain", err: errors.New("boom"), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := IsStatementTimeout(test.err); got != test.want {
				t.Fatalf("IsStatementTimeout(%v) = %v, want %v", test.err, got, test.want)
			}
		})
	}
}

func openTestDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	baseURL := os.Getenv("SENTINEL_TEST_DATABASE_URL")
	if baseURL == "" {
		// #nosec G101 -- fixed credentials belong to the disposable local test database.
		baseURL = "postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable"
	}
	admin, err := pgxpool.New(context.Background(), baseURL)
	if err != nil {
		t.Fatal(err)
	}
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		t.Fatal(err)
	}
	name := "sentinel_store_" + hex.EncodeToString(token[:])
	identifier := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(context.Background(), `CREATE DATABASE `+identifier); err != nil {
		admin.Close()
		if os.Getenv("SENTINEL_TEST_REQUIRE_DB") == "" {
			t.Skipf("test database unavailable: %v", err)
		}
		t.Fatal(err)
	}
	config, err := pgxpool.ParseConfig(baseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		if _, err := admin.Exec(context.Background(), fmt.Sprintf("DROP DATABASE %s WITH (FORCE)", identifier)); err != nil {
			t.Errorf("drop test database: %v", err)
		}
		admin.Close()
	})
	return pool
}
