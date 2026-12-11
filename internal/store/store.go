// Package store provides PostgreSQL connection and transaction helpers.
package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Options controls connection-pool resource bounds.
type Options struct {
	MaxConns        int32
	MinConns        int32
	ConnectTimeout  time.Duration
	ApplicationName string
}

// Open creates and verifies a bounded PostgreSQL connection pool.
func Open(ctx context.Context, databaseURL string, opts Options) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, core.E(core.KindInvalidRequest, "store.open", err)
	}
	if opts.MaxConns <= 0 {
		opts.MaxConns = 10
	}
	if opts.ConnectTimeout <= 0 {
		opts.ConnectTimeout = 5 * time.Second
	}
	if opts.ApplicationName == "" {
		opts.ApplicationName = "ccip-sentinel"
	}
	if opts.MinConns < 0 || opts.MinConns > opts.MaxConns {
		return nil, core.Errorf(core.KindInvalidRequest, "store.open", "min connections must be between zero and max connections")
	}
	config.MaxConns = opts.MaxConns
	config.MinConns = opts.MinConns
	config.ConnConfig.ConnectTimeout = opts.ConnectTimeout
	config.ConnConfig.RuntimeParams["application_name"] = opts.ApplicationName

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, Classify(err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, Classify(err)
	}
	return pool, nil
}

// RollbackTimeout bounds the rollback of a transaction that InTx is not going
// to commit.
const RollbackTimeout = 5 * time.Second

// InTx executes fn in a transaction and commits only when fn succeeds.
//
// When fn fails or panics the transaction is rolled back although ctx may
// have ended, so the rollback has a bound of its own, RollbackTimeout: a
// connection that no longer answers must not hold the caller for ever. A
// rollback that does not finish in time closes the connection, and the
// server undoes the transaction when it notices. The error InTx returns is
// then fn's error joined with a report of the failed rollback, and its kind
// is the kind of fn's error alone.
func InTx(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	return inTx(ctx, pool, RollbackTimeout, fn)
}

func inTx(ctx context.Context, pool *pgxpool.Pool, rollbackWithin time.Duration, fn func(pgx.Tx) error) (err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return Classify(err)
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			if rollbackErr := rollback(ctx, tx, rollbackWithin); rollbackErr != nil {
				panic(fmt.Errorf("transaction panic: %v; %w", recovered, rollbackErr))
			}
			panic(recovered)
		}
	}()

	if err = fn(tx); err != nil {
		if rollbackErr := rollback(ctx, tx, rollbackWithin); rollbackErr != nil {
			return errors.Join(err, rollbackErr)
		}
		return err
	}
	return Classify(tx.Commit(ctx))
}

// rollback undoes tx within the given time, whatever has become of ctx.
func rollback(ctx context.Context, tx pgx.Tx, within time.Duration) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), within)
	defer cancel()
	err := tx.Rollback(ctx)
	if err == nil || errors.Is(err, pgx.ErrTxClosed) {
		return nil
	}
	return rollbackError{cause: err}
}

// rollbackError reports a rollback that failed. It does not unwrap to its
// cause: the kind of a failed transaction is decided by the error that failed
// it, not by what happened while it was being undone, and a rollback that ran
// out of time would otherwise make every such failure look like a timeout.
type rollbackError struct{ cause error }

func (e rollbackError) Error() string { return "rollback transaction: " + e.cause.Error() }

// Classify maps PostgreSQL and network failures onto the shared taxonomy.
//
// A failure is transient when repeating the same transaction can succeed
// without anyone changing code or data: the connection or the server went
// away, the server is short of a resource, a timeout cancelled the statement,
// or the transaction lost a serialization or deadlock race. Any other error
// reported by the server means the statement is wrong for the data it met (a
// constraint, a type, a missing relation), and repeating it fails the same
// way. An error that is neither is left unknown.
func Classify(err error) error {
	if err == nil {
		return nil
	}
	var classified *core.Error
	if errors.As(err, &classified) {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if transientSQLState(pgErr.Code) {
			return core.E(core.KindTransient, "store", err)
		}
		return core.E(core.KindInvalidRequest, "store", err)
	}
	var netErr net.Error
	if errors.As(err, &netErr) || pgconn.SafeToRetry(err) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return core.E(core.KindTransient, "store", err)
	}
	return core.E(core.KindUnknown, "store", err)
}

// IsStatementTimeout reports whether err is, or wraps, the server cancelling a
// statement that ran longer than the statement timeout in force (SQLSTATE
// 57014, which an administrator's cancel request also produces). A statement
// that ended because the caller's own context ended is not one: that surfaces
// as the context's error. Classify calls this error transient, which is right
// for a single query; a caller that set the timeout to bound its own
// transaction uses this function to tell that the transaction is too large.
func IsStatementTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "57014"
}

// transientSQLState reports whether a SQLSTATE describes a condition that
// passes on its own.
func transientSQLState(code string) bool {
	switch code {
	case "40001", // serialization_failure
		"40P01", // deadlock_detected
		"55P03", // lock_not_available
		"25006", // read_only_sql_transaction, seen while a server is being demoted
		"25P03": // idle_in_transaction_session_timeout: the server ended a transaction whose client stalled
		return true
	}
	if len(code) < 2 {
		return false
	}
	switch code[:2] {
	case "08", // connection exception
		"53", // insufficient resources: disk, memory, connection slots
		"57", // operator intervention: cancellation, shutdown, start-up
		"58": // system error outside the database, such as an I/O error
		return true
	}
	return false
}
