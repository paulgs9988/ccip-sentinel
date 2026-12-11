package rpc

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// StatusWriter periodically stores the latest provider health snapshots.
type StatusWriter struct {
	db           *pgxpool.Pool
	reporter     core.ProviderReporter
	clock        core.Clock
	interval     time.Duration
	name         string
	failedWrites atomic.Uint64
}

// NewStatusWriter constructs a provider-status snapshot writer.
func NewStatusWriter(
	db *pgxpool.Pool,
	reporter core.ProviderReporter,
	clock core.Clock,
	interval time.Duration,
	reporterName string,
) (*StatusWriter, error) {
	switch {
	case db == nil:
		return nil, fmt.Errorf("rpc status writer: database is required")
	case reporter == nil:
		return nil, fmt.Errorf("rpc status writer: reporter is required")
	case clock == nil:
		return nil, fmt.Errorf("rpc status writer: clock is required")
	case interval <= 0:
		return nil, fmt.Errorf("rpc status writer: interval must be positive")
	case strings.TrimSpace(reporterName) == "":
		return nil, fmt.Errorf("rpc status writer: reporter name is required")
	}
	return &StatusWriter{db: db, reporter: reporter, clock: clock, interval: interval, name: reporterName}, nil
}

// Run writes immediately, then once per interval until ctx ends.
func (w *StatusWriter) Run(ctx context.Context) error {
	for {
		if err := w.Write(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			w.failedWrites.Add(1)
			slog.Error("write RPC provider status", "error", err)
		}
		if err := w.clock.Sleep(ctx, w.interval); err != nil {
			return err
		}
	}
}

// FailedWrites returns the number of periodic snapshots that failed.
func (w *StatusWriter) FailedWrites() uint64 { return w.failedWrites.Load() }

// Write atomically upserts one row per provider.
func (w *StatusWriter) Write(ctx context.Context) error {
	statuses := w.reporter.ProviderStatuses()
	providersByChain := make(map[core.ChainID][]string)
	now := w.clock.Now()
	tx, err := w.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("write provider status: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	for _, status := range statuses {
		providersByChain[status.ChainID] = append(providersByChain[status.ChainID], status.Name)
		var headNumber, headLag any
		if status.HeadKnown {
			headNumber, headLag = status.HeadNumber, status.HeadLagBlocks
		}
		var lastSuccess, lastErrorAt, lastErrorKind, lastErrorMessage any
		if !status.LastSuccessAt.IsZero() {
			lastSuccess = status.LastSuccessAt
		}
		if !status.LastErrorAt.IsZero() {
			lastErrorAt = status.LastErrorAt
			lastErrorKind = status.LastErrorKind.String()
			lastErrorMessage = status.LastErrorMessage
		}
		_, err = tx.Exec(ctx, `
INSERT INTO provider_status (
    chain_id, name, host, state, circuit, latency_p50_ms, latency_p95_ms,
    success_rate, requests_per_minute, rate_limited, consecutive_failures,
    head_number, head_lag_blocks, supports_finalized, last_success_at,
    last_error_kind, last_error_message, last_error_at, window_seconds,
    reporter, updated_at
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
    $12, $13, $14, $15, $16, $17, $18, $19, $20, $21
)
ON CONFLICT (chain_id, name) DO UPDATE SET
    host = EXCLUDED.host,
    state = EXCLUDED.state,
    circuit = EXCLUDED.circuit,
    latency_p50_ms = EXCLUDED.latency_p50_ms,
    latency_p95_ms = EXCLUDED.latency_p95_ms,
    success_rate = EXCLUDED.success_rate,
    requests_per_minute = EXCLUDED.requests_per_minute,
    rate_limited = EXCLUDED.rate_limited,
    consecutive_failures = EXCLUDED.consecutive_failures,
    head_number = EXCLUDED.head_number,
    head_lag_blocks = EXCLUDED.head_lag_blocks,
    supports_finalized = EXCLUDED.supports_finalized,
    last_success_at = EXCLUDED.last_success_at,
    last_error_kind = EXCLUDED.last_error_kind,
    last_error_message = EXCLUDED.last_error_message,
    last_error_at = EXCLUDED.last_error_at,
    window_seconds = EXCLUDED.window_seconds,
    reporter = EXCLUDED.reporter,
    updated_at = EXCLUDED.updated_at`,
			status.ChainID, status.Name, status.Host, status.State, status.Circuit,
			status.LatencyP50.Milliseconds(), status.LatencyP95.Milliseconds(), status.SuccessRate,
			status.RequestsPerMinute, status.RateLimited, status.ConsecutiveFailures,
			headNumber, headLag, status.SupportsFinalized, lastSuccess, lastErrorKind,
			lastErrorMessage, lastErrorAt, int64(status.Window/time.Second), w.name, now)
		if err != nil {
			return fmt.Errorf("write provider status %q: %w", status.Name, err)
		}
	}
	for chainID, providers := range providersByChain {
		if _, err = tx.Exec(ctx, `DELETE FROM provider_status WHERE chain_id = $1 AND NOT (name = ANY($2::text[]))`,
			chainID, providers); err != nil {
			return fmt.Errorf("delete stale provider status: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("write provider status: %w", err)
	}
	return nil
}
