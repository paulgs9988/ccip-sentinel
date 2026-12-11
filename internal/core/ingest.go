package core

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// BatchSource says which part of the ingestion engine produced a batch.
type BatchSource string

const (
	// SourceLive is the tail of the chain: blocks that may still be
	// reorganised.
	SourceLive BatchSource = "live"
	// SourceBackfill is history at or below the finalized block.
	SourceBackfill BatchSource = "backfill"
	// SourceReconcile is a repair found by re-reading a finalized range.
	SourceReconcile BatchSource = "reconcile"
)

// LogBatch is a run of canonical logs handed to a LogSink.
type LogBatch struct {
	ChainID ChainID
	// Range is the inclusive block range the batch covers. Logs may be empty:
	// a range without matching logs still advances the cursor.
	Range BlockRange
	// Logs is sorted by (BlockNumber, LogIndex) and every log has BlockTime
	// set.
	Logs   []Log
	Source BatchSource
	// ObservedAt is when the service read the batch from the chain.
	ObservedAt time.Time
	// FinalizedKnown and FinalizedNumber give the chain's finalized height as
	// recorded in the same transaction. Logs at or below it are final when
	// they arrive, and LogSink.Finalized will not be called for them again.
	FinalizedKnown  bool
	FinalizedNumber uint64
}

// LogSink turns canonical logs into derived state. The message lifecycle
// projector is the production implementation.
//
// Every method runs inside the transaction in which the ingestion engine
// stores the raw logs, updates the block window and advances its cursor. Raw
// data and derived state therefore commit together or not at all, and a crash
// at any point leaves nothing half-applied.
//
// A sink must be:
//
//   - idempotent: the same log can be applied more than once (a replay after
//     a crash, a block that was orphaned and became canonical again, a repair
//     by reconciliation);
//   - order-insensitive across chains: logs of different chains arrive in
//     any interleaving, so derived state must be a function of the set of
//     canonical logs seen so far, not of their arrival order;
//   - reversible: Revert must undo exactly what Apply derived from the logs
//     of the given blocks.
//
// A sink must not commit or roll back the transaction, and must not perform
// work whose effect outlives a rollback (network calls, notifications sent
// directly). Side effects go through the Outbox.
type LogSink interface {
	// Apply records what follows from a batch of canonical logs.
	Apply(ctx context.Context, tx pgx.Tx, batch LogBatch) error
	// Revert removes what was derived from the logs of blocks that are no
	// longer canonical, because a reorganisation orphaned them or because
	// reconciliation found them to be wrong. The raw logs of those blocks are
	// already marked non-canonical when Revert is called.
	Revert(ctx context.Context, tx pgx.Tx, chain ChainID, orphaned []BlockRef, at time.Time) error
	// Finalized is called when the chain's finalized block advances from
	// previous (exclusive) to finalized (inclusive). previous is the zero
	// BlockRef when no finalized block was recorded before.
	Finalized(ctx context.Context, tx pgx.Tx, chain ChainID, previous, finalized BlockRef, observedAt time.Time) error
}

// NopSink is a LogSink that derives nothing. It is useful for running the
// ingestion engine on its own.
type NopSink struct{}

var _ LogSink = NopSink{}

func (NopSink) Apply(context.Context, pgx.Tx, LogBatch) error { return nil }

func (NopSink) Revert(context.Context, pgx.Tx, ChainID, []BlockRef, time.Time) error { return nil }

func (NopSink) Finalized(context.Context, pgx.Tx, ChainID, BlockRef, BlockRef, time.Time) error {
	return nil
}
