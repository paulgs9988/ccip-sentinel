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
	// FinalizedKnown and FinalizedNumber give the chain's recorded finalized
	// height at the time of the batch. Logs at or below it were already final
	// when the service read them.
	FinalizedKnown  bool
	FinalizedNumber uint64
}

// ChainAdvance describes the position of a chain as recorded in the current
// transaction.
type ChainAdvance struct {
	ChainID    ChainID
	ObservedAt time.Time
	// Head, Safe and Finalized are the recorded blocks. Safe is nil when the
	// chain does not serve a safe tag.
	Head      BlockRef
	HeadTime  time.Time
	Safe      *BlockRef
	Finalized BlockRef
	// PreviousFinalized is the finalized block recorded before this
	// transaction, or the zero BlockRef when there was none: on the first
	// position of a chain, and on the first one after an operator rewound it.
	// It equals Finalized when the finalized block did not move.
	PreviousFinalized BlockRef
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
	// Advanced is called whenever the engine records a new position for the
	// chain, after any Apply in the same transaction. A sink uses it to derive
	// facts that depend on how far the chain has come rather than on a log:
	// that a block has become final, that the safe block has passed it, or
	// that it has reached a given depth below the head. Because the head can
	// be reorganised, anything derived from Head or Safe must be undone by
	// Revert when the block it was derived for is orphaned.
	//
	// Advanced must be idempotent. The same position can be delivered more
	// than once, and after an operator rewinds a chain PreviousFinalized is
	// the zero BlockRef although finality was reported before. A fact that is
	// already recorded is kept as it is, with its original time; it is not
	// derived a second time.
	Advanced(ctx context.Context, tx pgx.Tx, advance ChainAdvance) error
}

// NopSink is a LogSink that derives nothing. It is useful for running the
// ingestion engine on its own.
type NopSink struct{}

var _ LogSink = NopSink{}

func (NopSink) Apply(context.Context, pgx.Tx, LogBatch) error { return nil }

func (NopSink) Revert(context.Context, pgx.Tx, ChainID, []BlockRef, time.Time) error { return nil }

func (NopSink) Advanced(context.Context, pgx.Tx, ChainAdvance) error { return nil }
