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
	// PreviousObservedAt is when the position before this one was recorded,
	// or the zero time when there was none. A sink uses the distance to
	// ObservedAt to tell a transition it watched from one that happened while
	// the service was not looking.
	PreviousObservedAt time.Time
}

// Change is everything one ingestion transaction changes for one chain. The
// engine hands it to the sink once, after it has stored the raw logs, updated
// the block window and recorded the position, and before it commits.
//
// The parts take effect in the order of the fields: blocks are reverted, then
// the batch is applied, then the position is taken into account. A block that
// is listed in Reverted and whose logs are in the batch ends up canonical.
type Change struct {
	ChainID ChainID
	// At is the time of the transaction on the service's clock.
	At time.Time
	// Reverted lists blocks that are no longer canonical, because a
	// reorganisation orphaned them, because reconciliation found their stored
	// logs to be wrong, or because an operator rewound the chain. Their raw
	// logs are already marked non-canonical.
	Reverted []BlockRef
	// Batch is the range of canonical logs the transaction stores; nil when it
	// stores none. Every log of the range is present, whether or not it was
	// stored before.
	Batch *LogBatch
	// Advance is the position the transaction records; nil when it records
	// none (a rollback, a backfill segment, a repair).
	Advance *ChainAdvance
}

// LogSink turns canonical logs into derived state. The message lifecycle
// projector is the production implementation.
//
// Project runs inside the transaction in which the ingestion engine stores the
// raw logs, updates the block window and advances its cursor. Raw data and
// derived state therefore commit together or not at all, and a crash at any
// point leaves nothing half-applied. It is called exactly once per
// transaction, with everything that transaction changes, so that a sink can
// take the locks it needs in one pass and in one order.
//
// A sink must be:
//
//   - idempotent: the same log can be applied more than once (a replay after
//     a crash, a block that was orphaned and became canonical again, a repair
//     by reconciliation), and the same position can be delivered more than
//     once. A fact that is already recorded is kept as it is, with its
//     original time; it is not derived a second time;
//   - order-insensitive across chains: changes of different chains arrive in
//     any interleaving, so derived state must be a function of the set of
//     canonical logs seen so far, not of their arrival order;
//   - reversible: for the blocks in Reverted it must undo exactly what it
//     derived from their logs, including anything it derived for them from a
//     head or safe block that has since been reorganised away.
//
// From Advance a sink derives facts that depend on how far the chain has come
// rather than on a log: that a block has become final, that the safe block
// has passed it, or that it has reached a given depth below the head. After an
// operator rewinds a chain, PreviousFinalized is the zero BlockRef although
// finality was reported before; what the sink already recorded stands.
//
// A sink must not commit or roll back the transaction, and must not perform
// work whose effect outlives a rollback (network calls, notifications sent
// directly). Side effects go through the Outbox.
type LogSink interface {
	Project(ctx context.Context, tx pgx.Tx, change Change) error
}

// NopSink is a LogSink that derives nothing. It is useful for running the
// ingestion engine on its own.
type NopSink struct{}

var _ LogSink = NopSink{}

func (NopSink) Project(context.Context, pgx.Tx, Change) error { return nil }
