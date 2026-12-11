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
	// FinalizedKnown, FinalizedNumber and HeadTime give the chain's recorded
	// position at the time of the batch: its finalized height, and the block
	// time of its head. Logs at or below FinalizedNumber were already final
	// when the service read them. HeadTime is set whenever FinalizedKnown is.
	FinalizedKnown  bool
	FinalizedNumber uint64
	HeadTime        time.Time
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
	// PreviousHead, PreviousSafe and PreviousFinalized are the blocks of the
	// position recorded before this transaction. PreviousHead and
	// PreviousFinalized are the zero BlockRef, and PreviousSafe is nil, when
	// there was none: on the first position of a chain, and on the first one
	// after an operator rewound it. PreviousSafe is nil as well when that
	// position had no safe block. Each equals its current counterpart when
	// the block did not move. A sink compares them with the current blocks to
	// tell which facts became true between the two positions.
	PreviousHead      BlockRef
	PreviousSafe      *BlockRef
	PreviousFinalized BlockRef
	// PreviousObservedAt is when the position before this one was recorded,
	// or the zero time when there was none. A fact that became true between
	// the two positions did so at most ObservedAt minus PreviousObservedAt
	// before this one was recorded, whether or not a process was running in
	// between.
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
//     derived from their logs, including every fact it recorded for those
//     logs from a position of the chain.
//
// From Advance a sink derives facts that depend on how far the chain has come
// rather than on a log: that a block has become final, that the safe block
// has passed it, or that it has reached a given depth below the head. Such a
// fact is the record of an observation: the condition held at a recorded
// position. It is recorded once and stands for as long as the log's own block
// is canonical. It is not withdrawn when the head or the safe block that
// satisfied it is reorganised away later, and not when an operator rewinds
// the chain, after which the Previous fields are empty although positions
// were reported before.
//
// A sink must not commit or roll back the transaction, and must not perform
// work whose effect outlives a rollback (network calls, notifications sent
// directly). Side effects go through the Outbox.
type LogSink interface {
	Project(ctx context.Context, tx pgx.Tx, change Change) error
}

// LogRetry asks a LogRetrier to take up logs it had set aside for a chain. The
// position fields are those of a LogBatch: the chain's recorded finalized
// height and the block time of its recorded head.
type LogRetry struct {
	ChainID ChainID
	// At is the time of the transaction on the service's clock.
	At              time.Time
	FinalizedKnown  bool
	FinalizedNumber uint64
	HeadTime        time.Time
	// Limit is the largest number of logs to take up in this transaction.
	Limit int
}

// LogRetrier is implemented by a sink that sets logs aside instead of failing
// on them: the message projector quarantines a log it cannot decode. The
// ingestion engine calls RetryLogs at the start of each run for a chain,
// before it reads anything new, in transactions it opens like any write
// transaction: after the fence check and with the chain's live cursor locked.
// A retry therefore never overlaps a rollback of the same blocks.
type LogRetrier interface {
	// RetryLogs takes up at most Limit logs of the chain that are due to be
	// tried again, in (block number, log index) order, and reports whether
	// more are due. A log that can now be processed is processed exactly as
	// if it had just arrived in a batch; one that cannot is left set aside
	// and is not due again until there is a new reason to try it.
	RetryLogs(ctx context.Context, tx pgx.Tx, retry LogRetry) (more bool, err error)
}

// NopSink is a LogSink that derives nothing. It is useful for running the
// ingestion engine on its own.
type NopSink struct{}

var _ LogSink = NopSink{}

func (NopSink) Project(context.Context, pgx.Tx, Change) error { return nil }
