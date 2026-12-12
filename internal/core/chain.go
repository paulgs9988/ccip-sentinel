package core

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// ChainClient is read access to one EVM chain. The RPC provider pool
// implements it over several JSON-RPC endpoints; the test kit implements it
// over a scripted in-memory chain.
//
// Every method returns a classified error (see ErrorKind). Implementations
// retry and fail over internally where that is safe; an error that reaches the
// caller means the implementation gave up within the context's deadline.
// KindRangeTooLarge and KindResponseTooLarge are returned without retrying:
// only the caller can choose a smaller span.
type ChainClient interface {
	// ChainID returns the configured chain id. Implementations verify it
	// against eth_chainId and never serve another chain.
	ChainID() ChainID

	// HeaderByNumber returns the header at a height on the upstream's current
	// canonical chain. KindNotFound when the upstream has no such block.
	HeaderByNumber(ctx context.Context, number uint64) (Header, error)

	// HeaderByTag returns the block a tag currently points at. KindUnsupported
	// when the upstream does not serve the tag.
	HeaderByTag(ctx context.Context, tag BlockTag) (Header, error)

	// HeadersByNumbers returns the headers at the given heights, in the same
	// order, batching requests where the upstream allows it. It returns
	// exactly len(numbers) headers or an error.
	HeadersByNumbers(ctx context.Context, numbers []uint64) ([]Header, error)

	// Logs returns the logs matching the filter in blocks from..to inclusive,
	// sorted by (BlockNumber, LogIndex), together with the header of block
	// `to` as the same upstream saw it when it answered: the anchor.
	//
	// The anchor is what makes a range read trustworthy. A node that has not
	// yet seen block `to` answers a range query with whatever it has, and
	// nothing in the result says that it stopped early. Implementations
	// therefore fetch the logs and the header of `to` from one upstream in one
	// request where the upstream allows batching, and otherwise read the
	// header from the same upstream immediately after the logs. KindNotFound
	// when the upstream does not have block `to`.
	//
	// Every log carries the hash of its block; BlockTime is left zero. The
	// caller must still check those hashes against the chain it tracks.
	Logs(ctx context.Context, filter LogFilter, from, to uint64) (logs []Log, anchor Header, err error)

	// TransactionByHash returns a transaction that has been included in a
	// block. KindNotFound when the upstream does not know it or it is still
	// pending.
	TransactionByHash(ctx context.Context, hash Hash) (Transaction, error)

	// Call executes a read-only contract call (eth_call) against the state at
	// exactly the given block and returns the raw return data. A call that
	// reverts returns an error that wraps ErrCallReverted. A block the
	// upstream does not know, or no longer has on its canonical chain, is
	// KindNotFound. A call to an address without code succeeds with empty
	// return data, as on the chain.
	Call(ctx context.Context, to Address, data []byte, at BlockRef) ([]byte, error)
}

// Pinner is implemented by chain clients that can route a sequence of calls to
// a single upstream provider. Reading the head from one provider and the logs
// below it from another that follows a different fork yields an inconsistent
// picture; a pinned client narrows that window. It does not close it (one URL
// may front several nodes), which is why reads are anchored and re-checked.
type Pinner interface {
	// Pin returns a client bound to one healthy provider and a release
	// function that must be called when the sequence is over. Calls on the
	// pinned client do not fail over. Selection is sticky: the same provider
	// is returned for as long as it stays healthy and current, so that the
	// service does not flip between the views of two providers.
	// ErrNoProvider when no provider of the chain is usable.
	Pin(ctx context.Context) (ChainClient, func(), error)
	// PinOther is Pin for a second opinion. It returns a client bound to a
	// usable provider other than those behind avoid, each of which must be a
	// client obtained from this Pinner and not yet released. It does not
	// change which provider Pin returns. ErrNoProvider when there is no other
	// usable provider.
	PinOther(ctx context.Context, avoid ...ChainClient) (ChainClient, func(), error)
	// Distrust reports that the provider behind client, which must have been
	// obtained from this Pinner and may already have been released, served
	// data that contradicts recorded final data while another provider
	// confirmed the record. The provider is not selected again until it has
	// passed its next health probes, as after a run of faults.
	Distrust(client ChainClient, reason error)
}

// FinalityMode says how a chain's final block is determined.
type FinalityMode string

const (
	// FinalityByTag trusts the node's "finalized" block tag.
	FinalityByTag FinalityMode = "tag"
	// FinalityByDepth treats head minus a fixed number of blocks as final.
	FinalityByDepth FinalityMode = "depth"
)

// FinalityPolicy is the per-chain rule for when a block can no longer be
// reorganised. Each configured policy cites its source in the chain
// configuration; the reasoning is in docs/spec/ARCHITECTURE.md.
type FinalityPolicy struct {
	Mode FinalityMode
	// Depth is the number of confirmations in depth mode: the final block is
	// the block the upstream reports as latest, minus Depth. It is zero in
	// tag mode.
	Depth uint64
	// TagOffset is subtracted from the height of the "finalized" block in tag
	// mode. Some chains are configured with a small safety margin. It is zero
	// in depth mode.
	TagOffset uint64
	// SafeTag reports whether the chain serves a meaningful "safe" block tag.
	// When false, Observation.Safe is nil.
	SafeTag bool
}

// Observation is what a ChainView saw in one look at a chain, relative to the
// block window that is stored. It is a plan, not an effect: the ingestion
// engine applies it inside a database transaction.
type Observation struct {
	ChainID    ChainID
	ObservedAt time.Time
	// Head is the newest block the upstream reported. It can be below the
	// stored tip when the upstream lags; that alone is not a reorganisation.
	Head Header
	// Safe is the block the "safe" tag points at, or nil when the chain does
	// not serve one.
	Safe *BlockRef
	// Finalized is the newest final block under the chain's FinalityPolicy.
	// It never moves backwards: an upstream that reports an older final block
	// than the one recorded is treated as lagging and the recorded block is
	// returned.
	Finalized Header
	// Tip is the stored tip the observation was checked against, or nil when
	// the window is empty.
	Tip *BlockRef
	// Reorg is non-nil when a stored block is no longer on the chain the
	// upstream reports. The stored blocks above Reorg.Ancestor must be
	// orphaned before anything else is applied.
	Reorg *Reorg
}

// Reorg describes a divergence between the stored block window and the chain
// an upstream now reports.
//
// The window is sparse: it holds the blocks the service read data from and
// the anchors of its range reads, not every header. The true fork point
// therefore lies somewhere above Ancestor and at or below the first orphaned
// block, and Depth is an upper bound on the number of replaced blocks.
type Reorg struct {
	ChainID    ChainID
	DetectedAt time.Time
	// Ancestor is the newest stored block that is still canonical. When
	// nothing in the window survived it is the recorded finalized block, and
	// when BeyondFinality is true it is the zero BlockRef.
	Ancestor BlockRef
	// Orphaned lists the stored blocks that are no longer canonical,
	// ascending. It is never empty. When BeyondFinality is true it starts
	// with the recorded finalized block, followed by every stored block.
	Orphaned []BlockRef
	// OldTip is the stored tip before the reorganisation. When BeyondFinality
	// is true and the window is empty it is the recorded finalized block.
	OldTip BlockRef
	// NewHead is the head the upstream reported.
	NewHead BlockRef
	// BeyondFinality is true when the block recorded as final is itself no
	// longer canonical. This must not happen on a healthy chain with a
	// correct finality policy; ingestion of the chain halts and an incident
	// is raised. Blocks that were stored while still unfinalized may be
	// replaced at any later time, including after a long downtime: that is an
	// ordinary reorganisation.
	BeyondFinality bool
}

// Depth is the number of block heights from the old tip down to, but not
// including, the surviving ancestor: an upper bound on how many blocks were
// replaced. Beyond finality there is no surviving ancestor, and the depth
// counts down to and including the recorded finalized block.
func (r Reorg) Depth() uint64 {
	if r.BeyondFinality {
		if len(r.Orphaned) == 0 || r.OldTip.Number < r.Orphaned[0].Number {
			return 0
		}
		return r.OldTip.Number - r.Orphaned[0].Number + 1
	}
	if r.OldTip.Number <= r.Ancestor.Number {
		return 0
	}
	return r.OldTip.Number - r.Ancestor.Number
}

// ChainView observes a chain and reports how the stored block window must
// change to follow it.
type ChainView interface {
	// Observe looks at the chain once through the given client, which the
	// caller has normally pinned to one provider. It reads the stored window
	// but never writes it. KindInconsistent when the upstream's answers
	// contradict each other.
	//
	// An observation that reports no reorganisation beyond finality, from an
	// upstream whose head is at or above the recorded finalized block, has
	// compared that block, or a stored block that descends from it, with what
	// the upstream serves.
	Observe(ctx context.Context, client ChainClient) (Observation, error)
}

// ChainStatus is the ingestion status of a chain.
type ChainStatus string

const (
	// ChainSyncing: ingestion is catching up to the head.
	ChainSyncing ChainStatus = "syncing"
	// ChainLive: ingestion follows the head.
	ChainLive ChainStatus = "live"
	// ChainDegraded: ingestion is impaired, for example no provider is
	// healthy or the head has stopped advancing.
	ChainDegraded ChainStatus = "degraded"
	// ChainHalted: ingestion stopped and needs an operator.
	ChainHalted ChainStatus = "halted"
	// ChainUnknown: nothing has been recorded yet.
	ChainUnknown ChainStatus = "unknown"
)

// ChainPosition is where a chain stands, as last recorded.
type ChainPosition struct {
	ChainID      ChainID
	Status       ChainStatus
	StatusReason string

	HeadKnown      bool
	Head           BlockRef
	HeadTime       time.Time
	HeadObservedAt time.Time

	SafeKnown bool
	Safe      BlockRef

	FinalizedKnown bool
	Finalized      BlockRef
	FinalizedTime  time.Time
	// FinalizedObservedAt is when this finalized block was first recorded. It
	// does not move while the finalized block stays the same.
	FinalizedObservedAt time.Time

	// Verified is the highest block that was read again after it became final
	// and found to match what is stored.
	VerifiedKnown bool
	Verified      uint64

	UpdatedAt time.Time
}

// BlockWindow is read access to the stored block window of a chain and to its
// recorded position.
//
// The window is the set of canonical blocks above the finalized block that
// the service has read data from or anchored a range read at. It exists to
// detect reorganisations, so it is sparse and it is pruned as blocks become
// final. Because a block hash commits to all of the block's ancestors,
// confirming that the newest stored block is still canonical confirms every
// stored block below it that was read from the same chain.
type BlockWindow interface {
	// Tip returns the newest stored canonical block; false when the window is
	// empty.
	Tip(ctx context.Context, chain ChainID) (Header, bool, error)
	// Descending returns stored canonical blocks with a number below the
	// given height, newest first, at most limit of them.
	Descending(ctx context.Context, chain ChainID, below uint64, limit int) ([]Header, error)
	// Position returns the recorded position; false when none was recorded.
	Position(ctx context.Context, chain ChainID) (ChainPosition, bool, error)
}

// PositionUpdate records the result of one observation.
type PositionUpdate struct {
	ChainID    ChainID
	ObservedAt time.Time
	Head       Header
	Safe       *BlockRef
	Finalized  Header
}

// BlockWindowWriter changes the stored block window and the recorded position.
// Every method runs inside the caller's transaction, so that blocks, logs,
// cursors and derived state change together or not at all.
//
// The window has one writer at a time and the callers see to that: a
// transaction that appends, orphans, prunes, rewinds or records a position
// holds the chain's live cursor row. The methods take no lock beyond the rows
// they change, and never one on the chain's row in the chains table, which
// every insert that references the chain shares.
type BlockWindowWriter interface {
	// Append stores blocks as canonical. Headers must be ascending, with
	// distinct heights, all above the stored tip. Wherever two adjacent
	// heights are both stored, the upper block's parent hash must equal the
	// lower block's hash; a violation is a KindInconsistent error and nothing
	// is stored.
	Append(ctx context.Context, tx pgx.Tx, chain ChainID, headers []Header, observedAt time.Time) error
	// Orphan marks every stored canonical block above the given height as
	// non-canonical and returns them in ascending order.
	Orphan(ctx context.Context, tx pgx.Tx, chain ChainID, above uint64, at time.Time) ([]BlockRef, error)
	// Prune deletes stored blocks, canonical or not, at or below the given
	// height and returns how many were deleted. The caller passes the
	// finalized height: final blocks are not needed to detect
	// reorganisations.
	Prune(ctx context.Context, tx pgx.Tx, chain ChainID, through uint64) (int64, error)
	// SetPosition records the head, safe and finalized blocks of an
	// observation. A nil Safe leaves the recorded safe block as it is, raised
	// to the finalized block when that has passed it. Moving the finalized
	// block backwards, or changing its hash at the same height, is a
	// KindInvalidRequest error and nothing is recorded: the caller applies
	// monotonicity and stops on a finality violation before it gets here.
	SetPosition(ctx context.Context, tx pgx.Tx, update PositionUpdate) error
	// SetStatus records the ingestion status of a chain.
	SetStatus(ctx context.Context, tx pgx.Tx, chain ChainID, status ChainStatus, reason string, at time.Time) error
	// SetVerified records that every block up to the given height was read
	// again after it became final and matches what is stored. It never moves
	// backwards. KindInvalidRequest when no position has been recorded for
	// the chain.
	SetVerified(ctx context.Context, tx pgx.Tx, chain ChainID, through uint64, at time.Time) error
	// Rewind clears the recorded safe and finalized blocks, which the next
	// observation records afresh, and lowers the verified height to at most
	// the given height. It is the one operation that moves these backwards,
	// and it exists only for the operator command that re-reads a chain from
	// below its recorded finalized block after a finality violation. The
	// caller orphans the blocks above the height separately. Afterwards the
	// chain is in the state of one that is followed for the first time from
	// the block after the given height: nothing at or below it is checked
	// again.
	Rewind(ctx context.Context, tx pgx.Tx, chain ChainID, to uint64, at time.Time) error
}

// ProviderState summarises the health of one RPC provider.
type ProviderState string

const (
	ProviderHealthy     ProviderState = "healthy"
	ProviderDegraded    ProviderState = "degraded"
	ProviderRateLimited ProviderState = "rate_limited"
	ProviderCircuitOpen ProviderState = "circuit_open"
	ProviderUnknown     ProviderState = "unknown"
)

// CircuitState is the state of a provider's circuit breaker.
type CircuitState string

const (
	CircuitClosed   CircuitState = "closed"
	CircuitHalfOpen CircuitState = "half_open"
	CircuitOpen     CircuitState = "open"
)

// ProviderStatus is a point-in-time health snapshot of one RPC provider, as
// shown by the API and exported as metrics.
type ProviderStatus struct {
	ChainID ChainID
	Name    string
	// Host is the scheme and host of the endpoint. It never contains a path,
	// query or credentials.
	Host                string
	State               ProviderState
	Circuit             CircuitState
	LatencyP50          time.Duration
	LatencyP95          time.Duration
	SuccessRate         float64 // 0..1 over Window
	RequestsPerMinute   float64
	RateLimited         int // rate-limit responses within Window
	ConsecutiveFailures int
	HeadNumber          uint64
	HeadKnown           bool
	HeadLagBlocks       uint64 // behind the best head seen across the chain's providers
	SupportsFinalized   bool
	LastSuccessAt       time.Time
	LastErrorKind       ErrorKind
	LastErrorMessage    string
	LastErrorAt         time.Time
	Window              time.Duration
	UpdatedAt           time.Time
}

// ProviderReporter exposes provider health.
type ProviderReporter interface {
	ProviderStatuses() []ProviderStatus
}

// ProviderNamer is implemented by a ChainClient that is bound to one
// configured provider, such as the clients a Pinner returns. The name is the
// provider's configured name: stable across restarts, and never its URL,
// which may carry a credential. It is for evidence and log lines; a client
// that does not implement it is reported without a name.
type ProviderNamer interface {
	ProviderName() string
}
