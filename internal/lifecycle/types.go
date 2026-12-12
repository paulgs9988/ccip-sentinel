package lifecycle

import (
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// SendRow is one row of message_sends. A nil SequenceNumber represents a
// later 2.0 packed-message version whose body is not decoded.
type SendRow struct {
	ChainID          core.ChainID
	BlockHash        core.Hash
	LogIndex         uint32
	BlockNumber      uint64
	BlockTime        time.Time
	TxHash           core.Hash
	OnRamp           core.Address
	Version          core.MessageVersion
	MessageID        core.Hash
	SourceSelector   core.ChainSelector
	DestSelector     core.ChainSelector
	SequenceNumber   *uint64
	Sender           core.Address
	Receiver         []byte
	FinalityMode     core.RequestedFinalityMode
	FinalityDepth    uint16
	Canonical        bool
	OrphanedAt       time.Time
	Final            bool
	Ready            bool
	ReadyBy          core.RequestedFinalityMode
	ReadyBlockNumber uint64
	ReadyHeadTime    time.Time
	ReadyObservedAt  time.Time
	ReadyWitnessed   bool
}

// ExecutionRow is one row of message_executions.
type ExecutionRow struct {
	ChainID        core.ChainID
	BlockHash      core.Hash
	LogIndex       uint32
	BlockNumber    uint64
	BlockTime      time.Time
	TxHash         core.Hash
	OffRamp        core.Address
	Version        core.MessageVersion
	MessageID      core.Hash
	SourceSelector core.ChainSelector
	DestSelector   core.ChainSelector
	SequenceNumber uint64
	Success        bool
	Canonical      bool
	OrphanedAt     time.Time
	Final          bool
}

// RootRow is one canonical commit_roots row that covers the message.
type RootRow struct {
	ChainID        core.ChainID
	BlockHash      core.Hash
	LogIndex       uint32
	RootIndex      uint32
	BlockNumber    uint64
	BlockTime      time.Time
	TxHash         core.Hash
	OffRamp        core.Address
	DestSelector   core.ChainSelector
	SourceSelector core.ChainSelector
	OnRamp         []byte
	MinSequence    uint64
	MaxSequence    uint64
	Canonical      bool
	Final          bool
}

// Rows is every send and execution row of one message, canonical or not, and
// the canonical commit roots that cover it.
type Rows struct {
	Sends      []SendRow
	Executions []ExecutionRow
	Roots      []RootRow
}

// Summary is one row of messages without created_at and updated_at.
type Summary struct {
	MessageID      core.Hash
	State          core.MessageState
	Version        core.MessageVersion
	SourceSelector core.ChainSelector
	DestSelector   core.ChainSelector
	SequenceNumber *uint64
	Sender         *core.Address
	Receiver       []byte

	SendChainID           core.ChainID
	SendBlockNumber       uint64
	SendBlockHash         core.Hash
	SendLogIndex          uint32
	SendTxHash            core.Hash
	SentAt                time.Time
	OnRamp                core.Address
	FinalityMode          core.RequestedFinalityMode
	FinalityDepth         uint16
	SourceFinal           bool
	SourceReady           bool
	SourceReadyHeadTime   time.Time
	SourceReadyObservedAt time.Time
	SourceReadyWitnessed  bool

	CommitChainID     core.ChainID
	CommitBlockNumber uint64
	CommitBlockHash   core.Hash
	CommitLogIndex    uint32
	CommitRootIndex   uint32
	CommitTxHash      core.Hash
	CommittedAt       time.Time
	CommitFinal       bool

	ExecChainID     core.ChainID
	ExecBlockNumber uint64
	ExecBlockHash   core.Hash
	ExecLogIndex    uint32
	ExecTxHash      core.Hash
	ExecTime        time.Time
	ExecSuccess     *bool
	ExecFinal       bool
	OffRamp         core.Address
	Attempts        int
	FailedAttempts  int
	FirstAttemptAt  time.Time
	LastAttemptAt   time.Time

	Reorged      bool
	Anomalies    []core.Anomaly
	OrderingTime time.Time
}
