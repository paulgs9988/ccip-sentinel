// Package ccip implements the wire formats used by the supported CCIP
// contracts. All functions in this package are deterministic and side-effect
// free.
package ccip

import (
	"errors"
	"fmt"
	"math/big"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const DecoderVersion = 1

// Event signature hashes. Hashes are strings because Go does not permit array
// constants; Topics converts them to core.Hash values for log filters.
const (
	TopicMessageSent20      = "0x371bc2ff0a006f4ef863b1d27a065d4e9f938b6d883eb154572b4aea593b32cc"
	TopicExecutionChanged20 = "0x8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2"
	TopicMessageSent16      = "0x192442a2b2adb6a7948f097023cb6b57d29d3a7a5dd33e6666d33c39cc456f32"
	TopicCommitAccepted16   = "0xb967c9b9e1b7af9a61ca71ff00e9f5b89ec6f2e268de8dacf12f0de8e51f3e47"
	TopicExecutionChanged16 = "0x05665fe9ad095383d018353f4cbcba77e84db27dd215081bbf7cdf9ae6fbe48b"
)

// DecodeReason is the stable reason stored for a quarantined log.
type DecodeReason string

const (
	ReasonTopics        DecodeReason = "topics"
	ReasonLayout        DecodeReason = "layout"
	ReasonMessageID     DecodeReason = "message_id"
	ReasonMismatch      DecodeReason = "mismatch"
	ReasonValue         DecodeReason = "value"
	ReasonChainSelector DecodeReason = "chain_selector"
	ReasonRootSpan      DecodeReason = "root_span"
)

var ErrNotCCIP = errors.New("not a supported CCIP event")

// DecodeError reports why a supported CCIP event could not be decoded.
type DecodeError struct {
	Reason DecodeReason
	Err    error
}

func (e *DecodeError) Error() string {
	if e.Err == nil {
		return "ccip decode: " + string(e.Reason)
	}
	return fmt.Sprintf("ccip decode: %s: %v", e.Reason, e.Err)
}

func (e *DecodeError) Unwrap() error { return e.Err }

func decodeErr(reason DecodeReason, format string, args ...any) error {
	return &DecodeError{Reason: reason, Err: fmt.Errorf(format, args...)}
}

// Event is one of Send, Execution or CommitReport.
type Event interface{ isCCIPEvent() }

// RequestedFinality is the source-side condition a message requested. Raw is
// four bytes for a 2.0 message and nil for a 1.6 message.
type RequestedFinality struct {
	Mode  core.RequestedFinalityMode
	Depth uint16
	Raw   []byte
}

// TokenTransfer is one transfer embedded in a message. Fields unavailable in
// a protocol family are nil. AmountBeforePoolFees is set by 2.0 only.
type TokenTransfer struct {
	SourcePool               []byte
	SourceToken              []byte
	DestinationToken         []byte
	Receiver                 []byte
	Amount                   *big.Int
	AmountBeforePoolFees     *big.Int
	ExtraData                []byte
	DestinationExecutionData []byte
}

// Send is the projection-relevant content of a CCIPMessageSent event.
type Send struct {
	Version             core.MessageVersion
	MessageID           core.Hash
	SourceSelector      core.ChainSelector
	DestinationSelector core.ChainSelector
	SequenceNumber      uint64
	Sender              core.Address
	Receiver            []byte
	FeeToken            core.Address
	FeeAmount           *big.Int
	RequestedFinality   RequestedFinality
	TokenTransfers      []TokenTransfer
	PayloadLength       int
	BodyDecoded         bool
}

func (Send) isCCIPEvent() {}

// Execution is the content of an ExecutionStateChanged event. MessageHash and
// GasUsed are set for 1.6 only.
type Execution struct {
	Version        core.MessageVersion
	MessageID      core.Hash
	SourceSelector core.ChainSelector
	SequenceNumber uint64
	State          uint8
	ReturnData     []byte
	MessageHash    core.Hash
	GasUsed        *big.Int
}

func (Execution) isCCIPEvent() {}

// MerkleRoot is one root in a 1.6 commit report.
type MerkleRoot struct {
	SourceSelector core.ChainSelector
	OnRamp         []byte
	MinSequence    uint64
	MaxSequence    uint64
	Root           core.Hash
	Blessed        bool
}

// CommitReport is the root content of a CommitReportAccepted event. Price
// updates are deliberately validated but not retained.
type CommitReport struct {
	Roots []MerkleRoot
}

func (CommitReport) isCCIPEvent() {}

// PackedMessage is the decoded 2.0 MessageV1 packed representation.
type PackedMessage struct {
	Version             uint8
	SourceSelector      core.ChainSelector
	DestinationSelector core.ChainSelector
	MessageNumber       uint64
	ExecutionGasLimit   uint32
	CCIPReceiveGasLimit uint32
	Finality            [4]byte
	CCVAndExecutorHash  core.Hash
	OnRamp              []byte
	OffRamp             []byte
	Sender              []byte
	Receiver            []byte
	DestinationBlob     []byte
	TokenTransfer       *PackedTokenTransfer
	Data                []byte
}

// PackedTokenTransfer is the TokenTransferV1 representation inside a packed
// 2.0 message.
type PackedTokenTransfer struct {
	Version          uint8
	Amount           *big.Int
	SourcePool       []byte
	SourceToken      []byte
	DestinationToken []byte
	Receiver         []byte
	ExtraData        []byte
}

// Topics returns a fresh slice containing all supported event topics.
func Topics() []core.Hash {
	return []core.Hash{
		mustHash(TopicMessageSent20),
		mustHash(TopicExecutionChanged20),
		mustHash(TopicMessageSent16),
		mustHash(TopicCommitAccepted16),
		mustHash(TopicExecutionChanged16),
	}
}

// LogFilter returns a filter for the supplied CCIP contract addresses.
func LogFilter(addresses []core.Address) core.LogFilter {
	return core.LogFilter{Addresses: append([]core.Address(nil), addresses...), Topic0: Topics()}.Normalize()
}

func mustHash(s string) core.Hash {
	h, err := core.ParseHash(s)
	if err != nil {
		panic(err)
	}
	return h
}
