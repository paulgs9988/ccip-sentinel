package core

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ChainID is an EVM chain id as defined by EIP-155.
type ChainID uint64

func (c ChainID) String() string { return strconv.FormatUint(uint64(c), 10) }

// ChainSelector is a CCIP chain selector: the protocol's own 64-bit chain
// identifier. Selectors routinely exceed 2^63, so they are stored as
// NUMERIC(20,0) in PostgreSQL and rendered as decimal strings in JSON.
type ChainSelector uint64

func (s ChainSelector) String() string { return strconv.FormatUint(uint64(s), 10) }

// ParseChainSelector parses the decimal form used in JSON, URLs and SQL.
func ParseChainSelector(s string) (ChainSelector, error) {
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("chain selector %q: %w", s, err)
	}
	return ChainSelector(v), nil
}

// Hash is a 32-byte value: a block hash, transaction hash, log topic or
// message id.
type Hash [32]byte

// Hex returns the lowercase 0x-prefixed form.
func (h Hash) Hex() string { return "0x" + hex.EncodeToString(h[:]) }

func (h Hash) String() string { return h.Hex() }

// IsZero reports whether every byte is zero.
func (h Hash) IsZero() bool { return h == Hash{} }

// Bytes returns a copy of the hash as a slice.
func (h Hash) Bytes() []byte { return bytes.Clone(h[:]) }

func (h Hash) MarshalText() ([]byte, error) { return []byte(h.Hex()), nil }

func (h *Hash) UnmarshalText(b []byte) error { return decodeFixedHex(string(b), h[:]) }

// ParseHash parses a 0x-prefixed, 64-digit hex string. Upper and lower case
// digits are accepted.
func ParseHash(s string) (Hash, error) {
	var h Hash
	err := decodeFixedHex(s, h[:])
	return h, err
}

// HashFromBytes converts a 32-byte slice.
func HashFromBytes(b []byte) (Hash, error) {
	var h Hash
	if len(b) != len(h) {
		return h, fmt.Errorf("hash: want %d bytes, got %d", len(h), len(b))
	}
	copy(h[:], b)
	return h, nil
}

// Address is a 20-byte EVM account or contract address. Addresses that may
// belong to another chain family are carried as plain byte slices instead.
type Address [20]byte

// Hex returns the lowercase 0x-prefixed form (no EIP-55 checksum).
func (a Address) Hex() string { return "0x" + hex.EncodeToString(a[:]) }

func (a Address) String() string { return a.Hex() }

// IsZero reports whether every byte is zero.
func (a Address) IsZero() bool { return a == Address{} }

// Bytes returns a copy of the address as a slice.
func (a Address) Bytes() []byte { return bytes.Clone(a[:]) }

func (a Address) MarshalText() ([]byte, error) { return []byte(a.Hex()), nil }

func (a *Address) UnmarshalText(b []byte) error { return decodeFixedHex(string(b), a[:]) }

// ParseAddress parses a 0x-prefixed, 40-digit hex string. Upper and lower case
// digits are accepted; an EIP-55 checksum is not verified.
func ParseAddress(s string) (Address, error) {
	var a Address
	err := decodeFixedHex(s, a[:])
	return a, err
}

// AddressFromBytes converts a 20-byte slice.
func AddressFromBytes(b []byte) (Address, error) {
	var a Address
	if len(b) != len(a) {
		return a, fmt.Errorf("address: want %d bytes, got %d", len(a), len(b))
	}
	copy(a[:], b)
	return a, nil
}

func decodeFixedHex(s string, out []byte) error {
	rest, ok := strings.CutPrefix(s, "0x")
	if !ok {
		rest, ok = strings.CutPrefix(s, "0X")
	}
	if !ok {
		return fmt.Errorf("hex value %q: missing 0x prefix", s)
	}
	if len(rest) != 2*len(out) {
		return fmt.Errorf("hex value %q: want %d hex digits, got %d", s, 2*len(out), len(rest))
	}
	if _, err := hex.Decode(out, []byte(rest)); err != nil {
		return fmt.Errorf("hex value %q: %w", s, err)
	}
	return nil
}

// BlockRef identifies one block on one fork: a height alone is ambiguous
// across reorganisations.
type BlockRef struct {
	Number uint64
	Hash   Hash
}

func (b BlockRef) String() string { return fmt.Sprintf("%d (%s)", b.Number, b.Hash.Hex()) }

// Header is the subset of a block header the indexer needs. It is deliberately
// small: full header schemas differ between EVM chains, and decoding fields we
// do not use would make the client fail on chains that omit or rename them.
type Header struct {
	Number     uint64
	Hash       Hash
	ParentHash Hash
	Time       time.Time // block timestamp, UTC, second precision
}

// Ref returns the header's block reference.
func (h Header) Ref() BlockRef { return BlockRef{Number: h.Number, Hash: h.Hash} }

// Transaction is the subset of an included transaction the service uses: who
// sent it, which contract it called and with what input.
type Transaction struct {
	ChainID     ChainID
	Hash        Hash
	BlockNumber uint64
	BlockHash   Hash
	Index       uint32
	From        Address
	// To is nil for a contract creation.
	To    *Address
	Input []byte
}

// BlockTag names a moving block pointer served by a node.
type BlockTag string

const (
	TagLatest    BlockTag = "latest"
	TagSafe      BlockTag = "safe"
	TagFinalized BlockTag = "finalized"
)

// Log is one EVM event log on one fork of one chain.
type Log struct {
	ChainID     ChainID
	BlockNumber uint64
	BlockHash   Hash
	// BlockTime is the timestamp of the block. ChainClient.Logs leaves it zero
	// (eth_getLogs does not return it everywhere); the ingestion engine fills
	// it from the block header before a log reaches a LogSink.
	BlockTime time.Time
	TxHash    Hash
	TxIndex   uint32
	LogIndex  uint32 // index within the block
	Address   Address
	Topics    []Hash // Topics[0] is the event signature hash for non-anonymous events
	Data      []byte
}

// LogID is the identity of a log: the same event re-emitted on another fork has
// a different block hash and is a different log.
type LogID struct {
	ChainID   ChainID
	BlockHash Hash
	LogIndex  uint32
}

// ID returns the log's identity.
func (l Log) ID() LogID {
	return LogID{ChainID: l.ChainID, BlockHash: l.BlockHash, LogIndex: l.LogIndex}
}

// Topic0 returns the first topic, or false for an anonymous log.
func (l Log) Topic0() (Hash, bool) {
	if len(l.Topics) == 0 {
		return Hash{}, false
	}
	return l.Topics[0], true
}

// LogFilter selects logs by emitting contract and event signature. A log
// matches when its address is in Addresses and its first topic is in Topic0.
// An empty Topic0 matches every event of the listed contracts. An empty
// Addresses list is invalid: the indexer never asks a node for "all logs".
//
// The JSON form is part of the contract: a cursor stores the normalised
// filter it reads with, and readers of that column look addresses up in it.
// Addresses and topics are lowercase 0x hex strings.
type LogFilter struct {
	Addresses []Address `json:"addresses"`
	Topic0    []Hash    `json:"topic0"`
}

// Normalize returns a copy with both lists sorted and de-duplicated, so that
// equal filters compare and hash equal.
func (f LogFilter) Normalize() LogFilter {
	out := LogFilter{
		Addresses: slices.Clone(f.Addresses),
		Topic0:    slices.Clone(f.Topic0),
	}
	slices.SortFunc(out.Addresses, func(a, b Address) int { return bytes.Compare(a[:], b[:]) })
	out.Addresses = slices.Compact(out.Addresses)
	slices.SortFunc(out.Topic0, func(a, b Hash) int { return bytes.Compare(a[:], b[:]) })
	out.Topic0 = slices.Compact(out.Topic0)
	return out
}

// Validate reports whether the filter may be sent to a node.
func (f LogFilter) Validate() error {
	if len(f.Addresses) == 0 {
		return fmt.Errorf("log filter: at least one address is required")
	}
	return nil
}

// Matches reports whether the log passes the filter.
func (f LogFilter) Matches(l Log) bool {
	if !slices.Contains(f.Addresses, l.Address) {
		return false
	}
	if len(f.Topic0) == 0 {
		return true
	}
	t, ok := l.Topic0()
	return ok && slices.Contains(f.Topic0, t)
}

// Fingerprint returns a stable digest of the normalised filter. Ingestion
// cursors record it so that a configuration change that widens the filter is
// detected and back-filled instead of silently skipping history.
func (f LogFilter) Fingerprint() Hash {
	n := f.Normalize()
	h := sha256.New()
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(n.Addresses)))
	h.Write(lenBuf[:])
	for _, a := range n.Addresses {
		h.Write(a[:])
	}
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(n.Topic0)))
	h.Write(lenBuf[:])
	for _, t := range n.Topic0 {
		h.Write(t[:])
	}
	var out Hash
	copy(out[:], h.Sum(nil))
	return out
}

// BlockRange is an inclusive range of block numbers.
type BlockRange struct {
	From uint64
	To   uint64
}

// Len returns the number of blocks in the range, or 0 when To < From.
func (r BlockRange) Len() uint64 {
	if r.To < r.From {
		return 0
	}
	return r.To - r.From + 1
}

func (r BlockRange) String() string { return fmt.Sprintf("[%d, %d]", r.From, r.To) }
