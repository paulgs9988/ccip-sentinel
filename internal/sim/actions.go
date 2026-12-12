package sim

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/big"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"golang.org/x/crypto/sha3"
)

// ActionResult identifies the mined transaction and, for protocol events, the
// exact log and message values that a test should assert.
type ActionResult struct {
	TransactionHash core.Hash
	BlockNumber     uint64
	BlockHash       core.Hash
	LogIndex        uint32
	MessageID       core.Hash
	SequenceNumber  uint64
	EncodedMessage  []byte
	Root            core.Hash
	RootIndex       int
	Emitter         core.Address
	State           uint8
	ReturnData      []byte
	MessageHash     core.Hash
	Message16       *Message16
}

// Message16 is the exact 1.6 event message and its destination execution
// projection. Byte slices and integer values are owned by the result.
type Message16 struct {
	MessageID           core.Hash
	SourceSelector      core.ChainSelector
	DestinationSelector core.ChainSelector
	SequenceNumber      uint64
	Nonce               uint64
	Sender              core.Address
	Data                []byte
	ReceiverBytes       []byte
	Receiver            core.Address
	ExtraArgs           []byte
	FeeToken            core.Address
	FeeTokenAmount      *big.Int
	GasLimit            *big.Int
	TokenAmounts        []Message16Token
}

// Message16Token is one token transfer in a 1.6 send and execution.
type Message16Token struct {
	SourcePoolAddress        core.Address
	DestinationToken         []byte
	DestinationTokenAddress  core.Address
	ExtraData                []byte
	Amount                   *big.Int
	DestinationExecutionData []byte
}

// SendOptions controls one source-chain send.
type SendOptions struct {
	Payload  []byte
	Finality [4]byte
	Receiver core.Address
}

func (c *Client) sendOptions(d Deployment, options SendOptions, version core.MessageVersion) abiValue {
	receiver := options.Receiver
	if receiver.IsZero() {
		receiver = d.Receiver
	}
	payload := options.Payload
	if payload == nil {
		payload = make([]byte, 16)
		for i := range payload {
			// #nosec G115 -- only the low byte is intentionally used as seeded test data.
			payload[i] = byte(c.random.Uint32())
		}
	}
	extra := []byte(nil)
	if version == core.Version20 && options.Finality != [4]byte{} {
		extra = make([]byte, 19)
		binary.BigEndian.PutUint32(extra[:4], 0xa69dd4aa)
		copy(extra[8:12], options.Finality[:])
	}
	return tuple(
		dynamicBytes(addressWord(receiver)),
		dynamicBytes(payload),
		dynamicArray(),
		wordAddress(c.account()),
		dynamicBytes(extra),
	)
}

// Send20 sends one 2.0 message through the Router.
func (c *Client) Send20(ctx context.Context, d Deployment, options SendOptions) (ActionResult, error) {
	if err := c.guard(ctx); err != nil {
		return ActionResult{}, err
	}
	data := callData("ccipSend(uint64,(bytes,bytes,(address,uint256)[],address,bytes))", wordUint(uint64(d.RemoteSelector)), c.sendOptions(d, options, core.Version20))
	receipt, err := c.transact(ctx, &d.Router, data)
	if err != nil {
		return ActionResult{}, err
	}
	return sendResult(receipt, core.Version20)
}

// Send16 sends one 1.6 message directly through the OnRamp's configured
// development-node account. The Router's 2.0 route never changes.
func (c *Client) Send16(ctx context.Context, d Deployment, options SendOptions) (ActionResult, error) {
	if err := c.guard(ctx); err != nil {
		return ActionResult{}, err
	}
	data := callData("forwardFromRouter(uint64,address,(bytes,bytes,(address,uint256)[],address,bytes))", wordUint(uint64(d.RemoteSelector)), wordAddress(c.account()), c.sendOptions(d, options, core.Version16))
	receipt, sendErr := c.transact(ctx, &d.OnRamp16, data)
	if sendErr != nil {
		return ActionResult{}, sendErr
	}
	return sendResult(receipt, core.Version16)
}

func sendResult(receipt Receipt, version core.MessageVersion) (ActionResult, error) {
	for _, log := range receipt.Logs {
		event, err := ccip.Decode(log)
		if err != nil {
			continue
		}
		send, ok := event.(ccip.Send)
		if !ok || send.Version != version {
			continue
		}
		result := ActionResult{TransactionHash: receipt.TransactionHash, BlockNumber: receipt.BlockNumber, BlockHash: receipt.BlockHash, LogIndex: log.LogIndex, MessageID: send.MessageID, SequenceNumber: send.SequenceNumber, Emitter: log.Address}
		if version == core.Version20 {
			encoded, err := eventDynamicBytes(log.Data, 2)
			if err != nil {
				return ActionResult{}, err
			}
			result.EncodedMessage = encoded
		} else {
			message, err := decodeMessage16Result(log.Data)
			if err != nil {
				return ActionResult{}, err
			}
			if message.MessageID != send.MessageID || message.SequenceNumber != send.SequenceNumber || message.Sender != send.Sender {
				return ActionResult{}, fmt.Errorf("sim: decoded 1.6 message differs from strict send event")
			}
			result.Message16 = &message
		}
		return result, nil
	}
	return ActionResult{}, fmt.Errorf("sim: send transaction %s emitted no strict %s send", receipt.TransactionHash, version)
}

func eventDynamicBytes(data []byte, word int) ([]byte, error) {
	position := word * abiWord
	if position+abiWord > len(data) {
		return nil, fmt.Errorf("sim: event dynamic offset is outside data")
	}
	offset := new(big.Int).SetBytes(data[position : position+abiWord])
	// #nosec G115 -- a slice length is non-negative and fits uint64.
	if !offset.IsUint64() || offset.Uint64() > uint64(len(data)-abiWord) {
		return nil, fmt.Errorf("sim: event dynamic offset is invalid")
	}
	// #nosec G115 -- the preceding comparison bounds the offset by len(data).
	start := int(offset.Uint64())
	length := new(big.Int).SetBytes(data[start : start+abiWord])
	// #nosec G115 -- a slice length is non-negative and fits uint64.
	if !length.IsUint64() || length.Uint64() > uint64(len(data)-start-abiWord) {
		return nil, fmt.Errorf("sim: event dynamic length is invalid")
	}
	// #nosec G115 -- the preceding comparison bounds the length by len(data).
	value := make([]byte, int(length.Uint64()))
	copy(value, data[start+abiWord:start+abiWord+len(value)])
	return value, nil
}

// LeaveUnexecuted20 creates a 2.0 send and deliberately performs no destination action.
func (c *Client) LeaveUnexecuted20(ctx context.Context, d Deployment, options SendOptions) (ActionResult, error) {
	return c.Send20(ctx, d, options)
}

// LeaveUnexecuted16 creates a 1.6 send and deliberately performs no destination action.
func (c *Client) LeaveUnexecuted16(ctx context.Context, d Deployment, options SendOptions) (ActionResult, error) {
	return c.Send16(ctx, d, options)
}

// CommitRange commits one 1.6 range on the destination chain.
func (c *Client) CommitRange(ctx context.Context, destination Deployment, send ActionResult, maxSequence uint64) (ActionResult, error) {
	if maxSequence < send.SequenceNumber {
		return ActionResult{}, fmt.Errorf("sim: commit maximum %d precedes minimum %d", maxSequence, send.SequenceNumber)
	}
	root := c.randomHash()
	onRamp := send.Emitter
	if onRamp.IsZero() {
		return ActionResult{}, fmt.Errorf("sim: send has no source OnRamp")
	}
	data := callData("commitRoot(uint64,bytes,uint64,uint64,bytes32,bool)",
		wordUint(uint64(destination.RemoteSelector)), dynamicBytes(addressWord(onRamp)),
		wordUint(send.SequenceNumber), wordUint(maxSequence), wordHash(root), wordBool(true))
	receipt, err := c.transact(ctx, &destination.OffRamp16, data)
	if err != nil {
		return ActionResult{}, err
	}
	results, decodeErr := commitResults(receipt, []requestedRoot{{Source: destination.RemoteSelector, OnRamp: addressWord(onRamp), Min: send.SequenceNumber, Max: maxSequence, Root: root}})
	if decodeErr != nil {
		return ActionResult{}, decodeErr
	}
	results[0].MessageID = send.MessageID
	return results[0], nil
}

// CommitRanges commits one or more contiguous ranges.
func (c *Client) CommitRanges(ctx context.Context, destination Deployment, sends []ActionResult) ([]ActionResult, error) {
	if len(sends) == 0 {
		return nil, fmt.Errorf("sim: at least one root is required")
	}
	roots := make([]abiValue, len(sends))
	requested := make([]requestedRoot, len(sends))
	for i, send := range sends {
		if i != 0 && send.SequenceNumber != sends[i-1].SequenceNumber+1 {
			return nil, fmt.Errorf("sim: roots are not contiguous at sequence %d", send.SequenceNumber)
		}
		if send.Emitter.IsZero() {
			return nil, fmt.Errorf("sim: send %d has no source OnRamp", i)
		}
		root := c.randomHash()
		requested[i] = requestedRoot{Source: destination.RemoteSelector, OnRamp: addressWord(send.Emitter), Min: send.SequenceNumber, Max: send.SequenceNumber, Root: root}
		roots[i] = tuple(wordUint(uint64(requested[i].Source)), dynamicBytes(requested[i].OnRamp), wordUint(requested[i].Min), wordUint(requested[i].Max), wordHash(root))
	}
	prices := tuple(dynamicArray(), dynamicArray())
	data := callData("commitReport((uint64,bytes,uint64,uint64,bytes32)[],(uint64,bytes,uint64,uint64,bytes32)[],((address,uint224)[],(uint64,uint224)[]))", dynamicArray(roots...), dynamicArray(), prices)
	receipt, err := c.transact(ctx, &destination.OffRamp16, data)
	if err != nil {
		return nil, err
	}
	results, err := commitResults(receipt, requested)
	if err != nil {
		return nil, err
	}
	for i := range results {
		results[i].MessageID = sends[i].MessageID
	}
	return results, nil
}

type requestedRoot struct {
	Source   core.ChainSelector
	OnRamp   []byte
	Min, Max uint64
	Root     core.Hash
}

func commitResults(receipt Receipt, requested []requestedRoot) ([]ActionResult, error) {
	for _, log := range receipt.Logs {
		event, err := ccip.Decode(log)
		if err != nil {
			continue
		}
		report, ok := event.(ccip.CommitReport)
		if !ok {
			continue
		}
		if err := validateCommitRoots(report.Roots, requested); err != nil {
			return nil, err
		}
		results := make([]ActionResult, len(report.Roots))
		for i, root := range report.Roots {
			results[i] = ActionResult{TransactionHash: receipt.TransactionHash, BlockNumber: receipt.BlockNumber, BlockHash: receipt.BlockHash, LogIndex: log.LogIndex, SequenceNumber: root.MinSequence, Root: root.Root, RootIndex: i, Emitter: log.Address}
		}
		return results, nil
	}
	return nil, fmt.Errorf("sim: transaction %s emitted no strict commit report", receipt.TransactionHash)
}

func validateCommitRoots(roots []ccip.MerkleRoot, requested []requestedRoot) error {
	if len(roots) != len(requested) {
		return fmt.Errorf("sim: commit emitted %d roots, requested %d", len(roots), len(requested))
	}
	for i, root := range roots {
		want := requested[i]
		if root.SourceSelector != want.Source || !bytes.Equal(root.OnRamp, want.OnRamp) || root.MinSequence != want.Min || root.MaxSequence != want.Max || root.Root != want.Root || !root.Blessed {
			return fmt.Errorf("sim: emitted commit root %d differs from request", i)
		}
	}
	return nil
}

func (c *Client) randomHash() core.Hash {
	var root core.Hash
	for root.IsZero() {
		binary.BigEndian.PutUint64(root[0:8], c.random.Uint64())
		binary.BigEndian.PutUint64(root[8:16], c.random.Uint64())
		binary.BigEndian.PutUint64(root[16:24], c.random.Uint64())
		binary.BigEndian.PutUint64(root[24:32], c.random.Uint64())
	}
	return root
}

// Execute20 executes a 2.0 send with the requested receiver outcome.
func (c *Client) Execute20(ctx context.Context, destination Deployment, send ActionResult, fail bool) (ActionResult, error) {
	if err := c.setReceiverFailure(ctx, destination, fail); err != nil {
		return ActionResult{}, err
	}
	data := callData("execute(bytes,address[],bytes[],uint32)", dynamicBytes(send.EncodedMessage), dynamicArray(), dynamicArray(), wordUint(0))
	receipt, err := c.transact(ctx, &destination.OffRamp20, data)
	if err != nil {
		return ActionResult{}, err
	}
	return executionResult(receipt, send.MessageID, send.SequenceNumber, core.Version20, fail)
}

// Retry20 retries a failed 2.0 execution with a succeeding receiver.
func (c *Client) Retry20(ctx context.Context, destination Deployment, send ActionResult) (ActionResult, error) {
	return c.Execute20(ctx, destination, send, false)
}

// Execute16 executes a committed 1.6 send with the requested receiver outcome.
func (c *Client) Execute16(ctx context.Context, destination Deployment, send ActionResult, fail bool) (ActionResult, error) {
	if err := c.setReceiverFailure(ctx, destination, fail); err != nil {
		return ActionResult{}, err
	}
	reports := executionReports(destination, send)
	reportBytes := encodeTuple([]abiValue{reports})
	data := callData("execute(bytes32[2],bytes)", fixedArray(wordHash(core.Hash{}), wordHash(core.Hash{})), dynamicBytes(reportBytes))
	receipt, err := c.transact(ctx, &destination.OffRamp16, data)
	if err != nil {
		return ActionResult{}, err
	}
	return executionResult(receipt, send.MessageID, send.SequenceNumber, core.Version16, fail)
}

// Retry16 manually retries a failed 1.6 execution.
func (c *Client) Retry16(ctx context.Context, destination Deployment, send ActionResult) (ActionResult, error) {
	if err := c.setReceiverFailure(ctx, destination, false); err != nil {
		return ActionResult{}, err
	}
	override := tuple(wordUint(0), dynamicArray())
	overrides := dynamicArray(dynamicArray(override))
	data := callData("manuallyExecute((uint64,((bytes32,uint64,uint64,uint64,uint64),bytes,bytes,address,uint256,(bytes,address,uint32,bytes,uint256)[])[],bytes[][],bytes32[],uint256)[],(uint256,uint32[])[][])", executionReports(destination, send), overrides)
	receipt, err := c.transact(ctx, &destination.OffRamp16, data)
	if err != nil {
		return ActionResult{}, err
	}
	return executionResult(receipt, send.MessageID, send.SequenceNumber, core.Version16, false)
}

func executionReports(destination Deployment, send ActionResult) abiValue {
	m := send.Message16
	if m == nil {
		return dynamicArray()
	}
	header := tuple(wordHash(m.MessageID), wordUint(uint64(m.SourceSelector)), wordUint(uint64(m.DestinationSelector)), wordUint(m.SequenceNumber), wordUint(m.Nonce))
	tokens := make([]abiValue, len(m.TokenAmounts))
	for i, token := range m.TokenAmounts {
		tokens[i] = tuple(dynamicBytes(addressWord(token.SourcePoolAddress)), wordAddress(token.DestinationTokenAddress), wordUint(0), dynamicBytes(token.ExtraData), wordBig(token.Amount))
	}
	message := tuple(header, dynamicBytes(addressWord(m.Sender)), dynamicBytes(m.Data), wordAddress(m.Receiver), wordBig(m.GasLimit), dynamicArray(tokens...))
	report := tuple(wordUint(uint64(destination.RemoteSelector)), dynamicArray(message), dynamicArray(dynamicArray()), dynamicArray(), wordUint(0))
	return dynamicArray(report)
}

func decodeMessage16Result(data []byte) (Message16, error) {
	var result Message16
	base, err := abiOffset(data, 0, 0)
	if err != nil {
		return result, fmt.Errorf("sim: decode 1.6 message tuple: %w", err)
	}
	if base > len(data)-13*abiWord {
		return result, fmt.Errorf("sim: decode 1.6 message: tuple head outside event")
	}
	copy(result.MessageID[:], data[base:base+abiWord])
	if result.SourceSelector, err = abiSelector(data, base+abiWord); err != nil {
		return result, err
	}
	if result.DestinationSelector, err = abiSelector(data, base+2*abiWord); err != nil {
		return result, err
	}
	if result.SequenceNumber, err = abiUint64(data, base+3*abiWord); err != nil {
		return result, err
	}
	if result.Nonce, err = abiUint64(data, base+4*abiWord); err != nil {
		return result, err
	}
	if result.Sender, err = abiAddress(data, base+5*abiWord); err != nil {
		return result, err
	}
	if result.Data, err = abiBytes(data, base+6*abiWord, base); err != nil {
		return result, err
	}
	if result.ReceiverBytes, err = abiBytes(data, base+7*abiWord, base); err != nil {
		return result, err
	}
	if len(result.ReceiverBytes) != abiWord {
		return result, fmt.Errorf("sim: 1.6 receiver is %d bytes, want 32", len(result.ReceiverBytes))
	}
	copy(result.Receiver[:], result.ReceiverBytes[12:])
	if result.ExtraArgs, err = abiBytes(data, base+8*abiWord, base); err != nil {
		return result, err
	}
	if result.FeeToken, err = abiAddress(data, base+9*abiWord); err != nil {
		return result, err
	}
	result.FeeTokenAmount, err = abiBig(data, base+10*abiWord)
	if err != nil {
		return result, err
	}
	result.GasLimit, err = gasLimit16(result.ExtraArgs)
	if err != nil {
		return result, err
	}
	array, err := abiOffset(data, base+12*abiWord, base)
	if err != nil {
		return result, err
	}
	count, err := abiUint64(data, array)
	if err != nil {
		return result, err
	}
	if count > uint64(len(data)/abiWord) {
		return result, fmt.Errorf("sim: 1.6 token count is outside event")
	}
	// #nosec G115 -- count is bounded by len(data)/abiWord immediately above.
	result.TokenAmounts = make([]Message16Token, int(count))
	elementOffsets := array + abiWord
	for i := range result.TokenAmounts {
		element, err := abiOffset(data, elementOffsets+i*abiWord, elementOffsets)
		if err != nil {
			return result, err
		}
		token := &result.TokenAmounts[i]
		if token.SourcePoolAddress, err = abiAddress(data, element); err != nil {
			return result, err
		}
		if token.DestinationToken, err = abiBytes(data, element+abiWord, element); err != nil {
			return result, err
		}
		if len(token.DestinationToken) != len(core.Address{}) {
			return result, fmt.Errorf("sim: 1.6 destination token is %d bytes, want 20", len(token.DestinationToken))
		}
		copy(token.DestinationTokenAddress[:], token.DestinationToken)
		if token.ExtraData, err = abiBytes(data, element+2*abiWord, element); err != nil {
			return result, err
		}
		if token.Amount, err = abiBig(data, element+3*abiWord); err != nil {
			return result, err
		}
		if token.DestinationExecutionData, err = abiBytes(data, element+4*abiWord, element); err != nil {
			return result, err
		}
	}
	return result, nil
}

func abiOffset(data []byte, position, base int) (int, error) {
	value, err := abiBig(data, position)
	if err != nil || !value.IsInt64() {
		return 0, fmt.Errorf("invalid ABI offset")
	}
	offset := int(value.Int64())
	if offset < 0 || base > len(data)-offset {
		return 0, fmt.Errorf("ABI offset outside event")
	}
	return base + offset, nil
}

func abiBig(data []byte, position int) (*big.Int, error) {
	if position < 0 || position > len(data)-abiWord {
		return nil, fmt.Errorf("ABI word outside event")
	}
	return new(big.Int).SetBytes(data[position : position+abiWord]), nil
}

func abiUint64(data []byte, position int) (uint64, error) {
	value, err := abiBig(data, position)
	if err != nil || !value.IsUint64() {
		return 0, fmt.Errorf("ABI value does not fit uint64")
	}
	return value.Uint64(), nil
}

func abiSelector(data []byte, position int) (core.ChainSelector, error) {
	value, err := abiUint64(data, position)
	return core.ChainSelector(value), err
}

func abiAddress(data []byte, position int) (core.Address, error) {
	var result core.Address
	if position < 0 || position > len(data)-abiWord {
		return result, fmt.Errorf("ABI address outside event")
	}
	if !allZeroBytes(data[position : position+12]) {
		return result, fmt.Errorf("ABI address has non-zero padding")
	}
	copy(result[:], data[position+12:position+abiWord])
	return result, nil
}

func abiBytes(data []byte, position, base int) ([]byte, error) {
	start, err := abiOffset(data, position, base)
	if err != nil {
		return nil, err
	}
	if start > len(data)-abiWord {
		return nil, fmt.Errorf("ABI bytes length outside event")
	}
	length, err := abiUint64(data, start)
	// #nosec G115 -- the non-negative available slice length always fits uint64.
	if err != nil || length > uint64(len(data)-start-abiWord) {
		return nil, fmt.Errorf("ABI bytes outside event")
	}
	// #nosec G115 -- the preceding comparison bounds length by an in-memory slice length.
	return bytes.Clone(data[start+abiWord : start+abiWord+int(length)]), nil
}

func allZeroBytes(value []byte) bool {
	for _, b := range value {
		if b != 0 {
			return false
		}
	}
	return true
}

func gasLimit16(extraArgs []byte) (*big.Int, error) {
	if len(extraArgs) == 0 {
		return new(big.Int), nil
	}
	if len(extraArgs) < 4+abiWord {
		return nil, fmt.Errorf("sim: 1.6 extraArgs is too short to contain a gas limit")
	}
	return new(big.Int).SetBytes(extraArgs[4 : 4+abiWord]), nil
}

// MessageHash16 computes the destination leaf carried by the 1.6 execution
// event from the exact decoded send message.
func MessageHash16(message Message16, onRamp core.Address) core.Hash {
	metadata := hashABI(wordHash(keccak16([]byte("Any2EVMMessageHashV1"))), wordUint(uint64(message.SourceSelector)), wordUint(uint64(message.DestinationSelector)), wordHash(keccak16(addressWord(onRamp))))
	fixed := hashABI(wordHash(message.MessageID), wordAddress(message.Receiver), wordUint(message.SequenceNumber), wordBig(message.GasLimit), wordUint(message.Nonce))
	tokens := make([]abiValue, len(message.TokenAmounts))
	for i, token := range message.TokenAmounts {
		tokens[i] = tuple(dynamicBytes(addressWord(token.SourcePoolAddress)), wordAddress(token.DestinationTokenAddress), wordUint(0), dynamicBytes(token.ExtraData), wordBig(token.Amount))
	}
	return hashABI(wordHash(core.Hash{}), wordHash(metadata), wordHash(fixed), wordHash(keccak16(addressWord(message.Sender))), wordHash(keccak16(message.Data)), wordHash(keccak16(encodeTuple([]abiValue{dynamicArray(tokens...)}))))
}

func hashABI(values ...abiValue) core.Hash { return keccak16(encodeTuple(values)) }

func keccak16(value []byte) core.Hash {
	h := sha3.NewLegacyKeccak256()
	_, _ = h.Write(value)
	var result core.Hash
	h.Sum(result[:0])
	return result
}

func (c *Client) setReceiverFailure(ctx context.Context, destination Deployment, fail bool) error {
	_, err := c.transact(ctx, &destination.Receiver, callData("setShouldRevert(bool)", wordBool(fail)))
	return err
}

func executionResult(receipt Receipt, messageID core.Hash, sequence uint64, version core.MessageVersion, fail bool) (ActionResult, error) {
	wantState := uint8(2)
	if fail {
		wantState = 3
	}
	for _, log := range receipt.Logs {
		event, err := ccip.Decode(log)
		if err != nil {
			continue
		}
		execution, ok := event.(ccip.Execution)
		if !ok || execution.Version != version || execution.MessageID != messageID || execution.SequenceNumber != sequence {
			continue
		}
		if execution.State != wantState {
			return ActionResult{}, fmt.Errorf("sim: execution state %d, requested %d", execution.State, wantState)
		}
		return ActionResult{TransactionHash: receipt.TransactionHash, BlockNumber: receipt.BlockNumber, BlockHash: receipt.BlockHash, LogIndex: log.LogIndex, MessageID: execution.MessageID, SequenceNumber: execution.SequenceNumber, Emitter: log.Address, State: execution.State, ReturnData: bytes.Clone(execution.ReturnData), MessageHash: execution.MessageHash}, nil
	}
	return ActionResult{}, fmt.Errorf("sim: transaction %s emitted no matching strict protocol event", receipt.TransactionHash)
}
