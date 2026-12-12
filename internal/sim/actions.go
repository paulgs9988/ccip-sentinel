package sim

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/big"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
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
		wordAddress(c.from),
		dynamicBytes(extra),
	)
}

// Send20 sends one 2.0 message through the Router.
func (c *Client) Send20(ctx context.Context, d Deployment, options SendOptions) (ActionResult, error) {
	data := callData("ccipSend(uint64,(bytes,bytes,(address,uint256)[],address,bytes))", wordUint(uint64(d.RemoteSelector)), c.sendOptions(d, options, core.Version20))
	receipt, err := c.transact(ctx, &d.Router, data)
	if err != nil {
		return ActionResult{}, err
	}
	return sendResult(receipt, core.Version20)
}

// Send16 sends one 1.6 message, restoring the Router's ordinary 2.0 route
// after the send so discovery sees its stable deployment configuration.
func (c *Client) Send16(ctx context.Context, d Deployment, options SendOptions) (ActionResult, error) {
	select16 := callData("setOnRamp(uint64,address)", wordUint(uint64(d.RemoteSelector)), wordAddress(d.OnRamp16))
	if _, err := c.transact(ctx, &d.Router, select16); err != nil {
		return ActionResult{}, fmt.Errorf("sim: select 1.6 OnRamp: %w", err)
	}
	data := callData("ccipSend(uint64,(bytes,bytes,(address,uint256)[],address,bytes))", wordUint(uint64(d.RemoteSelector)), c.sendOptions(d, options, core.Version16))
	receipt, sendErr := c.transact(ctx, &d.Router, data)
	restore := callData("setOnRamp(uint64,address)", wordUint(uint64(d.RemoteSelector)), wordAddress(d.OnRamp20))
	_, restoreErr := c.transact(ctx, &d.Router, restore)
	if sendErr != nil {
		return ActionResult{}, sendErr
	}
	if restoreErr != nil {
		return ActionResult{}, fmt.Errorf("sim: restore 2.0 OnRamp: %w", restoreErr)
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
		result := ActionResult{TransactionHash: receipt.TransactionHash, BlockNumber: receipt.BlockNumber, BlockHash: receipt.BlockHash, LogIndex: log.LogIndex, MessageID: send.MessageID, SequenceNumber: send.SequenceNumber}
		if version == core.Version20 {
			encoded, err := eventDynamicBytes(log.Data, 2)
			if err != nil {
				return ActionResult{}, err
			}
			result.EncodedMessage = encoded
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
	data := callData("commitRoot(uint64,bytes,uint64,uint64,bytes32,bool)",
		wordUint(uint64(destination.RemoteSelector)), dynamicBytes(addressWord(destination.OnRamp16)),
		wordUint(send.SequenceNumber), wordUint(maxSequence), wordHash(root), wordBool(true))
	receipt, err := c.transact(ctx, &destination.OffRamp16, data)
	if err != nil {
		return ActionResult{}, err
	}
	result, decodeErr := protocolResult(receipt, send.MessageID, send.SequenceNumber, core.Version16, true)
	result.Root = root
	return result, decodeErr
}

// CommitRanges commits one or more contiguous ranges.
func (c *Client) CommitRanges(ctx context.Context, destination Deployment, sends []ActionResult) ([]ActionResult, error) {
	if len(sends) == 0 {
		return nil, fmt.Errorf("sim: at least one root is required")
	}
	roots := make([]abiValue, len(sends))
	rootHashes := make([]core.Hash, len(sends))
	for i, send := range sends {
		if i != 0 && send.SequenceNumber != sends[i-1].SequenceNumber+1 {
			return nil, fmt.Errorf("sim: roots are not contiguous at sequence %d", send.SequenceNumber)
		}
		rootHashes[i] = c.randomHash()
		roots[i] = tuple(wordUint(uint64(destination.RemoteSelector)), dynamicBytes(addressWord(destination.OnRamp16)), wordUint(send.SequenceNumber), wordUint(send.SequenceNumber), wordHash(rootHashes[i]))
	}
	prices := tuple(dynamicArray(), dynamicArray())
	data := callData("commitReport((uint64,bytes,uint64,uint64,bytes32)[],(uint64,bytes,uint64,uint64,bytes32)[],((address,uint224)[],(uint64,uint224)[]))", dynamicArray(roots...), dynamicArray(), prices)
	receipt, err := c.transact(ctx, &destination.OffRamp16, data)
	if err != nil {
		return nil, err
	}
	base, err := protocolResult(receipt, sends[0].MessageID, sends[0].SequenceNumber, core.Version16, true)
	if err != nil {
		return nil, err
	}
	results := make([]ActionResult, len(sends))
	for i, send := range sends {
		results[i] = base
		results[i].MessageID = send.MessageID
		results[i].SequenceNumber = send.SequenceNumber
		results[i].Root = rootHashes[i]
	}
	return results, nil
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
	return protocolResult(receipt, send.MessageID, send.SequenceNumber, core.Version20, false)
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
	return protocolResult(receipt, send.MessageID, send.SequenceNumber, core.Version16, false)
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
	return protocolResult(receipt, send.MessageID, send.SequenceNumber, core.Version16, false)
}

func executionReports(destination Deployment, send ActionResult) abiValue {
	header := tuple(wordHash(send.MessageID), wordUint(uint64(destination.RemoteSelector)), wordUint(uint64(destination.ChainSelector)), wordUint(send.SequenceNumber), wordUint(0))
	message := tuple(header, dynamicBytes(addressWord(destination.Router)), dynamicBytes([]byte{1, 2, 3}), wordAddress(destination.Receiver), wordUint(0), dynamicArray())
	report := tuple(wordUint(uint64(destination.RemoteSelector)), dynamicArray(message), dynamicArray(dynamicArray()), dynamicArray(), wordUint(0))
	return dynamicArray(report)
}

func (c *Client) setReceiverFailure(ctx context.Context, destination Deployment, fail bool) error {
	_, err := c.transact(ctx, &destination.Receiver, callData("setShouldRevert(bool)", wordBool(fail)))
	return err
}

func protocolResult(receipt Receipt, messageID core.Hash, sequence uint64, version core.MessageVersion, commit bool) (ActionResult, error) {
	for _, log := range receipt.Logs {
		event, err := ccip.Decode(log)
		if err != nil {
			continue
		}
		if commit {
			if _, ok := event.(ccip.CommitReport); !ok {
				continue
			}
		} else {
			execution, ok := event.(ccip.Execution)
			if !ok || execution.Version != version || execution.MessageID != messageID || execution.SequenceNumber != sequence {
				continue
			}
		}
		return ActionResult{TransactionHash: receipt.TransactionHash, BlockNumber: receipt.BlockNumber, BlockHash: receipt.BlockHash, LogIndex: log.LogIndex, MessageID: messageID, SequenceNumber: sequence}, nil
	}
	return ActionResult{}, fmt.Errorf("sim: transaction %s emitted no matching strict protocol event", receipt.TransactionHash)
}
