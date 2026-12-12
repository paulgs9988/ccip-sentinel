package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const receiptWaitTimeout = 30 * time.Second

// Receipt is the mined result returned by every simulator write.
type Receipt struct {
	TransactionHash core.Hash
	BlockNumber     uint64
	BlockHash       core.Hash
	ContractAddress core.Address
	Status          uint64
	Logs            []core.Log
}

type rpcReceipt struct {
	TransactionHash string   `json:"transactionHash"`
	BlockNumber     string   `json:"blockNumber"`
	BlockHash       string   `json:"blockHash"`
	ContractAddress *string  `json:"contractAddress"`
	Status          string   `json:"status"`
	Logs            []rpcLog `json:"logs"`
}

type rpcLog struct {
	Address          string   `json:"address"`
	Topics           []string `json:"topics"`
	Data             string   `json:"data"`
	BlockNumber      string   `json:"blockNumber"`
	BlockHash        string   `json:"blockHash"`
	TransactionHash  string   `json:"transactionHash"`
	TransactionIndex string   `json:"transactionIndex"`
	LogIndex         string   `json:"logIndex"`
}

func (c *Client) waitReceipt(ctx context.Context, hash string) (Receipt, error) {
	deadline := c.clock.NewTimer(receiptWaitTimeout)
	defer deadline.Stop()
	for {
		var raw json.RawMessage
		if err := c.rpc(ctx, "eth_getTransactionReceipt", []any{hash}, &raw); err != nil {
			return Receipt{}, err
		}
		if string(raw) != "null" {
			var receipt rpcReceipt
			if err := json.Unmarshal(raw, &receipt); err != nil {
				return Receipt{}, fmt.Errorf("sim: decode transaction receipt: %w", err)
			}
			result, err := convertReceipt(c.currentChainID(), receipt)
			if err != nil {
				return Receipt{}, err
			}
			return result, nil
		}
		poll := c.clock.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			poll.Stop()
			return Receipt{}, fmt.Errorf("sim: wait for transaction %s: %w", hash, ctx.Err())
		case <-deadline.C():
			poll.Stop()
			return Receipt{}, fmt.Errorf("sim: wait for transaction %s exceeded %s", hash, receiptWaitTimeout)
		case <-poll.C():
		}
	}
}

func convertReceipt(chainID uint64, receipt rpcReceipt) (Receipt, error) {
	txHash, err := core.ParseHash(receipt.TransactionHash)
	if err != nil {
		return Receipt{}, err
	}
	blockNumber, err := parseQuantity(receipt.BlockNumber)
	if err != nil {
		return Receipt{}, err
	}
	blockHash, err := core.ParseHash(receipt.BlockHash)
	if err != nil {
		return Receipt{}, err
	}
	status, err := parseQuantity(receipt.Status)
	if err != nil {
		return Receipt{}, err
	}
	result := Receipt{TransactionHash: txHash, BlockNumber: blockNumber, BlockHash: blockHash, Status: status}
	if receipt.ContractAddress != nil {
		result.ContractAddress, err = core.ParseAddress(*receipt.ContractAddress)
		if err != nil {
			return Receipt{}, err
		}
	}
	for _, log := range receipt.Logs {
		converted, err := convertLog(chainID, log)
		if err != nil {
			return Receipt{}, err
		}
		result.Logs = append(result.Logs, converted)
	}
	return result, nil
}

func convertLog(chainID uint64, log rpcLog) (core.Log, error) {
	address, err := core.ParseAddress(log.Address)
	if err != nil {
		return core.Log{}, err
	}
	blockNumber, err := parseQuantity(log.BlockNumber)
	if err != nil {
		return core.Log{}, err
	}
	blockHash, err := core.ParseHash(log.BlockHash)
	if err != nil {
		return core.Log{}, err
	}
	txHash, err := core.ParseHash(log.TransactionHash)
	if err != nil {
		return core.Log{}, err
	}
	txIndex, err := parseQuantity(log.TransactionIndex)
	if err != nil {
		return core.Log{}, err
	}
	logIndex, err := parseQuantity(log.LogIndex)
	if err != nil {
		return core.Log{}, err
	}
	if txIndex > math.MaxUint32 || logIndex > math.MaxUint32 {
		return core.Log{}, fmt.Errorf("sim: transaction or log index exceeds uint32")
	}
	data, err := decodeHex(log.Data)
	if err != nil {
		return core.Log{}, err
	}
	// #nosec G115 -- both indexes are bounded above.
	result := core.Log{ChainID: core.ChainID(chainID), BlockNumber: blockNumber, BlockHash: blockHash, TxHash: txHash, TxIndex: uint32(txIndex), LogIndex: uint32(logIndex), Address: address, Data: data}
	for _, topic := range log.Topics {
		parsed, err := core.ParseHash(topic)
		if err != nil {
			return core.Log{}, err
		}
		result.Topics = append(result.Topics, parsed)
	}
	return result, nil
}

// MineBlocks mines count empty blocks.
func (c *Client) MineBlocks(ctx context.Context, count uint64) error {
	if err := c.guard(ctx); err != nil {
		return err
	}
	return c.rpc(ctx, "anvil_mine", []any{quantity(count)}, nil)
}

// MoveTime advances the node clock and mines a block at the new time.
func (c *Client) MoveTime(ctx context.Context, delta time.Duration) error {
	if delta < 0 || delta%time.Second != 0 {
		return errors.New("sim: time movement must be a non-negative whole number of seconds")
	}
	if err := c.guard(ctx); err != nil {
		return err
	}
	if err := c.rpc(ctx, "anvil_increaseTime", []any{uint64(delta / time.Second)}, nil); err != nil {
		return err
	}
	if err := c.guard(ctx); err != nil {
		return err
	}
	return c.rpc(ctx, "evm_mine", []any{}, nil)
}

type rpcBlock struct {
	Number    string `json:"number"`
	Hash      string `json:"hash"`
	Timestamp string `json:"timestamp"`
}

// Logs returns logs in an inclusive block range for the supplied addresses.
func (c *Client) Logs(ctx context.Context, from, to uint64, addresses []core.Address) ([]core.Log, error) {
	encodedAddresses := make([]string, len(addresses))
	for i, address := range addresses {
		encodedAddresses[i] = address.Hex()
	}
	filter := map[string]any{"fromBlock": quantity(from), "toBlock": quantity(to), "address": encodedAddresses}
	var raw []rpcLog
	if err := c.rpc(ctx, "eth_getLogs", []any{filter}, &raw); err != nil {
		return nil, err
	}
	chainID, err := c.readChainID(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]core.Log, len(raw))
	for i, log := range raw {
		converted, err := convertLog(chainID, log)
		if err != nil {
			return nil, err
		}
		result[i] = converted
	}
	return result, nil
}

// LogsByBlockHash returns logs selected by one canonical block hash.
func (c *Client) LogsByBlockHash(ctx context.Context, hash core.Hash, addresses []core.Address) ([]core.Log, error) {
	encodedAddresses := make([]string, len(addresses))
	for i, address := range addresses {
		encodedAddresses[i] = address.Hex()
	}
	filter := map[string]any{"blockHash": hash.Hex(), "address": encodedAddresses}
	var raw []rpcLog
	if err := c.rpc(ctx, "eth_getLogs", []any{filter}, &raw); err != nil {
		return nil, err
	}
	chainID, err := c.readChainID(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]core.Log, len(raw))
	for i, log := range raw {
		result[i], err = convertLog(chainID, log)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (c *Client) readChainID(ctx context.Context) (uint64, error) {
	var encoded string
	if err := c.rpc(ctx, "eth_chainId", []any{}, &encoded); err != nil {
		return 0, err
	}
	chainID, err := parseQuantity(encoded)
	if err != nil {
		return 0, fmt.Errorf("sim: eth_chainId: %w", err)
	}
	return chainID, nil
}

// HasBlockHash reports whether the node still knows a block by hash.
func (c *Client) HasBlockHash(ctx context.Context, hash core.Hash) (bool, error) {
	var block json.RawMessage
	if err := c.rpc(ctx, "eth_getBlockByHash", []any{hash.Hex(), false}, &block); err != nil {
		return false, err
	}
	return string(block) != "null", nil
}

// Block returns a block reference for a tag or quantity.
func (c *Client) Block(ctx context.Context, tag string) (core.BlockRef, error) {
	var block *rpcBlock
	if err := c.rpc(ctx, "eth_getBlockByNumber", []any{tag, false}, &block); err != nil {
		return core.BlockRef{}, err
	}
	if block == nil {
		return core.BlockRef{}, fmt.Errorf("sim: block %s not found", tag)
	}
	number, err := parseQuantity(block.Number)
	if err != nil {
		return core.BlockRef{}, err
	}
	hash, err := core.ParseHash(block.Hash)
	if err != nil {
		return core.BlockRef{}, err
	}
	return core.BlockRef{Number: number, Hash: hash}, nil
}

// BlockTimestamp returns the timestamp of a block tag or quantity.
func (c *Client) BlockTimestamp(ctx context.Context, tag string) (uint64, error) {
	var block *rpcBlock
	if err := c.rpc(ctx, "eth_getBlockByNumber", []any{tag, false}, &block); err != nil {
		return 0, err
	}
	if block == nil {
		return 0, fmt.Errorf("sim: block %s not found", tag)
	}
	return parseQuantity(block.Timestamp)
}

// AdvanceFinalizedTo mines until the node's finalized tag is exactly target.
func (c *Client) AdvanceFinalizedTo(ctx context.Context, target uint64) (core.BlockRef, error) {
	current, err := c.Block(ctx, "finalized")
	if err != nil {
		return core.BlockRef{}, err
	}
	if target < current.Number {
		return core.BlockRef{}, fmt.Errorf("sim: finalized block is already %d, cannot move it back to %d", current.Number, target)
	}
	for current.Number < target {
		if err := c.MineBlocks(ctx, 1); err != nil {
			return core.BlockRef{}, err
		}
		current, err = c.Block(ctx, "finalized")
		if err != nil {
			return core.BlockRef{}, err
		}
	}
	return current, nil
}

// Replay places a transaction from the removed fork in a replacement block.
// BlockIndex is zero for the oldest replaced block and depth-1 for the newest.
type Replay struct {
	TransactionHash core.Hash
	BlockIndex      uint64
}

// Reorganize replaces the newest depth blocks and optionally includes selected
// removed transactions. It refuses a replacement that reaches finality.
func (c *Client) Reorganize(ctx context.Context, depth uint64, replay []Replay) error {
	if depth == 0 {
		return errors.New("sim: reorganization depth must be positive")
	}
	head, err := c.Block(ctx, "latest")
	if err != nil {
		return err
	}
	finalized, err := c.Block(ctx, "finalized")
	if err != nil {
		return err
	}
	if depth > head.Number || head.Number-depth < finalized.Number {
		return fmt.Errorf("sim: reorganization from block %d would go below finalized block %d", head.Number-depth+1, finalized.Number)
	}
	pairs := make([]any, 0, len(replay))
	for _, selected := range replay {
		if selected.BlockIndex >= depth {
			return fmt.Errorf("sim: replay block index %d is outside depth %d", selected.BlockIndex, depth)
		}
		var raw string
		if err := c.rpc(ctx, "eth_getRawTransactionByHash", []any{selected.TransactionHash.Hex()}, &raw); err != nil {
			return err
		}
		if raw == "" {
			return fmt.Errorf("sim: transaction %s has no raw encoding", selected.TransactionHash)
		}
		pairs = append(pairs, []any{raw, selected.BlockIndex})
	}
	if err := c.guard(ctx); err != nil {
		return err
	}
	return c.rpc(ctx, "anvil_reorg", []any{depth, pairs}, nil)
}
