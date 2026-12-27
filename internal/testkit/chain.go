package testkit

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// LogSpec describes one log and its transaction. Logs in one block with the
// same non-empty Tx share a transaction.
type LogSpec struct {
	Address core.Address
	Topics  []core.Hash
	Data    []byte
	Tx      string
	From    core.Address
	To      *core.Address
	Input   []byte
}

// CallHandler serves an in-memory read-only contract call.
type CallHandler func(context.Context, []byte, core.BlockRef) ([]byte, error)

// ChainOption configures a scripted chain.
type ChainOption func(*chainConfig)

// WithGenesisTime sets block zero's timestamp.
func WithGenesisTime(t time.Time) ChainOption { return func(c *chainConfig) { c.genesis = t } }

// WithBlockTime sets the interval between block timestamps.
func WithBlockTime(d time.Duration) ChainOption { return func(c *chainConfig) { c.blockTime = d } }

// WithSeed sets deterministic string or integer seed material.
func WithSeed(seed any) ChainOption {
	return func(c *chainConfig) {
		c.seed, c.seedErr = encodeSeed(seed)
	}
}

func encodeSeed(seed any) ([]byte, error) {
	switch seed.(type) {
	case string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return []byte(fmt.Sprintf("%T:%v", seed, seed)), nil
	default:
		return nil, fmt.Errorf("seed type %T is not a string or integer", seed)
	}
}

type chainConfig struct {
	genesis   time.Time
	blockTime time.Duration
	seed      []byte
	seedErr   error
}

// Chain is a concurrent-safe scripted EVM chain. Mine, MineBlock, Reorg,
// ReorgFinalized, SetFinalized, SetSafe and FinalizeBehind may be called from
// an Upstream.OnCall callback; invalid arguments report a test error and return
// without terminating the calling goroutine.
type Chain struct {
	t testing.TB

	mu             sync.RWMutex
	id             core.ChainID
	genesis        time.Time
	blockTime      time.Duration
	seed           []byte
	fork           uint64
	blocks         []chainBlock
	transactions   *transactionIndex
	finalized      uint64
	safe           uint64
	finalizeBehind *uint64
	handlers       map[core.Address]CallHandler
	headerNumbers  map[core.Hash]uint64
}

type chainBlock struct {
	header       core.Header
	logs         []core.Log
	transactions []core.Transaction
}

// ForkSnapshot is an opaque copy of one canonical branch. It is intended for
// tests that need a chain to return to an earlier branch byte-for-byte.
type ForkSnapshot struct {
	chain  *Chain
	blocks []chainBlock
	final  uint64
	safe   uint64
}

type transactionIndex struct {
	mu            sync.RWMutex
	byHash        map[core.Hash][]core.Transaction
	appends       uint64
	rebuildCopies uint64
}

// NewChain creates a chain containing block zero.
func NewChain(t testing.TB, id core.ChainID, opts ...ChainOption) *Chain {
	t.Helper()
	config := chainConfig{
		genesis:   time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		blockTime: 12 * time.Second,
		seed:      []byte("string:testkit"),
	}
	for _, opt := range opts {
		opt(&config)
	}
	if config.seedErr != nil {
		t.Fatalf("testkit.NewChain: %v", config.seedErr)
	}
	if config.blockTime <= 0 {
		t.Fatalf("testkit.NewChain: block time must be positive")
	}
	c := &Chain{
		t: t, id: id, genesis: config.genesis.UTC().Truncate(time.Second),
		blockTime: config.blockTime, seed: slices.Clone(config.seed),
		transactions: newTransactionIndex(nil), handlers: make(map[core.Address]CallHandler),
		headerNumbers: make(map[core.Hash]uint64),
	}
	c.blocks = append(c.blocks, c.makeBlock(0, core.Hash{}, nil))
	c.headerNumbers[c.blocks[0].header.Hash] = 0
	return c
}

// Mine appends n empty blocks.
func (c *Chain) Mine(n int) []core.Header {
	if n < 0 {
		c.t.Errorf("testkit.Chain.Mine: negative block count %d", n)
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make([]core.Header, 0, n)
	for range n {
		block, _ := c.appendBlockLocked(nil)
		result = append(result, block.header)
	}
	return result
}

// MineBlock appends one block containing logs.
func (c *Chain) MineBlock(specs ...LogSpec) (core.Header, []core.Log) {
	c.mu.Lock()
	defer c.mu.Unlock()
	block, ok := c.appendBlockLocked(specs)
	if !ok {
		return core.Header{}, nil
	}
	return block.header, cloneLogs(block.logs)
}

// Reorg replaces unfinalized tip blocks.
func (c *Chain) Reorg(depth int, blocks ...[]LogSpec) []core.Header {
	return c.reorg(depth, false, blocks...)
}

// ReorgFinalized deliberately permits replacing a finalized block.
func (c *Chain) ReorgFinalized(depth int, blocks ...[]LogSpec) []core.Header {
	return c.reorg(depth, true, blocks...)
}

// SnapshotFork copies the current canonical branch for a later RestoreFork.
func (c *Chain) SnapshotFork() *ForkSnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return &ForkSnapshot{chain: c, blocks: cloneBlocks(c.blocks), final: c.finalized, safe: c.safe}
}

// RestoreFork makes a previously captured branch canonical again. It refuses
// to replace a block at or below the chain's current finalized height; callers
// that need that fault must use ReorgFinalized explicitly. Current finalized
// and safe tags are retained when the blocks they name are in the common
// prefix, so restoring an ordinary fork never moves unchanged finality back.
func (c *Chain) RestoreFork(snapshot *ForkSnapshot) []core.Header {
	c.mu.Lock()
	defer c.mu.Unlock()
	if snapshot == nil || snapshot.chain != c || len(snapshot.blocks) == 0 {
		c.t.Errorf("testkit.Chain.RestoreFork: snapshot does not belong to this chain")
		return nil
	}
	common := -1
	for i := 0; i < min(len(c.blocks), len(snapshot.blocks)); i++ {
		if c.blocks[i].header.Hash != snapshot.blocks[i].header.Hash {
			break
		}
		common = i
	}
	firstReplaced := uint64(common + 1) // #nosec G115 -- common is at least genesis for a valid snapshot.
	if common < 0 || firstReplaced <= c.finalized {
		c.t.Errorf("testkit.Chain.RestoreFork: block %d is finalized at %d", firstReplaced, c.finalized)
		return nil
	}
	finalized, safe := snapshot.final, snapshot.safe
	commonHeight := uint64(common) // #nosec G115 -- common is non-negative after the guard above.
	if c.finalized <= commonHeight {
		finalized = c.finalized
	}
	if c.safe <= commonHeight {
		safe = c.safe
	}
	if safe < finalized {
		safe = finalized
	}
	c.blocks = cloneBlocks(snapshot.blocks)
	c.finalized, c.safe = finalized, safe
	c.finalizeBehind = nil
	c.fork++
	c.rebuildTransactionsLocked()
	result := make([]core.Header, 0, len(c.blocks)-common-1)
	for i := common + 1; i < len(c.blocks); i++ {
		result = append(result, c.blocks[i].header)
		c.headerNumbers[c.blocks[i].header.Hash] = c.blocks[i].header.Number
	}
	return result
}

func (c *Chain) reorg(depth int, allowFinalized bool, replacements ...[]LogSpec) []core.Header {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := validateReorg(depth, len(c.blocks), c.finalized, allowFinalized); err != nil {
		c.t.Errorf("testkit.Chain.Reorg: %v", err)
		return nil
	}
	retained := len(c.blocks) - depth
	oldFinalized := c.finalized
	oldSafe := c.safe
	next := make([]chainBlock, retained)
	copy(next, c.blocks[:retained])
	c.blocks = next
	c.rebuildTransactionsLocked()
	c.fork++
	result := make([]core.Header, 0, len(replacements))
	for _, specs := range replacements {
		block, ok := c.appendBlockWithoutFinalityLocked(specs)
		if !ok {
			break
		}
		result = append(result, block.header)
	}
	head := sliceHeight(c.blocks)
	if allowFinalized && head < oldFinalized {
		c.finalized = head
		c.safe = head
	} else {
		c.finalized = oldFinalized
		c.safe = min(oldSafe, head)
		if c.safe < c.finalized {
			c.safe = c.finalized
		}
	}
	if !allowFinalized {
		c.followFinalizedLocked()
	}
	return result
}

func validateReorg(depth, blockCount int, finalized uint64, allowFinalized bool) error {
	if depth < 0 || depth >= blockCount {
		return fmt.Errorf("depth %d exceeds head %d", depth, blockCount-1)
	}
	if !allowFinalized && depth > 0 {
		firstReplaced := uint64(blockCount - depth) // #nosec G115 -- validated non-negative slice position.
		if firstReplaced <= finalized {
			return fmt.Errorf("block %d is finalized at %d; use ReorgFinalized", firstReplaced, finalized)
		}
	}
	return nil
}

// SetFinalized points the finalized tag at number and raises safe with it.
func (c *Chain) SetFinalized(number uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.requireHeightLocked("SetFinalized", number) {
		return
	}
	c.finalized = number
	if c.safe < number {
		c.safe = number
	}
	c.finalizeBehind = nil
}

// SetSafe points the safe tag at number.
func (c *Chain) SetSafe(number uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.requireHeightLocked("SetSafe", number) {
		return
	}
	if number < c.finalized {
		c.t.Errorf("testkit.Chain.SetSafe: block %d is below finalized block %d", number, c.finalized)
		return
	}
	c.safe = number
}

// FinalizeBehind makes finalized follow head at depth without moving backwards.
func (c *Chain) FinalizeBehind(depth uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.finalizeBehind = new(uint64)
	*c.finalizeBehind = depth
	c.followFinalizedLocked()
}

// Head returns the canonical tip.
func (c *Chain) Head() core.Header {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.blocks[len(c.blocks)-1].header
}

// HeaderAt returns the canonical header at number.
func (c *Chain) HeaderAt(number uint64) (core.Header, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if number >= uint64(len(c.blocks)) {
		return core.Header{}, false
	}
	return c.blocks[number].header, true
}

// CanonicalLogs returns matching canonical logs in position order.
func (c *Chain) CanonicalLogs(filter core.LogFilter, from, to uint64) []core.Log {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return logsInBlocks(c.blocks, filter, from, to)
}

// HandleCall registers a contract call handler.
func (c *Chain) HandleCall(address core.Address, handler CallHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if handler == nil {
		delete(c.handlers, address)
		return
	}
	c.handlers[address] = handler
}

// Client returns a new independently configurable upstream view.
func (c *Chain) Client() *Upstream {
	return &Upstream{chain: c, disabled: make(map[core.BlockTag]bool), failures: make(map[Method][]failure)}
}

func (c *Chain) appendBlockLocked(specs []LogSpec) (chainBlock, bool) {
	block, ok := c.appendBlockWithoutFinalityLocked(specs)
	if !ok {
		return chainBlock{}, false
	}
	c.followFinalizedLocked()
	return block, true
}

func (c *Chain) appendBlockWithoutFinalityLocked(specs []LogSpec) (chainBlock, bool) {
	if !c.validateTransactionLabelsLocked(specs) {
		return chainBlock{}, false
	}
	number := uint64(len(c.blocks))
	parent := c.blocks[len(c.blocks)-1].header.Hash
	block := c.makeBlock(number, parent, specs)
	c.blocks = append(c.blocks, block)
	c.headerNumbers[block.header.Hash] = number
	c.transactions.add(block.transactions)
	return block, true
}

func (c *Chain) validateTransactionLabelsLocked(specs []LogSpec) bool {
	seen := make(map[string]bool)
	for index, spec := range specs {
		if spec.Tx == "" || seen[spec.Tx] {
			continue
		}
		seen[spec.Tx] = true
		hash := c.transactionHash(uint64(len(c.blocks)), uint32(index), spec) // #nosec G115 -- an in-memory slice is bounded by max int.
		if _, exists := c.transactions.find(hash, c.blocks); exists {
			c.t.Errorf("testkit.Chain.MineBlock: transaction label %q is already on the canonical chain", spec.Tx)
			return false
		}
	}
	return true
}

func (c *Chain) makeBlock(number uint64, parent core.Hash, specs []LogSpec) chainBlock {
	blockTime := c.genesis
	if number > 0 {
		blockTime = c.blocks[number-1].header.Time.Add(c.blockTime)
	}
	hash := c.blockHash(number, parent, blockTime, specs)
	block := chainBlock{header: core.Header{Number: number, Hash: hash, ParentHash: parent, Time: blockTime}, logs: make([]core.Log, len(specs))}
	labels := make(map[string]int)
	for logIndex, spec := range specs {
		transactionIndex := -1
		if spec.Tx != "" {
			transactionIndex = labels[spec.Tx]
			if _, exists := labels[spec.Tx]; !exists {
				transactionIndex = -1
			}
		}
		if transactionIndex < 0 {
			transactionIndex = len(block.transactions)
			txHash := c.transactionHash(number, uint32(logIndex), spec)
			txPosition := uint32(transactionIndex) // #nosec G115 -- bounded by the block's in-memory log slice.
			var to *core.Address
			if spec.To != nil {
				value := *spec.To
				to = &value
			}
			block.transactions = append(block.transactions, core.Transaction{
				ChainID: c.id, Hash: txHash, BlockNumber: number, BlockHash: hash, Index: txPosition,
				From: spec.From, To: to, Input: slices.Clone(spec.Input),
			})
			if spec.Tx != "" {
				labels[spec.Tx] = transactionIndex
			}
		}
		tx := block.transactions[transactionIndex]
		block.logs[logIndex] = core.Log{
			ChainID: c.id, BlockNumber: number, BlockHash: hash, BlockTime: blockTime,
			TxHash: tx.Hash, TxIndex: tx.Index, LogIndex: uint32(logIndex), Address: spec.Address,
			Topics: slices.Clone(spec.Topics), Data: slices.Clone(spec.Data),
		}
	}
	return block
}

func (c *Chain) blockHash(number uint64, parent core.Hash, blockTime time.Time, specs []LogSpec) core.Hash {
	h := sha256.New()
	writeUint64(h, uint64(c.id))
	writeBytes(h, c.seed)
	writeUint64(h, c.fork)
	writeUint64(h, number)
	writeBytes(h, parent[:])
	writeBytes(h, []byte(blockTime.Format(time.RFC3339Nano)))
	for _, spec := range specs {
		writeLogSpec(h, spec)
	}
	var out core.Hash
	copy(out[:], h.Sum(nil))
	return out
}

func (c *Chain) transactionHash(number uint64, position uint32, spec LogSpec) core.Hash {
	h := sha256.New()
	writeUint64(h, uint64(c.id))
	writeBytes(h, c.seed)
	if spec.Tx != "" {
		writeBytes(h, []byte("label"))
		writeBytes(h, []byte(spec.Tx))
	} else {
		writeBytes(h, []byte("contents"))
		writeUint64(h, number)
		writeUint64(h, uint64(position))
		writeLogSpec(h, spec)
	}
	var out core.Hash
	copy(out[:], h.Sum(nil))
	return out
}

func writeLogSpec(h interface{ Write([]byte) (int, error) }, spec LogSpec) {
	writeBytes(h, spec.Address[:])
	writeUint64(h, uint64(len(spec.Topics)))
	for _, topic := range spec.Topics {
		writeBytes(h, topic[:])
	}
	writeBytes(h, spec.Data)
	writeBytes(h, []byte(spec.Tx))
	writeBytes(h, spec.From[:])
	if spec.To == nil {
		writeUint64(h, 0)
	} else {
		writeUint64(h, 1)
		writeBytes(h, spec.To[:])
	}
	writeBytes(h, spec.Input)
}

func writeUint64(h interface{ Write([]byte) (int, error) }, value uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], value)
	_, _ = h.Write(b[:])
}

func writeBytes(h interface{ Write([]byte) (int, error) }, value []byte) {
	writeUint64(h, uint64(len(value)))
	_, _ = h.Write(value)
}

func (c *Chain) followFinalizedLocked() {
	if c.finalizeBehind == nil {
		return
	}
	head := sliceHeight(c.blocks)
	candidate := uint64(0)
	if head > *c.finalizeBehind {
		candidate = head - *c.finalizeBehind
	}
	if candidate > c.finalized {
		c.finalized = candidate
	}
	if c.safe < c.finalized {
		c.safe = c.finalized
	}
}

func (c *Chain) requireHeightLocked(op string, number uint64) bool {
	if number < uint64(len(c.blocks)) {
		return true
	}
	c.t.Errorf("testkit.Chain.%s: block %d above head %d", op, number, len(c.blocks)-1)
	return false
}

func (c *Chain) rebuildTransactionsLocked() {
	c.transactions = newTransactionIndex(c.blocks)
}

func (c *Chain) snapshot() chainSnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return chainSnapshot{id: c.id, blocks: c.blocks, transactions: c.transactions, finalized: c.finalized, safe: c.safe}
}

func (c *Chain) headerNumber(hash core.Hash) (uint64, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	number, ok := c.headerNumbers[hash]
	return number, ok
}

func (c *Chain) headerByHash(hash core.Hash, lag uint64) (core.Header, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	number, ok := c.headerNumbers[hash]
	if !ok {
		return core.Header{}, false
	}
	head := sliceHeight(c.blocks)
	if lag > head {
		head = 0
	} else {
		head -= lag
	}
	if number > head || c.blocks[number].header.Hash != hash {
		return core.Header{}, false
	}
	return c.blocks[number].header, true
}

func newTransactionIndex(blocks []chainBlock) *transactionIndex {
	index := &transactionIndex{byHash: make(map[core.Hash][]core.Transaction)}
	for _, block := range blocks {
		for _, tx := range block.transactions {
			index.byHash[tx.Hash] = append(index.byHash[tx.Hash], tx)
			index.rebuildCopies++
		}
	}
	return index
}

func (i *transactionIndex) add(transactions []core.Transaction) {
	if len(transactions) == 0 {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, tx := range transactions {
		i.byHash[tx.Hash] = append(i.byHash[tx.Hash], tx)
		i.appends++
	}
}

func (i *transactionIndex) find(hash core.Hash, blocks []chainBlock) (core.Transaction, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	inclusions := i.byHash[hash]
	for position := len(inclusions) - 1; position >= 0; position-- {
		tx := inclusions[position]
		if tx.BlockNumber < uint64(len(blocks)) && blocks[tx.BlockNumber].header.Hash == tx.BlockHash {
			return tx, true
		}
	}
	return core.Transaction{}, false
}

func (i *transactionIndex) work() (appends, rebuildCopies uint64) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.appends, i.rebuildCopies
}

func cloneTransaction(tx core.Transaction) core.Transaction {
	tx.Input = slices.Clone(tx.Input)
	if tx.To != nil {
		value := *tx.To
		tx.To = &value
	}
	return tx
}

func cloneLogs(logs []core.Log) []core.Log {
	out := make([]core.Log, len(logs))
	for i, log := range logs {
		out[i] = log
		out[i].Topics = slices.Clone(log.Topics)
		out[i].Data = slices.Clone(log.Data)
	}
	return out
}

func cloneBlocks(blocks []chainBlock) []chainBlock {
	result := make([]chainBlock, len(blocks))
	for i, block := range blocks {
		result[i].header = block.header
		result[i].logs = cloneLogs(block.logs)
		result[i].transactions = make([]core.Transaction, len(block.transactions))
		for j, transaction := range block.transactions {
			result[i].transactions[j] = cloneTransaction(transaction)
		}
	}
	return result
}

func logsInBlocks(blocks []chainBlock, filter core.LogFilter, from, to uint64) []core.Log {
	if from > to || from >= uint64(len(blocks)) {
		return nil
	}
	to = min(to, sliceHeight(blocks))
	var result []core.Log
	for number := from; number <= to; number++ {
		for _, log := range blocks[number].logs {
			if filter.Matches(log) {
				result = append(result, log)
			}
		}
	}
	return cloneLogs(result)
}

func sliceHeight[T any](items []T) uint64 {
	return uint64(len(items) - 1) // #nosec G115 -- a slice length is non-negative and bounded by max int.
}
