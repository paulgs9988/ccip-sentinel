package testkit

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Method identifies a ChainClient operation.
type Method string

const (
	MethodChainID           Method = "ChainID"
	MethodHeaderByNumber    Method = "HeaderByNumber"
	MethodHeaderByTag       Method = "HeaderByTag"
	MethodHeadersByNumbers  Method = "HeadersByNumbers"
	MethodLogs              Method = "Logs"
	MethodTransactionByHash Method = "TransactionByHash"
	MethodCall              Method = "Call"
)

// Call records one invocation and its arguments.
type Call struct {
	Method  Method
	Number  uint64
	Tag     core.BlockTag
	Numbers []uint64
	Filter  core.LogFilter
	From    uint64
	To      uint64
	Hash    core.Hash
	Address core.Address
	Data    []byte
	At      core.BlockRef
}

type failure struct {
	err   error
	times int
}

type chainSnapshot struct {
	id            core.ChainID
	blocks        []chainBlock
	transactions  *transactionIndex
	finalized     uint64
	safe          uint64
	headerNumbers map[core.Hash]uint64
}

// Upstream is an independently controlled view of a Chain.
type Upstream struct {
	chain *Chain

	mu         sync.Mutex
	frozen     *chainSnapshot
	lag        uint64
	maxRange   uint64
	maxResults int
	disabled   map[core.BlockTag]bool
	split      *Upstream
	hook       func(Call)
	calls      []Call
	failures   map[Method][]failure
}

// ErrLogAnchorUnavailable identifies the natural case where a requested log
// anchor is beyond an upstream's visible head.
var ErrLogAnchorUnavailable = errors.New("log anchor unavailable")

var _ core.ChainClient = (*Upstream)(nil)

// Freeze preserves the current chain and tag view.
func (u *Upstream) Freeze() {
	snapshot := u.chain.frozenSnapshot()
	u.mu.Lock()
	u.frozen = &snapshot
	u.mu.Unlock()
}

// Thaw resumes serving the live chain.
func (u *Upstream) Thaw() {
	u.mu.Lock()
	u.frozen = nil
	u.mu.Unlock()
}

// Lag hides the newest blocks from the live or frozen view.
func (u *Upstream) Lag(blocks uint64) {
	u.mu.Lock()
	u.lag = blocks
	u.mu.Unlock()
}

// Fail arranges for the next times calls of method to return err.
func (u *Upstream) Fail(method Method, err error, times int) {
	if validationErr := validateFailure(method, err, times); validationErr != nil {
		u.chain.t.Errorf("testkit.Upstream.Fail: %v", validationErr)
		return
	}
	u.mu.Lock()
	u.failures[method] = append(u.failures[method], failure{err: err, times: times})
	u.mu.Unlock()
}

func validateFailure(method Method, err error, times int) error {
	if method == MethodChainID {
		return fmt.Errorf("%s cannot fail", method)
	}
	if !validMethod(method) {
		return fmt.Errorf("unknown method %q", method)
	}
	if err == nil {
		return fmt.Errorf("nil error for %s", method)
	}
	if times <= 0 {
		return fmt.Errorf("times must be positive for %s", method)
	}
	return nil
}

func validMethod(method Method) bool {
	switch method {
	case MethodChainID, MethodHeaderByNumber, MethodHeaderByTag, MethodHeadersByNumbers,
		MethodLogs, MethodTransactionByHash, MethodCall:
		return true
	default:
		return false
	}
}

// MaxRange limits inclusive log range sizes. Zero removes the limit.
func (u *Upstream) MaxRange(blocks uint64) {
	u.mu.Lock()
	u.maxRange = blocks
	u.mu.Unlock()
}

// MaxResults limits logs per response. Zero removes the limit.
func (u *Upstream) MaxResults(logs int) {
	if logs < 0 {
		u.chain.t.Errorf("testkit.Upstream.MaxResults: logs must not be negative")
		return
	}
	u.mu.Lock()
	u.maxResults = logs
	u.mu.Unlock()
}

// DisableTag makes tag unsupported.
func (u *Upstream) DisableTag(tag core.BlockTag) {
	switch tag {
	case core.TagLatest, core.TagSafe, core.TagFinalized:
	default:
		u.chain.t.Errorf("testkit.Upstream.DisableTag: unknown tag %q", tag)
		return
	}
	u.mu.Lock()
	u.disabled[tag] = true
	u.mu.Unlock()
}

// SplitReads takes log bodies from logsFrom while retaining this upstream's anchor. Nil ends the split.
func (u *Upstream) SplitReads(logsFrom *Upstream) {
	u.mu.Lock()
	u.split = logsFrom
	u.mu.Unlock()
}

// OnCall installs a callback run outside kit locks before each answer. Nil removes it.
func (u *Upstream) OnCall(fn func(Call)) {
	u.mu.Lock()
	u.hook = fn
	u.mu.Unlock()
}

// Calls returns an isolated copy of the call history.
func (u *Upstream) Calls() []Call {
	u.mu.Lock()
	defer u.mu.Unlock()
	result := make([]Call, len(u.calls))
	for i := range u.calls {
		result[i] = cloneCall(u.calls[i])
	}
	return result
}

// HeaderByHash looks up a canonical block in this upstream's current view.
// It does not count as a ChainClient call; wire adapters use it only to
// resolve an EIP-1898 block hash before invoking Call.
func (u *Upstream) HeaderByHash(hash core.Hash) (core.Header, bool) {
	u.mu.Lock()
	frozen, lag := u.frozen, u.lag
	u.mu.Unlock()
	if frozen == nil {
		return u.chain.headerByHash(hash, lag)
	}
	number, ok := frozen.headerNumbers[hash]
	if !ok {
		return core.Header{}, false
	}
	head := sliceHeight(frozen.blocks)
	if lag > head {
		head = 0
	} else {
		head -= lag
	}
	if number > head || frozen.blocks[number].header.Hash != hash {
		return core.Header{}, false
	}
	return frozen.blocks[number].header, true
}

// HeaderForLog looks up a header in the view currently selected as the source
// of log bodies. It is unrecorded like HeaderByHash.
func (u *Upstream) HeaderForLog(hash core.Hash) (core.Header, bool) {
	u.mu.Lock()
	split := u.split
	u.mu.Unlock()
	if split != nil {
		return split.HeaderByHash(hash)
	}
	return u.HeaderByHash(hash)
}

// HeaderByNumberUnrecorded looks up a canonical block without consuming a
// scripted call, invoking OnCall or adding to Calls.
func (u *Upstream) HeaderByNumberUnrecorded(number uint64) (core.Header, bool) {
	view := u.view()
	if number >= uint64(len(view.blocks)) {
		return core.Header{}, false
	}
	return view.blocks[number].header, true
}

// LogsAvailable returns the matching logs that exist in the current view,
// without requiring the requested upper bound to exist and without consuming
// a scripted call.
func (u *Upstream) LogsAvailable(filter core.LogFilter, from, to uint64) ([]core.Log, error) {
	u.mu.Lock()
	maxResults, split := u.maxResults, u.split
	u.mu.Unlock()
	view := u.view()
	if split != nil {
		view = split.view()
	}
	return u.selectLogs(view, filter, from, to, maxResults)
}

// RangeLimit returns the currently configured eth_getLogs block limit.
func (u *Upstream) RangeLimit() uint64 {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.maxRange
}

// ChainID returns the scripted chain id.
func (u *Upstream) ChainID() core.ChainID {
	call := Call{Method: MethodChainID}
	_ = u.before(call)
	return u.chain.id
}

// HeaderByNumber returns one header from this view.
func (u *Upstream) HeaderByNumber(ctx context.Context, number uint64) (core.Header, error) {
	if err := ctx.Err(); err != nil {
		return core.Header{}, u.classify(MethodHeaderByNumber, err)
	}
	call := Call{Method: MethodHeaderByNumber, Number: number}
	if err := u.before(call); err != nil {
		return core.Header{}, u.classify(MethodHeaderByNumber, err)
	}
	view := u.view()
	if number >= uint64(len(view.blocks)) {
		return core.Header{}, u.kind(MethodHeaderByNumber, core.KindNotFound, "block %d", number)
	}
	return view.blocks[number].header, nil
}

// HeaderByTag returns the block selected by tag in this view.
func (u *Upstream) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	if err := ctx.Err(); err != nil {
		return core.Header{}, u.classify(MethodHeaderByTag, err)
	}
	call := Call{Method: MethodHeaderByTag, Tag: tag}
	if err := u.before(call); err != nil {
		return core.Header{}, u.classify(MethodHeaderByTag, err)
	}
	u.mu.Lock()
	disabled := u.disabled[tag]
	u.mu.Unlock()
	if disabled {
		return core.Header{}, u.kind(MethodHeaderByTag, core.KindUnsupported, "tag %s", tag)
	}
	view := u.view()
	var number uint64
	switch tag {
	case core.TagLatest:
		number = sliceHeight(view.blocks)
	case core.TagSafe:
		number = view.safe
	case core.TagFinalized:
		number = view.finalized
	default:
		return core.Header{}, u.kind(MethodHeaderByTag, core.KindInvalidRequest, "unknown tag %q", tag)
	}
	return view.blocks[number].header, nil
}

// HeadersByNumbers returns headers in request order.
func (u *Upstream) HeadersByNumbers(ctx context.Context, numbers []uint64) ([]core.Header, error) {
	if err := ctx.Err(); err != nil {
		return nil, u.classify(MethodHeadersByNumbers, err)
	}
	call := Call{Method: MethodHeadersByNumbers, Numbers: slices.Clone(numbers)}
	if err := u.before(call); err != nil {
		return nil, u.classify(MethodHeadersByNumbers, err)
	}
	view := u.view()
	result := make([]core.Header, len(numbers))
	for i, number := range numbers {
		if number >= uint64(len(view.blocks)) {
			return nil, u.kind(MethodHeadersByNumbers, core.KindNotFound, "block %d", number)
		}
		result[i] = view.blocks[number].header
	}
	return result, nil
}

// Logs returns matching logs and this view's to-block anchor.
func (u *Upstream) Logs(ctx context.Context, filter core.LogFilter, from, to uint64) ([]core.Log, core.Header, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Header{}, u.classify(MethodLogs, err)
	}
	call := Call{Method: MethodLogs, Filter: filter, From: from, To: to}
	if err := u.before(call); err != nil {
		return nil, core.Header{}, u.classify(MethodLogs, err)
	}
	if from > to {
		return nil, core.Header{}, u.kind(MethodLogs, core.KindInvalidRequest, "from %d exceeds to %d", from, to)
	}
	u.mu.Lock()
	maxRange, maxResults, split := u.maxRange, u.maxResults, u.split
	u.mu.Unlock()
	if maxRange > 0 && to-from+1 > maxRange {
		return nil, core.Header{}, u.kind(MethodLogs, core.KindRangeTooLarge, "range contains %d blocks", to-from+1)
	}
	anchorView := u.view()
	if to >= uint64(len(anchorView.blocks)) {
		return nil, core.Header{}, u.kind(MethodLogs, core.KindNotFound, "%w: block %d", ErrLogAnchorUnavailable, to)
	}
	logsView := anchorView
	if split != nil {
		logsView = split.view()
	}
	logs, err := u.selectLogs(logsView, filter, from, to, maxResults)
	if err != nil {
		return nil, core.Header{}, err
	}
	return logs, anchorView.blocks[to].header, nil
}

func (u *Upstream) selectLogs(view chainSnapshot, filter core.LogFilter, from, to uint64, maxResults int) ([]core.Log, error) {
	logs := logsInBlocks(view.blocks, filter, from, to)
	if maxResults > 0 && len(logs) > maxResults {
		return nil, u.kind(MethodLogs, core.KindResponseTooLarge, "response contains %d logs", len(logs))
	}
	for i := range logs {
		logs[i].BlockTime = core.Header{}.Time
	}
	return logs, nil
}

// TransactionByHash returns a transaction only if it belongs to this view.
func (u *Upstream) TransactionByHash(ctx context.Context, hash core.Hash) (core.Transaction, error) {
	if err := ctx.Err(); err != nil {
		return core.Transaction{}, u.classify(MethodTransactionByHash, err)
	}
	call := Call{Method: MethodTransactionByHash, Hash: hash}
	if err := u.before(call); err != nil {
		return core.Transaction{}, u.classify(MethodTransactionByHash, err)
	}
	view := u.view()
	tx, ok := view.transactions.find(hash, view.blocks)
	if ok {
		return cloneTransaction(tx), nil
	}
	return core.Transaction{}, u.kind(MethodTransactionByHash, core.KindNotFound, "transaction %s", hash)
}

// Call invokes a registered contract handler, or returns empty data when absent.
func (u *Upstream) Call(ctx context.Context, to core.Address, data []byte, at core.BlockRef) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, u.classify(MethodCall, err)
	}
	call := Call{Method: MethodCall, Address: to, Data: slices.Clone(data), At: at}
	if err := u.before(call); err != nil {
		return nil, u.classify(MethodCall, err)
	}
	view := u.view()
	if at.Number >= uint64(len(view.blocks)) || view.blocks[at.Number].header.Hash != at.Hash {
		return nil, u.kind(MethodCall, core.KindNotFound, "block %s", at)
	}
	u.chain.mu.RLock()
	handler := u.chain.handlers[to]
	u.chain.mu.RUnlock()
	if handler == nil {
		return []byte{}, nil
	}
	result, err := handler(ctx, slices.Clone(data), at)
	if err != nil {
		return nil, u.classify(MethodCall, err)
	}
	return slices.Clone(result), nil
}

func (u *Upstream) before(call Call) error {
	u.mu.Lock()
	u.calls = append(u.calls, cloneCall(call))
	hook := u.hook
	var err error
	queue := u.failures[call.Method]
	if len(queue) > 0 {
		err = queue[0].err
		queue[0].times--
		if queue[0].times == 0 {
			queue = queue[1:]
		}
		u.failures[call.Method] = queue
	}
	u.mu.Unlock()
	if hook != nil {
		hook(cloneCall(call))
	}
	return err
}

func (u *Upstream) view() chainSnapshot {
	u.mu.Lock()
	frozen, lag := u.frozen, u.lag
	u.mu.Unlock()
	var result chainSnapshot
	if frozen != nil {
		result = *frozen
	} else {
		result = u.chain.snapshot()
	}
	head := sliceHeight(result.blocks)
	if lag > head {
		head = 0
	} else {
		head -= lag
	}
	result.blocks = result.blocks[:head+1]
	result.safe = subtractFloor(result.safe, lag)
	result.finalized = subtractFloor(result.finalized, lag)
	return result
}

func subtractFloor(value, amount uint64) uint64 {
	if amount > value {
		return 0
	}
	return value - amount
}

func (u *Upstream) kind(method Method, kind core.ErrorKind, format string, args ...any) *core.Error {
	return &core.Error{Kind: kind, Op: string(method), ChainID: u.chain.id, Err: fmt.Errorf(format, args...)}
}

func (u *Upstream) classify(method Method, err error) *core.Error {
	var existing *core.Error
	if errors.As(err, &existing) {
		result := *existing
		result.Op = string(method)
		result.ChainID = u.chain.id
		return &result
	}
	return &core.Error{Kind: core.KindOf(err), Op: string(method), ChainID: u.chain.id, Err: err}
}

func cloneCall(call Call) Call {
	call.Numbers = slices.Clone(call.Numbers)
	call.Filter.Addresses = slices.Clone(call.Filter.Addresses)
	call.Filter.Topic0 = slices.Clone(call.Filter.Topic0)
	call.Data = slices.Clone(call.Data)
	return call
}
