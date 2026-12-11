package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

var (
	errNullResult       = errors.New("null result")
	errBatchUnsupported = errors.New("batch requests are unsupported")
	errEIP1898Rejected  = errors.New("provider rejected block-hash call form")
	errSingleBlockRange = errors.New("provider reported a range limit for one block")
	errAccessRefusal    = errors.New("provider refused access to the requested method or history")
	errBlockTagRefusal  = errors.New("provider refused the requested block tag")
)

type rpcCall struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
	shape   requestShape
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error,omitempty"`
}

type callResult struct {
	result     json.RawMessage
	err        error
	duration   time.Duration
	sent       bool
	wholeBatch bool
}

type wholeBatchFailure struct {
	status     int
	rpcCode    int
	message    string
	retryAfter string
}

func (*wholeBatchFailure) Error() string { return "provider rejected batch request" }

// Endpoint is a core.ChainClient bound to one provider URL.
type Endpoint struct {
	chain       core.ChainID
	name        string
	host        string
	url         *url.URL
	headers     http.Header
	timeout     time.Duration
	maxBatch    int
	maxResponse int64
	client      *http.Client
	clock       core.Clock
	gate        RequestGate
	observer    CallObserver

	nextID         atomic.Uint64
	batchDisabled  atomic.Bool
	numberCallOnly atomic.Bool
	learnedRange   atomic.Uint64
}

var _ core.ChainClient = (*Endpoint)(nil)

// NewEndpoint constructs a client for one provider. It makes private copies
// of URL and header state so neither is exposed by Endpoint.
func NewEndpoint(chain core.ChainID, cfg ProviderConfig, client *http.Client, clock core.Clock) (*Endpoint, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	parsed, _ := url.Parse(cfg.URL)
	if client == nil {
		client = http.DefaultClient
	}
	clientCopy := *client
	clientCopy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if clock == nil {
		return nil, fmt.Errorf("rpc provider %q: clock is required", cfg.Name)
	}
	e := &Endpoint{
		chain: chain, name: cfg.Name, host: cfg.Host(), url: parsed,
		headers: cfg.Headers.Clone(), timeout: cfg.Timeout, maxBatch: cfg.MaxBatch,
		maxResponse: cfg.MaxResponseBytes, client: &clientCopy, clock: clock, gate: cfg.Gate, observer: cfg.Observer,
	}
	if e.headers == nil {
		e.headers = make(http.Header)
	}
	if cfg.MaxBatch == 1 {
		e.batchDisabled.Store(true)
	}
	e.learnedRange.Store(cfg.MaxRange)
	return e, nil
}

// ChainID returns the configured chain identity.
func (e *Endpoint) ChainID() core.ChainID { return e.chain }

// Host returns only the provider URL's scheme and authority.
func (e *Endpoint) Host() string { return e.host }

// BatchSupported reports whether this endpoint will send batch requests.
func (e *Endpoint) BatchSupported() bool { return !e.batchDisabled.Load() }

// LearnedMaxRange returns the configured or provider-reported log range cap.
// Zero means no cap is known.
func (e *Endpoint) LearnedMaxRange() uint64 { return e.learnedRange.Load() }

// SetHooks replaces the optional request gate and call observer. It must be
// called before the endpoint is used concurrently.
func (e *Endpoint) SetHooks(gate RequestGate, observer CallObserver) {
	e.gate = gate
	e.observer = observer
}

// VerifyChainID checks this provider's eth_chainId result.
func (e *Endpoint) VerifyChainID(ctx context.Context) error {
	result := e.single(ctx, "eth_chainId", []any{}, requestShape{})
	if result.err != nil {
		e.observeResult(result, "eth_chainId", result.err)
		return result.err
	}
	var value string
	if json.Unmarshal(result.result, &value) != nil {
		err := e.localError(core.KindTransient, "eth_chainId", "malformed provider response", nil)
		e.observeResult(result, "eth_chainId", err)
		return err
	}
	chain, err := decodeQuantity(value, 64)
	if err != nil {
		err = e.localError(core.KindTransient, "eth_chainId", "malformed provider response", nil)
		e.observeResult(result, "eth_chainId", err)
		return err
	}
	if core.ChainID(chain) != e.chain {
		err = e.localError(core.KindFatal, "eth_chainId", "provider chain mismatch", core.ErrChainMismatch)
		e.observeResult(result, "eth_chainId", err)
		return err
	}
	e.observeResult(result, "eth_chainId", nil)
	return nil
}

func (e *Endpoint) HeaderByNumber(ctx context.Context, number uint64) (core.Header, error) {
	return e.header(ctx, quantity(number), false, &number)
}

func (e *Endpoint) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	if tag != core.TagLatest && tag != core.TagSafe && tag != core.TagFinalized {
		return core.Header{}, e.localError(core.KindInvalidRequest, "eth_getBlockByNumber", "invalid block tag", nil)
	}
	return e.header(ctx, string(tag), true, nil)
}

func (e *Endpoint) header(ctx context.Context, block string, tag bool, expected *uint64) (core.Header, error) {
	shape := requestShape{}
	if tag {
		shape.blockTag = true
	}
	result := e.single(ctx, "eth_getBlockByNumber", []any{block, false}, shape)
	if result.err != nil {
		e.observeResult(result, "eth_getBlockByNumber", result.err)
		return core.Header{}, result.err
	}
	header, err := decodeHeader(result.result)
	if errors.Is(err, errNullResult) {
		err = e.localError(core.KindNotFound, "eth_getBlockByNumber", "block not found", nil)
	}
	if err != nil && core.KindOf(err) == core.KindUnknown {
		err = e.localError(core.KindTransient, "eth_getBlockByNumber", "malformed provider response", nil)
	}
	if err == nil && expected != nil && header.Number != *expected {
		err = e.localError(core.KindInconsistent, "eth_getBlockByNumber", "provider returned the wrong block", nil)
	}
	e.observeResult(result, "eth_getBlockByNumber", err)
	if err != nil {
		return core.Header{}, err
	}
	return header, nil
}

func (e *Endpoint) HeadersByNumbers(ctx context.Context, numbers []uint64) ([]core.Header, error) {
	if len(numbers) == 0 {
		return []core.Header{}, nil
	}
	headers := make([]core.Header, 0, len(numbers))
	for offset := 0; offset < len(numbers); {
		chunkSize := min(e.maxBatch, len(numbers)-offset)
		if !e.BatchSupported() {
			chunkSize = 1
		}
		calls := make([]rpcCall, chunkSize)
		for i := range calls {
			calls[i] = e.newCall("eth_getBlockByNumber", []any{quantity(numbers[offset+i]), false}, requestShape{})
		}
		results := e.execute(ctx, calls, chunkSize > 1)
		decoded := make([]core.Header, len(results))
		var firstErr error
		for i, result := range results {
			finalErr := result.err
			if finalErr == nil {
				decoded[i], finalErr = decodeHeader(result.result)
				if errors.Is(finalErr, errNullResult) {
					finalErr = e.localError(core.KindNotFound, "eth_getBlockByNumber", "block not found", nil)
				}
				if finalErr != nil && core.KindOf(finalErr) == core.KindUnknown {
					finalErr = e.localError(core.KindTransient, "eth_getBlockByNumber", "malformed provider response", nil)
				}
				if finalErr == nil && decoded[i].Number != numbers[offset+i] {
					finalErr = e.localError(core.KindInconsistent, "eth_getBlockByNumber", "provider returned the wrong block", nil)
				}
			}
			e.observeResult(result, "eth_getBlockByNumber", finalErr)
			if firstErr == nil && finalErr != nil {
				firstErr = finalErr
			}
		}
		if firstErr != nil {
			return nil, firstErr
		}
		headers = append(headers, decoded...)
		offset += chunkSize
	}
	return headers, nil
}

func (e *Endpoint) Logs(ctx context.Context, filter core.LogFilter, from, to uint64) ([]core.Log, core.Header, error) {
	if err := filter.Validate(); err != nil || to < from {
		return nil, core.Header{}, e.localError(core.KindInvalidRequest, "eth_getLogs", "invalid log filter or range", nil)
	}
	rangeLen, rangeOverflow := inclusiveSpan(from, to)
	if limit := e.learnedRange.Load(); limit > 0 && (rangeOverflow || rangeLen > limit) {
		return nil, core.Header{}, e.localError(core.KindRangeTooLarge, "eth_getLogs", "log range exceeds provider limit", nil)
	}
	filter = filter.Normalize()
	addresses := make([]string, len(filter.Addresses))
	for i := range filter.Addresses {
		addresses[i] = filter.Addresses[i].Hex()
	}
	params := map[string]any{"fromBlock": quantity(from), "toBlock": quantity(to), "address": addresses}
	if len(filter.Topic0) > 0 {
		topics := make([]string, len(filter.Topic0))
		for i := range filter.Topic0 {
			topics[i] = filter.Topic0[i].Hex()
		}
		params["topics"] = []any{topics}
	}
	calls := []rpcCall{
		e.newCall("eth_getLogs", []any{params}, requestShape{rangeLen: rangeLen, rangeOverflow: rangeOverflow}),
		e.newCall("eth_getBlockByNumber", []any{quantity(to), false}, requestShape{}),
	}
	results := e.execute(ctx, calls, e.BatchSupported())
	logErr, anchorErr := results[0].err, results[1].err
	var logs []core.Log
	var anchor core.Header
	if logErr == nil {
		if decoded, err := decodeLogs(results[0].result, e.chain); err != nil {
			logErr = e.localError(core.KindInconsistent, "eth_getLogs", "provider returned invalid logs", nil)
		} else {
			logs = decoded
		}
	}
	if anchorErr == nil {
		var err error
		anchor, err = decodeHeader(results[1].result)
		switch {
		case errors.Is(err, errNullResult):
			anchorErr = e.localError(core.KindNotFound, "eth_getBlockByNumber", "anchor block not found", nil)
		case err != nil:
			anchorErr = e.localError(core.KindTransient, "eth_getBlockByNumber", "malformed provider response", nil)
		case anchor.Number != to:
			anchorErr = e.localError(core.KindInconsistent, "eth_getBlockByNumber", "provider returned the wrong anchor", nil)
		}
	}
	seen := make(map[core.LogID]struct{}, len(logs))
	blockHashes := make(map[uint64]core.Hash)
	for _, log := range logs {
		if logErr != nil {
			break
		}
		if log.BlockNumber < from || log.BlockNumber > to || log.BlockHash.IsZero() || !filter.Matches(log) {
			logErr = e.localError(core.KindInconsistent, "eth_getLogs", "log does not match request", nil)
			break
		}
		if _, exists := seen[log.ID()]; exists {
			logErr = e.localError(core.KindInconsistent, "eth_getLogs", "duplicate log", nil)
			break
		}
		seen[log.ID()] = struct{}{}
		if hash, exists := blockHashes[log.BlockNumber]; exists && hash != log.BlockHash {
			logErr = e.localError(core.KindInconsistent, "eth_getLogs", "logs disagree on block hash", nil)
			break
		}
		blockHashes[log.BlockNumber] = log.BlockHash
		if anchorErr == nil && log.BlockNumber == to && log.BlockHash != anchor.Hash {
			logErr = e.localError(core.KindInconsistent, "eth_getLogs", "log disagrees with anchor", nil)
			break
		}
	}
	if logErr == nil {
		sort.Slice(logs, func(i, j int) bool {
			if logs[i].BlockNumber != logs[j].BlockNumber {
				return logs[i].BlockNumber < logs[j].BlockNumber
			}
			return logs[i].LogIndex < logs[j].LogIndex
		})
	}
	e.observeResult(results[0], "eth_getLogs", logErr)
	if !results[0].wholeBatch {
		e.observeResult(results[1], "eth_getBlockByNumber", anchorErr)
	}
	if logErr != nil {
		return nil, core.Header{}, logErr
	}
	if anchorErr != nil {
		return nil, core.Header{}, anchorErr
	}
	return logs, anchor, nil
}

func (e *Endpoint) TransactionByHash(ctx context.Context, hash core.Hash) (core.Transaction, error) {
	result := e.single(ctx, "eth_getTransactionByHash", []any{hash.Hex()}, requestShape{})
	if result.err != nil {
		e.observeResult(result, "eth_getTransactionByHash", result.err)
		return core.Transaction{}, result.err
	}
	tx, err := decodeTransaction(result.result, e.chain)
	if errors.Is(err, errNullResult) {
		err = e.localError(core.KindNotFound, "eth_getTransactionByHash", "transaction not found", nil)
	}
	if err != nil {
		if core.KindOf(err) == core.KindUnknown {
			err = e.localError(core.KindTransient, "eth_getTransactionByHash", "malformed provider response", nil)
		}
	}
	if err == nil && tx.BlockHash.IsZero() {
		err = e.localError(core.KindNotFound, "eth_getTransactionByHash", "transaction is pending", nil)
	}
	if err == nil && tx.Hash != hash {
		err = e.localError(core.KindInconsistent, "eth_getTransactionByHash", "provider returned the wrong transaction", nil)
	}
	e.observeResult(result, "eth_getTransactionByHash", err)
	if err != nil {
		return core.Transaction{}, err
	}
	return tx, nil
}

func (e *Endpoint) Call(ctx context.Context, to core.Address, data []byte, at core.BlockRef) ([]byte, error) {
	call := map[string]any{"to": to.Hex(), "data": "0x" + fmt.Sprintf("%x", data)}
	if e.numberCallOnly.Load() {
		return e.callByNumber(ctx, call, at)
	}
	result := e.single(ctx, "eth_call", []any{call, map[string]any{"blockHash": at.Hash.Hex(), "requireCanonical": true}}, requestShape{})
	if result.err != nil {
		e.observeResult(result, "eth_call", result.err)
		if errors.Is(result.err, errEIP1898Rejected) {
			return e.callByNumber(ctx, call, at)
		}
		return nil, result.err
	}
	out, err := e.decodeCall(result.result)
	e.observeResult(result, "eth_call", err)
	if err != nil {
		return nil, err
	}
	return out, nil

}

func (e *Endpoint) callByNumber(ctx context.Context, call map[string]any, at core.BlockRef) ([]byte, error) {
	calls := []rpcCall{
		e.newCall("eth_call", []any{call, quantity(at.Number)}, requestShape{}),
		e.newCall("eth_getBlockByNumber", []any{quantity(at.Number), false}, requestShape{}),
	}
	results := e.execute(ctx, calls, e.BatchSupported())
	callErr, anchorErr := results[0].err, results[1].err
	var out []byte
	if callErr == nil {
		out, callErr = e.decodeCall(results[0].result)
	}
	var anchor core.Header
	if anchorErr == nil {
		var err error
		anchor, err = decodeHeader(results[1].result)
		switch {
		case errors.Is(err, errNullResult):
			anchorErr = e.localError(core.KindNotFound, "eth_getBlockByNumber", "anchor block not found", nil)
		case err != nil:
			anchorErr = e.localError(core.KindTransient, "eth_getBlockByNumber", "malformed provider response", nil)
		case anchor.Number != at.Number:
			anchorErr = e.localError(core.KindInconsistent, "eth_getBlockByNumber", "provider returned the wrong anchor", nil)
		}
	}
	if callErr == nil && anchorErr == nil && anchor.Hash != at.Hash {
		callErr = e.localError(core.KindInconsistent, "eth_call", "call anchor hash mismatch", nil)
	}
	e.observeResult(results[0], "eth_call", callErr)
	if !results[0].wholeBatch {
		e.observeResult(results[1], "eth_getBlockByNumber", anchorErr)
	}
	if callErr != nil {
		return nil, callErr
	}
	if anchorErr != nil {
		return nil, anchorErr
	}
	e.numberCallOnly.Store(true)
	return out, nil
}

func (e *Endpoint) decodeCall(raw json.RawMessage) ([]byte, error) {
	var value string
	if json.Unmarshal(raw, &value) != nil {
		return nil, e.localError(core.KindTransient, "eth_call", "malformed provider response", nil)
	}
	out, err := decodeBytes(value)
	if err != nil {
		return nil, e.localError(core.KindTransient, "eth_call", "malformed provider response", nil)
	}
	return out, nil
}

func (e *Endpoint) single(ctx context.Context, method string, params any, shape requestShape) callResult {
	return e.execute(ctx, []rpcCall{e.newCall(method, params, shape)}, false)[0]
}

func (e *Endpoint) newCall(method string, params any, shape requestShape) rpcCall {
	return rpcCall{JSONRPC: "2.0", ID: e.nextID.Add(1), Method: method, Params: params, shape: shape}
}

func (e *Endpoint) execute(ctx context.Context, calls []rpcCall, batch bool) []callResult {
	if batch && e.batchDisabled.Load() {
		batch = false
	}
	if batch {
		results, duration, sent, err := e.send(ctx, calls, true)
		if errors.Is(err, errBatchUnsupported) {
			e.batchDisabled.Store(true)
			return e.executeRefusedBatchSingles(ctx, calls)
		}
		if err != nil {
			out := make([]callResult, len(calls))
			var whole *wholeBatchFailure
			observedMethods := make(map[string]struct{}, len(calls))
			for i := range calls {
				callErr := e.forCallError(err, calls[i].Method)
				if errors.As(err, &whole) {
					callErr = e.classifyProviderFailure(calls[i], whole.status, whole.rpcCode, whole.message, whole.retryAfter)
				}
				_, observed := observedMethods[calls[i].Method]
				out[i] = callResult{err: callErr, duration: duration, sent: sent && !observed, wholeBatch: true}
				observedMethods[calls[i].Method] = struct{}{}
			}
			return out
		}
		return e.convert(calls, results, duration)
	}
	return e.executeSingles(ctx, calls)
}

func (e *Endpoint) executeSingles(ctx context.Context, calls []rpcCall) []callResult {
	out := make([]callResult, len(calls))
	for i := range calls {
		results, duration, sent, err := e.send(ctx, calls[i:i+1], false)
		if err != nil {
			out[i] = callResult{err: err, duration: duration, sent: sent}
			for j := i + 1; j < len(calls); j++ {
				out[j].err = e.forCallError(err, calls[j].Method)
			}
			return out
		}
		out[i] = e.convert(calls[i:i+1], results, duration)[0]
		if out[i].err != nil {
			for j := i + 1; j < len(calls); j++ {
				out[j].err = e.forCallError(out[i].err, calls[j].Method)
			}
			return out
		}
	}
	return out
}

func (e *Endpoint) executeRefusedBatchSingles(ctx context.Context, calls []rpcCall) []callResult {
	return e.executeSingles(ctx, calls)
}

func (e *Endpoint) convert(calls []rpcCall, responses []rpcResponse, duration time.Duration) []callResult {
	out := make([]callResult, len(calls))
	byID := make(map[uint64]rpcResponse, len(responses))
	malformed := false
	for _, response := range responses {
		var id uint64
		if response.JSONRPC != "2.0" || json.Unmarshal(response.ID, &id) != nil {
			malformed = true
			continue
		}
		if _, duplicate := byID[id]; duplicate {
			malformed = true
		}
		byID[id] = response
	}
	if malformed || len(byID) != len(calls) {
		observedMethods := make(map[string]struct{}, len(calls))
		for i, call := range calls {
			_, observed := observedMethods[call.Method]
			out[i] = callResult{err: e.localError(core.KindTransient, call.Method,
				"provider response IDs do not match request", nil), duration: duration, sent: !observed, wholeBatch: true}
			observedMethods[call.Method] = struct{}{}
		}
		return out
	}
	for i, call := range calls {
		out[i].duration = duration
		out[i].sent = true
		response, ok := byID[call.ID]
		switch {
		case !ok:
			out[i].err = e.localError(core.KindTransient, call.Method, "provider response IDs do not match request", nil)
		case response.Error != nil:
			classified := classifyFailure(e.chain, e.name, e.clock.Now(), failure{rpcCode: response.Error.Code,
				message: response.Error.Message, method: call.Method, shape: call.shape})
			e.maybeRememberRange(call, response.Error.Message, classified)
			if call.Method == "eth_call" && isEIP1898Rejection(response.Error.Code, response.Error.Message, call.Params) {
				classified.Err = errEIP1898Rejected
			}
			out[i].err = classified
		case response.Result == nil:
			out[i].err = e.localError(core.KindTransient, call.Method, "provider response has no result", nil)
		default:
			out[i].result = slices.Clone(response.Result)
		}
	}
	return out
}

func (e *Endpoint) send(ctx context.Context, calls []rpcCall, batch bool) ([]rpcResponse, time.Duration, bool, error) {
	start := e.clock.Now()
	var body []byte
	var err error
	if batch {
		body, err = json.Marshal(calls)
	} else {
		body, err = json.Marshal(calls[0])
	}
	if err != nil {
		return nil, e.clock.Now().Sub(start), false, e.localError(core.KindInvalidRequest, calls[0].Method, "cannot encode request", nil)
	}
	if err := ctx.Err(); err != nil {
		return nil, e.clock.Now().Sub(start), false, classifyFailure(e.chain, e.name, e.clock.Now(), failure{method: calls[0].Method, callerErr: err})
	}
	if e.gate != nil {
		if err := e.gate(ctx, len(calls)); err != nil {
			if callerErr := ctx.Err(); callerErr != nil {
				return nil, e.clock.Now().Sub(start), false, classifyFailure(e.chain, e.name, e.clock.Now(), failure{
					method: calls[0].Method, callerErr: callerErr,
				})
			}
			return nil, e.clock.Now().Sub(start), false, e.gateError(calls[0].Method, err)
		}
	}
	requestCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, e.url.String(), bytes.NewReader(body))
	if err != nil {
		return nil, e.clock.Now().Sub(start), false, e.localError(core.KindInvalidRequest, calls[0].Method, "cannot create request", nil)
	}
	req.Header.Set("Content-Type", "application/json")
	for name, values := range e.headers {
		for _, value := range values {
			req.Header.Add(name, value)
		}
	}
	resp, err := e.client.Do(req)
	duration := e.clock.Now().Sub(start)
	if err != nil {
		f := failure{method: calls[0].Method, shape: calls[0].shape, cause: err}
		if ctx.Err() != nil {
			f.callerErr = ctx.Err()
		} else if requestCtx.Err() != nil {
			f.cause = requestCtx.Err()
		}
		return nil, duration, true, classifyFailure(e.chain, e.name, e.clock.Now(), f)
	}
	defer func() { _ = resp.Body.Close() }()
	data, tooLarge, readErr := readLimited(resp.Body, e.maxResponse)
	duration = e.clock.Now().Sub(start)
	if tooLarge {
		return nil, duration, true, &core.Error{Kind: core.KindResponseTooLarge, Op: calls[0].Method, ChainID: e.chain,
			Provider: e.name, Err: errors.New("provider response exceeded configured limit")}
	}
	if readErr != nil {
		f := failure{method: calls[0].Method, shape: calls[0].shape, cause: readErr}
		if ctx.Err() != nil {
			f.callerErr = ctx.Err()
		}
		return nil, duration, true, classifyFailure(e.chain, e.name, e.clock.Now(), f)
	}
	if batch && isBatchRefusal(resp.StatusCode, data, calls) {
		return nil, duration, true, errBatchUnsupported
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		code, message := responseError(data)
		retryAfter := resp.Header.Get("Retry-After")
		if batch {
			return nil, duration, true, &wholeBatchFailure{status: resp.StatusCode, rpcCode: code, message: message, retryAfter: retryAfter}
		}
		return nil, duration, true, e.classifyProviderFailure(calls[0], resp.StatusCode, code, message, retryAfter)
	}
	if batch {
		trimmed := bytes.TrimSpace(data)
		if !json.Valid(trimmed) {
			return nil, duration, true, e.localError(core.KindTransient, calls[0].Method, "provider returned malformed JSON", nil)
		}
		var responses []rpcResponse
		if len(trimmed) == 0 || trimmed[0] != '[' {
			code, message := responseError(trimmed)
			if code != 0 || message != string(trimmed) {
				return nil, duration, true, &wholeBatchFailure{rpcCode: code, message: message, retryAfter: resp.Header.Get("Retry-After")}
			}
			return nil, duration, true, e.localError(core.KindTransient, calls[0].Method, "provider returned a non-array batch response", nil)
		}
		if json.Unmarshal(trimmed, &responses) != nil || responses == nil {
			return nil, duration, true, e.localError(core.KindTransient, calls[0].Method, "provider returned malformed JSON", nil)
		}
		if code, message, ok := idlessBatchError(responses); ok {
			return nil, duration, true, &wholeBatchFailure{rpcCode: code, message: message, retryAfter: resp.Header.Get("Retry-After")}
		}
		return responses, duration, true, nil
	}
	var response rpcResponse
	if json.Unmarshal(data, &response) != nil {
		return nil, duration, true, e.localError(core.KindTransient, calls[0].Method, "provider returned malformed JSON", nil)
	}
	return []rpcResponse{response}, duration, true, nil
}

func readLimited(body io.Reader, limit int64) ([]byte, bool, error) {
	readLimit := limit
	if limit < math.MaxInt64 {
		readLimit++
	}
	reader := io.LimitReader(body, readLimit)
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > limit {
		return nil, true, nil
	}
	return data, false, nil
}

func isBatchRefusal(status int, data []byte, calls []rpcCall) bool {
	if status == http.StatusTooManyRequests || status >= 500 {
		return false
	}
	code, message, notAnswers, hasError := batchWholeError(data)
	if !notAnswers || !hasError {
		return false
	}
	m := strings.ToLower(message)
	if strings.Contains(m, "batch") {
		return true
	}
	return (code == -32600 || code == -32700) && !matchesClassificationMessage(calls[0].Method, calls[0].shape, message)
}

func batchWholeError(data []byte) (code int, message string, notAnswers, hasError bool) {
	trimmed := bytes.TrimSpace(data)
	if !json.Valid(trimmed) || len(trimmed) == 0 {
		return 0, "", false, false
	}
	if trimmed[0] != '[' {
		var response rpcResponse
		if json.Unmarshal(trimmed, &response) != nil {
			return 0, "", true, false
		}
		if response.Error == nil {
			return 0, "", true, false
		}
		return response.Error.Code, response.Error.Message, true, true
	}
	var responses []rpcResponse
	if json.Unmarshal(trimmed, &responses) != nil || len(responses) == 0 {
		return 0, "", false, false
	}
	for _, response := range responses {
		if len(response.ID) != 0 && string(response.ID) != "null" {
			return 0, "", false, false
		}
		if response.Error != nil && !hasError {
			code, message, hasError = response.Error.Code, response.Error.Message, true
		}
	}
	return code, message, true, hasError
}

func idlessBatchError(responses []rpcResponse) (int, string, bool) {
	if len(responses) == 0 {
		return 0, "", false
	}
	var found *rpcError
	for i := range responses {
		if len(responses[i].ID) != 0 && string(responses[i].ID) != "null" {
			return 0, "", false
		}
		if found == nil && responses[i].Error != nil {
			found = responses[i].Error
		}
	}
	if found == nil {
		return 0, "", false
	}
	return found.Code, found.Message, true
}

func responseError(data []byte) (int, string) {
	var response rpcResponse
	if json.Unmarshal(data, &response) == nil && response.Error != nil {
		return response.Error.Code, response.Error.Message
	}
	var responses []rpcResponse
	if json.Unmarshal(data, &responses) == nil {
		if code, message, ok := idlessBatchError(responses); ok {
			return code, message
		}
	}
	return 0, string(data)
}

func isEIP1898Rejection(code int, message string, params any) bool {
	values, ok := params.([]any)
	if !ok || len(values) != 2 {
		return false
	}
	if _, ok = values[1].(map[string]any); !ok {
		return false
	}
	m := strings.ToLower(message)
	if strings.Contains(m, "execution reverted") {
		return false
	}
	if containsAny(m, "missing field", "cannot unmarshal", "unknown field", "invalid type", "expected a hex string") {
		return true
	}
	if blockReferenceUnavailable(m) {
		return false
	}
	return code == -32602 || invalidArgumentNumberPattern.MatchString(m)
}

var invalidArgumentNumberPattern = regexp.MustCompile(`invalid argument\s+[0-9]+`)

func blockReferenceUnavailable(message string) bool {
	if containsAny(message, "not currently canonical", "not canonical", "beyond current head") {
		return true
	}
	mentionsReference := containsAny(message, "block", "header", "hash")
	if mentionsReference && containsAny(message, "unknown", "not found", "missing") {
		return true
	}
	return false
}

func (e *Endpoint) classifyProviderFailure(call rpcCall, status, code int, message, retryAfter string) error {
	classified := classifyFailure(e.chain, e.name, e.clock.Now(), failure{status: status, rpcCode: code,
		message: message, method: call.Method, shape: call.shape, retryAfter: retryAfter})
	e.maybeRememberRange(call, message, classified)
	if call.Method == "eth_call" && isEIP1898Rejection(code, message, call.Params) {
		classified.Err = errEIP1898Rejected
	}
	return classified
}

func inclusiveSpan(from, to uint64) (uint64, bool) {
	span := to - from + 1
	return span, span == 0
}

func (e *Endpoint) maybeRememberRange(call rpcCall, message string, err error) {
	if call.Method != "eth_getLogs" || core.KindOf(err) != core.KindRangeTooLarge {
		return
	}
	limit := statedRangeLimit(message)
	if limit == 0 || (!call.shape.rangeOverflow && limit >= call.shape.rangeLen) {
		return
	}
	e.rememberRange(limit)
}

func (e *Endpoint) forCallError(err error, method string) error {
	var ce *core.Error
	if !errors.As(err, &ce) {
		return err
	}
	copy := *ce
	copy.Op = method
	return &copy
}

func (e *Endpoint) rememberRange(limit uint64) {
	for {
		old := e.learnedRange.Load()
		if old != 0 && old <= limit {
			return
		}
		if e.learnedRange.CompareAndSwap(old, limit) {
			return
		}
	}
}

func (e *Endpoint) gateError(method string, err error) error {
	var ce *core.Error
	if errors.As(err, &ce) {
		copy := *ce
		if copy.Op == "" {
			copy.Op = method
		}
		if copy.ChainID == 0 {
			copy.ChainID = e.chain
		}
		if copy.Provider == "" {
			copy.Provider = e.name
		}
		return &copy
	}
	return classifyFailure(e.chain, e.name, e.clock.Now(), failure{method: method, cause: err})
}

func (e *Endpoint) localError(kind core.ErrorKind, method, message string, cause error) *core.Error {
	if cause == nil && message != "" {
		cause = errors.New(message)
	}
	return &core.Error{Kind: kind, Op: method, ChainID: e.chain, Provider: e.name, Err: cause}
}

func (e *Endpoint) observe(method string, duration time.Duration, err error) {
	if e.observer != nil {
		e.observer(method, duration, err)
	}
}

func (e *Endpoint) observeResult(result callResult, method string, err error) {
	if result.sent {
		e.observe(method, result.duration, err)
	}
}
