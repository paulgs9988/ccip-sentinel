package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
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
	result json.RawMessage
	err    error
}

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
		chain: chain, name: cfg.Name, host: parsed.Scheme + "://" + parsed.Host, url: parsed,
		headers: cfg.Headers.Clone(), timeout: cfg.Timeout, maxBatch: cfg.MaxBatch,
		maxResponse: cfg.MaxResponseBytes, client: &clientCopy, clock: clock, gate: cfg.Gate, observer: cfg.Observer,
	}
	if e.headers == nil {
		e.headers = make(http.Header)
	}
	for name, values := range cfg.ExtraHeaders {
		for _, value := range values {
			e.headers.Add(name, value)
		}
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

// BatchingEnabled is an alias for BatchSupported.
func (e *Endpoint) BatchingEnabled() bool { return e.BatchSupported() }

// BatchUnsupported reports whether configuration or a provider reply disabled batching.
func (e *Endpoint) BatchUnsupported() bool { return e.batchDisabled.Load() }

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
	raw, err := e.single(ctx, "eth_chainId", []any{}, requestShape{})
	if err != nil {
		return err
	}
	var value string
	if json.Unmarshal(raw, &value) != nil {
		return e.localError(core.KindTransient, "eth_chainId", "malformed provider response", nil)
	}
	chain, err := decodeQuantity(value, 64)
	if err != nil {
		return e.localError(core.KindTransient, "eth_chainId", "malformed provider response", nil)
	}
	if core.ChainID(chain) != e.chain {
		return e.localError(core.KindFatal, "eth_chainId", "provider chain mismatch", core.ErrChainMismatch)
	}
	return nil
}

func (e *Endpoint) HeaderByNumber(ctx context.Context, number uint64) (core.Header, error) {
	header, err := e.header(ctx, quantity(number), false)
	if err == nil && header.Number != number {
		return core.Header{}, e.localError(core.KindInconsistent, "eth_getBlockByNumber", "provider returned the wrong block", nil)
	}
	return header, err
}

func (e *Endpoint) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	if tag != core.TagLatest && tag != core.TagSafe && tag != core.TagFinalized {
		return core.Header{}, e.localError(core.KindInvalidRequest, "eth_getBlockByNumber", "invalid block tag", nil)
	}
	return e.header(ctx, string(tag), true)
}

func (e *Endpoint) header(ctx context.Context, block string, tag bool) (core.Header, error) {
	raw, err := e.single(ctx, "eth_getBlockByNumber", []any{block, false}, requestShape{blockTag: tag})
	if err != nil {
		return core.Header{}, err
	}
	header, err := decodeHeader(raw)
	if errors.Is(err, errNullResult) {
		return core.Header{}, e.localError(core.KindNotFound, "eth_getBlockByNumber", "block not found", nil)
	}
	if err != nil {
		return core.Header{}, e.localError(core.KindTransient, "eth_getBlockByNumber", "malformed provider response", nil)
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
		for i, result := range results {
			if result.err != nil {
				return nil, result.err
			}
			header, err := decodeHeader(result.result)
			if errors.Is(err, errNullResult) {
				return nil, e.localError(core.KindNotFound, "eth_getBlockByNumber", "block not found", nil)
			}
			if err != nil {
				return nil, e.localError(core.KindTransient, "eth_getBlockByNumber", "malformed provider response", nil)
			}
			if header.Number != numbers[offset+i] {
				return nil, e.localError(core.KindInconsistent, "eth_getBlockByNumber", "provider returned the wrong block", nil)
			}
			headers = append(headers, header)
		}
		offset += chunkSize
	}
	return headers, nil
}

func (e *Endpoint) Logs(ctx context.Context, filter core.LogFilter, from, to uint64) ([]core.Log, core.Header, error) {
	if err := filter.Validate(); err != nil || to < from {
		return nil, core.Header{}, e.localError(core.KindInvalidRequest, "eth_getLogs", "invalid log filter or range", nil)
	}
	rangeLen := to - from + 1
	if limit := e.learnedRange.Load(); limit > 0 && rangeLen > limit {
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
		e.newCall("eth_getLogs", []any{params}, requestShape{rangeLen: rangeLen}),
		e.newCall("eth_getBlockByNumber", []any{quantity(to), false}, requestShape{}),
	}
	results := e.execute(ctx, calls, e.BatchSupported())
	if results[0].err != nil {
		return nil, core.Header{}, results[0].err
	}
	if results[1].err != nil {
		return nil, core.Header{}, results[1].err
	}
	logs, err := decodeLogs(results[0].result, e.chain)
	if err != nil {
		return nil, core.Header{}, e.localError(core.KindInconsistent, "eth_getLogs", "provider returned invalid logs", nil)
	}
	anchor, err := decodeHeader(results[1].result)
	if errors.Is(err, errNullResult) {
		return nil, core.Header{}, e.localError(core.KindNotFound, "eth_getBlockByNumber", "anchor block not found", nil)
	}
	if err != nil {
		return nil, core.Header{}, e.localError(core.KindTransient, "eth_getBlockByNumber", "malformed provider response", nil)
	}
	if anchor.Number != to {
		return nil, core.Header{}, e.localError(core.KindInconsistent, "eth_getBlockByNumber", "provider returned the wrong anchor", nil)
	}
	seen := make(map[core.LogID]struct{}, len(logs))
	for _, log := range logs {
		if log.BlockNumber < from || log.BlockNumber > to || log.BlockHash.IsZero() || !filter.Matches(log) {
			return nil, core.Header{}, e.localError(core.KindInconsistent, "eth_getLogs", "log does not match request", nil)
		}
		if _, exists := seen[log.ID()]; exists {
			return nil, core.Header{}, e.localError(core.KindInconsistent, "eth_getLogs", "duplicate log", nil)
		}
		seen[log.ID()] = struct{}{}
	}
	sort.Slice(logs, func(i, j int) bool {
		if logs[i].BlockNumber != logs[j].BlockNumber {
			return logs[i].BlockNumber < logs[j].BlockNumber
		}
		return logs[i].LogIndex < logs[j].LogIndex
	})
	return logs, anchor, nil
}

func (e *Endpoint) TransactionByHash(ctx context.Context, hash core.Hash) (core.Transaction, error) {
	raw, err := e.single(ctx, "eth_getTransactionByHash", []any{hash.Hex()}, requestShape{})
	if err != nil {
		return core.Transaction{}, err
	}
	tx, err := decodeTransaction(raw, e.chain)
	if errors.Is(err, errNullResult) {
		return core.Transaction{}, e.localError(core.KindNotFound, "eth_getTransactionByHash", "transaction not found", nil)
	}
	if err != nil {
		return core.Transaction{}, e.localError(core.KindTransient, "eth_getTransactionByHash", "malformed provider response", nil)
	}
	if tx.Hash != hash {
		return core.Transaction{}, e.localError(core.KindInconsistent, "eth_getTransactionByHash", "provider returned the wrong transaction", nil)
	}
	return tx, nil
}

func (e *Endpoint) Call(ctx context.Context, to core.Address, data []byte, at core.BlockRef) ([]byte, error) {
	call := map[string]any{"to": to.Hex(), "data": "0x" + fmt.Sprintf("%x", data)}
	block := any(map[string]any{"blockHash": at.Hash.Hex(), "requireCanonical": true})
	if e.numberCallOnly.Load() {
		block = quantity(at.Number)
	}
	raw, err := e.single(ctx, "eth_call", []any{call, block}, requestShape{})
	if err != nil && !e.numberCallOnly.Load() && errors.Is(err, errEIP1898Rejected) {
		e.numberCallOnly.Store(true)
		raw, err = e.single(ctx, "eth_call", []any{call, quantity(at.Number)}, requestShape{})
	}
	if err != nil {
		return nil, err
	}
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

func (e *Endpoint) single(ctx context.Context, method string, params any, shape requestShape) (json.RawMessage, error) {
	result := e.execute(ctx, []rpcCall{e.newCall(method, params, shape)}, false)[0]
	return result.result, result.err
}

func (e *Endpoint) newCall(method string, params any, shape requestShape) rpcCall {
	return rpcCall{JSONRPC: "2.0", ID: e.nextID.Add(1), Method: method, Params: params, shape: shape}
}

func (e *Endpoint) execute(ctx context.Context, calls []rpcCall, batch bool) []callResult {
	if batch && e.batchDisabled.Load() {
		batch = false
	}
	if batch {
		results, duration, err := e.send(ctx, calls, true)
		if errors.Is(err, errBatchUnsupported) {
			e.batchDisabled.Store(true)
			return e.executeSingles(ctx, calls)
		}
		if err != nil {
			out := make([]callResult, len(calls))
			for i := range calls {
				out[i].err = err
				e.observe(calls[i].Method, duration, err)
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
		results, duration, err := e.send(ctx, calls[i:i+1], false)
		if err != nil {
			out[i].err = err
			e.observe(calls[i].Method, duration, err)
			continue
		}
		out[i] = e.convert(calls[i:i+1], results, duration)[0]
		if out[i].err != nil && ctx.Err() != nil {
			break
		}
	}
	return out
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
	for i, call := range calls {
		response, ok := byID[call.ID]
		switch {
		case malformed || !ok || len(byID) != len(calls):
			out[i].err = e.localError(core.KindTransient, call.Method, "provider response IDs do not match request", nil)
		case response.Error != nil:
			if limit := statedRangeLimit(response.Error.Message); call.Method == "eth_getLogs" && limit > 0 {
				e.rememberRange(limit)
			}
			classified := classifyFailure(e.chain, e.name, e.clock.Now(), failure{rpcCode: response.Error.Code,
				message: response.Error.Message, method: call.Method, shape: call.shape})
			if call.Method == "eth_call" && isEIP1898Rejection(response.Error.Code, response.Error.Message, call.Params) {
				classified.Err = errEIP1898Rejected
			}
			out[i].err = classified
		case response.Result == nil:
			out[i].err = e.localError(core.KindTransient, call.Method, "provider response has no result", nil)
		default:
			out[i].result = slices.Clone(response.Result)
		}
		e.observe(call.Method, duration, out[i].err)
	}
	return out
}

func (e *Endpoint) send(ctx context.Context, calls []rpcCall, batch bool) ([]rpcResponse, time.Duration, error) {
	start := e.clock.Now()
	if e.gate != nil {
		if err := e.gate(ctx, len(calls)); err != nil {
			return nil, e.clock.Now().Sub(start), e.gateError(calls[0].Method, err)
		}
	}
	var body []byte
	var err error
	if batch {
		body, err = json.Marshal(calls)
	} else {
		body, err = json.Marshal(calls[0])
	}
	if err != nil {
		return nil, e.clock.Now().Sub(start), e.localError(core.KindInvalidRequest, calls[0].Method, "cannot encode request", nil)
	}
	requestCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, e.url.String(), bytes.NewReader(body))
	if err != nil {
		return nil, e.clock.Now().Sub(start), e.localError(core.KindInvalidRequest, calls[0].Method, "cannot create request", nil)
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
		cause := err
		if ctx.Err() != nil {
			cause = ctx.Err()
		} else if requestCtx.Err() != nil {
			cause = requestCtx.Err()
		}
		return nil, duration, classifyFailure(e.chain, e.name, e.clock.Now(), failure{method: calls[0].Method, shape: calls[0].shape, cause: cause})
	}
	defer func() { _ = resp.Body.Close() }()
	data, tooLarge, readErr := readLimited(resp.Body, e.maxResponse)
	duration = e.clock.Now().Sub(start)
	if tooLarge {
		return nil, duration, &core.Error{Kind: core.KindResponseTooLarge, Op: calls[0].Method, ChainID: e.chain,
			Provider: e.name, Err: errors.New("provider response exceeded configured limit")}
	}
	if readErr != nil {
		if ctx.Err() != nil {
			readErr = ctx.Err()
		}
		return nil, duration, classifyFailure(e.chain, e.name, e.clock.Now(), failure{method: calls[0].Method, shape: calls[0].shape, cause: readErr})
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		code, message := responseError(data)
		if batch {
			var whole rpcResponse
			if json.Unmarshal(data, &whole) == nil && whole.Error != nil {
				return nil, duration, errBatchUnsupported
			}
		}
		if limit := statedRangeLimit(message); calls[0].Method == "eth_getLogs" && limit > 0 {
			e.rememberRange(limit)
		}
		return nil, duration, classifyFailure(e.chain, e.name, e.clock.Now(), failure{status: resp.StatusCode,
			rpcCode: code, message: message, method: calls[0].Method, shape: calls[0].shape, retryAfter: resp.Header.Get("Retry-After")})
	}
	if batch {
		trimmed := bytes.TrimSpace(data)
		if !json.Valid(trimmed) {
			return nil, duration, e.localError(core.KindTransient, calls[0].Method, "provider returned malformed JSON", nil)
		}
		var responses []rpcResponse
		if len(trimmed) == 0 || trimmed[0] != '[' {
			return nil, duration, errBatchUnsupported
		}
		if json.Unmarshal(trimmed, &responses) != nil || responses == nil {
			return nil, duration, e.localError(core.KindTransient, calls[0].Method, "provider returned malformed JSON", nil)
		}
		return responses, duration, nil
	}
	var response rpcResponse
	if json.Unmarshal(data, &response) != nil {
		return nil, duration, e.localError(core.KindTransient, calls[0].Method, "provider returned malformed JSON", nil)
	}
	return []rpcResponse{response}, duration, nil
}

func readLimited(body io.Reader, limit int64) ([]byte, bool, error) {
	reader := io.LimitReader(body, limit+1)
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > limit {
		return nil, true, nil
	}
	return data, false, nil
}

func responseError(data []byte) (int, string) {
	var response rpcResponse
	if json.Unmarshal(data, &response) == nil && response.Error != nil {
		return response.Error.Code, response.Error.Message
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
	return code == -32602 || containsAny(m, "cannot unmarshal object", "cannot unmarshal map", "blockhash", "block hash")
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
