// Package rpcserver exposes a scripted testkit upstream through Ethereum
// JSON-RPC over HTTP.
//
// Classified upstream errors use these provider-style wire forms:
//
//	KindUnknown          -32000  "unknown provider error"
//	KindTransient        -32000  "upstream temporarily unavailable"
//	KindRateLimited      -32005  "rate limit exceeded"
//	KindRangeTooLarge    -32602  "query exceeds max block range"
//	KindResponseTooLarge -32005  "query returned more than allowed results"
//	KindUnsupported      -32601  "method or tag unsupported"
//	KindInconsistent     -32000  "inconsistent upstream response"
//	KindInvalidRequest   -32602  "invalid parameters"
//	KindFatal            -32000  "provider chain mismatch"
//	KindCanceled         -32000  "request canceled"
//
// KindNotFound is represented by a null result.
package rpcserver

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit" //nolint:depguard // This package is itself test infrastructure and must adapt testkit.Upstream.
)

const BatchMethod = "$batch"

type Option func(*config)

type Fault struct {
	kind       faultKind
	status     int
	retryAfter string
	code       int
	message    string
	data       any
	bytes      int
	body       string
	hold       *Hold
}

type faultKind uint8

const (
	faultHTTP faultKind = iota + 1
	faultRPC
	faultTruncate
	faultInvalidJSON
	faultHold
	faultOversized
)

func HTTPStatus(status int, retryAfter string) Fault {
	return Fault{kind: faultHTTP, status: status, retryAfter: retryAfter}
}

func JSONRPCError(code int, message string, data any) Fault {
	return Fault{kind: faultRPC, code: code, message: message, data: data}
}

func TruncatedBody(after int) Fault { return Fault{kind: faultTruncate, bytes: after} }

func InvalidJSON(body string) Fault { return Fault{kind: faultInvalidJSON, body: body} }

func HeldResponse(hold *Hold) Fault { return Fault{kind: faultHold, hold: hold} }

func OversizedBody(bytes int) Fault { return Fault{kind: faultOversized, bytes: bytes} }

func WithFault(method string, fault Fault, times int) Option {
	return func(c *config) {
		c.faults[method] = append(c.faults[method], scriptedFault{fault: fault, left: times})
	}
}

func WithBlockTimestamps() Option { return func(c *config) { c.blockTimestamps = true } }

func WithChainID(id core.ChainID) Option { return func(c *config) { c.chainID = &id } }

type BatchRefusal uint8

const (
	BatchErrorObject BatchRefusal = iota + 1
	BatchHTTP400
	BatchInvalidRequest
)

func WithBatchRefusal(style BatchRefusal, times int) Option {
	return func(c *config) { c.batchRefusals = append(c.batchRefusals, counted[BatchRefusal]{style, times}) }
}

func WithEIP1898Refusal(times int) Option { return func(c *config) { c.eip1898 = times } }

type BatchMutation uint8

const (
	BatchOmitResponse BatchMutation = iota + 1
	BatchReverseResponses
	BatchOmitID
)

func WithBatchMutation(mutation BatchMutation, times int) Option {
	return func(c *config) { c.batchMutations = append(c.batchMutations, counted[BatchMutation]{mutation, times}) }
}

type Hold struct {
	once        sync.Once
	enteredOnce sync.Once
	ch          chan struct{}
	entered     chan struct{}
}

func NewHold() *Hold { return &Hold{ch: make(chan struct{}), entered: make(chan struct{})} }

func (h *Hold) Release() { h.once.Do(func() { close(h.ch) }) }

// Await blocks until a response reaches this hold or ctx ends.
func (h *Hold) Await(ctx context.Context) error {
	select {
	case <-h.entered:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type Request struct {
	Method    string
	Params    json.RawMessage
	Batch     bool
	BatchSize int
	Headers   http.Header
}

type Server struct {
	upstream *testkit.Upstream
	server   *http.Server
	listener net.Listener
	url      string

	mu              sync.Mutex
	requests        []Request
	faults          map[string][]scriptedFault
	batchRefusals   []counted[BatchRefusal]
	batchMutations  []counted[BatchMutation]
	eip1898         int
	blockTimestamps bool
	chainID         *core.ChainID
	closeOnce       sync.Once
	wg              sync.WaitGroup
}

type config struct {
	faults          map[string][]scriptedFault
	batchRefusals   []counted[BatchRefusal]
	batchMutations  []counted[BatchMutation]
	eip1898         int
	blockTimestamps bool
	chainID         *core.ChainID
}

type scriptedFault struct {
	fault Fault
	left  int
}

type counted[T any] struct {
	value T
	left  int
}

func New(t testing.TB, upstream *testkit.Upstream, opts ...Option) *Server {
	t.Helper()
	if upstream == nil {
		t.Fatal("rpcserver.New: nil upstream")
	}
	c := config{faults: make(map[string][]scriptedFault)}
	for _, opt := range opts {
		opt(&c)
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("rpcserver.New: listen: %v", err)
	}
	s := &Server{
		upstream: upstream, listener: listener, url: "http://" + listener.Addr().String(),
		faults: c.faults, batchRefusals: c.batchRefusals, batchMutations: c.batchMutations,
		eip1898: c.eip1898, blockTimestamps: c.blockTimestamps, chainID: c.chainID,
	}
	s.server = &http.Server{Handler: s, ReadHeaderTimeout: 5 * time.Second}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if serveErr := s.server.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			t.Errorf("rpcserver: serve: %v", serveErr)
		}
	}()
	t.Cleanup(s.close)
	return s
}

func (s *Server) URL() string { return s.url }

func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Request, len(s.requests))
	for i, request := range s.requests {
		out[i] = request
		out[i].Params = slices.Clone(request.Params)
		out[i].Headers = request.Headers.Clone()
	}
	return out
}

func (s *Server) Reset() {
	s.mu.Lock()
	s.requests = nil
	s.mu.Unlock()
}

func (s *Server) close() {
	s.closeOnce.Do(func() {
		_ = s.server.Close()
		_ = s.listener.Close()
		s.wg.Wait()
	})
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read request", http.StatusBadRequest)
		return
	}
	trimmed := bytes.TrimSpace(body)
	batch := len(trimmed) > 0 && trimmed[0] == '['
	var requests []rpcRequest
	if batch {
		if err := json.Unmarshal(trimmed, &requests); err != nil || len(requests) == 0 {
			s.writeJSON(w, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: -32700, Message: "parse error"}})
			return
		}
	} else {
		var request rpcRequest
		if err := json.Unmarshal(trimmed, &request); err != nil {
			s.writeJSON(w, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: -32700, Message: "parse error"}})
			return
		}
		requests = []rpcRequest{request}
	}
	s.record(requests, batch, r.Header)
	if batch {
		if refusal, ok := s.takeBatchRefusal(); ok {
			s.refuseBatch(w, refusal)
			return
		}
	}
	if fault, ok := s.takeFault(requests, batch); ok && s.applyWholeFault(w, r, fault) {
		return
	}
	responses := make([]rpcResponse, len(requests))
	for i := range requests {
		responses[i] = s.answer(r.Context(), requests[i])
		if fault, ok := s.takeMethodRPCFault(requests[i].Method); ok {
			responses[i].Result = nil
			responses[i].Error = &rpcError{Code: fault.code, Message: fault.message, Data: fault.data}
		}
	}
	if batch {
		if mutation, ok := s.takeBatchMutation(); ok {
			responses = mutateBatch(responses, mutation)
		}
		s.writeJSON(w, responses)
		return
	}
	s.writeJSON(w, responses[0])
}

func (s *Server) record(requests []rpcRequest, batch bool, headers http.Header) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, request := range requests {
		s.requests = append(s.requests, Request{
			Method: request.Method, Params: slices.Clone(request.Params), Batch: batch,
			BatchSize: len(requests), Headers: headers.Clone(),
		})
	}
}

func (s *Server) answer(ctx context.Context, request rpcRequest) rpcResponse {
	response := rpcResponse{JSONRPC: "2.0", ID: slices.Clone(request.ID)}
	var result any
	var err error
	switch request.Method {
	case "eth_chainId":
		id := s.upstream.ChainID()
		if s.chainID != nil {
			id = *s.chainID
		}
		result = quantity(uint64(id))
	case "eth_getBlockByNumber":
		result, err = s.block(ctx, request.Params)
	case "eth_getLogs":
		result, err = s.logs(ctx, request.Params)
	case "eth_getTransactionByHash":
		result, err = s.transaction(ctx, request.Params)
	case "eth_call":
		result, err = s.call(ctx, request.Params)
	default:
		response.Error = &rpcError{Code: -32601, Message: "method not found"}
		return response
	}
	if err != nil {
		if core.KindOf(err) == core.KindNotFound {
			response.Result = json.RawMessage("null")
			return response
		}
		response.Error = wireError(err)
		return response
	}
	response.Result = result
	return response
}

func (s *Server) block(ctx context.Context, raw json.RawMessage) (any, error) {
	var params []json.RawMessage
	if err := json.Unmarshal(raw, &params); err != nil || len(params) != 2 {
		return nil, core.Errorf(core.KindInvalidRequest, "eth_getBlockByNumber", "want block and full-transactions flag")
	}
	var full bool
	if err := json.Unmarshal(params[1], &full); err != nil || full {
		return nil, core.Errorf(core.KindInvalidRequest, "eth_getBlockByNumber", "full transactions must be false")
	}
	var selector string
	if err := json.Unmarshal(params[0], &selector); err != nil {
		return nil, core.E(core.KindInvalidRequest, "eth_getBlockByNumber", err)
	}
	var header core.Header
	var err error
	switch core.BlockTag(selector) {
	case core.TagLatest, core.TagSafe, core.TagFinalized:
		header, err = s.upstream.HeaderByTag(ctx, core.BlockTag(selector))
	default:
		var number uint64
		number, err = parseQuantity(selector)
		if err == nil {
			header, err = s.upstream.HeaderByNumber(ctx, number)
		}
	}
	if err != nil {
		return nil, err
	}
	return blockJSON(header), nil
}

func (s *Server) logs(ctx context.Context, raw json.RawMessage) (any, error) {
	var params []struct {
		FromBlock string            `json:"fromBlock"`
		ToBlock   string            `json:"toBlock"`
		Address   json.RawMessage   `json:"address"`
		Topics    []json.RawMessage `json:"topics"`
	}
	if err := json.Unmarshal(raw, &params); err != nil || len(params) != 1 {
		return nil, core.Errorf(core.KindInvalidRequest, "eth_getLogs", "want one filter")
	}
	from, err := parseQuantity(params[0].FromBlock)
	if err != nil {
		return nil, core.E(core.KindInvalidRequest, "eth_getLogs", err)
	}
	to, err := parseQuantity(params[0].ToBlock)
	if err != nil {
		return nil, core.E(core.KindInvalidRequest, "eth_getLogs", err)
	}
	filter := core.LogFilter{}
	if len(params[0].Address) > 0 && string(params[0].Address) != "null" {
		if params[0].Address[0] == '[' {
			var values []string
			if err := json.Unmarshal(params[0].Address, &values); err != nil {
				return nil, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
			for _, value := range values {
				address, err := core.ParseAddress(value)
				if err != nil {
					return nil, core.E(core.KindInvalidRequest, "eth_getLogs", err)
				}
				filter.Addresses = append(filter.Addresses, address)
			}
		} else {
			var value string
			if err := json.Unmarshal(params[0].Address, &value); err != nil {
				return nil, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
			address, err := core.ParseAddress(value)
			if err != nil {
				return nil, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
			filter.Addresses = []core.Address{address}
		}
	}
	if len(params[0].Topics) > 0 && string(params[0].Topics[0]) != "null" {
		var values []string
		if params[0].Topics[0][0] == '[' {
			if err := json.Unmarshal(params[0].Topics[0], &values); err != nil {
				return nil, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
		} else {
			var value string
			if err := json.Unmarshal(params[0].Topics[0], &value); err != nil {
				return nil, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
			values = []string{value}
		}
		for _, value := range values {
			topic, err := core.ParseHash(value)
			if err != nil {
				return nil, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
			filter.Topic0 = append(filter.Topic0, topic)
		}
	}
	logs, _, err := s.upstream.Logs(ctx, filter, from, to)
	if err != nil {
		return nil, err
	}
	result := make([]map[string]any, len(logs))
	for i, log := range logs {
		result[i] = map[string]any{
			"address": log.Address.Hex(), "topics": hashes(log.Topics), "data": dataHex(log.Data),
			"blockNumber": quantity(log.BlockNumber), "blockHash": log.BlockHash.Hex(),
			"transactionHash": log.TxHash.Hex(), "transactionIndex": quantity(uint64(log.TxIndex)),
			"logIndex": quantity(uint64(log.LogIndex)), "removed": false,
		}
		if s.blockTimestamps {
			header, headerErr := s.upstream.HeaderByNumber(ctx, log.BlockNumber)
			if headerErr != nil {
				return nil, headerErr
			}
			result[i]["blockTimestamp"] = quantity(uint64(header.Time.Unix())) // #nosec G115 -- EVM timestamps are non-negative.
		}
	}
	return result, nil
}

func (s *Server) transaction(ctx context.Context, raw json.RawMessage) (any, error) {
	var params []string
	if err := json.Unmarshal(raw, &params); err != nil || len(params) != 1 {
		return nil, core.Errorf(core.KindInvalidRequest, "eth_getTransactionByHash", "want one hash")
	}
	hash, err := core.ParseHash(params[0])
	if err != nil {
		return nil, core.E(core.KindInvalidRequest, "eth_getTransactionByHash", err)
	}
	tx, err := s.upstream.TransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	var to any
	if tx.To != nil {
		to = tx.To.Hex()
	}
	return map[string]any{
		"hash": tx.Hash.Hex(), "blockNumber": quantity(tx.BlockNumber), "blockHash": tx.BlockHash.Hex(),
		"transactionIndex": quantity(uint64(tx.Index)), "from": tx.From.Hex(), "to": to, "input": dataHex(tx.Input),
	}, nil
}

func (s *Server) call(ctx context.Context, raw json.RawMessage) (any, error) {
	var params []json.RawMessage
	if err := json.Unmarshal(raw, &params); err != nil || len(params) != 2 {
		return nil, core.Errorf(core.KindInvalidRequest, "eth_call", "want call and block")
	}
	var call struct {
		To    string `json:"to"`
		Data  string `json:"data"`
		Input string `json:"input"`
	}
	if err := json.Unmarshal(params[0], &call); err != nil {
		return nil, core.E(core.KindInvalidRequest, "eth_call", err)
	}
	address, err := core.ParseAddress(call.To)
	if err != nil {
		return nil, core.E(core.KindInvalidRequest, "eth_call", err)
	}
	input := call.Data
	if input == "" {
		input = call.Input
	}
	data, err := parseData(input)
	if err != nil {
		return nil, core.E(core.KindInvalidRequest, "eth_call", err)
	}
	var header core.Header
	if len(params[1]) > 0 && params[1][0] == '{' {
		if s.takeEIP1898Refusal() {
			return nil, &forcedRPCError{-32602, "invalid argument 1: cannot unmarshal object", nil}
		}
		var block struct {
			BlockHash        string `json:"blockHash"`
			RequireCanonical bool   `json:"requireCanonical"`
		}
		if err := json.Unmarshal(params[1], &block); err != nil || block.BlockHash == "" {
			return nil, core.Errorf(core.KindInvalidRequest, "eth_call", "invalid block object")
		}
		hash, parseErr := core.ParseHash(block.BlockHash)
		if parseErr != nil {
			return nil, core.E(core.KindInvalidRequest, "eth_call", parseErr)
		}
		var ok bool
		header, ok = s.upstream.HeaderByHash(hash)
		if !ok {
			return nil, core.Errorf(core.KindNotFound, "eth_call", "block %s", hash)
		}
	} else {
		var selector string
		if err := json.Unmarshal(params[1], &selector); err != nil {
			return nil, core.E(core.KindInvalidRequest, "eth_call", err)
		}
		number, parseErr := parseQuantity(selector)
		if parseErr != nil {
			return nil, core.E(core.KindInvalidRequest, "eth_call", parseErr)
		}
		header, err = s.upstream.HeaderByNumber(ctx, number)
		if err != nil {
			return nil, err
		}
	}
	result, err := s.upstream.Call(ctx, address, data, header.Ref())
	if err != nil {
		return nil, err
	}
	return dataHex(result), nil
}

type forcedRPCError struct {
	code    int
	message string
	data    any
}

func (e *forcedRPCError) Error() string { return e.message }

func wireError(err error) *rpcError {
	var forced *forcedRPCError
	if errors.As(err, &forced) {
		return &rpcError{Code: forced.code, Message: forced.message, Data: forced.data}
	}
	switch core.KindOf(err) {
	case core.KindUnknown:
		return &rpcError{Code: -32000, Message: "unknown provider error"}
	case core.KindTransient:
		return &rpcError{Code: -32000, Message: "upstream temporarily unavailable"}
	case core.KindRateLimited:
		return &rpcError{Code: -32005, Message: "rate limit exceeded"}
	case core.KindRangeTooLarge:
		return &rpcError{Code: -32602, Message: "query exceeds max block range"}
	case core.KindResponseTooLarge:
		return &rpcError{Code: -32005, Message: "query returned more than allowed results"}
	case core.KindUnsupported:
		return &rpcError{Code: -32601, Message: "method or tag unsupported"}
	case core.KindInconsistent:
		return &rpcError{Code: -32000, Message: "inconsistent upstream response"}
	case core.KindInvalidRequest:
		return &rpcError{Code: -32602, Message: "invalid parameters"}
	case core.KindFatal:
		return &rpcError{Code: -32000, Message: "provider chain mismatch"}
	case core.KindCanceled:
		return &rpcError{Code: -32000, Message: "request canceled"}
	case core.KindNotFound:
		return &rpcError{Code: -32000, Message: "unknown provider error"}
	default:
		return &rpcError{Code: -32000, Message: "unknown provider error"}
	}
}

func blockJSON(header core.Header) map[string]any {
	return map[string]any{"number": quantity(header.Number), "hash": header.Hash.Hex(), "parentHash": header.ParentHash.Hex(), "timestamp": quantity(uint64(header.Time.Unix()))} // #nosec G115 -- EVM timestamps are non-negative.
}

func quantity(value uint64) string { return fmt.Sprintf("0x%x", value) }

func parseQuantity(value string) (uint64, error) {
	if !strings.HasPrefix(value, "0x") || len(value) < 3 {
		return 0, fmt.Errorf("invalid quantity %q", value)
	}
	return strconv.ParseUint(value[2:], 16, 64)
}

func dataHex(data []byte) string { return "0x" + hex.EncodeToString(data) }

func parseData(value string) ([]byte, error) {
	if value == "" {
		return nil, nil
	}
	if !strings.HasPrefix(value, "0x") {
		return nil, fmt.Errorf("data lacks 0x prefix")
	}
	return hex.DecodeString(value[2:])
}

func hashes(values []core.Hash) []string {
	out := make([]string, len(values))
	for i := range values {
		out[i] = values[i].Hex()
	}
	return out
}

func (s *Server) takeFault(requests []rpcRequest, batch bool) (Fault, bool) {
	methods := make([]string, 0, len(requests)+1)
	if batch {
		methods = append(methods, BatchMethod)
	}
	for _, request := range requests {
		methods = append(methods, request.Method)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, method := range methods {
		queue := s.faults[method]
		if len(queue) == 0 || queue[0].fault.kind == faultRPC {
			continue
		}
		fault := queue[0].fault
		queue[0].left--
		if queue[0].left <= 0 {
			queue = queue[1:]
		}
		s.faults[method] = queue
		return fault, true
	}
	return Fault{}, false
}

func (s *Server) takeMethodRPCFault(method string) (Fault, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	queue := s.faults[method]
	if len(queue) == 0 || queue[0].fault.kind != faultRPC {
		return Fault{}, false
	}
	fault := queue[0].fault
	queue[0].left--
	if queue[0].left <= 0 {
		queue = queue[1:]
	}
	s.faults[method] = queue
	return fault, true
}

func (s *Server) applyWholeFault(w http.ResponseWriter, r *http.Request, fault Fault) bool {
	switch fault.kind {
	case faultHTTP:
		if fault.retryAfter != "" {
			w.Header().Set("Retry-After", fault.retryAfter)
		}
		w.WriteHeader(fault.status)
		return true
	case faultInvalidJSON:
		_, _ = io.WriteString(w, fault.body)
		return true
	case faultHold:
		if fault.hold == nil {
			return false
		}
		fault.hold.enteredOnce.Do(func() { close(fault.hold.entered) })
		select {
		case <-fault.hold.ch:
			return false
		case <-r.Context().Done():
			return true
		}
	case faultTruncate:
		body, _ := json.Marshal(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("1"), Result: "ok"})
		n := min(max(fault.bytes, 0), len(body))
		_, _ = w.Write(body[:n])
		return true
	case faultOversized:
		s.writeJSON(w, rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("1"), Result: strings.Repeat("x", max(fault.bytes, 0))})
		return true
	case faultRPC:
		return false
	default:
		return false
	}
}

func (s *Server) takeBatchRefusal() (BatchRefusal, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return takeCounted(&s.batchRefusals)
}
func (s *Server) takeBatchMutation() (BatchMutation, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return takeCounted(&s.batchMutations)
}
func takeCounted[T any](queue *[]counted[T]) (T, bool) {
	var zero T
	if len(*queue) == 0 {
		return zero, false
	}
	value := (*queue)[0].value
	(*queue)[0].left--
	if (*queue)[0].left <= 0 {
		*queue = (*queue)[1:]
	}
	return value, true
}

func (s *Server) takeEIP1898Refusal() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.eip1898 <= 0 {
		return false
	}
	s.eip1898--
	return true
}

func (s *Server) refuseBatch(w http.ResponseWriter, style BatchRefusal) {
	switch style {
	case BatchHTTP400:
		http.Error(w, "batch requests are not supported", http.StatusBadRequest)
	case BatchInvalidRequest:
		s.writeJSON(w, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: -32600, Message: "invalid request"}})
	case BatchErrorObject:
		s.writeJSON(w, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: -32000, Message: "batch requests are not supported"}})
	default:
		s.writeJSON(w, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: -32000, Message: "batch requests are not supported"}})
	}
}

func mutateBatch(responses []rpcResponse, mutation BatchMutation) []rpcResponse {
	switch mutation {
	case BatchOmitResponse:
		if len(responses) > 0 {
			return responses[:len(responses)-1]
		}
	case BatchReverseResponses:
		slices.Reverse(responses)
	case BatchOmitID:
		if len(responses) > 0 {
			responses[0].ID = nil
		}
	}
	return responses
}

func (s *Server) writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
