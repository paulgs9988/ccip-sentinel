// Package rpcserver exposes a scripted testkit upstream through Ethereum
// JSON-RPC over HTTP.
//
// Each request consumes exactly one matching upstream operation:
// eth_chainId uses ChainID, eth_getBlockByNumber uses HeaderByNumber or
// HeaderByTag, eth_getLogs uses Logs, eth_getTransactionByHash uses
// TransactionByHash, and eth_call uses Call. Timestamp and block-parameter
// resolution use unrecorded lookups and consume no failure or OnCall hook.
//
// Classified errors use provider wire forms recognized by internal/rpc:
// KindUnknown is JSON-RPC -32000; KindTransient is HTTP 503; KindRateLimited
// is HTTP 429 with Retry-After when supplied; KindRangeTooLarge is -32602 with
// "eth_getLogs is limited to a N range"; KindResponseTooLarge is -32005 with
// "query returned more than allowed results"; KindUnsupported is -32601;
// KindInvalidRequest is -32602, except call reverts use code 3. Not-found
// blocks and transactions are null, while missing log anchors and call blocks
// are -32000 errors containing "header not found". KindInconsistent,
// KindFatal, and KindCanceled are internal states that cannot be scripted onto
// a provider wire; encountering one while the request is live fails the test.
// Cancellation caused by the HTTP request's own context ending is silent.
//
// Fault counts are HTTP-request counts, not JSON-RPC entries in a batch.
//
// With WithBlockTimestamps the time of each log comes from a second lookup of
// its block. A test that reorganises the chain while a request is in flight
// can therefore see eth_getLogs answer -32000 "header for hash not found".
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
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

const BatchMethod = "$batch"

type Option func(*config)

// Fault describes one wire-level failure. Its scripted count is measured in
// HTTP requests; a batch consumes one count, regardless of its entry count.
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
	logFrom    *uint64
	persistent bool
}

type faultKind uint8

const (
	faultHTTP faultKind = iota + 1
	faultRPC
	faultTruncate
	faultInvalidJSON
	faultHold
	faultHoldAnswer
	faultOversized
	faultDisconnect
)

// HTTPStatus returns an HTTP fault. The optional body is written verbatim.
func HTTPStatus(status int, retryAfter string, body ...string) Fault {
	fault := Fault{kind: faultHTTP, status: status, retryAfter: retryAfter}
	if len(body) > 0 {
		fault.body = body[0]
	}
	return fault
}

func JSONRPCError(code int, message string, data any) Fault {
	return Fault{kind: faultRPC, code: code, message: message, data: data}
}

// TruncatedBody sends the first after bytes of the response and then closes
// the connection. after must be shorter than the response; otherwise the
// test fails and an empty response is sent.
func TruncatedBody(after int) Fault { return Fault{kind: faultTruncate, bytes: after} }
func InvalidJSON(body string) Fault { return Fault{kind: faultInvalidJSON, body: body} }
func HeldResponse(hold *Hold) Fault { return Fault{kind: faultHold, hold: hold} }

// HeldAnswer computes an answer immediately and holds it before writing it to
// the client. Changes to the scripted upstream after Await returns cannot
// change the held answer.
func HeldAnswer(hold *Hold) Fault { return Fault{kind: faultHoldAnswer, hold: hold} }

// HeldLogRangeAnswer holds a computed eth_getLogs answer only when the
// request begins at from. Earlier requests do not consume the fault.
func HeldLogRangeAnswer(hold *Hold, from uint64) Fault {
	return Fault{kind: faultHoldAnswer, hold: hold, logFrom: &from}
}

func OversizedBody(bytes int) Fault { return Fault{kind: faultOversized, bytes: bytes} }
func Disconnect() Fault             { return Fault{kind: faultDisconnect} }

// CloseConnection is an alias for Disconnect.
func CloseConnection() Fault { return Disconnect() }

// UntilCleared makes a fault remain active until ClearFaults is called.
func UntilCleared(fault Fault) Fault { fault.persistent = true; return fault }

func WithFault(method string, fault Fault, times int) Option {
	return func(c *config) { c.faults[method] = append(c.faults[method], scriptedFault{fault: fault, left: times}) }
}

func WithBlockTimestamps() Option        { return func(c *config) { c.blockTimestamps = true } }
func WithChainID(id core.ChainID) Option { return func(c *config) { c.chainID = &id } }

type BatchRefusal uint8

const (
	BatchErrorObject BatchRefusal = iota + 1
	BatchHTTP400
	BatchInvalidRequest
)

func WithBatchRefusal(style BatchRefusal, times int) Option {
	return func(c *config) {
		c.batchRefusals = append(c.batchRefusals, counted[BatchRefusal]{value: style, left: times})
	}
}

func WithEIP1898Refusal(times int) Option { return func(c *config) { c.eip1898 = times } }

type BatchMutation uint8

const (
	BatchOmitResponse BatchMutation = iota + 1
	BatchReverseResponses
	BatchOmitID
)

func WithBatchMutation(mutation BatchMutation, times int) Option {
	return func(c *config) {
		c.batchMutations = append(c.batchMutations, counted[BatchMutation]{value: mutation, left: times})
	}
}

type Hold struct {
	once         sync.Once
	enteredOnce  sync.Once
	canceledOnce sync.Once
	answeredOnce sync.Once
	ch           chan struct{}
	entered      chan struct{}
	canceled     chan struct{}
	answered     chan struct{}
}

func NewHold() *Hold {
	return &Hold{ch: make(chan struct{}), entered: make(chan struct{}), canceled: make(chan struct{}), answered: make(chan struct{})}
}
func (h *Hold) Release() { h.once.Do(func() { close(h.ch) }) }

func (h *Hold) Await(ctx context.Context) error {
	select {
	case <-h.entered:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// AwaitCanceled waits until the client abandons the held HTTP request.
func (h *Hold) AwaitCanceled(ctx context.Context) error {
	select {
	case <-h.canceled:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// AwaitAnswered waits until the released response has been written by the
// scripted server. It does not fire when the client cancels first.
func (h *Hold) AwaitAnswered(ctx context.Context) error {
	select {
	case <-h.answered:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type Request struct {
	HTTPMethod string
	Path       string
	Method     string
	Params     json.RawMessage
	Batch      bool
	BatchSize  int
	Headers    http.Header
	ArrivedAt  time.Time
}

// ServedFault records a scripted fault that was consumed by an HTTP request.
type ServedFault struct {
	Method     string
	Status     int
	RetryAfter string
	ArrivedAt  time.Time
}

type Server struct {
	t        testing.TB
	upstream *testkit.Upstream
	address  string
	url      string

	mu              sync.Mutex
	requests        []Request
	faults          map[string][]scriptedFault
	batchRefusals   []counted[BatchRefusal]
	batchMutations  []counted[BatchMutation]
	eip1898         int
	blockTimestamps bool
	chainID         *core.ChainID
	knownHashes     map[core.Hash]struct{}
	repeatLogs      int
	repeatedAnswers int
	servedFaults    []ServedFault
	unstatedRange   bool

	lifeMu   sync.Mutex
	server   *http.Server
	listener net.Listener
	closed   bool
	serveWG  sync.WaitGroup
	handlers sync.WaitGroup
	connMu   sync.Mutex
	connCond *sync.Cond
	conns    int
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
	value      T
	left       int
	persistent bool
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
		t: t, upstream: upstream, address: listener.Addr().String(), url: "http://" + listener.Addr().String(),
		faults: c.faults, batchRefusals: c.batchRefusals, batchMutations: c.batchMutations,
		eip1898: c.eip1898, blockTimestamps: c.blockTimestamps, chainID: c.chainID,
		knownHashes: make(map[core.Hash]struct{}),
	}
	s.connCond = sync.NewCond(&s.connMu)
	s.validateScripts()
	s.startWithListener(listener)
	t.Cleanup(s.close)
	return s
}

func (s *Server) URL() string { return s.url }

// Fault appends a fault script while the server is running.
func (s *Server) Fault(method string, fault Fault, times int) {
	if err := validateFault(method, fault, times); err != nil {
		s.t.Errorf("rpcserver.Fault: %v", err)
		return
	}
	s.mu.Lock()
	s.faults[method] = append(s.faults[method], scriptedFault{fault: fault, left: times})
	s.mu.Unlock()
}

func (s *Server) FaultUntilCleared(method string, fault Fault) {
	s.Fault(method, UntilCleared(fault), 1)
}

func (s *Server) ClearFaults() {
	s.mu.Lock()
	s.faults = make(map[string][]scriptedFault)
	s.mu.Unlock()
}

// RefuseBatches appends a batch-refusal script while the server is running.
func (s *Server) RefuseBatches(style BatchRefusal, times int) {
	if err := validateBatchRefusal(style, times); err != nil {
		s.t.Errorf("rpcserver.RefuseBatches: %v", err)
		return
	}
	s.mu.Lock()
	s.batchRefusals = append(s.batchRefusals, counted[BatchRefusal]{value: style, left: times})
	s.mu.Unlock()
}

func (s *Server) RefuseBatchesUntilCleared(style BatchRefusal) {
	if err := validateBatchRefusal(style, 1); err != nil {
		s.t.Errorf("rpcserver.RefuseBatchesUntilCleared: %v", err)
		return
	}
	s.mu.Lock()
	s.batchRefusals = append(s.batchRefusals, counted[BatchRefusal]{value: style, left: 1, persistent: true})
	s.mu.Unlock()
}

func (s *Server) ClearBatchRefusals() { s.mu.Lock(); s.batchRefusals = nil; s.mu.Unlock() }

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

// ServedFaults returns scripted faults consumed since the server was created.
func (s *Server) ServedFaults() []ServedFault {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.servedFaults)
}

// RepeatedLogAnswers returns how many eth_getLogs answers contained duplicate
// log identities.
func (s *Server) RepeatedLogAnswers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.repeatedAnswers
}

// OmitRangeLimitInErrors makes range refusals omit the provider's numeric
// limit. This models providers whose limit can change without being stated.
func (s *Server) OmitRangeLimitInErrors() {
	s.mu.Lock()
	s.unstatedRange = true
	s.mu.Unlock()
}

func (s *Server) Reset() { s.mu.Lock(); s.requests = nil; s.mu.Unlock() }

// RepeatLogs duplicates every log in each of the next responses. It models a
// provider that returns the same log identity more than once in one answer.
func (s *Server) RepeatLogs(responses int) {
	if responses <= 0 {
		s.t.Errorf("rpcserver.RepeatLogs: responses must be positive")
		return
	}
	s.mu.Lock()
	s.repeatLogs += responses
	s.mu.Unlock()
}

// Stop makes the address refuse connections and waits for every handler.
func (s *Server) Stop() {
	s.lifeMu.Lock()
	server, listener := s.server, s.listener
	s.server, s.listener = nil, nil
	s.lifeMu.Unlock()
	if server == nil {
		return
	}
	_ = server.Close()
	_ = listener.Close()
	s.serveWG.Wait()
	s.connMu.Lock()
	for s.conns != 0 {
		s.connCond.Wait()
	}
	s.connMu.Unlock()
	s.handlers.Wait()
}

// Start resumes service on the same address after Stop.
func (s *Server) Start() {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	if s.closed {
		s.t.Error("rpcserver.Start: server cleanup has run")
		return
	}
	if s.server != nil {
		return
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", s.address)
	if err != nil {
		s.t.Errorf("rpcserver.Start: listen: %v", err)
		return
	}
	s.startWithListenerLocked(listener)
}

func (s *Server) startWithListener(listener net.Listener) {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	s.startWithListenerLocked(listener)
}

func (s *Server) startWithListenerLocked(listener net.Listener) {
	server := &http.Server{Handler: s, ReadHeaderTimeout: 24 * time.Hour, ConnState: s.connectionState}
	s.server, s.listener = server, listener
	s.serveWG.Add(1)
	go func() {
		defer s.serveWG.Done()
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.t.Errorf("rpcserver: serve: %v", err)
		}
	}()
}

func (s *Server) connectionState(_ net.Conn, state http.ConnState) {
	s.connMu.Lock()
	switch state {
	case http.StateNew:
		s.conns++
	case http.StateHijacked, http.StateClosed:
		s.conns--
		s.connCond.Broadcast()
	case http.StateActive, http.StateIdle:
	}
	s.connMu.Unlock()
}

func (s *Server) close() {
	s.Stop()
	s.lifeMu.Lock()
	s.closed = true
	s.lifeMu.Unlock()
}

func (s *Server) validateScripts() {
	for method, queue := range s.faults {
		for _, script := range queue {
			if err := validateFault(method, script.fault, script.left); err != nil {
				s.t.Errorf("rpcserver.New: %v", err)
			}
		}
	}
	for _, script := range s.batchRefusals {
		if err := validateBatchRefusal(script.value, script.left); err != nil {
			s.t.Errorf("rpcserver.New: %v", err)
		}
	}
	if s.eip1898 < 0 {
		s.t.Error("rpcserver.New: EIP-1898 refusal count must not be negative")
	}
}

func validateFault(method string, fault Fault, times int) error {
	if !validRPCMethod(method) {
		return fmt.Errorf("unknown method %q", method)
	}
	if times <= 0 {
		return fmt.Errorf("times must be positive")
	}
	if fault.kind < faultHTTP || fault.kind > faultDisconnect {
		return fmt.Errorf("unknown fault")
	}
	if (fault.kind == faultHold || fault.kind == faultHoldAnswer) && fault.hold == nil {
		return fmt.Errorf("held response requires a hold")
	}
	if fault.logFrom != nil && (method != "eth_getLogs" || fault.kind != faultHoldAnswer) {
		return fmt.Errorf("range-specific held answer requires eth_getLogs")
	}
	if fault.kind == faultHTTP && fault.status <= 0 {
		return fmt.Errorf("HTTPStatus requires a positive status")
	}
	if fault.kind == faultTruncate && fault.bytes < 0 {
		return fmt.Errorf("TruncatedBody requires a non-negative byte count")
	}
	if fault.kind == faultOversized && fault.bytes < 0 {
		return fmt.Errorf("OversizedBody requires a non-negative byte count")
	}
	return nil
}

func validRPCMethod(method string) bool {
	switch method {
	case BatchMethod, "eth_chainId", "eth_getBlockByNumber", "eth_getLogs", "eth_getTransactionByHash", "eth_call":
		return true
	default:
		return false
	}
}

func validateBatchRefusal(style BatchRefusal, times int) error {
	if times <= 0 {
		return fmt.Errorf("times must be positive")
	}
	switch style {
	case BatchErrorObject, BatchHTTP400, BatchInvalidRequest:
		return nil
	default:
		return fmt.Errorf("unknown batch refusal %d", style)
	}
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
type httpFailure struct {
	status     int
	retryAfter string
	response   rpcResponse
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handlers.Add(1)
	defer s.handlers.Done()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s.writeJSON(w, rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error"}})
		return
	}
	trimmed := bytes.TrimSpace(body)
	batch := len(trimmed) > 0 && trimmed[0] == '['
	requests, ok := decodeRequests(trimmed, batch)
	if !ok {
		s.writeJSON(w, rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error"}})
		return
	}
	s.record(requests, batch, r)
	if batch {
		if refusal, found := s.takeBatchRefusal(); found {
			s.refuseBatch(w, refusal)
			return
		}
	}
	selected, hasFault := s.takeFault(requests, batch)
	var releasedHold *Hold
	defer func() {
		if releasedHold != nil && r.Context().Err() == nil {
			releasedHold.answeredOnce.Do(func() { close(releasedHold.answered) })
		}
	}()
	var postFault *Fault
	var heldAnswer *Hold
	if hasFault {
		s.recordServedFault(requests, selected)
		switch selected.fault.kind {
		case faultRPC:
			// Applied below so method-scoped batch faults replace only one item.
		case faultHold:
			selected.fault.hold.enteredOnce.Do(func() { close(selected.fault.hold.entered) })
			select {
			case <-selected.fault.hold.ch:
				releasedHold = selected.fault.hold
			case <-r.Context().Done():
				selected.fault.hold.canceledOnce.Do(func() { close(selected.fault.hold.canceled) })
				return
			}
		case faultHoldAnswer:
			heldAnswer = selected.fault.hold
		case faultTruncate:
			postFault = &selected.fault
		case faultHTTP, faultInvalidJSON, faultOversized, faultDisconnect:
			if s.applyImmediateFault(w, selected.fault) {
				return
			}
		}
	}
	responses := make([]rpcResponse, len(requests))
	responseIsBatch := batch
	for i := range requests {
		if hasFault && selected.fault.kind == faultRPC && (selected.whole || selected.index == i) {
			id := slices.Clone(requests[i].ID)
			if selected.whole {
				id = json.RawMessage("null")
			}
			responses[i] = rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: selected.fault.code, Message: selected.fault.message, Data: selected.fault.data}}
			if selected.whole {
				responses = responses[:1]
				responseIsBatch = false
				break
			}
			continue
		}
		var failure *httpFailure
		responses[i], failure = s.answer(r.Context(), requests[i])
		if failure != nil {
			s.writeHTTPFailure(w, *failure)
			return
		}
	}
	if responseIsBatch {
		if mutation, found := s.takeBatchMutation(); found {
			responses = mutateBatch(responses, mutation)
		}
	}
	value := any(responses)
	if !responseIsBatch {
		value = responses[0]
	}
	encoded, _ := json.Marshal(value)
	encoded = append(encoded, '\n')
	if heldAnswer != nil {
		heldAnswer.enteredOnce.Do(func() { close(heldAnswer.entered) })
		select {
		case <-heldAnswer.ch:
			releasedHold = heldAnswer
		case <-r.Context().Done():
			heldAnswer.canceledOnce.Do(func() { close(heldAnswer.canceled) })
			return
		}
	}
	if postFault != nil {
		if postFault.bytes >= len(encoded) {
			s.t.Errorf("rpcserver: TruncatedBody(%d) must be shorter than the %d-byte response", postFault.bytes, len(encoded))
			return
		}
		s.writeTruncated(w, encoded, postFault.bytes)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(encoded)
}

func decodeRequests(body []byte, batch bool) ([]rpcRequest, bool) {
	if batch {
		var requests []rpcRequest
		if err := json.Unmarshal(body, &requests); err != nil || len(requests) == 0 {
			return nil, false
		}
		return requests, true
	}
	var request rpcRequest
	if err := json.Unmarshal(body, &request); err != nil {
		return nil, false
	}
	return []rpcRequest{request}, true
}

func (s *Server) record(requests []rpcRequest, batch bool, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	arrivedAt := core.SystemClock{}.Now()
	for _, request := range requests {
		s.requests = append(s.requests, Request{HTTPMethod: r.Method, Path: r.URL.Path, Method: request.Method, Params: slices.Clone(request.Params), Batch: batch, BatchSize: len(requests), Headers: r.Header.Clone(), ArrivedAt: arrivedAt})
	}
}

func (s *Server) recordServedFault(requests []rpcRequest, selected selectedFault) {
	method := BatchMethod
	if !selected.whole && selected.index >= 0 && selected.index < len(requests) {
		method = requests[selected.index].Method
	}
	s.mu.Lock()
	s.servedFaults = append(s.servedFaults, ServedFault{
		Method: method, Status: selected.fault.status, RetryAfter: selected.fault.retryAfter,
		ArrivedAt: core.SystemClock{}.Now(),
	})
	s.mu.Unlock()
}

func (s *Server) answer(ctx context.Context, request rpcRequest) (rpcResponse, *httpFailure) {
	response := rpcResponse{JSONRPC: "2.0", ID: nonemptyID(request.ID)}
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
		return response, nil
	}
	if err == nil {
		response.Result = result
		return response, nil
	}
	if core.KindOf(err) == core.KindCanceled && ctx.Err() != nil {
		return response, nil
	}
	if core.KindOf(err) == core.KindNotFound && (request.Method == "eth_getBlockByNumber" || request.Method == "eth_getTransactionByHash") {
		response.Result = json.RawMessage("null")
		return response, nil
	}
	if failure := s.classifiedFailure(request, err); failure != nil {
		return response, failure
	}
	response.Error = wireError(err)
	return response, nil
}

func nonemptyID(id json.RawMessage) json.RawMessage {
	if len(id) == 0 {
		return json.RawMessage("null")
	}
	return slices.Clone(id)
}

func (s *Server) classifiedFailure(request rpcRequest, err error) *httpFailure {
	kind := core.KindOf(err)
	if !providerCanRepresent(kind) {
		s.t.Errorf("rpcserver: error kind %s cannot be represented by a provider response", kind)
		return nil
	}
	switch kind {
	case core.KindTransient:
		return &httpFailure{status: http.StatusServiceUnavailable, response: rpcResponse{JSONRPC: "2.0", ID: nonemptyID(request.ID), Error: &rpcError{Code: -32000, Message: "upstream temporarily unavailable"}}}
	case core.KindRateLimited:
		retry := ""
		if delay, ok := core.RetryAfter(err); ok {
			seconds := delay / time.Second
			if delay%time.Second != 0 {
				seconds++
			}
			retry = strconv.FormatInt(int64(seconds), 10)
		}
		return &httpFailure{status: http.StatusTooManyRequests, retryAfter: retry, response: rpcResponse{JSONRPC: "2.0", ID: nonemptyID(request.ID), Error: &rpcError{Code: -32005, Message: "rate limit exceeded"}}}
	case core.KindUnknown, core.KindRangeTooLarge, core.KindResponseTooLarge, core.KindNotFound,
		core.KindUnsupported, core.KindInvalidRequest:
		return nil
	case core.KindInconsistent, core.KindFatal, core.KindCanceled:
		return nil
	default:
		return nil
	}
}

func providerCanRepresent(kind core.ErrorKind) bool {
	switch kind {
	case core.KindInconsistent, core.KindFatal, core.KindCanceled:
		return false
	case core.KindUnknown, core.KindTransient, core.KindRateLimited, core.KindRangeTooLarge,
		core.KindResponseTooLarge, core.KindNotFound, core.KindUnsupported, core.KindInvalidRequest:
		return true
	default:
		return true
	}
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
		} else {
			err = core.E(core.KindInvalidRequest, "eth_getBlockByNumber", err)
		}
	}
	if err != nil {
		return nil, err
	}
	s.remember(header.Hash)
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
	filter, err := parseFilter(params[0].Address, params[0].Topics)
	if err != nil {
		return nil, err
	}
	logs, _, err := s.upstream.Logs(ctx, filter, from, to)
	if err != nil {
		switch {
		case core.KindOf(err) == core.KindNotFound && errors.Is(err, testkit.ErrLogAnchorUnavailable):
			logs, err = s.upstream.LogsAvailable(filter, from, to)
			if err != nil {
				return nil, err
			}
		case core.KindOf(err) == core.KindRangeTooLarge:
			limit := s.upstream.RangeLimit()
			if limit == 0 {
				limit = to - from + 1
			}
			s.mu.Lock()
			unstated := s.unstatedRange
			s.mu.Unlock()
			if unstated {
				return nil, &forcedRPCError{code: -32005, message: "block range too large"}
			}
			return nil, &forcedRPCError{code: -32602, message: fmt.Sprintf("eth_getLogs is limited to a %d range", limit)}
		default:
			return nil, err
		}
	}
	result := make([]map[string]any, len(logs))
	for i, log := range logs {
		result[i] = map[string]any{"address": log.Address.Hex(), "topics": hashes(log.Topics), "data": dataHex(log.Data), "blockNumber": quantity(log.BlockNumber), "blockHash": log.BlockHash.Hex(), "transactionHash": log.TxHash.Hex(), "transactionIndex": quantity(uint64(log.TxIndex)), "logIndex": quantity(uint64(log.LogIndex)), "removed": false}
		s.remember(log.BlockHash)
		if s.blockTimestamps {
			header, ok := s.upstream.HeaderForLog(log.BlockHash)
			if !ok {
				return nil, &forcedRPCError{code: -32000, message: "header for hash not found"}
			}
			result[i]["blockTimestamp"] = quantity(uint64(header.Time.Unix()))
		} // #nosec G115 -- EVM timestamps are non-negative.
	}
	if len(result) > 0 && s.takeRepeatLogs() {
		result = append(result, slices.Clone(result)...)
	}
	return result, nil
}

func (s *Server) takeRepeatLogs() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.repeatLogs == 0 {
		return false
	}
	s.repeatLogs--
	s.repeatedAnswers++
	return true
}

func parseFilter(rawAddress json.RawMessage, topics []json.RawMessage) (core.LogFilter, error) {
	if len(rawAddress) == 0 || string(rawAddress) == "null" {
		return core.LogFilter{}, &forcedRPCError{code: -32602, message: "invalid params: address is required"}
	}
	filter := core.LogFilter{}
	if rawAddress[0] == '[' {
		var values []string
		if err := json.Unmarshal(rawAddress, &values); err != nil || len(values) == 0 {
			return filter, &forcedRPCError{code: -32602, message: "invalid params: address is required"}
		}
		for _, value := range values {
			address, err := core.ParseAddress(value)
			if err != nil {
				return filter, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
			filter.Addresses = append(filter.Addresses, address)
		}
	} else {
		var value string
		if err := json.Unmarshal(rawAddress, &value); err != nil {
			return filter, core.E(core.KindInvalidRequest, "eth_getLogs", err)
		}
		address, err := core.ParseAddress(value)
		if err != nil {
			return filter, core.E(core.KindInvalidRequest, "eth_getLogs", err)
		}
		filter.Addresses = []core.Address{address}
	}
	if len(topics) > 0 && string(topics[0]) != "null" {
		var values []string
		if topics[0][0] == '[' {
			if err := json.Unmarshal(topics[0], &values); err != nil {
				return filter, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
		} else {
			var value string
			if err := json.Unmarshal(topics[0], &value); err != nil {
				return filter, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
			values = []string{value}
		}
		for _, value := range values {
			topic, err := core.ParseHash(value)
			if err != nil {
				return filter, core.E(core.KindInvalidRequest, "eth_getLogs", err)
			}
			filter.Topic0 = append(filter.Topic0, topic)
		}
	}
	return filter, nil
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
	return map[string]any{"hash": tx.Hash.Hex(), "blockNumber": quantity(tx.BlockNumber), "blockHash": tx.BlockHash.Hex(), "transactionIndex": quantity(uint64(tx.Index)), "from": tx.From.Hex(), "to": to, "input": dataHex(tx.Input)}, nil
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
			return nil, &forcedRPCError{code: -32602, message: "invalid argument 1: cannot unmarshal object"}
		}
		var block struct {
			BlockHash string `json:"blockHash"`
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
			if s.wasKnown(hash) {
				return nil, &forcedRPCError{code: -32000, message: fmt.Sprintf("hash %s is not currently canonical", hash)}
			}
			return nil, &forcedRPCError{code: -32000, message: "header for hash not found"}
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
		var ok bool
		header, ok = s.upstream.HeaderByNumberUnrecorded(number)
		if !ok {
			return nil, &forcedRPCError{code: -32000, message: "header not found"}
		}
	}
	s.remember(header.Hash)
	result, err := s.upstream.Call(ctx, address, data, header.Ref())
	if err != nil {
		if errors.Is(err, core.ErrCallReverted) {
			return nil, &forcedRPCError{code: 3, message: "execution reverted", data: "0x"}
		}
		if core.KindOf(err) == core.KindNotFound {
			return nil, &forcedRPCError{code: -32000, message: "header not found"}
		}
		return nil, err
	}
	return dataHex(result), nil
}

func (s *Server) remember(hash core.Hash) {
	s.mu.Lock()
	s.knownHashes[hash] = struct{}{}
	s.mu.Unlock()
}
func (s *Server) wasKnown(hash core.Hash) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.knownHashes[hash]
	return ok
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
	case core.KindRangeTooLarge:
		return &rpcError{Code: -32602, Message: "eth_getLogs is limited to a 1 range"}
	case core.KindResponseTooLarge:
		return &rpcError{Code: -32005, Message: "query returned more than allowed results"}
	case core.KindNotFound:
		return &rpcError{Code: -32000, Message: "header not found"}
	case core.KindUnsupported:
		return &rpcError{Code: -32601, Message: "method or tag unsupported"}
	case core.KindInvalidRequest:
		return &rpcError{Code: -32602, Message: "invalid parameters"}
	case core.KindTransient:
		return &rpcError{Code: -32000, Message: "upstream temporarily unavailable"}
	case core.KindRateLimited:
		return &rpcError{Code: -32005, Message: "rate limit exceeded"}
	case core.KindInconsistent, core.KindFatal, core.KindCanceled:
		return &rpcError{Code: -32000, Message: "unrepresentable provider error"}
	default:
		return &rpcError{Code: -32000, Message: "unknown provider error"}
	}
}

func blockJSON(header core.Header) map[string]any {
	return map[string]any{"number": quantity(header.Number), "hash": header.Hash.Hex(), "parentHash": header.ParentHash.Hex(), "timestamp": quantity(uint64(header.Time.Unix()))}
}                                  // #nosec G115 -- EVM timestamps are non-negative.
func quantity(value uint64) string { return fmt.Sprintf("0x%x", value) }
func parseQuantity(value string) (uint64, error) {
	if !strings.HasPrefix(value, "0x") || len(value) < 3 || (len(value) > 3 && value[2] == '0') {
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

type selectedFault struct {
	fault Fault
	index int
	whole bool
}

func (s *Server) takeFault(requests []rpcRequest, batch bool) (selectedFault, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if batch {
		if fault, ok := takeScript(s.faults, BatchMethod, nil); ok {
			return selectedFault{fault: fault, whole: true, index: -1}, true
		}
	}
	for i, request := range requests {
		if fault, ok := takeScript(s.faults, request.Method, &request); ok {
			return selectedFault{fault: fault, index: i}, true
		}
	}
	return selectedFault{}, false
}

func takeScript(scripts map[string][]scriptedFault, method string, request *rpcRequest) (Fault, bool) {
	queue := scripts[method]
	if len(queue) == 0 {
		return Fault{}, false
	}
	script := &queue[0]
	fault := script.fault
	if !faultMatchesRequest(fault, request) {
		return Fault{}, false
	}
	if !fault.persistent {
		script.left--
		if script.left == 0 {
			queue = queue[1:]
		}
	}
	scripts[method] = queue
	return fault, true
}

func faultMatchesRequest(fault Fault, request *rpcRequest) bool {
	if fault.logFrom == nil {
		return true
	}
	if request == nil || request.Method != "eth_getLogs" {
		return false
	}
	var params []struct {
		FromBlock string `json:"fromBlock"`
	}
	if err := json.Unmarshal(request.Params, &params); err != nil || len(params) != 1 {
		return false
	}
	from, err := parseQuantity(params[0].FromBlock)
	return err == nil && from == *fault.logFrom
}

func (s *Server) applyImmediateFault(w http.ResponseWriter, fault Fault) bool {
	switch fault.kind {
	case faultHTTP:
		if fault.retryAfter != "" {
			w.Header().Set("Retry-After", fault.retryAfter)
		}
		if json.Valid([]byte(fault.body)) {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(fault.status)
		if fault.body != "" {
			_, _ = io.WriteString(w, fault.body)
		}
		return true
	case faultInvalidJSON:
		_, _ = io.WriteString(w, fault.body)
		return true
	case faultOversized:
		s.writeJSON(w, rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Result: strings.Repeat("x", fault.bytes)})
		return true
	case faultDisconnect:
		s.disconnect(w)
		return true
	case faultRPC, faultTruncate, faultHold, faultHoldAnswer:
		return false
	default:
		return false
	}
}

func (s *Server) disconnect(w http.ResponseWriter) {
	if hijacker, ok := w.(http.Hijacker); ok {
		connection, _, err := hijacker.Hijack()
		if err == nil {
			_ = connection.Close()
		}
	}
}

func (s *Server) writeTruncated(w http.ResponseWriter, body []byte, after int) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		return
	}
	connection, buffer, err := hijacker.Hijack()
	if err != nil {
		return
	}
	defer func() { _ = connection.Close() }()
	_, _ = fmt.Fprintf(buffer, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", len(body))
	_, _ = buffer.Write(body[:min(after, len(body))])
	_ = buffer.Flush()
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
	script := &(*queue)[0]
	value := script.value
	if !script.persistent {
		script.left--
		if script.left == 0 {
			*queue = (*queue)[1:]
		}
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
	response := rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32000, Message: "batch requests are not supported"}}
	switch style {
	case BatchHTTP400:
		s.writeJSONStatus(w, http.StatusBadRequest, response)
	case BatchInvalidRequest:
		response.Error = &rpcError{Code: -32600, Message: "invalid request"}
		s.writeJSON(w, response)
	case BatchErrorObject:
		s.writeJSON(w, response)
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

func (s *Server) writeHTTPFailure(w http.ResponseWriter, failure httpFailure) {
	if failure.retryAfter != "" {
		w.Header().Set("Retry-After", failure.retryAfter)
	}
	s.writeJSONStatus(w, failure.status, failure.response)
}
func (s *Server) writeJSON(w http.ResponseWriter, value any) {
	s.writeJSONStatus(w, http.StatusOK, value)
}
func (s *Server) writeJSONStatus(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
