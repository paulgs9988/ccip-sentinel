package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestLogsWithoutBatchAnchorsAfterLogs(t *testing.T) {
	t.Parallel()
	address, _ := core.ParseAddress(addressHex(1))
	var methods []string
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		if len(calls) != 1 {
			t.Fatalf("got batch of %d", len(calls))
		}
		methods = append(methods, calls[0].Method)
		if calls[0].Method == "eth_getLogs" {
			_ = json.NewEncoder(w).Encode(response(calls[0].ID, []any{}))
			return
		}
		_ = json.NewEncoder(w).Encode(response(calls[0].ID, headerJSON(7)))
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) { c.MaxBatch = 1 })
	if _, _, err := e.Logs(t.Context(), core.LogFilter{Addresses: []core.Address{address}}, 5, 7); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(methods) != "[eth_getLogs eth_getBlockByNumber]" {
		t.Fatalf("methods=%v", methods)
	}
}

func TestSingleModeStopsAfterPrimaryFailure(t *testing.T) {
	t.Parallel()
	address, _ := core.ParseAddress(addressHex(1))
	var methods []string
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := decodeRequests(t, r)[0]
		methods = append(methods, call.Method)
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID, "error": map[string]any{"code": -32000, "message": "novel failure"}})
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) { c.MaxBatch = 1 })
	_, _, err := e.Logs(t.Context(), core.LogFilter{Addresses: []core.Address{address}}, 5, 7)
	if core.KindOf(err) != core.KindUnknown {
		t.Fatalf("err=%v", err)
	}
	if fmt.Sprint(methods) != "[eth_getLogs]" {
		t.Fatalf("methods=%v", methods)
	}
}

func TestBatchReplyIDIntegrity(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		makeReply func([]rpcCall) []map[string]any
	}{
		{name: "extra id", makeReply: func(c []rpcCall) []map[string]any {
			return []map[string]any{response(c[0].ID, headerJSON(1)), response(c[1].ID, headerJSON(2)), response(999, headerJSON(3))}
		}},
		{name: "missing id", makeReply: func(c []rpcCall) []map[string]any { return []map[string]any{response(c[0].ID, headerJSON(1))} }},
		{name: "duplicate id", makeReply: func(c []rpcCall) []map[string]any {
			return []map[string]any{response(c[0].ID, headerJSON(1)), response(c[0].ID, headerJSON(1))}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls := decodeRequests(t, r)
				_ = json.NewEncoder(w).Encode(tt.makeReply(calls))
			}))
			_, err := endpointFor(t, server.URL, nil).HeadersByNumbers(t.Context(), []uint64{1, 2})
			if core.KindOf(err) != core.KindTransient {
				t.Fatalf("err=%v", err)
			}
		})
	}
}

func TestHeadersSecondBatchFailureStopsRead(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := requests.Add(1)
		calls := decodeRequests(t, r)
		if request == 2 {
			_ = json.NewEncoder(w).Encode([]map[string]any{{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": -32000, "message": "novel failure"}}, response(calls[1].ID, headerJSON(4))})
			return
		}
		out := make([]map[string]any, len(calls))
		for i, c := range calls {
			out[i] = response(c.ID, headerJSON(uint64(i+1)))
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) { c.MaxBatch = 2 })
	_, err := e.HeadersByNumbers(t.Context(), []uint64{1, 2, 3, 4, 5})
	if core.KindOf(err) != core.KindUnknown || requests.Load() != 2 {
		t.Fatalf("requests=%d err=%v", requests.Load(), err)
	}
}

func TestRetryAfterFromHTTPResponse(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name, value string
		want        time.Duration
	}{
		{name: "seconds", value: "12", want: 12 * time.Second},
		{name: "date", value: now.Add(23 * time.Second).Format(http.TimeFormat), want: 23 * time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				call := decodeRequests(t, r)[0]
				w.Header().Set("Retry-After", tt.value)
				w.WriteHeader(429)
				_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID, "error": map[string]any{"code": -32000, "message": "rate exceeded"}})
			}))
			cfg := ProviderConfig{Name: "test", URL: server.URL}
			e, err := NewEndpoint(1, cfg, nil, fakeClock{now: now})
			if err != nil {
				t.Fatal(err)
			}
			_, err = e.HeaderByNumber(t.Context(), 1)
			got, ok := core.RetryAfter(err)
			if !ok || got != tt.want {
				t.Fatalf("retry=%s ok=%v err=%v", got, ok, err)
			}
		})
	}
}

func TestEIP1898UnknownBlockDoesNotFallback(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		call := decodeRequests(t, r)[0]
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID, "error": map[string]any{"code": -32000, "message": "block hash is not currently canonical"}})
	}))
	e := endpointFor(t, server.URL, nil)
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	_, err := e.Call(t.Context(), address, nil, core.BlockRef{Number: 3, Hash: hash})
	if core.KindOf(err) != core.KindNotFound || requests.Load() != 1 || e.numberCallOnly.Load() {
		t.Fatalf("requests=%d remembered=%v err=%v", requests.Load(), e.numberCallOnly.Load(), err)
	}
}

func TestEIP1898FallbackFailureIsNotRemembered(t *testing.T) {
	t.Parallel()
	var objectCalls atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		if len(calls) == 1 {
			objectCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": -32602, "message": "invalid type"}})
			return
		}
		out := []map[string]any{{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": -32000, "message": "novel failure"}}, response(calls[1].ID, headerJSONWithHash(3, hashHex(2)))}
		_ = json.NewEncoder(w).Encode(out)
	}))
	e := endpointFor(t, server.URL, nil)
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	ref := core.BlockRef{Number: 3, Hash: hash}
	for range 2 {
		if _, err := e.Call(t.Context(), address, nil, ref); core.KindOf(err) != core.KindUnknown {
			t.Fatalf("err=%v", err)
		}
	}
	if objectCalls.Load() != 2 || e.numberCallOnly.Load() {
		t.Fatalf("objects=%d remembered=%v", objectCalls.Load(), e.numberCallOnly.Load())
	}
}

func TestEIP1898HTTPErrorFallsBackAndAnchors(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := requests.Add(1)
		calls := decodeRequests(t, r)
		if request == 1 {
			w.WriteHeader(400)
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": -32602, "message": "invalid type for argument 1"}})
			return
		}
		out := make([]map[string]any, len(calls))
		for i, c := range calls {
			if c.Method == "eth_call" {
				out[i] = response(c.ID, "0x12")
			} else {
				out[i] = response(c.ID, headerJSONWithHash(3, hashHex(2)))
			}
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	e := endpointFor(t, server.URL, nil)
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	got, err := e.Call(t.Context(), address, nil, core.BlockRef{Number: 3, Hash: hash})
	if err != nil || fmt.Sprintf("%x", got) != "12" || requests.Load() != 2 || !e.numberCallOnly.Load() {
		t.Fatalf("got=%x requests=%d remembered=%v err=%v", got, requests.Load(), e.numberCallOnly.Load(), err)
	}
}

func TestNumberCallAnchorMismatchIsInconsistent(t *testing.T) {
	t.Parallel()
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		if len(calls) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": -32602, "message": "cannot unmarshal object"}})
			return
		}
		out := []map[string]any{response(calls[0].ID, "0x12"), response(calls[1].ID, headerJSONWithHash(3, hashHex(9)))}
		_ = json.NewEncoder(w).Encode(out)
	}))
	e := endpointFor(t, server.URL, nil)
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	_, err := e.Call(t.Context(), address, nil, core.BlockRef{Number: 3, Hash: hash})
	if core.KindOf(err) != core.KindInconsistent || e.numberCallOnly.Load() {
		t.Fatalf("remembered=%v err=%v", e.numberCallOnly.Load(), err)
	}
}

func TestNumberCallWithoutBatchAnchorsInOrder(t *testing.T) {
	t.Parallel()
	var methods []string
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := decodeRequests(t, r)[0]
		methods = append(methods, call.Method)
		if len(methods) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID, "error": map[string]any{"code": -32602, "message": "cannot unmarshal object"}})
			return
		}
		if call.Method == "eth_call" {
			_ = json.NewEncoder(w).Encode(response(call.ID, "0x12"))
			return
		}
		_ = json.NewEncoder(w).Encode(response(call.ID, headerJSONWithHash(3, hashHex(2))))
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) { c.MaxBatch = 1 })
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	_, err := e.Call(t.Context(), address, nil, core.BlockRef{Number: 3, Hash: hash})
	if err != nil || fmt.Sprint(methods) != "[eth_call eth_call eth_getBlockByNumber]" {
		t.Fatalf("methods=%v err=%v", methods, err)
	}
}

func TestNumberCallNullAnchorIsNotFound(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := requests.Add(1)
		calls := decodeRequests(t, r)
		if request == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": -32602, "message": "invalid argument 1"}})
			return
		}
		out := []map[string]any{response(calls[0].ID, "0x12"), response(calls[1].ID, nil)}
		_ = json.NewEncoder(w).Encode(out)
	}))
	e := endpointFor(t, server.URL, nil)
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	_, err := e.Call(t.Context(), address, nil, core.BlockRef{Number: 3, Hash: hash})
	if core.KindOf(err) != core.KindNotFound || e.numberCallOnly.Load() {
		t.Fatalf("remembered=%v err=%v", e.numberCallOnly.Load(), err)
	}
}

func TestCallRevertWrapsSentinel(t *testing.T) {
	t.Parallel()
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := decodeRequests(t, r)[0]
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID, "error": map[string]any{"code": 3, "message": "execution reverted: response-secret"}})
	}))
	e := endpointFor(t, server.URL, nil)
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	_, err := e.Call(t.Context(), address, nil, core.BlockRef{Number: 3, Hash: hash})
	if core.KindOf(err) != core.KindInvalidRequest || !errors.Is(err, core.ErrCallReverted) || strings.Contains(err.Error(), "response-secret") {
		t.Fatalf("err=%v", err)
	}
}

func TestZeroBlockHashTransactionIsPending(t *testing.T) {
	t.Parallel()
	hash, _ := core.ParseHash(hashHex(8))
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := decodeRequests(t, r)[0]
		_ = json.NewEncoder(w).Encode(response(call.ID, map[string]any{
			"hash": hash.Hex(), "blockNumber": "0x1", "blockHash": hashHex(0), "transactionIndex": "0x0",
			"from": addressHex(1), "to": addressHex(2), "input": "0x",
		}))
	}))
	_, err := endpointFor(t, server.URL, nil).TransactionByHash(t.Context(), hash)
	if core.KindOf(err) != core.KindNotFound {
		t.Fatalf("err=%v", err)
	}
}

type endlessReader struct{}

func (endlessReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'x'
	}
	return len(p), nil
}

func TestResponseBodyThatNeverEndsIsLimited(t *testing.T) {
	t.Parallel()
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(endlessReader{}), Header: make(http.Header)}, nil
	})}
	cfg := ProviderConfig{Name: "p", URL: "http://example.invalid", MaxResponseBytes: 32}
	e, err := NewEndpoint(1, cfg, client, fakeClock{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.HeaderByNumber(t.Context(), 1)
	if core.KindOf(err) != core.KindResponseTooLarge {
		t.Fatalf("err=%v", err)
	}
}

func TestRangeLearningRequiresSmallerRangeLimit(t *testing.T) {
	t.Parallel()
	address, _ := core.ParseAddress(addressHex(1))
	filter := core.LogFilter{Addresses: []core.Address{address}}
	for _, tt := range []struct {
		name, message string
		code          int
	}{
		{name: "response suggestion", message: "response too large, try up to 5 blocks", code: -32005},
		{name: "limit not smaller", message: "up to a 20 block range", code: -32602},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls := decodeRequests(t, r)
				_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": tt.code, "message": tt.message}})
			}))
			e := endpointFor(t, server.URL, nil)
			_, _, _ = e.Logs(t.Context(), filter, 1, 10)
			if e.LearnedMaxRange() != 0 {
				t.Fatalf("learned=%d", e.LearnedMaxRange())
			}
		})
	}
}

func TestFullUint64RangeHonorsLearnedLimit(t *testing.T) {
	t.Parallel()
	address, _ := core.ParseAddress(addressHex(1))
	e := endpointFor(t, "http://example.invalid", func(c *ProviderConfig) { c.MaxRange = 100 })
	_, _, err := e.Logs(t.Context(), core.LogFilter{Addresses: []core.Address{address}}, 0, math.MaxUint64)
	if core.KindOf(err) != core.KindRangeTooLarge {
		t.Fatalf("err=%v", err)
	}
}

func TestReadLimitDoesNotOverflow(t *testing.T) {
	t.Parallel()
	data, tooLarge, err := readLimited(strings.NewReader("ok"), math.MaxInt64)
	if err != nil || tooLarge || string(data) != "ok" {
		t.Fatalf("data=%q tooLarge=%v err=%v", data, tooLarge, err)
	}
}

func TestProviderConfigAndErrorsAreSecretSafe(t *testing.T) {
	t.Parallel()
	secrets := []string{"path-secret", "query-secret", "header-secret", "response-secret"}
	cfg := ProviderConfig{Name: "public-name", URL: "https://example.invalid/path-secret?key=query-secret", Headers: http.Header{"X-Key": []string{"header-secret"}}}
	var log bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&log, nil))
	logger.Info("provider", "config", cfg)
	rendered := fmt.Sprintf("%v|%+v|%#v|%s|%s", cfg, cfg, cfg, cfg, log.String())
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(400)
		_, _ = io.WriteString(w, "response-secret path-secret query-secret header-secret")
	}))
	cfg.URL = server.URL + "/path-secret?key=query-secret"
	e, err := NewEndpoint(1, cfg, nil, fakeClock{})
	if err != nil {
		t.Fatal(err)
	}
	_, callErr := e.HeaderByNumber(t.Context(), 1)
	rendered += "|" + fmt.Sprintf("%v|%+v", callErr, callErr)
	for _, secret := range secrets {
		if strings.Contains(rendered, secret) {
			t.Fatalf("secret %q leaked in %s", secret, rendered)
		}
	}
}

func TestGateWeightsAndFinalObservations(t *testing.T) {
	t.Parallel()
	type observation struct {
		method string
		kind   core.ErrorKind
		nilErr bool
	}
	var mu sync.Mutex
	var gates []int
	var observations []observation
	refuse := false
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		out := make([]map[string]any, len(calls))
		for i, c := range calls {
			params := c.Params.([]any)
			n, _ := decodeQuantity(params[0].(string), 64)
			out[i] = response(c.ID, headerJSON(n))
		}
		if len(out) == 1 {
			_ = json.NewEncoder(w).Encode(out[0])
		} else {
			_ = json.NewEncoder(w).Encode(out)
		}
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) {
		c.Gate = func(_ context.Context, n int) error {
			mu.Lock()
			defer mu.Unlock()
			gates = append(gates, n)
			if refuse {
				return errors.New("refused")
			}
			return nil
		}
		c.Observer = func(method string, _ time.Duration, err error) {
			mu.Lock()
			defer mu.Unlock()
			observations = append(observations, observation{method: method, kind: core.KindOf(err), nilErr: err == nil})
		}
	})
	if _, err := e.HeadersByNumbers(t.Context(), []uint64{1, 2}); err != nil {
		t.Fatal(err)
	}
	refuse = true
	if _, err := e.HeaderByNumber(t.Context(), 3); err == nil {
		t.Fatal("gate refusal succeeded")
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(gates) != "[2 1]" {
		t.Fatalf("gates=%v", gates)
	}
	if len(observations) != 2 || !observations[0].nilErr || !observations[1].nilErr {
		t.Fatalf("observations=%+v", observations)
	}
}

func TestObserverGetsProviderAndValidationErrors(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		reply func(uint64) any
		want  core.ErrorKind
	}{
		{name: "provider error", reply: func(id uint64) any {
			return map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32000, "message": "novel failure"}}
		}, want: core.KindUnknown},
		{name: "validation error", reply: func(id uint64) any { return response(id, headerJSON(9)) }, want: core.KindInconsistent},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var observed []error
			server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				call := decodeRequests(t, r)[0]
				_ = json.NewEncoder(w).Encode(tt.reply(call.ID))
			}))
			e := endpointFor(t, server.URL, func(c *ProviderConfig) {
				c.Observer = func(_ string, _ time.Duration, err error) { observed = append(observed, err) }
			})
			_, err := e.HeaderByNumber(t.Context(), 1)
			if core.KindOf(err) != tt.want || len(observed) != 1 || core.KindOf(observed[0]) != tt.want {
				t.Fatalf("err=%v observed=%v", err, observed)
			}
		})
	}
}

func TestAnchoredValidationObservedOnPrimary(t *testing.T) {
	t.Parallel()
	address, _ := core.ParseAddress(addressHex(1))
	topic, _ := core.ParseHash(hashHex(5))
	var observed = make(map[string][]error)
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		out := make([]map[string]any, len(calls))
		for i, call := range calls {
			if call.Method == "eth_getLogs" {
				out[i] = response(call.ID, []map[string]any{{
					"blockNumber": "0x7", "blockHash": hashHex(9), "transactionHash": hashHex(4), "transactionIndex": "0x0",
					"logIndex": "0x0", "address": address.Hex(), "topics": []string{topic.Hex()}, "data": "0x", "removed": false,
				}})
			} else {
				out[i] = response(call.ID, headerJSONWithHash(7, hashHex(1)))
			}
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) {
		c.Observer = func(method string, _ time.Duration, err error) { observed[method] = append(observed[method], err) }
	})
	_, _, err := e.Logs(t.Context(), core.LogFilter{Addresses: []core.Address{address}, Topic0: []core.Hash{topic}}, 7, 7)
	if core.KindOf(err) != core.KindInconsistent {
		t.Fatalf("err=%v", err)
	}
	if len(observed["eth_getLogs"]) != 1 || core.KindOf(observed["eth_getLogs"][0]) != core.KindInconsistent {
		t.Fatalf("logs observations=%v", observed["eth_getLogs"])
	}
	if len(observed["eth_getBlockByNumber"]) != 1 || observed["eth_getBlockByNumber"][0] != nil {
		t.Fatalf("anchor observations=%v", observed["eth_getBlockByNumber"])
	}
}

func TestChainMismatchObservedAsFatal(t *testing.T) {
	t.Parallel()
	var observed error
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := decodeRequests(t, r)[0]
		_ = json.NewEncoder(w).Encode(response(call.ID, "0x2"))
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) { c.Observer = func(_ string, _ time.Duration, err error) { observed = err } })
	err := e.VerifyChainID(t.Context())
	if core.KindOf(err) != core.KindFatal || core.KindOf(observed) != core.KindFatal {
		t.Fatalf("err=%v observed=%v", err, observed)
	}
}
