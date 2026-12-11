package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type endedContext struct {
	context.Context
	done chan struct{}
	mu   sync.Mutex
	err  error
}

func newEndedContext() *endedContext {
	return &endedContext{Context: context.Background(), done: make(chan struct{})}
}

func (c *endedContext) Done() <-chan struct{} { return c.done }

func (c *endedContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *endedContext) end(err error) {
	c.mu.Lock()
	c.err = err
	c.mu.Unlock()
	close(c.done)
}

func TestEndpointCallerContextEndIsCanceled(t *testing.T) {
	for _, tt := range []struct {
		name string
		ctx  func() (context.Context, func())
		want error
	}{
		{name: "canceled", ctx: func() (context.Context, func()) {
			ctx, cancel := context.WithCancel(context.Background())
			return ctx, cancel
		}, want: context.Canceled},
		{name: "deadline exceeded", ctx: func() (context.Context, func()) {
			ctx := newEndedContext()
			return ctx, func() { ctx.end(context.DeadlineExceeded) }
		}, want: context.DeadlineExceeded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			started := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			releaseResponse := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseResponse)
			server := testServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				close(started)
				<-release
			}))
			var observed atomic.Int32
			e := endpointFor(t, server.URL, func(c *ProviderConfig) {
				c.Observer = func(string, time.Duration, error) { observed.Add(1) }
			})
			ctx, end := tt.ctx()
			done := make(chan error, 1)
			go func() {
				_, err := e.HeaderByNumber(ctx, 1)
				done <- err
			}()
			<-started
			end()
			err := <-done
			releaseResponse()
			if core.KindOf(err) != core.KindCanceled || !errors.Is(err, tt.want) {
				t.Fatalf("kind=%s errors.Is(%v)=%v err=%v", core.KindOf(err), tt.want, errors.Is(err, tt.want), err)
			}
			if observed.Load() != 1 {
				t.Fatalf("observations=%d", observed.Load())
			}
		})
	}
}

func TestEndpointRequestTimeoutIsTransient(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseResponse := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseResponse)
	server := testServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) { c.Timeout = 200 * time.Millisecond })
	done := make(chan error, 1)
	go func() {
		_, err := e.HeaderByNumber(context.Background(), 1)
		done <- err
	}()
	<-started
	err := <-done
	releaseResponse()
	if core.KindOf(err) != core.KindTransient {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
}

func TestGateCallerCancellationIsNotSentOrObserved(t *testing.T) {
	var requests atomic.Int32
	server := testServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}))
	entered := make(chan struct{})
	var observed atomic.Int32
	e := endpointFor(t, server.URL, func(c *ProviderConfig) {
		c.Gate = func(ctx context.Context, _ int) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		}
		c.Observer = func(string, time.Duration, error) { observed.Add(1) }
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := e.HeaderByNumber(ctx, 1)
		done <- err
	}()
	<-entered
	cancel()
	err := <-done
	if core.KindOf(err) != core.KindCanceled || !errors.Is(err, context.Canceled) {
		t.Fatalf("kind=%s canceled=%v err=%v", core.KindOf(err), errors.Is(err, context.Canceled), err)
	}
	if requests.Load() != 0 || observed.Load() != 0 {
		t.Fatalf("requests=%d observations=%d", requests.Load(), observed.Load())
	}
}

func TestRefusedBatchStopsAtFirstSingleFailure(t *testing.T) {
	var requests atomic.Int32
	type observation struct {
		method string
		kind   core.ErrorKind
		nilErr bool
	}
	var mu sync.Mutex
	var observed []observation
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := requests.Add(1)
		calls := decodeRequests(t, r)
		switch request {
		case 1:
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "error": map[string]any{"code": -32600, "message": "invalid request"}})
		case 2:
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": -32000, "message": "novel failure"}})
		default:
			_ = json.NewEncoder(w).Encode(response(calls[0].ID, headerJSON(2)))
		}
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) {
		c.Observer = func(method string, _ time.Duration, err error) {
			mu.Lock()
			defer mu.Unlock()
			observed = append(observed, observation{method: method, kind: core.KindOf(err), nilErr: err == nil})
		}
	})
	_, err := e.HeadersByNumbers(t.Context(), []uint64{1, 2})
	if core.KindOf(err) != core.KindUnknown {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests.Load() != 2 || e.BatchSupported() || len(observed) != 1 {
		t.Fatalf("requests=%d batching=%v observations=%+v", requests.Load(), e.BatchSupported(), observed)
	}
	if observed[0].method != "eth_getBlockByNumber" || observed[0].nilErr || observed[0].kind != core.KindUnknown {
		t.Fatalf("observations=%+v", observed)
	}
}

func TestEIP1898ParseFailuresFallbackBeforeBlockUnknownExclusions(t *testing.T) {
	for _, message := range []string{
		"missing field blockHash", "unknown field blockHash", "cannot unmarshal blockHash",
		"invalid type for blockHash", "expected a hex string for blockHash",
	} {
		t.Run(message, func(t *testing.T) {
			if !isEIP1898Rejection(-32000, message, []any{map[string]any{}, map[string]any{"blockHash": hashHex(1)}}) {
				t.Fatalf("parse failure was treated as an unknown block: %q", message)
			}
		})
	}
}

func TestEIP1898CodeZeroInvalidParamsStaysInvalidRequest(t *testing.T) {
	params := []any{map[string]any{}, map[string]any{"blockHash": hashHex(1)}}
	if isEIP1898Rejection(0, "invalid params", params) {
		t.Fatal("generic invalid params incorrectly enabled number fallback")
	}
	err := classifyFailure(1, "provider", time.Unix(0, 0), failure{method: "eth_call", message: "invalid params"})
	if core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
}

func TestEIP1898UnknownBlockWordingDoesNotFallback(t *testing.T) {
	for _, message := range []string{"unknown block", "header not found", "block not found"} {
		t.Run(message, func(t *testing.T) {
			var requests atomic.Int32
			server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				call := decodeRequests(t, r)[0]
				_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID, "error": map[string]any{"code": -32602, "message": message}})
			}))
			e := endpointFor(t, server.URL, nil)
			address, _ := core.ParseAddress(addressHex(1))
			hash, _ := core.ParseHash(hashHex(2))
			_, err := e.Call(t.Context(), address, nil, core.BlockRef{Number: 3, Hash: hash})
			if core.KindOf(err) != core.KindNotFound || requests.Load() != 1 || e.numberCallOnly.Load() {
				t.Fatalf("requests=%d remembered=%v err=%v", requests.Load(), e.numberCallOnly.Load(), err)
			}
		})
	}
}

func TestEIP1898UnknownFieldFallbackIsAnchoredAndRememberedAfterSuccess(t *testing.T) {
	var objectCalls, numberBatches atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		if len(calls) == 1 {
			objectCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{
				"code": -32602, "message": `invalid argument 1: json: unknown field "requireCanonical"`,
			}})
			return
		}
		batch := numberBatches.Add(1)
		if len(calls) != 2 || calls[0].Method != "eth_call" || calls[1].Method != "eth_getBlockByNumber" {
			t.Fatalf("number-form call was not anchored: %+v", calls)
		}
		params := calls[0].Params.([]any)
		if _, ok := params[1].(string); !ok {
			t.Fatalf("fallback block parameter is %T", params[1])
		}
		var primary map[string]any
		if batch == 1 {
			primary = map[string]any{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": -32000, "message": "novel failure"}}
		} else {
			primary = response(calls[0].ID, "0x12")
		}
		_ = json.NewEncoder(w).Encode([]map[string]any{primary, response(calls[1].ID, headerJSONWithHash(3, hashHex(2)))})
	}))
	e := endpointFor(t, server.URL, nil)
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	ref := core.BlockRef{Number: 3, Hash: hash}
	if _, err := e.Call(t.Context(), address, nil, ref); core.KindOf(err) != core.KindUnknown || e.numberCallOnly.Load() {
		t.Fatalf("failed fallback was remembered: %v", err)
	}
	for range 2 {
		got, err := e.Call(t.Context(), address, nil, ref)
		if err != nil || len(got) != 1 || got[0] != 0x12 {
			t.Fatalf("got=%x err=%v", got, err)
		}
	}
	if objectCalls.Load() != 2 || numberBatches.Load() != 3 || !e.numberCallOnly.Load() {
		t.Fatalf("objects=%d number batches=%d remembered=%v", objectCalls.Load(), numberBatches.Load(), e.numberCallOnly.Load())
	}
}

func TestWholeBatchHTTP413ClassifiesAnchoredPrimaryOnly(t *testing.T) {
	address, _ := core.ParseAddress(addressHex(1))
	var mu sync.Mutex
	observed := make(map[string]core.ErrorKind)
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = decodeRequests(t, r)
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "error": map[string]any{"code": -32000, "message": "opaque rejection"}})
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) {
		c.Observer = func(method string, _ time.Duration, err error) {
			mu.Lock()
			defer mu.Unlock()
			observed[method] = core.KindOf(err)
		}
	})
	_, _, err := e.Logs(t.Context(), core.LogFilter{Addresses: []core.Address{address}}, 1, 2)
	if core.KindOf(err) != core.KindResponseTooLarge {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
	mu.Lock()
	defer mu.Unlock()
	if observed["eth_getLogs"] != core.KindResponseTooLarge || len(observed) != 1 {
		t.Fatalf("observations=%v", observed)
	}
}

func TestCallByNumberWholeBatchFailureDoesNotObserveAnchor(t *testing.T) {
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	var mu sync.Mutex
	observed := make(map[string][]core.ErrorKind)
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		if len(calls) != 2 || calls[0].Method != "eth_call" || calls[1].Method != "eth_getBlockByNumber" {
			t.Fatalf("calls=%+v", calls)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) {
		c.Observer = func(method string, _ time.Duration, err error) {
			mu.Lock()
			defer mu.Unlock()
			observed[method] = append(observed[method], core.KindOf(err))
		}
	})
	e.numberCallOnly.Store(true)
	_, err := e.Call(t.Context(), address, nil, core.BlockRef{Number: 3, Hash: hash})
	if core.KindOf(err) != core.KindTransient {
		t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
	}
	mu.Lock()
	defer mu.Unlock()
	if got := observed["eth_call"]; len(got) != 1 || got[0] != core.KindTransient {
		t.Fatalf("call observations=%v", got)
	}
	if got := observed["eth_getBlockByNumber"]; len(got) != 0 {
		t.Fatalf("anchor observations=%v", got)
	}
}
