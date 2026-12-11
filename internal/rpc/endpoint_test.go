package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type fakeClock struct{ now time.Time }

func (f fakeClock) Now() time.Time                                 { return f.now }
func (fakeClock) Sleep(ctx context.Context, _ time.Duration) error { return ctx.Err() }
func (fakeClock) After(time.Duration) <-chan time.Time             { return make(chan time.Time) }
func (fakeClock) NewTimer(time.Duration) core.Timer                { return fakeTimer{} }

type fakeTimer struct{}

func (fakeTimer) C() <-chan time.Time      { return make(chan time.Time) }
func (fakeTimer) Stop() bool               { return true }
func (fakeTimer) Reset(time.Duration) bool { return false }

func testServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	return server
}

func endpointFor(t *testing.T, serverURL string, modify func(*ProviderConfig)) *Endpoint {
	t.Helper()
	cfg := ProviderConfig{Name: "test", URL: serverURL}
	if modify != nil {
		modify(&cfg)
	}
	e, err := NewEndpoint(1, cfg, nil, fakeClock{now: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func hashHex(n byte) string    { return "0x" + strings.Repeat(fmt.Sprintf("%02x", n), 32) }
func addressHex(n byte) string { return "0x" + strings.Repeat(fmt.Sprintf("%02x", n), 20) }
func headerJSON(n uint64) map[string]any {
	return headerJSONWithHash(n, hashHex(1))
}
func headerJSONWithHash(n uint64, hash string) map[string]any {
	return map[string]any{"number": quantity(n), "hash": hash, "parentHash": hashHex(2), "timestamp": "0x64"}
}
func response(id uint64, result any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "result": result}
}

func decodeRequests(t *testing.T, r *http.Request) []rpcCall {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	if len(body) > 0 && body[0] == '[' {
		var calls []rpcCall
		if json.Unmarshal(body, &calls) != nil {
			t.Fatalf("bad batch: %s", body)
		}
		return calls
	}
	var call rpcCall
	if json.Unmarshal(body, &call) != nil {
		t.Fatalf("bad call: %s", body)
	}
	return []rpcCall{call}
}

func TestHeadersBatchSplittingAndOrder(t *testing.T) {
	t.Parallel()
	var sizesMu sync.Mutex
	var sizes []int
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		sizesMu.Lock()
		sizes = append(sizes, len(calls))
		sizesMu.Unlock()
		out := make([]map[string]any, len(calls))
		for i, call := range calls {
			params := call.Params.([]any)
			n, _ := decodeQuantity(params[0].(string), 64)
			out[len(calls)-1-i] = response(call.ID, headerJSON(n))
		}
		if len(calls) == 1 {
			_ = json.NewEncoder(w).Encode(out[0])
		} else {
			_ = json.NewEncoder(w).Encode(out)
		}
	}))
	e := endpointFor(t, server.URL, func(c *ProviderConfig) { c.MaxBatch = 2 })
	headers, err := e.HeadersByNumbers(context.Background(), []uint64{8, 3, 11, 2, 9})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []uint64{8, 3, 11, 2, 9} {
		if headers[i].Number != want {
			t.Fatalf("header %d = %d", i, headers[i].Number)
		}
	}
	sizesMu.Lock()
	defer sizesMu.Unlock()
	if fmt.Sprint(sizes) != "[2 2 1]" {
		t.Fatalf("batch sizes = %v", sizes)
	}
}

func TestBatchUnsupportedFallbackRemembered(t *testing.T) {
	t.Parallel()
	var batches atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		if len(calls) > 1 {
			batches.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": nil, "error": map[string]any{"code": -32600, "message": "invalid request"}})
			return
		}
		params := calls[0].Params.([]any)
		n, _ := decodeQuantity(params[0].(string), 64)
		_ = json.NewEncoder(w).Encode(response(calls[0].ID, headerJSON(n)))
	}))
	e := endpointFor(t, server.URL, nil)
	for range 2 {
		if _, err := e.HeadersByNumbers(context.Background(), []uint64{1, 2}); err != nil {
			t.Fatal(err)
		}
	}
	if batches.Load() != 1 || e.BatchSupported() {
		t.Fatalf("batches=%d supported=%v", batches.Load(), e.BatchSupported())
	}
}

func TestLogsAnchoringAndValidation(t *testing.T) {
	t.Parallel()
	address, _ := core.ParseAddress(addressHex(7))
	topic, _ := core.ParseHash(hashHex(9))
	filter := core.LogFilter{Addresses: []core.Address{address}, Topic0: []core.Hash{topic}}
	validLog := func(block, index uint64) map[string]any {
		return map[string]any{
			"blockNumber": quantity(block), "blockHash": hashHex(1), "transactionHash": hashHex(4),
			"transactionIndex": "0x0", "logIndex": quantity(index), "address": address.Hex(), "topics": []string{topic.Hex()}, "data": "0x01", "removed": false,
		}
	}
	with := func(log map[string]any, key string, value any) map[string]any {
		copy := make(map[string]any, len(log))
		for k, v := range log {
			copy[k] = v
		}
		if value == nil {
			delete(copy, key)
		} else {
			copy[key] = value
		}
		return copy
	}
	tests := []struct {
		name      string
		logs      any
		anchor    any
		want      core.ErrorKind
		wantOrder []uint64
	}{
		{name: "null anchor", logs: []any{}, anchor: nil, want: core.KindNotFound},
		{name: "outside range", logs: []any{validLog(9, 0)}, anchor: headerJSON(12), want: core.KindInconsistent},
		{name: "above range", logs: []any{validLog(13, 0)}, anchor: headerJSON(12), want: core.KindInconsistent},
		{name: "filter mismatch", logs: []any{with(validLog(10, 0), "address", addressHex(8))}, anchor: headerJSON(12), want: core.KindInconsistent},
		{name: "duplicate identity", logs: []any{validLog(10, 1), validLog(10, 1)}, anchor: headerJSON(12), want: core.KindInconsistent},
		{name: "mixed block hashes", logs: []any{validLog(10, 1), with(validLog(10, 2), "blockHash", hashHex(6))}, anchor: headerJSON(12), want: core.KindInconsistent},
		{name: "tip log differs from anchor", logs: []any{with(validLog(12, 1), "blockHash", hashHex(6))}, anchor: headerJSON(12), want: core.KindInconsistent},
		{name: "wrong anchor height", logs: []any{}, anchor: headerJSON(11), want: core.KindInconsistent},
		{name: "unsorted sorted", logs: []any{validLog(12, 2), validLog(10, 3), validLog(10, 1)}, anchor: headerJSON(12), wantOrder: []uint64{1, 3, 2}},
		{name: "removed", logs: []any{func() map[string]any { l := validLog(10, 0); l["removed"] = true; return l }()}, anchor: headerJSON(12), want: core.KindInconsistent},
		{name: "pending", logs: []any{with(validLog(10, 0), "blockHash", nil)}, anchor: headerJSON(12), want: core.KindInconsistent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls := decodeRequests(t, r)
				out := make([]map[string]any, 2)
				for i, c := range calls {
					if c.Method == "eth_getLogs" {
						out[i] = response(c.ID, tt.logs)
					} else {
						out[i] = response(c.ID, tt.anchor)
					}
				}
				_ = json.NewEncoder(w).Encode(out)
			}))
			e := endpointFor(t, server.URL, nil)
			logs, _, err := e.Logs(context.Background(), filter, 10, 12)
			if core.KindOf(err) != tt.want {
				t.Fatalf("kind=%s err=%v want=%s", core.KindOf(err), err, tt.want)
			}
			for i, want := range tt.wantOrder {
				if uint64(logs[i].LogIndex) != want {
					t.Fatalf("order=%v", logs)
				}
			}
		})
	}
}

func TestCallEIP1898FallbackRemembered(t *testing.T) {
	t.Parallel()
	var objectCalls atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		if len(calls) == 1 {
			params := calls[0].Params.([]any)
			if _, ok := params[1].(map[string]any); !ok {
				t.Fatal("expected object-form call")
			}
			objectCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": calls[0].ID, "error": map[string]any{"code": -32602, "message": "invalid params"}})
			return
		}
		out := make([]map[string]any, len(calls))
		for i, call := range calls {
			if call.Method == "eth_call" {
				out[i] = response(call.ID, "0x1234")
			} else {
				out[i] = response(call.ID, headerJSONWithHash(3, hashHex(2)))
			}
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	e := endpointFor(t, server.URL, nil)
	address, _ := core.ParseAddress(addressHex(1))
	hash, _ := core.ParseHash(hashHex(2))
	ref := core.BlockRef{Number: 3, Hash: hash}
	for range 2 {
		got, err := e.Call(context.Background(), address, []byte{1}, ref)
		if err != nil || fmt.Sprintf("%x", got) != "1234" {
			t.Fatalf("got=%x err=%v", got, err)
		}
	}
	if objectCalls.Load() != 1 {
		t.Fatalf("object calls=%d", objectCalls.Load())
	}
}

func TestVerifyChainID(t *testing.T) {
	t.Parallel()
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := decodeRequests(t, r)[0]
		_ = json.NewEncoder(w).Encode(response(call.ID, "0x2"))
	}))
	err := endpointFor(t, server.URL, nil).VerifyChainID(context.Background())
	if core.KindOf(err) != core.KindFatal || !errors.Is(err, core.ErrChainMismatch) {
		t.Fatalf("err=%v", err)
	}
}

func TestHeaderTagAndTransaction(t *testing.T) {
	t.Parallel()
	txHash, _ := core.ParseHash(hashHex(8))
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := decodeRequests(t, r)[0]
		switch call.Method {
		case "eth_getBlockByNumber":
			_ = json.NewEncoder(w).Encode(response(call.ID, headerJSON(14)))
		case "eth_getTransactionByHash":
			_ = json.NewEncoder(w).Encode(response(call.ID, map[string]any{
				"hash": txHash.Hex(), "blockNumber": "0xe", "blockHash": hashHex(6),
				"transactionIndex": "0x2", "from": addressHex(4), "to": nil, "input": "0x1234",
			}))
		default:
			t.Fatalf("unexpected method %s", call.Method)
		}
	}))
	e := endpointFor(t, server.URL, nil)
	header, err := e.HeaderByTag(context.Background(), core.TagFinalized)
	if err != nil || header.Number != 14 {
		t.Fatalf("header=%+v err=%v", header, err)
	}
	tx, err := e.TransactionByHash(context.Background(), txHash)
	if err != nil || tx.Hash != txHash || tx.BlockNumber != 14 || tx.Index != 2 || tx.To != nil || fmt.Sprintf("%x", tx.Input) != "1234" {
		t.Fatalf("transaction=%+v err=%v", tx, err)
	}
}

func TestTransactionPendingIsNotFound(t *testing.T) {
	t.Parallel()
	hash, _ := core.ParseHash(hashHex(8))
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := decodeRequests(t, r)[0]
		_ = json.NewEncoder(w).Encode(response(call.ID, map[string]any{
			"hash": hash.Hex(), "blockNumber": nil, "blockHash": nil, "transactionIndex": nil,
			"from": addressHex(4), "to": addressHex(5), "input": "0x",
		}))
	}))
	_, err := endpointFor(t, server.URL, nil).TransactionByHash(context.Background(), hash)
	if core.KindOf(err) != core.KindNotFound {
		t.Fatalf("err=%v", err)
	}
}

func TestProviderConfigValidationAndHost(t *testing.T) {
	t.Parallel()
	if _, err := NewEndpoint(1, ProviderConfig{Name: "p", URL: "file:///secret"}, nil, fakeClock{}); err == nil {
		t.Fatal("non-HTTP URL accepted")
	}
	e := endpointFor(t, "https://example.invalid/secret/path?token=secret", nil)
	if e.Host() != "https://example.invalid" {
		t.Fatalf("host=%q", e.Host())
	}
	hidden := endpointFor(t, "https://secret-host.invalid/path?token=secret", func(c *ProviderConfig) { c.HideHost = true })
	if hidden.Host() != "test" {
		t.Fatalf("hidden host=%q", hidden.Host())
	}
	if e.LearnedMaxRange() != 0 || !e.BatchSupported() {
		t.Fatal("incorrect defaults")
	}
}

func TestLearnedRangeRefusedLocally(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		calls := decodeRequests(t, r)
		call := calls[0]
		w.WriteHeader(400)
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID, "error": map[string]any{"code": -32600, "message": "ranges over 100 blocks are not supported on free plan"}})
	}))
	e := endpointFor(t, server.URL, nil)
	address, _ := core.ParseAddress(addressHex(1))
	filter := core.LogFilter{Addresses: []core.Address{address}}
	_, _, err := e.Logs(context.Background(), filter, 0, 999)
	if core.KindOf(err) != core.KindRangeTooLarge || e.LearnedMaxRange() != 100 {
		t.Fatalf("err=%v limit=%d", err, e.LearnedMaxRange())
	}
	requestsBeforeLocalRefusal := requests.Load()
	_, _, err = e.Logs(context.Background(), filter, 0, 100)
	if core.KindOf(err) != core.KindRangeTooLarge {
		t.Fatalf("local err=%v", err)
	}
	if requests.Load() != requestsBeforeLocalRefusal {
		t.Fatalf("requests before=%d after=%d", requestsBeforeLocalRefusal, requests.Load())
	}
	if requests.Load() != 1 || !e.BatchSupported() {
		t.Fatalf("requests=%d batching=%v", requests.Load(), e.BatchSupported())
	}
}

func TestBodyLimitTruncationAndMismatchedIDs(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		handler http.HandlerFunc
		limit   int64
		want    core.ErrorKind
	}{
		{name: "over limit", limit: 20, want: core.KindResponseTooLarge, handler: func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, strings.Repeat("x", 21)) }},
		{name: "truncated json", want: core.KindTransient, handler: func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":`)
		}},
		{name: "mismatched id", want: core.KindTransient, handler: func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":999,"result":null}`)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := testServer(t, tt.handler)
			e := endpointFor(t, server.URL, func(c *ProviderConfig) { c.MaxResponseBytes = tt.limit })
			_, err := e.HeaderByNumber(context.Background(), 1)
			if core.KindOf(err) != tt.want {
				t.Fatalf("err=%v", err)
			}
		})
	}
}

func TestSecretsNeverLeak(t *testing.T) {
	t.Parallel()
	secretPath, secretQuery, secretHeader := "path-secret", "query-secret", "header-secret"
	for _, tt := range []struct {
		name   string
		url    string
		client *http.Client
	}{
		{name: "refused connection", url: "http://127.0.0.1:1/" + secretPath + "?key=" + secretQuery},
		{name: "transport timeout", url: "http://secret.invalid/" + secretPath + "?key=" + secretQuery, client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, context.DeadlineExceeded })}},
		{name: "client transport", url: "http://secret.invalid/" + secretPath + "?key=" + secretQuery, client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("failed %s %s", r.URL, r.Header.Get("X-Key"))
		})}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := ProviderConfig{Name: "safe-name", URL: tt.url, Headers: http.Header{"X-Key": []string{secretHeader}}}
			e, err := NewEndpoint(1, cfg, tt.client, fakeClock{})
			if err != nil {
				t.Fatal(err)
			}
			_, err = e.HeaderByNumber(context.Background(), 1)
			rendered := fmt.Sprintf("%v | %+v", err, err)
			for _, secret := range []string{secretPath, secretQuery, secretHeader} {
				if strings.Contains(rendered, secret) {
					t.Fatalf("secret leaked: %s", rendered)
				}
			}
		})
	}
	for _, status := range []int{400, 500} {
		t.Run(fmt.Sprintf("http %d", status), func(t *testing.T) {
			server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				_, _ = io.WriteString(w, secretPath+" "+secretQuery+" "+secretHeader)
			}))
			e := endpointFor(t, server.URL+"/"+secretPath+"?key="+secretQuery, func(c *ProviderConfig) { c.Headers = http.Header{"X-Key": []string{secretHeader}} })
			_, err := e.HeaderByNumber(context.Background(), 1)
			rendered := fmt.Sprintf("%+v", err)
			for _, secret := range []string{secretPath, secretQuery, secretHeader} {
				if strings.Contains(rendered, secret) {
					t.Fatalf("secret leaked: %s", rendered)
				}
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestContextCancellationMidRequest(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	release := make(chan struct{})
	server := testServer(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	e := endpointFor(t, server.URL, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := e.HeaderByNumber(ctx, 1); done <- err }()
	<-started
	cancel()
	err := <-done
	close(release)
	if core.KindOf(err) != core.KindCanceled {
		t.Fatalf("err=%v", err)
	}
}

func TestGateAndObserver(t *testing.T) {
	t.Parallel()
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls := decodeRequests(t, r)
		out := make([]map[string]any, len(calls))
		for i, c := range calls {
			out[i] = response(c.ID, headerJSON(uint64(i+1)))
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	var gateCalls, observed atomic.Int32
	e := endpointFor(t, server.URL, func(c *ProviderConfig) {
		c.Gate = func(_ context.Context, n int) error {
			if n == 2 {
				gateCalls.Store(2)
			}
			return nil
		}
		c.Observer = func(string, time.Duration, error) { observed.Add(1) }
	})
	_, err := e.HeadersByNumbers(context.Background(), []uint64{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if gateCalls.Load() != 2 || observed.Load() != 2 {
		t.Fatalf("gate=%d observer=%d", gateCalls.Load(), observed.Load())
	}
}
