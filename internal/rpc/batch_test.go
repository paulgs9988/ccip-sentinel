package rpc

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestBatchRefusalDefinition(t *testing.T) {
	t.Parallel()
	calls := []rpcCall{
		{ID: 1, Method: "eth_getLogs", shape: requestShape{rangeLen: 1000}},
		{ID: 2, Method: "eth_getBlockByNumber"},
	}
	tests := []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{name: "invalid request object", status: 400, body: `{"jsonrpc":"2.0","error":{"code":-32600,"message":"invalid request"}}`, want: true},
		{name: "parse error idless array", status: 200, body: `[{"jsonrpc":"2.0","error":{"code":-32700,"message":"parse error"}}]`, want: true},
		{name: "explicit batch wording", status: 200, body: `{"jsonrpc":"2.0","error":{"code":-32000,"message":"batch requests are disabled"}}`, want: true},
		{name: "rate limited", status: 429, body: `{"jsonrpc":"2.0","error":{"code":-32600,"message":"batch requests rate limited"}}`},
		{name: "server failure", status: 503, body: `{"jsonrpc":"2.0","error":{"code":-32600,"message":"batch unavailable"}}`},
		{name: "recognized range limit", status: 400, body: `{"jsonrpc":"2.0","error":{"code":-32600,"message":"ranges over 100 blocks are not supported"}}`},
		{name: "recognized idless range limit", status: 400, body: `[{"jsonrpc":"2.0","error":{"code":-32600,"message":"ranges over 100 blocks are not supported"}}]`},
		{name: "non-array success", status: 200, body: `{"jsonrpc":"2.0","result":true}`},
		{name: "unknown whole error", status: 200, body: `{"jsonrpc":"2.0","error":{"code":-32000,"message":"novel failure"}}`},
		{name: "array has answer id", status: 400, body: `[{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"batch request invalid"}}]`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := isBatchRefusal(tt.status, []byte(tt.body), calls); got != tt.want {
				t.Fatalf("isBatchRefusal() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBatchWholeErrorsStayBatching(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, message string
		status, code  int
		want          core.ErrorKind
	}{
		{name: "rate limit", status: http.StatusTooManyRequests, code: -32600, message: "batch request rate exceeded", want: core.KindRateLimited},
		{name: "server error", status: http.StatusServiceUnavailable, code: -32600, message: "batch failed", want: core.KindTransient},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var requests atomic.Int32
			server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				_ = decodeRequests(t, r)
				w.WriteHeader(tt.status)
				_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","error":{"code":%d,"message":%q}}`, tt.code, tt.message)
			}))
			e := endpointFor(t, server.URL, nil)
			_, err := e.HeadersByNumbers(t.Context(), []uint64{1, 2})
			if core.KindOf(err) != tt.want {
				t.Fatalf("kind=%s err=%v", core.KindOf(err), err)
			}
			if requests.Load() != 1 || !e.BatchSupported() {
				t.Fatalf("requests=%d batch=%v", requests.Load(), e.BatchSupported())
			}
		})
	}
}

func TestBatchNonArraySuccessIsMalformedNotUnsupported(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_ = decodeRequests(t, r)
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "result": true})
	}))
	e := endpointFor(t, server.URL, nil)
	_, err := e.HeadersByNumbers(t.Context(), []uint64{1, 2})
	if core.KindOf(err) != core.KindTransient || requests.Load() != 1 || !e.BatchSupported() {
		t.Fatalf("requests=%d batching=%v err=%v", requests.Load(), e.BatchSupported(), err)
	}
}
