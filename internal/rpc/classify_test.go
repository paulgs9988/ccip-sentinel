package rpc

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestClassifyProviderFailures(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, method, message string
		status, code          int
		shape                 requestShape
		cause                 error
		callerErr             error
		want                  core.ErrorKind
		limit                 uint64
	}{
		// Messages recorded by docs/research/official-docs.md section 7.
		{name: "drpc free plan range", method: "eth_getLogs", message: "ranges over 100 blocks are not supported on free plan", shape: requestShape{rangeLen: 1000}, want: core.KindRangeTooLarge, limit: 100},
		{name: "1rpc fifty block range", method: "eth_getLogs", message: "eth_getLogs is limited to 0 - 50 blocks range", shape: requestShape{rangeLen: 1000}, want: core.KindRangeTooLarge, limit: 50},
		{name: "cloudflare cannot fulfill", method: "eth_getBlockByNumber", code: -32046, message: "Cannot fulfill request", want: core.KindUnsupported},
		{name: "llamarpc edge failure", method: "eth_getBlockByNumber", status: 525, want: core.KindTransient},
		{name: "publicnode archive token", method: "eth_getLogs", status: 403, message: "Archive requests require a personal token", shape: requestShape{rangeLen: 1000}, want: core.KindUnsupported},
		{name: "base request limit", method: "eth_getLogs", status: 429, code: -32011, message: "request limit reached", shape: requestShape{rangeLen: 100}, want: core.KindRateLimited},
		{name: "polygon disabled key", method: "eth_getBlockByNumber", status: 401, message: "API key disabled, reason: tenant disabled", want: core.KindUnsupported},
		{name: "safe tag missing", method: "eth_getBlockByNumber", message: "safe block not found", shape: requestShape{blockTag: true}, want: core.KindUnsupported},
		{name: "avalanche maximum range", method: "eth_getLogs", message: "query exceeds the maximum of 100 blocks", shape: requestShape{rangeLen: 1000}, want: core.KindRangeTooLarge, limit: 100},
		{name: "bsc generic range", method: "eth_getLogs", code: -32005, message: "limit exceeded", shape: requestShape{rangeLen: 10}, want: core.KindRangeTooLarge},
		{name: "bsc single block refusal", method: "eth_getLogs", code: -32005, message: "limit exceeded", shape: requestShape{rangeLen: 1}, want: core.KindUnsupported},
		{name: "sepolia unavailable plan", method: "eth_getBlockByNumber", message: "chain is not available on free plan", want: core.KindUnsupported},
		{name: "base sepolia range status", method: "eth_getLogs", status: 413, message: "eth_getLogs is limited to a 200 range", shape: requestShape{rangeLen: 1000}, want: core.KindRangeTooLarge, limit: 200},

		// Common wording variants not recorded by that probe.
		{name: "http too many requests", method: "eth_call", status: 429, want: core.KindRateLimited},
		{name: "common rate limit", method: "eth_call", message: "rate limit exceeded", want: core.KindRateLimited},
		{name: "logs rate limit not range limit", method: "eth_getLogs", message: "rate limit exceeded", shape: requestShape{rangeLen: 100}, want: core.KindRateLimited},
		{name: "too many results", method: "eth_getLogs", code: -32005, message: "query returned too many results", shape: requestShape{rangeLen: 20}, want: core.KindResponseTooLarge},
		{name: "result count with suggested range", method: "eth_getLogs", code: -32005, message: "query returned more than 10000 results, try with this block range", shape: requestShape{rangeLen: 20}, want: core.KindResponseTooLarge},
		{name: "explicit rate wording beats result count", method: "eth_getLogs", code: -32005, message: "query returned more than 10000 results because the request rate was exceeded", shape: requestShape{rangeLen: 20}, want: core.KindRateLimited},
		{name: "http rate status beats result count", method: "eth_getLogs", status: 429, code: -32005, message: "query returned more than 10000 results", shape: requestShape{rangeLen: 20}, want: core.KindRateLimited},
		{name: "call response entity too large", method: "eth_call", status: 413, want: core.KindUnsupported},
		{name: "logs response entity too large", method: "eth_getLogs", status: 413, shape: requestShape{rangeLen: 20}, want: core.KindResponseTooLarge},
		{name: "unknown method", method: "eth_newMethod", code: -32601, message: "Method not found", want: core.KindUnsupported},
		{name: "missing trie state", method: "eth_call", message: "missing trie node for historical state", want: core.KindUnsupported},
		{name: "unknown block", method: "eth_getBlockByNumber", message: "unknown block", want: core.KindNotFound},
		{name: "hash not found", method: "eth_call", message: "block for hash not found", want: core.KindNotFound},
		{name: "not canonical", method: "eth_call", message: "block hash is not currently canonical", want: core.KindNotFound},
		{name: "beyond head", method: "eth_call", message: "block is beyond current head", want: core.KindNotFound},
		{name: "call reverted", method: "eth_call", code: 3, message: "execution reverted", want: core.KindInvalidRequest},
		{name: "invalid parameters", method: "eth_call", code: -32602, message: "invalid params", want: core.KindInvalidRequest},
		{name: "logs generic invalid params", method: "eth_getLogs", code: -32602, message: "invalid params", shape: requestShape{rangeLen: 10}, want: core.KindUnknown},
		{name: "logs generic invalid argument", method: "eth_getLogs", code: -32602, message: "invalid argument 0: provider-specific refusal", shape: requestShape{rangeLen: 10}, want: core.KindUnknown},
		{name: "logs unrecognized invalid params code", method: "eth_getLogs", code: -32602, message: "provider-specific refusal", shape: requestShape{rangeLen: 10}, want: core.KindUnknown},
		{name: "logs invalid params range wording", method: "eth_getLogs", code: -32602, message: "invalid params: ranges over 10 blocks are not supported", shape: requestShape{rangeLen: 20}, want: core.KindRangeTooLarge, limit: 10},
		{name: "logs invalid params rate wording", method: "eth_getLogs", code: -32602, message: "invalid params: request rate exceeded", shape: requestShape{rangeLen: 20}, want: core.KindRateLimited},
		{name: "rejected tag invalid params", method: "eth_getBlockByNumber", code: -32602, message: "invalid params: unsupported block tag", shape: requestShape{blockTag: true}, want: core.KindUnsupported},
		{name: "server error", method: "eth_call", status: 503, want: core.KindTransient},
		{name: "redirect", method: "eth_call", status: 302, want: core.KindUnsupported},
		{name: "not found HTTP", method: "eth_call", status: 404, want: core.KindUnsupported},
		{name: "method HTTP", method: "eth_call", status: 405, want: core.KindUnsupported},
		{name: "gone HTTP", method: "eth_call", status: 410, want: core.KindUnsupported},
		{name: "connection failure", method: "eth_call", cause: fmt.Errorf("connection reset"), want: core.KindTransient},
		{name: "request deadline", method: "eth_call", cause: context.DeadlineExceeded, want: core.KindTransient},
		{name: "caller canceled", method: "eth_call", cause: fmt.Errorf("transport"), callerErr: context.Canceled, want: core.KindCanceled},
		{name: "caller deadline", method: "eth_call", cause: context.DeadlineExceeded, callerErr: context.DeadlineExceeded, want: core.KindCanceled},
		{name: "request ceiling is rate", method: "eth_getLogs", message: "you are limited to a maximum of 10 requests per second", shape: requestShape{rangeLen: 100}, want: core.KindRateLimited},
		{name: "rate exceeded", method: "eth_getLogs", message: "request rate exceeded", shape: requestShape{rangeLen: 100}, want: core.KindRateLimited},
		{name: "up to block range", method: "eth_getLogs", message: "use up to a 10 block range", shape: requestShape{rangeLen: 100}, want: core.KindRangeTooLarge, limit: 10},
		{name: "range max suffix", method: "eth_getLogs", message: "block range too large, max 5000", shape: requestShape{rangeLen: 6000}, want: core.KindRangeTooLarge, limit: 5000},
		{name: "unrecognized", method: "eth_call", code: -32000, message: "something novel", want: core.KindUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := failure{status: tt.status, rpcCode: tt.code, message: tt.message, method: tt.method, shape: tt.shape, cause: tt.cause, callerErr: tt.callerErr}
			got := classifyFailure(1, "provider", time.Unix(100, 0), f)
			if got.Kind != tt.want {
				t.Fatalf("kind = %s, want %s", got.Kind, tt.want)
			}
			if got.Op != tt.method || got.ChainID != 1 || got.Provider != "provider" {
				t.Fatalf("metadata = %+v", got)
			}
			if limit := statedRangeLimit(tt.message); limit != tt.limit {
				t.Fatalf("limit = %d, want %d", limit, tt.limit)
			}
		})
	}
}

func TestRetryAfter(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name, value string
		want        time.Duration
	}{
		{name: "seconds", value: "17", want: 17 * time.Second},
		{name: "http date", value: now.Add(31 * time.Second).Format(http.TimeFormat), want: 31 * time.Second},
		{name: "past date", value: now.Add(-time.Second).Format(http.TimeFormat), want: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := classifyFailure(1, "p", now, failure{status: 429, method: "eth_call", retryAfter: tt.value})
			if got.RetryAfter != tt.want {
				t.Fatalf("RetryAfter = %s, want %s", got.RetryAfter, tt.want)
			}
		})
	}
}
