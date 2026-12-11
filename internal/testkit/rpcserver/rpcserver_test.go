package rpcserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestServesScriptedChain(t *testing.T) {
	chain := testkit.NewChain(t, 111)
	address := testAddress(1)
	other := testAddress(2)
	topic := testHash(3)
	block, logs := chain.MineBlock(
		testkit.LogSpec{Address: address, Topics: []core.Hash{topic}, Data: []byte{4}, Tx: "wanted", From: other, To: &address, Input: []byte{5}},
		testkit.LogSpec{Address: other, Topics: []core.Hash{testHash(9)}, Tx: "other"},
	)
	chain.Mine(2)
	chain.SetSafe(2)
	chain.SetFinalized(1)
	chain.HandleCall(address, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
		if at.Number != 1 {
			return nil, fmt.Errorf("block = %d, want 1", at.Number)
		}
		return append(data, 1), nil
	})
	server := New(t, chain.Client(), WithBlockTimestamps())

	expectedNumbers := map[string]uint64{"0x1": 1, "latest": 3, "safe": 2, "finalized": 1}
	for _, selector := range []string{"0x1", "latest", "safe", "finalized"} {
		response := rpc(t, server.URL(), request(1, "eth_getBlockByNumber", []any{selector, false}))
		if response.Error != nil || response.Result == nil {
			t.Fatalf("block %s: %+v", selector, response)
		}
		var got map[string]any
		decodeResult(t, response, &got)
		want, ok := chain.HeaderAt(expectedNumbers[selector])
		if !ok || got["number"] != fmt.Sprintf("0x%x", want.Number) || got["hash"] != want.Hash.Hex() || got["parentHash"] != want.ParentHash.Hex() || got["timestamp"] != fmt.Sprintf("0x%x", want.Time.Unix()) {
			t.Fatalf("block %s = %#v, want %+v", selector, got, want)
		}
	}
	response := rpc(t, server.URL(), request(2, "eth_getLogs", []any{map[string]any{
		"fromBlock": "0x1", "toBlock": "0x3", "address": []string{address.Hex()}, "topics": []any{[]string{topic.Hex()}},
	}}))
	var gotLogs []map[string]any
	decodeResult(t, response, &gotLogs)
	if len(gotLogs) != 1 || gotLogs[0]["transactionHash"] != logs[0].TxHash.Hex() || gotLogs[0]["blockTimestamp"] == nil {
		t.Fatalf("logs = %#v", gotLogs)
	}
	response = rpc(t, server.URL(), request(21, "eth_getLogs", []any{map[string]any{
		"fromBlock": "0x1", "toBlock": "0x3", "address": address.Hex(), "topics": []any{topic.Hex()},
	}}))
	decodeResult(t, response, &gotLogs)
	if len(gotLogs) != 1 || gotLogs[0]["transactionHash"] != logs[0].TxHash.Hex() {
		t.Fatalf("logs with scalar filters = %#v", gotLogs)
	}
	response = rpc(t, server.URL(), request(3, "eth_getTransactionByHash", []any{logs[0].TxHash.Hex()}))
	var tx map[string]any
	decodeResult(t, response, &tx)
	if tx["blockHash"] != block.Hash.Hex() || tx["to"] != address.Hex() {
		t.Fatalf("transaction = %#v", tx)
	}
	for i, at := range []any{map[string]any{"blockHash": block.Hash.Hex(), "requireCanonical": true}, "0x1"} {
		response = rpc(t, server.URL(), request(4+i, "eth_call", []any{map[string]any{"to": address.Hex(), "data": "0x07"}, at}))
		var result string
		decodeResult(t, response, &result)
		if result != "0x0701" {
			t.Fatalf("call at %v = %s", at, result)
		}
	}
	response = rpc(t, server.URL(), request(6, "eth_chainId", []any{}))
	var chainID string
	decodeResult(t, response, &chainID)
	if chainID != "0x6f" {
		t.Fatalf("chain id = %s", chainID)
	}
}

func TestBatchKeepsOrderAndIDs(t *testing.T) {
	chain := testkit.NewChain(t, 7)
	chain.Mine(2)
	server := New(t, chain.Client())
	batch := []map[string]any{
		request("third", "eth_getBlockByNumber", []any{"0x2", false}),
		request(41, "eth_chainId", []any{}),
		request(false, "eth_getBlockByNumber", []any{"0x1", false}),
	}
	responses := rpcBatch(t, server.URL(), batch)
	if len(responses) != 3 || string(responses[0].ID) != `"third"` || string(responses[1].ID) != "41" || string(responses[2].ID) != "false" {
		t.Fatalf("response IDs = %q, %q, %q", responses[0].ID, responses[1].ID, responses[2].ID)
	}
}

func TestReorgIsVisibleOnTheWire(t *testing.T) {
	chain := testkit.NewChain(t, 1)
	address := testAddress(1)
	oldHeader, oldLogs := chain.MineBlock(testkit.LogSpec{Address: address, Tx: "tx"})
	chain.Mine(1)
	upstream := chain.Client()
	upstream.OnCall(func(call testkit.Call) {
		if call.Method == testkit.MethodHeaderByNumber {
			chain.Reorg(2, []testkit.LogSpec{{Address: address, Tx: "tx"}}, nil)
		}
	})
	server := New(t, upstream)
	logResponse := rpc(t, server.URL(), request(1, "eth_getLogs", []any{map[string]any{"fromBlock": "0x1", "toBlock": "0x2", "address": address.Hex()}}))
	var logs []map[string]any
	decodeResult(t, logResponse, &logs)
	headerResponse := rpc(t, server.URL(), request(2, "eth_getBlockByNumber", []any{"0x1", false}))
	var header map[string]any
	decodeResult(t, headerResponse, &header)
	if logs[0]["blockHash"] != oldLogs[0].BlockHash.Hex() || header["hash"] == oldHeader.Hash.Hex() {
		t.Fatalf("reorg not visible: logs=%#v header=%#v", logs, header)
	}
}

func TestUpstreamErrorsHaveWireForms(t *testing.T) {
	tests := []struct {
		kind    core.ErrorKind
		code    int
		message string
	}{
		{core.KindUnknown, -32000, "unknown provider error"},
		{core.KindTransient, -32000, "upstream temporarily unavailable"},
		{core.KindRateLimited, -32005, "rate limit exceeded"},
		{core.KindRangeTooLarge, -32602, "query exceeds max block range"},
		{core.KindResponseTooLarge, -32005, "query returned more than allowed results"},
		{core.KindUnsupported, -32601, "method or tag unsupported"},
		{core.KindInconsistent, -32000, "inconsistent upstream response"},
		{core.KindInvalidRequest, -32602, "invalid parameters"},
		{core.KindFatal, -32000, "provider chain mismatch"},
		{core.KindCanceled, -32000, "request canceled"},
	}
	for _, test := range tests {
		t.Run(test.kind.String(), func(t *testing.T) {
			chain := testkit.NewChain(t, 1)
			chain.Mine(1)
			upstream := chain.Client()
			upstream.Fail(testkit.MethodHeaderByNumber, core.E(test.kind, "script", errors.New("detail")), 1)
			server := New(t, upstream)
			response := rpc(t, server.URL(), request(1, "eth_getBlockByNumber", []any{"0x1", false}))
			if response.Error == nil || response.Error.Code != test.code || response.Error.Message != test.message {
				t.Fatalf("error = %+v", response.Error)
			}
		})
	}
	t.Run("not_found", func(t *testing.T) {
		server := New(t, testkit.NewChain(t, 1).Client())
		response := rpc(t, server.URL(), request(1, "eth_getBlockByNumber", []any{"0x99", false}))
		if response.Error != nil || string(response.Result) != "null" {
			t.Fatalf("response = %+v", response)
		}
	})
}

func TestWireFaults(t *testing.T) {
	tests := []struct {
		name  string
		fault Fault
		check func(*testing.T, rawResponse, []byte)
	}{
		{"http", HTTPStatus(429, "3"), func(t *testing.T, r rawResponse, _ []byte) {
			if r.statusCode != 429 || r.header.Get("Retry-After") != "3" {
				t.Fatalf("status/header = %d/%q", r.statusCode, r.header.Get("Retry-After"))
			}
		}},
		{"rpc", JSONRPCError(-32099, "scripted", map[string]any{"why": "test"}), func(t *testing.T, _ rawResponse, b []byte) {
			var r response
			if err := json.Unmarshal(b, &r); err != nil {
				t.Fatal(err)
			}
			if r.Error == nil || r.Error.Code != -32099 {
				t.Fatalf("body = %s", b)
			}
		}},
		{"truncated", TruncatedBody(7), func(t *testing.T, _ rawResponse, b []byte) {
			if len(b) != 7 {
				t.Fatalf("length = %d", len(b))
			}
		}},
		{"invalid", InvalidJSON("not json"), func(t *testing.T, _ rawResponse, b []byte) {
			if json.Valid(b) {
				t.Fatalf("valid body = %s", b)
			}
		}},
		{"oversized", OversizedBody(65536), func(t *testing.T, _ rawResponse, b []byte) {
			if len(b) < 65536 {
				t.Fatalf("length = %d", len(b))
			}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			chain := testkit.NewChain(t, 9)
			server := New(t, chain.Client(), WithFault("eth_chainId", test.fault, 1))
			firstResponse, firstBody := rawRPC(t, server.URL(), request(1, "eth_chainId", []any{}))
			test.check(t, firstResponse, firstBody)
			second := rpc(t, server.URL(), request(2, "eth_chainId", []any{}))
			if second.Error != nil {
				t.Fatalf("normal response = %+v", second)
			}
		})
	}
	for _, mutation := range []BatchMutation{BatchOmitResponse, BatchReverseResponses, BatchOmitID} {
		t.Run(fmt.Sprintf("batch-mutation-%d", mutation), func(t *testing.T) {
			server := New(t, testkit.NewChain(t, 1).Client(), WithBatchMutation(mutation, 1))
			batch := []map[string]any{request(1, "eth_chainId", []any{}), request(2, "eth_chainId", []any{})}
			first := rpcBatch(t, server.URL(), batch)
			switch mutation {
			case BatchOmitResponse:
				if len(first) != 1 {
					t.Fatalf("responses = %d", len(first))
				}
			case BatchReverseResponses:
				if string(first[0].ID) != "2" {
					t.Fatalf("first ID = %s", first[0].ID)
				}
			case BatchOmitID:
				if len(first[0].ID) != 0 {
					t.Fatalf("ID = %s", first[0].ID)
				}
			}
			if normal := rpcBatch(t, server.URL(), batch); len(normal) != 2 || string(normal[0].ID) != "1" {
				t.Fatalf("normal = %+v", normal)
			}
		})
	}
	t.Run("held", func(t *testing.T) {
		hold := NewHold()
		server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", HeldResponse(hold), 1))
		done := make(chan response, 1)
		go func() { done <- rpc(t, server.URL(), request(1, "eth_chainId", []any{})) }()
		if err := hold.Await(context.Background()); err != nil {
			t.Fatal(err)
		}
		hold.Release()
		if result := <-done; result.Error != nil {
			t.Fatalf("held response = %+v", result)
		}
		if normal := rpc(t, server.URL(), request(2, "eth_chainId", []any{})); normal.Error != nil {
			t.Fatalf("normal = %+v", normal)
		}
	})
}

func TestHeldResponseEndsWhenClientLeaves(t *testing.T) {
	hold := NewHold()
	server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", HeldResponse(hold), 1))
	ctx, cancel := context.WithCancel(context.Background())
	body, _ := json.Marshal(request(1, "eth_chainId", []any{}))
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL(), bytes.NewReader(body))
	done := make(chan error, 1)
	go func() {
		response, err := http.DefaultClient.Do(req)
		if response != nil {
			_ = response.Body.Close()
		}
		done <- err
	}()
	if err := hold.Await(context.Background()); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("request error = %v", err)
	}
	if normal := rpc(t, server.URL(), request(2, "eth_chainId", []any{})); normal.Error != nil {
		t.Fatalf("normal = %+v", normal)
	}
}

func TestRefusesBatches(t *testing.T) {
	for _, style := range []BatchRefusal{BatchErrorObject, BatchHTTP400, BatchInvalidRequest} {
		t.Run(fmt.Sprint(style), func(t *testing.T) {
			server := New(t, testkit.NewChain(t, 1).Client(), WithBatchRefusal(style, 1))
			batch := []map[string]any{request(1, "eth_chainId", []any{}), request(2, "eth_chainId", []any{})}
			r, body := rawRPC(t, server.URL(), batch)
			if style == BatchHTTP400 {
				if r.statusCode != 400 {
					t.Fatalf("status = %d", r.statusCode)
				}
			} else {
				var got response
				if err := json.Unmarshal(body, &got); err != nil || got.Error == nil {
					t.Fatalf("body = %s", body)
				}
				if style == BatchInvalidRequest && got.Error.Code != -32600 {
					t.Fatalf("error = %+v", got.Error)
				}
				if style == BatchErrorObject && !bytes.Contains(body, []byte("batch")) {
					t.Fatalf("body = %s", body)
				}
			}
			if normal := rpcBatch(t, server.URL(), batch); len(normal) != 2 {
				t.Fatalf("normal = %+v", normal)
			}
		})
	}
}

func TestRefusesBlockHashParameter(t *testing.T) {
	chain := testkit.NewChain(t, 1)
	header := chain.Mine(1)[0]
	server := New(t, chain.Client(), WithEIP1898Refusal(1))
	params := []any{map[string]any{"to": testAddress(1).Hex()}, map[string]any{"blockHash": header.Hash.Hex()}}
	first := rpc(t, server.URL(), request(1, "eth_call", params))
	if first.Error == nil || first.Error.Code != -32602 {
		t.Fatalf("first = %+v", first)
	}
	if second := rpc(t, server.URL(), request(2, "eth_call", params)); second.Error != nil {
		t.Fatalf("second = %+v", second)
	}
}

func TestServesAnotherChainID(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client(), WithChainID(999))
	response := rpc(t, server.URL(), request(1, "eth_chainId", []any{}))
	var got string
	decodeResult(t, response, &got)
	if got != "0x3e7" {
		t.Fatalf("chain id = %s", got)
	}
}

func TestRecordsRequests(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client())
	header := http.Header{"X-Test-Header": []string{"value"}}
	batch := []map[string]any{request(1, "eth_chainId", []any{}), request(2, "eth_getBlockByNumber", []any{"0x0", false})}
	rpcBatchHeaders(t, server.URL(), batch, header)
	requests := server.Requests()
	if len(requests) != 2 || !requests[0].Batch || requests[0].BatchSize != 2 || requests[0].Headers.Get("X-Test-Header") != "value" || requests[1].Method != "eth_getBlockByNumber" {
		t.Fatalf("requests = %+v", requests)
	}
	requests[0].Headers.Set("X-Test-Header", "changed")
	if server.Requests()[0].Headers.Get("X-Test-Header") != "value" {
		t.Fatal("Requests returned aliased headers")
	}
	server.Reset()
	if len(server.Requests()) != 0 {
		t.Fatal("Reset did not clear requests")
	}
}

func TestConcurrentRequests(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client())
	const count = 40
	var wg sync.WaitGroup
	for i := range count {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			result := rpc(t, server.URL(), request(id, "eth_chainId", []any{}))
			if result.Error != nil {
				t.Errorf("request %d: %+v", id, result)
			}
		}(i)
	}
	wg.Wait()
	if got := len(server.Requests()); got != count {
		t.Fatalf("recorded %d requests, want %d", got, count)
	}
}

func TestServerStopsAtCleanup(t *testing.T) {
	var address string
	t.Run("server", func(t *testing.T) {
		server := New(t, testkit.NewChain(t, 1).Client())
		parsed, _ := url.Parse(server.URL())
		address = parsed.Host
		if connection, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", address); err != nil {
			t.Fatal(err)
		} else {
			_ = connection.Close()
		}
	})
	if connection, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", address); err == nil {
		_ = connection.Close()
		t.Fatal("server still accepts after cleanup")
	}
}

type response struct {
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *rpcError       `json:"error"`
}

type rawResponse struct {
	statusCode int
	header     http.Header
}

func request(id any, method string, params any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}
}

func rpc(t testing.TB, endpoint string, value any) response {
	t.Helper()
	_, body := rawRPC(t, endpoint, value)
	var got response
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode response %q: %v", body, err)
	}
	return got
}

func rpcBatch(t testing.TB, endpoint string, value any) []response {
	t.Helper()
	_, body := rawRPC(t, endpoint, value)
	var got []response
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode batch %q: %v", body, err)
	}
	return got
}

func rpcBatchHeaders(t testing.TB, endpoint string, value any, headers http.Header) []response {
	t.Helper()
	body, _ := json.Marshal(value)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, endpoint, bytes.NewReader(body))
	req.Header = headers.Clone()
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Body.Close() }()
	result, _ := io.ReadAll(r.Body)
	var got []response
	if err := json.Unmarshal(result, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func rawRPC(t testing.TB, endpoint string, value any) (rawResponse, []byte) {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	r, err := http.DefaultClient.Do(req) // #nosec G107 -- endpoint is a loopback URL created by this test server.
	if err != nil {
		t.Fatal(err)
	}
	result, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return rawResponse{statusCode: r.StatusCode, header: r.Header.Clone()}, result
}

func decodeResult(t testing.TB, got response, destination any) {
	t.Helper()
	if got.Error != nil {
		t.Fatalf("RPC error: %+v", got.Error)
	}
	if err := json.Unmarshal(got.Result, destination); err != nil {
		t.Fatalf("decode result %s: %v", got.Result, err)
	}
}

func testHash(last byte) core.Hash { var value core.Hash; value[len(value)-1] = last; return value }
func testAddress(last byte) core.Address {
	var value core.Address
	value[len(value)-1] = last
	return value
}
