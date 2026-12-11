package rpcserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestServesScriptedChain(t *testing.T) {
	chain := testkit.NewChain(t, 111)
	address, other, topic := testAddress(1), testAddress(2), testHash(3)
	block, logs := chain.MineBlock(testkit.LogSpec{Address: address, Topics: []core.Hash{topic}, Data: []byte{4}, Tx: "wanted", From: other, To: &address, Input: []byte{5}})
	chain.Mine(2)
	chain.SetSafe(2)
	chain.SetFinalized(1)
	chain.HandleCall(address, func(_ context.Context, data []byte, at core.BlockRef) ([]byte, error) {
		return append(data, byte(at.Number)), nil
	}) // #nosec G115 -- the test calls block one.
	server := New(t, chain.Client(), WithBlockTimestamps())
	client := newClient(t)

	for selector, number := range map[string]uint64{"0x1": 1, "latest": 3, "safe": 2, "finalized": 1} {
		got := rpc(t, client, server.URL(), request(1, "eth_getBlockByNumber", []any{selector, false}))
		var decoded map[string]any
		decodeResult(t, got, &decoded)
		want, _ := chain.HeaderAt(number)
		if decoded["hash"] != want.Hash.Hex() {
			t.Fatalf("block %s hash = %v, want %s", selector, decoded["hash"], want.Hash)
		}
	}
	got := rpc(t, client, server.URL(), request(2, "eth_getLogs", []any{map[string]any{"fromBlock": "0x1", "toBlock": "0x3", "address": []string{address.Hex()}, "topics": []any{[]string{topic.Hex()}}}}))
	var gotLogs []map[string]any
	decodeResult(t, got, &gotLogs)
	if len(gotLogs) != 1 || gotLogs[0]["transactionHash"] != logs[0].TxHash.Hex() || gotLogs[0]["logIndex"] != "0x0" || gotLogs[0]["removed"] != false || gotLogs[0]["blockTimestamp"] == nil {
		t.Fatalf("logs = %#v", gotLogs)
	}
	got = rpc(t, client, server.URL(), request(3, "eth_getTransactionByHash", []any{logs[0].TxHash.Hex()}))
	var tx map[string]any
	decodeResult(t, got, &tx)
	if tx["blockHash"] != block.Hash.Hex() {
		t.Fatalf("transaction = %#v", tx)
	}
	for _, at := range []any{map[string]any{"blockHash": block.Hash.Hex(), "requireCanonical": true}, "0x1"} {
		got = rpc(t, client, server.URL(), request(4, "eth_call", []any{map[string]any{"to": address.Hex(), "data": "0x07"}, at}))
		var result string
		decodeResult(t, got, &result)
		if result != "0x0701" {
			t.Fatalf("call = %s", result)
		}
	}
	got = rpc(t, client, server.URL(), request(5, "eth_chainId", []any{}))
	var id string
	decodeResult(t, got, &id)
	if id != "0x6f" {
		t.Fatalf("chain id = %s", id)
	}
}

func TestLogsPastHeadReturnAvailableLogsAndNullAnchor(t *testing.T) {
	chain := testkit.NewChain(t, 1)
	address := testAddress(1)
	_, want := chain.MineBlock(testkit.LogSpec{Address: address})
	server := New(t, chain.Client())
	client := newClient(t)
	got := rpc(t, client, server.URL(), request(1, "eth_getLogs", []any{map[string]any{"fromBlock": "0x1", "toBlock": "0x5", "address": address.Hex()}}))
	var logs []map[string]any
	decodeResult(t, got, &logs)
	if len(logs) != 1 || logs[0]["blockHash"] != want[0].BlockHash.Hex() {
		t.Fatalf("logs = %#v", logs)
	}
	anchor := rpc(t, client, server.URL(), request(2, "eth_getBlockByNumber", []any{"0x5", false}))
	if string(anchor.Result) != "null" || anchor.Error != nil {
		t.Fatalf("anchor = %+v", anchor)
	}
}

func TestScriptedLogsNotFoundIsError(t *testing.T) {
	chain := testkit.NewChain(t, 1)
	address := testAddress(1)
	chain.Mine(1)
	upstream := chain.Client()
	upstream.Fail(testkit.MethodLogs, core.E(core.KindNotFound, "script", errors.New("missing")), 1)
	got := rpc(t, newClient(t), New(t, upstream).URL(), request(1, "eth_getLogs", []any{map[string]any{"fromBlock": "0x0", "toBlock": "0x1", "address": address.Hex()}}))
	assertRPCError(t, got, -32000, "header not found")
}

func TestCallNotFoundWireForms(t *testing.T) {
	chain := testkit.NewChain(t, 1)
	address := testAddress(1)
	old := chain.Mine(1)[0]
	server := New(t, chain.Client())
	client := newClient(t)
	unknown := rpc(t, client, server.URL(), request(1, "eth_call", callParams(address, map[string]any{"blockHash": testHash(9).Hex()})))
	assertRPCError(t, unknown, -32000, "header for hash not found")
	past := rpc(t, client, server.URL(), request(2, "eth_call", callParams(address, "0x9")))
	assertRPCError(t, past, -32000, "header not found")
	_ = rpc(t, client, server.URL(), request(3, "eth_getBlockByNumber", []any{"0x1", false}))
	chain.Reorg(1, nil)
	reorganised := rpc(t, client, server.URL(), request(4, "eth_call", callParams(address, map[string]any{"blockHash": old.Hash.Hex()})))
	assertRPCError(t, reorganised, -32000, "not currently canonical")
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
	client := newClient(t)
	logResponse := rpc(t, client, server.URL(), request(1, "eth_getLogs", []any{map[string]any{"fromBlock": "0x1", "toBlock": "0x2", "address": address.Hex()}}))
	var logs []map[string]any
	decodeResult(t, logResponse, &logs)
	headerResponse := rpc(t, client, server.URL(), request(2, "eth_getBlockByNumber", []any{"0x1", false}))
	var header map[string]any
	decodeResult(t, headerResponse, &header)
	if len(logs) != 1 || logs[0]["blockHash"] != oldLogs[0].BlockHash.Hex() || header["hash"] == oldHeader.Hash.Hex() {
		t.Fatalf("reorg not visible: logs=%#v header=%#v", logs, header)
	}
}

func TestCallRevertUsesCodeThree(t *testing.T) {
	chain := testkit.NewChain(t, 1)
	address := testAddress(1)
	header := chain.Mine(1)[0]
	chain.HandleCall(address, func(context.Context, []byte, core.BlockRef) ([]byte, error) {
		return nil, fmt.Errorf("contract: %w", core.ErrCallReverted)
	})
	got := rpc(t, newClient(t), New(t, chain.Client()).URL(), request(1, "eth_call", callParams(address, map[string]any{"blockHash": header.Hash.Hex()})))
	assertRPCError(t, got, 3, "execution reverted")
	if got.Error.Data != "0x" {
		t.Fatalf("revert data = %#v", got.Error.Data)
	}
}

func TestRangeLimitsStateLimit(t *testing.T) {
	for _, scripted := range []bool{false, true} {
		t.Run(fmt.Sprint(scripted), func(t *testing.T) {
			chain := testkit.NewChain(t, 1)
			address := testAddress(1)
			chain.Mine(4)
			upstream := chain.Client()
			if scripted {
				upstream.Fail(testkit.MethodLogs, core.E(core.KindRangeTooLarge, "script", errors.New("wide")), 1)
			} else {
				upstream.MaxRange(2)
			}
			got := rpc(t, newClient(t), New(t, upstream).URL(), request(1, "eth_getLogs", []any{map[string]any{"fromBlock": "0x1", "toBlock": "0x4", "address": address.Hex()}}))
			if got.Error == nil || got.Error.Code != -32602 || !bytes.Contains([]byte(got.Error.Message), []byte("limited to a ")) {
				t.Fatalf("error = %+v", got.Error)
			}
		})
	}
}

func TestUpstreamErrorsHaveWireForms(t *testing.T) {
	t.Run("transient", func(t *testing.T) {
		upstream := chainWithHeaderFailure(t, core.E(core.KindTransient, "script", errors.New("down")))
		raw, _ := rawRPC(context.Background(), newClient(t), New(t, upstream).URL(), request(1, "eth_getBlockByNumber", []any{"0x1", false}))
		if raw.statusCode != 503 {
			t.Fatalf("status = %d", raw.statusCode)
		}
	})
	t.Run("rate", func(t *testing.T) {
		err := &core.Error{Kind: core.KindRateLimited, RetryAfter: 2 * time.Second, Err: errors.New("slow")}
		raw, _ := rawRPC(context.Background(), newClient(t), New(t, chainWithHeaderFailure(t, err)).URL(), request(1, "eth_getBlockByNumber", []any{"0x1", false}))
		if raw.statusCode != 429 || raw.header.Get("Retry-After") != "2" {
			t.Fatalf("response = %d, %q", raw.statusCode, raw.header.Get("Retry-After"))
		}
	})
	for _, test := range []struct {
		name    string
		kind    core.ErrorKind
		code    int
		message string
	}{{"unknown", core.KindUnknown, -32000, "unknown provider error"}, {"response", core.KindResponseTooLarge, -32005, "query returned"}, {"unsupported", core.KindUnsupported, -32601, "unsupported"}, {"invalid", core.KindInvalidRequest, -32602, "invalid"}} {
		t.Run(test.name, func(t *testing.T) {
			got := rpc(t, newClient(t), New(t, chainWithHeaderFailure(t, core.E(test.kind, "script", errors.New("x")))).URL(), request(1, "eth_getBlockByNumber", []any{"0x1", false}))
			if got.Error == nil || got.Error.Code != test.code || !bytes.Contains([]byte(got.Error.Message), []byte(test.message)) {
				t.Fatalf("error = %+v", got.Error)
			}
		})
	}
}

func TestInternalLookupsDoNotConsumeScriptsOrHooks(t *testing.T) {
	chain := testkit.NewChain(t, 1)
	address := testAddress(1)
	header, _ := chain.MineBlock(testkit.LogSpec{Address: address})
	chain.HandleCall(address, func(context.Context, []byte, core.BlockRef) ([]byte, error) { return []byte{1}, nil })
	upstream := chain.Client()
	upstream.Fail(testkit.MethodHeaderByNumber, core.E(core.KindTransient, "script", errors.New("reserved")), 1)
	server := New(t, upstream, WithBlockTimestamps())
	client := newClient(t)
	_ = rpc(t, client, server.URL(), request(1, "eth_getLogs", []any{map[string]any{"fromBlock": "0x1", "toBlock": "0x1", "address": address.Hex()}}))
	_ = rpc(t, client, server.URL(), request(2, "eth_call", callParams(address, "0x1")))
	calls := upstream.Calls()
	if len(calls) != 2 || calls[0].Method != testkit.MethodLogs || calls[1].Method != testkit.MethodCall {
		t.Fatalf("calls = %+v", calls)
	}
	raw, _ := rawRPC(context.Background(), client, server.URL(), request(3, "eth_getBlockByNumber", []any{quantity(header.Number), false}))
	if raw.statusCode != 503 {
		t.Fatalf("reserved failure status = %d", raw.statusCode)
	}
}

func TestJSONRPCFaultPrecedesUpstream(t *testing.T) {
	chain := testkit.NewChain(t, 1)
	chain.Mine(1)
	upstream := chain.Client()
	upstream.Fail(testkit.MethodHeaderByNumber, core.E(core.KindTransient, "script", errors.New("still queued")), 1)
	server := New(t, upstream, WithFault("eth_getBlockByNumber", JSONRPCError(-32011, "fault", "data"), 1))
	client := newClient(t)
	first := rpc(t, client, server.URL(), request(1, "eth_getBlockByNumber", []any{"0x1", false}))
	assertRPCError(t, first, -32011, "fault")
	if len(upstream.Calls()) != 0 {
		t.Fatalf("fault reached upstream: %+v", upstream.Calls())
	}
	raw, _ := rawRPC(context.Background(), client, server.URL(), request(2, "eth_getBlockByNumber", []any{"0x1", false}))
	if raw.statusCode != 503 {
		t.Fatalf("queued upstream failure status = %d", raw.statusCode)
	}
}

func TestBatchFaultAnswersWholeBatch(t *testing.T) {
	upstream := testkit.NewChain(t, 1).Client()
	server := New(t, upstream, WithFault(BatchMethod, JSONRPCError(-32600, "batch fault", nil), 1))
	got := rpc(t, newClient(t), server.URL(), []any{request(1, "eth_chainId", []any{}), request(2, "eth_chainId", []any{})})
	assertRPCError(t, got, -32600, "batch fault")
	if string(got.ID) != "null" || len(upstream.Calls()) != 0 {
		t.Fatalf("response/calls = %s/%+v", got.ID, upstream.Calls())
	}
}

func TestWireFaults(t *testing.T) {
	t.Run("http-body", func(t *testing.T) {
		body := `{"jsonrpc":"2.0","id":1,"error":{"code":-32011,"message":"busy"}}`
		server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", HTTPStatus(429, "4", body), 1))
		raw, gotBody := rawRPC(context.Background(), newClient(t), server.URL(), request(1, "eth_chainId", []any{}))
		if raw.statusCode != 429 || raw.header.Get("Retry-After") != "4" || string(gotBody) != body {
			t.Fatalf("response = %d %q %q", raw.statusCode, raw.header.Get("Retry-After"), gotBody)
		}
	})
	t.Run("invalid", func(t *testing.T) {
		server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", InvalidJSON("not json"), 1))
		_, body := rawRPC(context.Background(), newClient(t), server.URL(), request(1, "eth_chainId", []any{}))
		if json.Valid(body) {
			t.Fatalf("body = %q", body)
		}
	})
	t.Run("oversized", func(t *testing.T) {
		server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", OversizedBody(65536), 1))
		_, body := rawRPC(context.Background(), newClient(t), server.URL(), request(1, "eth_chainId", []any{}))
		if len(body) < 65536 {
			t.Fatalf("body length = %d", len(body))
		}
	})
	t.Run("disconnect", func(t *testing.T) {
		server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", Disconnect(), 1))
		_, _, err := doRaw(context.Background(), newClient(t), server.URL(), request(1, "eth_chainId", []any{}))
		if err == nil {
			t.Fatal("disconnect returned a response")
		}
	})
}

func TestTruncatedBodyDeclaresFullAnswerAndAborts(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", TruncatedBody(9), 1))
	raw, body, err := doRaw(context.Background(), newClient(t), server.URL(), request(77, "eth_chainId", []any{}))
	if !errors.Is(err, io.ErrUnexpectedEOF) || len(body) != 9 || raw.contentLength <= int64(len(body)) {
		t.Fatalf("error/lengths = %v/%d/%d", err, len(body), raw.contentLength)
	}
}

func TestHeldResponseEndsWhenClientLeaves(t *testing.T) {
	hold := NewHold()
	server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", HeldResponse(hold), 1))
	client := newClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, _, err := doRaw(ctx, client, server.URL(), request(1, "eth_chainId", []any{})); done <- err }()
	if err := hold.Await(context.Background()); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("request error = %v", err)
	}
	if len(testkitCalls(server.upstream)) != 0 {
		t.Fatal("held canceled request reached upstream")
	}
}

func TestHeldResponseCanBeReleased(t *testing.T) {
	hold := NewHold()
	server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", HeldResponse(hold), 1))
	client := newClient(t)
	done := make(chan error, 1)
	go func() {
		_, _, err := doRaw(context.Background(), client, server.URL(), request(1, "eth_chainId", []any{}))
		done <- err
	}()
	if err := hold.Await(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(server.upstream.Calls()) != 0 {
		t.Fatal("held response reached upstream before release")
	}
	hold.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(server.upstream.Calls()) != 1 {
		t.Fatalf("calls after release = %+v", server.upstream.Calls())
	}
}

func TestFaultOnlyFiresForItsMethod(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_getBlockByNumber", JSONRPCError(-32099, "block only", nil), 1))
	client := newClient(t)
	chainID := rpc(t, client, server.URL(), request(1, "eth_chainId", []any{}))
	if chainID.Error != nil {
		t.Fatalf("chain id = %+v", chainID)
	}
	block := rpc(t, client, server.URL(), request(2, "eth_getBlockByNumber", []any{"0x0", false}))
	assertRPCError(t, block, -32099, "block only")
}

func TestRuntimeFaultsAndClear(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client())
	client := newClient(t)
	server.FaultUntilCleared("eth_chainId", JSONRPCError(-32001, "persistent", nil))
	for range 2 {
		assertRPCError(t, rpc(t, client, server.URL(), request(1, "eth_chainId", []any{})), -32001, "persistent")
	}
	server.ClearFaults()
	if got := rpc(t, client, server.URL(), request(2, "eth_chainId", []any{})); got.Error != nil {
		t.Fatalf("after clear = %+v", got)
	}
	server.RefuseBatchesUntilCleared(BatchHTTP400)
	raw, body := rawRPC(context.Background(), client, server.URL(), []any{request(1, "eth_chainId", []any{})})
	if raw.statusCode != 400 || !json.Valid(body) {
		t.Fatalf("batch refusal = %d %q", raw.statusCode, body)
	}
	server.ClearBatchRefusals()
	if got := rpcBatch(t, client, server.URL(), []any{request(1, "eth_chainId", []any{})}); len(got) != 1 {
		t.Fatalf("batch = %+v", got)
	}
}

func TestFaultValidationRejectsInvalidScripts(t *testing.T) {
	tests := []struct {
		name   string
		method string
		fault  Fault
		times  int
	}{
		{"count", "eth_chainId", JSONRPCError(-32000, "x", nil), 0},
		{"method", "unknown_method", JSONRPCError(-32000, "x", nil), 1},
		{"nil-hold", "eth_chainId", HeldResponse(nil), 1},
		{"zero-status", "eth_chainId", HTTPStatus(0, ""), 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := validateFault(test.method, test.fault, test.times); err == nil {
				t.Fatal("invalid fault passed validation")
			}
		})
	}
	if err := validateBatchRefusal(BatchHTTP400, 0); err == nil {
		t.Fatal("zero-count batch refusal passed validation")
	}
}

func TestProviderRejectsUnrepresentableKinds(t *testing.T) {
	for _, kind := range []core.ErrorKind{core.KindInconsistent, core.KindFatal, core.KindCanceled} {
		if providerCanRepresent(kind) {
			t.Fatalf("kind %s was marked representable", kind)
		}
	}
}

func TestStopAndStartSameAddress(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client())
	client := newClient(t)
	endpoint := server.URL()
	if got := rpc(t, client, endpoint, request(1, "eth_chainId", []any{})); got.Error != nil {
		t.Fatalf("before stop = %+v", got)
	}
	server.Stop()
	server.Start()
	if server.URL() != endpoint {
		t.Fatalf("URL changed: %s to %s", endpoint, server.URL())
	}
	if got := rpc(t, client, endpoint, request(2, "eth_chainId", []any{})); got.Error != nil {
		t.Fatalf("after start = %+v", got)
	}
}

func TestStopWaitsForHeldHandler(t *testing.T) {
	hold := NewHold()
	server := New(t, testkit.NewChain(t, 1).Client(), WithFault("eth_chainId", HeldResponse(hold), 1))
	client := newClient(t)
	requestDone := make(chan error, 1)
	go func() {
		_, _, err := doRaw(context.Background(), client, server.URL(), request(1, "eth_chainId", []any{}))
		requestDone <- err
	}()
	if err := hold.Await(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopDone := make(chan struct{})
	go func() { server.Stop(); close(stopDone) }()
	if err := <-requestDone; err == nil {
		t.Fatal("stopped held request returned no transport error")
	}
	<-stopDone
}

func TestRefusesBatches(t *testing.T) {
	for _, style := range []BatchRefusal{BatchErrorObject, BatchHTTP400, BatchInvalidRequest} {
		t.Run(fmt.Sprint(style), func(t *testing.T) {
			server := New(t, testkit.NewChain(t, 1).Client(), WithBatchRefusal(style, 1))
			raw, body := rawRPC(context.Background(), newClient(t), server.URL(), []any{request(1, "eth_chainId", []any{})})
			if !json.Valid(body) {
				t.Fatalf("body = %q", body)
			}
			var got response
			if err := json.Unmarshal(body, &got); err != nil || string(got.ID) != "null" {
				t.Fatalf("response = %q", body)
			}
			if style == BatchHTTP400 && raw.statusCode != 400 {
				t.Fatalf("status = %d", raw.statusCode)
			}
		})
	}
}

func TestRejectsUnsupportedRequestShapes(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client())
	client := newClient(t)
	missingAddress := rpc(t, client, server.URL(), request(1, "eth_getLogs", []any{map[string]any{"fromBlock": "0x0", "toBlock": "0x0"}}))
	assertRPCError(t, missingAddress, -32602, "address")
	leadingZero := rpc(t, client, server.URL(), request(2, "eth_getBlockByNumber", []any{"0x01", false}))
	assertRPCError(t, leadingZero, -32602, "invalid")
	_, body := rawRPC(context.Background(), client, server.URL(), []byte("not-json"))
	var got response
	if err := json.Unmarshal(body, &got); err != nil || string(got.ID) != "null" {
		t.Fatalf("whole-request error = %q", body)
	}
}

func TestUnknownTransactionIsNull(t *testing.T) {
	got := rpc(t, newClient(t), New(t, testkit.NewChain(t, 1).Client()).URL(), request(1, "eth_getTransactionByHash", []any{testHash(7).Hex()}))
	if got.Error != nil || string(got.Result) != "null" {
		t.Fatalf("response = %+v", got)
	}
}

func TestServesAnotherChainID(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client(), WithChainID(999))
	got := rpc(t, newClient(t), server.URL(), request(1, "eth_chainId", []any{}))
	var id string
	decodeResult(t, got, &id)
	if id != "0x3e7" {
		t.Fatalf("chain id = %s", id)
	}
}

func TestRefusesBlockHashParameter(t *testing.T) {
	chain := testkit.NewChain(t, 1)
	header := chain.Mine(1)[0]
	server := New(t, chain.Client(), WithEIP1898Refusal(1))
	got := rpc(t, newClient(t), server.URL(), request(1, "eth_call", callParams(testAddress(1), map[string]any{"blockHash": header.Hash.Hex()})))
	assertRPCError(t, got, -32602, "cannot unmarshal")
}

func TestBatchKeepsOrderAndIDs(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client())
	got := rpcBatch(t, newClient(t), server.URL(), []any{request("a", "eth_chainId", []any{}), request(9, "eth_chainId", []any{})})
	if len(got) != 2 || string(got[0].ID) != `"a"` || string(got[1].ID) != "9" {
		t.Fatalf("responses = %+v", got)
	}
}

func TestBatchMutations(t *testing.T) {
	for _, mutation := range []BatchMutation{BatchOmitResponse, BatchReverseResponses, BatchOmitID} {
		t.Run(fmt.Sprint(mutation), func(t *testing.T) {
			server := New(t, testkit.NewChain(t, 1).Client(), WithBatchMutation(mutation, 1))
			got := rpcBatch(t, newClient(t), server.URL(), []any{request(1, "eth_chainId", []any{}), request(2, "eth_chainId", []any{})})
			switch mutation {
			case BatchOmitResponse:
				if len(got) != 1 {
					t.Fatalf("length = %d", len(got))
				}
			case BatchReverseResponses:
				if string(got[0].ID) != "2" {
					t.Fatalf("first = %s", got[0].ID)
				}
			case BatchOmitID:
				if len(got[0].ID) != 0 {
					t.Fatalf("id = %s", got[0].ID)
				}
			}
		})
	}
}

func TestRecordsRequests(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client())
	client := newClient(t)
	endpoint := server.URL() + "/rpc/key"
	_ = rpc(t, client, endpoint, request(1, "eth_chainId", []any{}))
	requests := server.Requests()
	if len(requests) != 1 || requests[0].HTTPMethod != http.MethodPost || requests[0].Path != "/rpc/key" {
		t.Fatalf("requests = %+v", requests)
	}
	server.Reset()
	if len(server.Requests()) != 0 {
		t.Fatal("Reset did not clear requests")
	}
}

func TestConcurrentRequests(t *testing.T) {
	server := New(t, testkit.NewChain(t, 1).Client())
	client := newClient(t)
	const count = 40
	errs := make(chan error, count)
	var wg sync.WaitGroup
	for i := range count {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_, _, err := doRaw(context.Background(), client, server.URL(), request(id, "eth_chainId", []any{}))
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("request: %v", err)
		}
	}
	if len(server.Requests()) != count {
		t.Fatalf("requests = %d", len(server.Requests()))
	}
}

type response struct {
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *rpcError       `json:"error"`
}
type rawResponse struct {
	statusCode    int
	header        http.Header
	contentLength int64
}

func request(id any, method string, params any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}
}
func callParams(address core.Address, at any) []any {
	return []any{map[string]any{"to": address.Hex(), "data": "0x"}, at}
}

func newClient(t testing.TB) *http.Client {
	t.Helper()
	transport := &http.Transport{DisableKeepAlives: true}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport}
}

func rpc(t testing.TB, client *http.Client, endpoint string, value any) response {
	t.Helper()
	_, body := rawRPC(context.Background(), client, endpoint, value)
	var got response
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode response %q: %v", body, err)
	}
	return got
}
func rpcBatch(t testing.TB, client *http.Client, endpoint string, value any) []response {
	t.Helper()
	_, body := rawRPC(context.Background(), client, endpoint, value)
	var got []response
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode batch %q: %v", body, err)
	}
	return got
}

func rawRPC(ctx context.Context, client *http.Client, endpoint string, value any) (rawResponse, []byte) {
	raw, body, err := doRaw(ctx, client, endpoint, value)
	if err != nil {
		panic(fmt.Sprintf("rawRPC: %v", err))
	}
	return raw, body
}

func doRaw(ctx context.Context, client *http.Client, endpoint string, value any) (rawResponse, []byte, error) {
	var body []byte
	var err error
	if raw, ok := value.([]byte); ok {
		body = raw
	} else {
		body, err = json.Marshal(value)
		if err != nil {
			return rawResponse{}, nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return rawResponse{}, nil, err
	}
	r, err := client.Do(req) // #nosec G107 -- endpoint is a loopback URL created by the test server.
	if err != nil {
		return rawResponse{}, nil, err
	}
	result, readErr := io.ReadAll(r.Body)
	closeErr := r.Body.Close()
	if readErr == nil {
		readErr = closeErr
	}
	return rawResponse{statusCode: r.StatusCode, header: r.Header.Clone(), contentLength: r.ContentLength}, result, readErr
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
func assertRPCError(t testing.TB, got response, code int, message string) {
	t.Helper()
	if got.Error == nil || got.Error.Code != code || !bytes.Contains([]byte(got.Error.Message), []byte(message)) {
		t.Fatalf("error = %+v, want code %d containing %q", got.Error, code, message)
	}
}
func chainWithHeaderFailure(t testing.TB, err error) *testkit.Upstream {
	t.Helper()
	chain := testkit.NewChain(t, 1)
	chain.Mine(1)
	upstream := chain.Client()
	upstream.Fail(testkit.MethodHeaderByNumber, err, 1)
	return upstream
}
func testkitCalls(upstream *testkit.Upstream) []testkit.Call { return upstream.Calls() }
func testHash(last byte) core.Hash                           { var value core.Hash; value[len(value)-1] = last; return value }
func testAddress(last byte) core.Address {
	var value core.Address
	value[len(value)-1] = last
	return value
}
