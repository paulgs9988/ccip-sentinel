package sim_test

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/sim"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestGuardRefusesUnknownChainBeforeTransaction(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var methods []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ID     uint64 `json:"id"`
			Method string `json:"method"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			return
		}
		mu.Lock()
		methods = append(methods, request.Method)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": "0x1"})
	}))
	t.Cleanup(server.Close)

	// #nosec G404 -- this test requires a deterministic source.
	client, err := sim.NewClient(server.URL, []uint64{31337}, core.SystemClock{}, rand.New(rand.NewPCG(1, 2)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Deploy(context.Background(), sim.LocalASelector, sim.LocalBSelector); err == nil {
		t.Fatal("Deploy succeeded on a guarded chain")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(methods) != 1 || methods[0] != "eth_chainId" {
		t.Fatalf("methods = %v, want only eth_chainId", methods)
	}
}

func TestRPCRejectsNonOKHTTPStatus(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"number":"0x1","hash":"0x0000000000000000000000000000000000000000000000000000000000000001"}}`))
	}))
	t.Cleanup(server.Close)
	// #nosec G404 -- this test requires a deterministic source.
	client, err := sim.NewClient(server.URL, []uint64{31337}, core.SystemClock{}, rand.New(rand.NewPCG(7, 8)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Block(t.Context(), "latest"); err == nil || !strings.Contains(err.Error(), "HTTP 503") {
		t.Fatalf("Block error = %v, want HTTP status rejection", err)
	}
}

func TestRPCRejectsMismatchedResponseID(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ID uint64 `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      request.ID + 1,
			"result": map[string]any{
				"number": "0x1",
				"hash":   "0x0000000000000000000000000000000000000000000000000000000000000001",
			},
		})
	}))
	t.Cleanup(server.Close)
	// #nosec G404 -- this test requires a deterministic source.
	client, err := sim.NewClient(server.URL, []uint64{31337}, core.SystemClock{}, rand.New(rand.NewPCG(9, 10)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Block(t.Context(), "latest"); err == nil || !strings.Contains(err.Error(), "response id") {
		t.Fatalf("Block error = %v, want response id rejection", err)
	}
}

func TestReceiptWaitHasInjectedClockBoundAndDoesNotReplayPendingCall(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	callReplays := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ID     uint64 `json:"id"`
			Method string `json:"method"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			return
		}
		var result any
		switch request.Method {
		case "eth_chainId":
			result = "0x7a69"
		case "eth_accounts":
			result = []string{"0x0000000000000000000000000000000000000001"}
		case "eth_sendTransaction":
			result = "0x0000000000000000000000000000000000000000000000000000000000000001"
		case "eth_getTransactionReceipt":
			result = nil
		case "eth_call":
			mu.Lock()
			callReplays++
			mu.Unlock()
			result = "0x"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result})
	}))
	t.Cleanup(server.Close)
	clock := testkit.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	// #nosec G404 -- this test requires a deterministic source.
	client, err := sim.NewClient(server.URL, []uint64{31337}, clock, rand.New(rand.NewPCG(5, 6)))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := client.Send20(t.Context(), sim.DeterministicDeployment(sim.LocalASelector, sim.LocalBSelector), sim.SendOptions{})
		done <- err
	}()
	if err := clock.AwaitWaiters(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(30 * time.Second)
	if err := <-done; err == nil || !strings.Contains(err.Error(), "exceeded 30s") {
		t.Fatalf("receipt wait error = %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if callReplays != 0 {
		t.Fatalf("pending receipt caused %d eth_call replays", callReplays)
	}
}

func TestGuardRechecksChainBeforeEveryNodeWrite(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	chainCalls := 0
	writes := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ID     uint64 `json:"id"`
			Method string `json:"method"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		result := any(nil)
		switch request.Method {
		case "eth_chainId":
			chainCalls++
			if chainCalls == 1 {
				result = "0x7a69"
			} else {
				result = "0x1"
			}
		case "eth_accounts":
			result = []string{"0x0000000000000000000000000000000000000001"}
		case "anvil_mine":
			writes++
			result = true
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result})
	}))
	t.Cleanup(server.Close)
	// #nosec G404 -- this test requires a deterministic source.
	client, err := sim.NewClient(server.URL, []uint64{31337}, core.SystemClock{}, rand.New(rand.NewPCG(3, 4)))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.MineBlocks(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if err := client.MineBlocks(t.Context(), 1); err == nil {
		t.Fatal("second write was accepted after chain id changed")
	}
	mu.Lock()
	defer mu.Unlock()
	if writes != 1 {
		t.Fatalf("writes = %d, want 1", writes)
	}
}
