//go:build e2e

package sim_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	localsim "github.com/paulgs9988/ccip-sentinel/internal/sim"
)

type observedTrafficTransaction struct {
	order           uint64
	destination     core.ChainSelector
	source          core.ChainSelector
	sourceFinalized core.BlockRef
}

type curseGateSnapshot struct {
	transactionHash core.Hash
	chain           core.ChainSelector
	kind            string
	lane            bool
	otherLane       bool
	rampGlobal      bool
	routerGlobal    bool
}

type trafficRPCRecorder struct {
	mu           sync.Mutex
	nextOrder    uint64
	transactions map[core.Hash]observedTrafficTransaction
	curseGates   map[core.Hash]curseGateSnapshot
	pendingCurse map[core.Hash]string
}

func newTrafficRPCRecorder() *trafficRPCRecorder {
	return &trafficRPCRecorder{
		transactions: make(map[core.Hash]observedTrafficTransaction),
		curseGates:   make(map[core.Hash]curseGateSnapshot),
		pendingCurse: make(map[core.Hash]string),
	}
}

func (r *trafficRPCRecorder) markPendingCurse(hash core.Hash, kind string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pendingCurse[hash] = kind
}

func (r *trafficRPCRecorder) pendingCurseKind(hash core.Hash) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kind, ok := r.pendingCurse[hash]
	return kind, ok
}

func (r *trafficRPCRecorder) reserveOrder() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextOrder++
	return r.nextOrder
}

func (r *trafficRPCRecorder) recordTransaction(hash core.Hash, transaction observedTrafficTransaction) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.transactions[hash] = transaction
}

func (r *trafficRPCRecorder) recordCurseGates(snapshot curseGateSnapshot) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.curseGates[snapshot.transactionHash] = snapshot
	delete(r.pendingCurse, snapshot.transactionHash)
}

func (r *trafficRPCRecorder) transaction(hash core.Hash) (observedTrafficTransaction, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	transaction, ok := r.transactions[hash]
	return transaction, ok
}

func (r *trafficRPCRecorder) curseSnapshot(hash core.Hash) (curseGateSnapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	snapshot, ok := r.curseGates[hash]
	return snapshot, ok
}

func startTrafficProxy(t *testing.T, recorder *trafficRPCRecorder, destination, source *testNode, deployment localsim.Deployment) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(io.LimitReader(request.Body, 32<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var rpcRequest struct {
			Method string            `json:"method"`
			Params []json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(body, &rpcRequest); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var transaction struct {
			To   string `json:"to"`
			Data string `json:"data"`
		}
		var observed *observedTrafficTransaction
		if rpcRequest.Method == "eth_sendTransaction" && len(rpcRequest.Params) == 1 {
			if err := json.Unmarshal(rpcRequest.Params[0], &transaction); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			finalized, err := source.client.Block(request.Context(), "finalized")
			if err != nil {
				http.Error(w, fmt.Sprintf("read source finality: %v", err), http.StatusBadGateway)
				return
			}
			observed = &observedTrafficTransaction{
				order:           recorder.reserveOrder(),
				destination:     deployment.ChainSelector,
				source:          deployment.RemoteSelector,
				sourceFinalized: finalized,
			}
		}

		forwarded, err := http.NewRequestWithContext(request.Context(), http.MethodPost, destination.url, bytes.NewReader(body))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		forwarded.Header = request.Header.Clone()
		response, err := http.DefaultClient.Do(forwarded)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer func() { _ = response.Body.Close() }()
		responseBody, err := io.ReadAll(io.LimitReader(response.Body, 32<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		if observed != nil && response.StatusCode == http.StatusOK {
			var rpcResponse struct {
				Result string `json:"result"`
			}
			if json.Unmarshal(responseBody, &rpcResponse) == nil && rpcResponse.Result != "" {
				hash, parseErr := core.ParseHash(rpcResponse.Result)
				if parseErr == nil {
					recorder.recordTransaction(hash, *observed)
					kind := curseCallKind(transaction.To, transaction.Data, deployment.RampRMN)
					if kind != "" {
						recorder.markPendingCurse(hash, kind)
					}
				}
			}
		}
		if rpcRequest.Method == "eth_getTransactionReceipt" && len(rpcRequest.Params) == 1 && response.StatusCode == http.StatusOK {
			var encodedHash string
			var rpcResponse struct {
				Result json.RawMessage `json:"result"`
			}
			if json.Unmarshal(rpcRequest.Params[0], &encodedHash) == nil && json.Unmarshal(responseBody, &rpcResponse) == nil && string(rpcResponse.Result) != "null" {
				hash, parseErr := core.ParseHash(encodedHash)
				kind, pending := recorder.pendingCurseKind(hash)
				if parseErr == nil && pending {
					snapshot, snapshotErr := readCurseGateSnapshot(request.Context(), destination.client, deployment)
					if snapshotErr != nil {
						http.Error(w, fmt.Sprintf("read curse gates: %v", snapshotErr), http.StatusBadGateway)
						return
					}
					snapshot.transactionHash = hash
					snapshot.chain = deployment.ChainSelector
					snapshot.kind = kind
					recorder.recordCurseGates(snapshot)
				}
			}
		}
		for name, values := range response.Header {
			for _, value := range values {
				w.Header().Add(name, value)
			}
		}
		w.WriteHeader(response.StatusCode)
		_, _ = w.Write(responseBody)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func curseCallKind(target, data string, rampRMN core.Address) string {
	address, err := core.ParseAddress(target)
	if err != nil || address != rampRMN || len(data) < 10 {
		return ""
	}
	switch data[:10] {
	case callSelector("curse(bytes16)"):
		return "curse"
	case callSelector("liftCurse(bytes16)"):
		return "lift"
	default:
		return ""
	}
}

func callSelector(signature string) string {
	hash := topicHash(signature)
	return "0x" + hex.EncodeToString(hash[:4])
}

func readCurseGateSnapshot(ctx context.Context, client *localsim.Client, deployment localsim.Deployment) (curseGateSnapshot, error) {
	lane, err := readCurseGate(ctx, client, deployment.RampRMN, ccip.IsCursedSubjectCall(deployment.RemoteSelector))
	if err != nil {
		return curseGateSnapshot{}, err
	}
	otherLane, err := readCurseGate(ctx, client, deployment.RampRMN, ccip.IsCursedSubjectCall(deployment.ChainSelector))
	if err != nil {
		return curseGateSnapshot{}, err
	}
	rampGlobal, err := readCurseGate(ctx, client, deployment.RampRMN, ccip.IsCursedGlobalCall())
	if err != nil {
		return curseGateSnapshot{}, err
	}
	routerGlobal, err := readCurseGate(ctx, client, deployment.RouterRMN, ccip.IsCursedGlobalCall())
	if err != nil {
		return curseGateSnapshot{}, err
	}
	return curseGateSnapshot{lane: lane, otherLane: otherLane, rampGlobal: rampGlobal, routerGlobal: routerGlobal}, nil
}

func readCurseGate(ctx context.Context, client *localsim.Client, address core.Address, data []byte) (bool, error) {
	raw, err := client.Call(ctx, address, data, "latest")
	if err != nil {
		return false, err
	}
	return ccip.DecodeIsCursedReturn(raw)
}
