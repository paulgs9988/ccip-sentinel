package sim

import (
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestDeployOrAttachRejectsForeignRuntimeAtNonRouterAddress(t *testing.T) {
	t.Parallel()
	d := expectedDeployment(LocalASelector, LocalBSelector)
	server := attachmentServer(t, func(method string, params json.RawMessage) any {
		switch method {
		case "eth_getCode":
			var values []string
			if err := json.Unmarshal(params, &values); err != nil {
				t.Fatalf("decode getCode params: %v", err)
			}
			if values[0] == d.Receiver.Hex() {
				return "0x6002"
			}
			return "0x6001"
		case "eth_call":
			return "0x6001"
		default:
			return nil
		}
	})
	client := newAttachmentClient(t, server.URL)
	_, err := client.DeployOrAttach(t.Context(), LocalASelector, LocalBSelector)
	if err == nil || !strings.Contains(err.Error(), d.Receiver.Hex()) {
		t.Fatalf("DeployOrAttach error = %v, want Receiver address", err)
	}
}

func TestDeployOrAttachRejectsRightTypeWithWrongConfiguration(t *testing.T) {
	t.Parallel()
	d := expectedDeployment(LocalASelector, LocalBSelector)
	versions := map[string]string{
		d.Router.Hex():      "Router 1.2.0",
		d.RampRMN.Hex():     "RMN 2.0.0",
		d.RouterRMN.Hex():   "RMN 2.0.0",
		d.FeeQuoter20.Hex(): "FeeQuoter 2.0.0",
		d.FeeQuoter16.Hex(): "FeeQuoter 1.6.0",
		d.OnRamp20.Hex():    "OnRamp 2.0.0",
		d.OffRamp20.Hex():   "OffRamp 2.0.0",
		d.OnRamp16.Hex():    "OnRamp 1.6.0",
		d.OffRamp16.Hex():   "OffRamp 1.6.0",
	}
	server := attachmentServer(t, func(method string, params json.RawMessage) any {
		switch method {
		case "eth_getCode":
			return "0x6001"
		case "eth_call":
			var paramsValues []json.RawMessage
			if err := json.Unmarshal(params, &paramsValues); err != nil {
				t.Fatalf("decode eth_call params: %v", err)
			}
			var call struct {
				To   string `json:"to"`
				Data string `json:"data"`
			}
			if err := json.Unmarshal(paramsValues[0], &call); err != nil {
				t.Fatalf("decode eth_call transaction: %v", err)
			}
			if call.To == "" {
				return "0x6001"
			}
			data, err := decodeHex(call.Data)
			if err != nil {
				t.Fatalf("decode call data: %v", err)
			}
			if len(data) >= 4 && string(data[:4]) == string(ccip.TypeAndVersionCall()) {
				return encodeHex(encodeTuple([]abiValue{dynamicString(versions[call.To])}))
			}
			if call.To == d.Router.Hex() && len(data) >= 4 && string(data[:4]) == string(ccip.GetOnRampCall(d.RemoteSelector)[:4]) {
				return encodeHex(wordAddress(d.OffRamp20).data)
			}
			return "0x"
		default:
			return nil
		}
	})
	client := newAttachmentClient(t, server.URL)
	_, err := client.DeployOrAttach(t.Context(), LocalASelector, LocalBSelector)
	if err == nil || !strings.Contains(err.Error(), d.Router.Hex()) || !strings.Contains(err.Error(), "OnRamp") {
		t.Fatalf("DeployOrAttach error = %v, want Router configuration mismatch", err)
	}
}

func attachmentServer(t *testing.T, result func(string, json.RawMessage) any) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ID     uint64          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			return
		}
		var value any
		switch request.Method {
		case "eth_chainId":
			value = "0x7a69"
		case "anvil_nodeInfo":
			value = map[string]any{"currentBlockNumber": "0x0"}
		case "eth_accounts":
			value = []string{"0x0000000000000000000000000000000000000001"}
		default:
			value = result(request.Method, request.Params)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": value})
	}))
	t.Cleanup(server.Close)
	return server
}

func newAttachmentClient(t *testing.T, url string) *Client {
	t.Helper()
	// #nosec G404 -- deterministic test input.
	client, err := NewClient(url, []uint64{31337}, core.SystemClock{}, rand.New(rand.NewPCG(1, 2)))
	if err != nil {
		t.Fatal(err)
	}
	return client
}
