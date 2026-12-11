package rpc

import (
	"encoding/json"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func FuzzDecodeHeadersAndLogs(f *testing.F) {
	f.Add([]byte(`{"number":"0x1","hash":"0x0101010101010101010101010101010101010101010101010101010101010101","parentHash":"0x0202020202020202020202020202020202020202020202020202020202020202","timestamp":"0x3"}`), false)
	f.Add([]byte(`[{"blockNumber":"0x1","blockHash":"0x0101010101010101010101010101010101010101010101010101010101010101","transactionHash":"0x0202020202020202020202020202020202020202020202020202020202020202","transactionIndex":"0x0","logIndex":"0x0","address":"0x0303030303030303030303030303030303030303","topics":[],"data":"0x","removed":false}]`), true)
	f.Add([]byte(`null`), false)
	f.Fuzz(func(t *testing.T, data []byte, logs bool) {
		raw := json.RawMessage(data)
		if logs {
			_, _ = decodeLogs(raw, core.ChainID(1))
		} else {
			_, _ = decodeHeader(raw)
		}
	})
}
