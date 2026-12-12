package sim

import "testing"

func TestConvertLogKeepsNodeChainID(t *testing.T) {
	t.Parallel()
	const chainID = 31337
	converted, err := convertLog(chainID, rpcLog{
		Address:          "0x0000000000000000000000000000000000000001",
		Data:             "0x",
		BlockNumber:      "0x1",
		BlockHash:        "0x0000000000000000000000000000000000000000000000000000000000000002",
		TransactionHash:  "0x0000000000000000000000000000000000000000000000000000000000000003",
		TransactionIndex: "0x0",
		LogIndex:         "0x0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if uint64(converted.ChainID) != chainID {
		t.Fatalf("converted log chain id = %d, want %d", converted.ChainID, chainID)
	}
}
