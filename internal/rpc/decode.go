package rpc

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type wireHeader struct {
	Number     string `json:"number"`
	Hash       string `json:"hash"`
	ParentHash string `json:"parentHash"`
	Timestamp  string `json:"timestamp"`
}

func decodeHeader(raw json.RawMessage) (core.Header, error) {
	var value *wireHeader
	if err := json.Unmarshal(raw, &value); err != nil {
		return core.Header{}, fmt.Errorf("invalid header object")
	}
	if value == nil {
		return core.Header{}, errNullResult
	}
	number, err := decodeQuantity(value.Number, 64)
	if err != nil {
		return core.Header{}, fmt.Errorf("invalid header number")
	}
	hash, err := core.ParseHash(value.Hash)
	if err != nil || hash.IsZero() {
		return core.Header{}, fmt.Errorf("invalid header hash")
	}
	parent, err := core.ParseHash(value.ParentHash)
	if err != nil {
		return core.Header{}, fmt.Errorf("invalid header parent hash")
	}
	timestamp, err := decodeQuantity(value.Timestamp, 64)
	if err != nil || timestamp > math.MaxInt64 {
		return core.Header{}, fmt.Errorf("invalid header timestamp")
	}
	return core.Header{Number: number, Hash: hash, ParentHash: parent, Time: time.Unix(int64(timestamp), 0).UTC()}, nil
}

type wireLog struct {
	BlockNumber      string   `json:"blockNumber"`
	BlockHash        *string  `json:"blockHash"`
	TransactionHash  string   `json:"transactionHash"`
	TransactionIndex string   `json:"transactionIndex"`
	LogIndex         string   `json:"logIndex"`
	Address          string   `json:"address"`
	Topics           []string `json:"topics"`
	Data             string   `json:"data"`
	Removed          bool     `json:"removed"`
}

func decodeLogs(raw json.RawMessage, chain core.ChainID) ([]core.Log, error) {
	var values []wireLog
	if err := json.Unmarshal(raw, &values); err != nil || values == nil {
		return nil, fmt.Errorf("invalid logs result")
	}
	logs := make([]core.Log, len(values))
	for i := range values {
		value := &values[i]
		if value.Removed {
			return nil, fmt.Errorf("removed log")
		}
		if value.BlockHash == nil || *value.BlockHash == "" {
			return nil, fmt.Errorf("pending log")
		}
		blockNumber, err := decodeQuantity(value.BlockNumber, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid log block number")
		}
		blockHash, err := core.ParseHash(*value.BlockHash)
		if err != nil {
			return nil, fmt.Errorf("invalid log block hash")
		}
		txHash, err := core.ParseHash(value.TransactionHash)
		if err != nil {
			return nil, fmt.Errorf("invalid log transaction hash")
		}
		txIndex, err := decodeQuantity(value.TransactionIndex, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid log transaction index")
		}
		logIndex, err := decodeQuantity(value.LogIndex, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid log index")
		}
		address, err := core.ParseAddress(value.Address)
		if err != nil {
			return nil, fmt.Errorf("invalid log address")
		}
		topics := make([]core.Hash, len(value.Topics))
		for j := range value.Topics {
			topics[j], err = core.ParseHash(value.Topics[j])
			if err != nil {
				return nil, fmt.Errorf("invalid log topic")
			}
		}
		data, err := decodeBytes(value.Data)
		if err != nil {
			return nil, fmt.Errorf("invalid log data")
		}
		logs[i] = core.Log{ChainID: chain, BlockNumber: blockNumber, BlockHash: blockHash, TxHash: txHash,
			TxIndex:  uint32(txIndex),  // #nosec G115 -- decodeQuantity enforced the 32-bit bound.
			LogIndex: uint32(logIndex), // #nosec G115 -- decodeQuantity enforced the 32-bit bound.
			Address:  address, Topics: topics, Data: data}
	}
	return logs, nil
}

type wireTransaction struct {
	Hash             string  `json:"hash"`
	BlockNumber      *string `json:"blockNumber"`
	BlockHash        *string `json:"blockHash"`
	TransactionIndex *string `json:"transactionIndex"`
	From             string  `json:"from"`
	To               *string `json:"to"`
	Input            string  `json:"input"`
}

func decodeTransaction(raw json.RawMessage, chain core.ChainID) (core.Transaction, error) {
	var value *wireTransaction
	if err := json.Unmarshal(raw, &value); err != nil {
		return core.Transaction{}, fmt.Errorf("invalid transaction object")
	}
	if value == nil || value.BlockHash == nil {
		return core.Transaction{}, errNullResult
	}
	if value.BlockNumber == nil || value.TransactionIndex == nil {
		return core.Transaction{}, fmt.Errorf("incomplete transaction object")
	}
	hash, err := core.ParseHash(value.Hash)
	if err != nil {
		return core.Transaction{}, fmt.Errorf("invalid transaction hash")
	}
	blockHash, err := core.ParseHash(*value.BlockHash)
	if err != nil {
		return core.Transaction{}, fmt.Errorf("invalid transaction block hash")
	}
	blockNumber, err := decodeQuantity(*value.BlockNumber, 64)
	if err != nil {
		return core.Transaction{}, fmt.Errorf("invalid transaction block number")
	}
	index, err := decodeQuantity(*value.TransactionIndex, 32)
	if err != nil {
		return core.Transaction{}, fmt.Errorf("invalid transaction index")
	}
	from, err := core.ParseAddress(value.From)
	if err != nil {
		return core.Transaction{}, fmt.Errorf("invalid transaction sender")
	}
	var to *core.Address
	if value.To != nil {
		address, parseErr := core.ParseAddress(*value.To)
		if parseErr != nil {
			return core.Transaction{}, fmt.Errorf("invalid transaction recipient")
		}
		to = &address
	}
	input, err := decodeBytes(value.Input)
	if err != nil {
		return core.Transaction{}, fmt.Errorf("invalid transaction input")
	}
	return core.Transaction{ChainID: chain, Hash: hash, BlockNumber: blockNumber, BlockHash: blockHash,
		Index: uint32(index), // #nosec G115 -- decodeQuantity enforced the 32-bit bound.
		From:  from, To: to, Input: input}, nil
}

func decodeQuantity(value string, bits int) (uint64, error) {
	if !strings.HasPrefix(value, "0x") || len(value) < 3 || (len(value) > 3 && value[2] == '0') {
		return 0, fmt.Errorf("invalid quantity")
	}
	n, err := strconv.ParseUint(value[2:], 16, bits)
	if err != nil {
		return 0, fmt.Errorf("invalid quantity")
	}
	return n, nil
}

func decodeBytes(value string) ([]byte, error) {
	if !strings.HasPrefix(value, "0x") || len(value)%2 != 0 {
		return nil, fmt.Errorf("invalid bytes")
	}
	out, err := hex.DecodeString(value[2:])
	if err != nil {
		return nil, fmt.Errorf("invalid bytes")
	}
	return out, nil
}

func quantity(value uint64) string { return "0x" + strconv.FormatUint(value, 16) }
