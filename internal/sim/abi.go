package sim

import (
	"encoding/binary"
	"fmt"
	"math/big"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"golang.org/x/crypto/sha3"
)

const abiWord = 32

type abiValue struct {
	dynamic bool
	data    []byte
	items   []abiValue
	array   bool
}

func wordUint(v uint64) abiValue {
	word := make([]byte, abiWord)
	binary.BigEndian.PutUint64(word[24:], v)
	return abiValue{data: word}
}

func wordBool(v bool) abiValue {
	if v {
		return wordUint(1)
	}
	return wordUint(0)
}

func wordAddress(v core.Address) abiValue {
	word := make([]byte, abiWord)
	copy(word[12:], v[:])
	return abiValue{data: word}
}

func wordHash(v core.Hash) abiValue { return abiValue{data: v.Bytes()} }

func wordBig(v *big.Int) abiValue {
	word := make([]byte, abiWord)
	if v != nil {
		v.FillBytes(word)
	}
	return abiValue{data: word}
}

func wordFixed(v []byte) abiValue {
	word := make([]byte, abiWord)
	copy(word, v)
	return abiValue{data: word}
}

func dynamicBytes(v []byte) abiValue {
	encoded := wordUint(uint64(len(v))).data
	encoded = append(encoded, v...)
	return abiValue{dynamic: true, data: pad(encoded)}
}

func dynamicString(v string) abiValue { return dynamicBytes([]byte(v)) }

func tuple(items ...abiValue) abiValue {
	dynamic := false
	for _, item := range items {
		dynamic = dynamic || item.dynamic
	}
	return abiValue{dynamic: dynamic, items: items}
}

func dynamicArray(items ...abiValue) abiValue {
	return abiValue{dynamic: true, items: items, array: true}
}

func fixedArray(items ...abiValue) abiValue {
	dynamic := false
	for _, item := range items {
		dynamic = dynamic || item.dynamic
	}
	return abiValue{dynamic: dynamic, items: items}
}

func (v abiValue) encode() []byte {
	if v.items == nil && !v.array {
		return append([]byte(nil), v.data...)
	}
	body := encodeTuple(v.items)
	if v.array {
		return append(wordUint(uint64(len(v.items))).data, body...)
	}
	return body
}

func encodeTuple(values []abiValue) []byte {
	headSize := 0
	for _, value := range values {
		if value.dynamic {
			headSize += abiWord
		} else {
			headSize += len(value.encode())
		}
	}
	head := make([]byte, 0, headSize)
	tail := make([]byte, 0)
	for _, value := range values {
		encoded := value.encode()
		if value.dynamic {
			head = append(head, wordUint(uint64(headSize+len(tail))).data...)
			tail = append(tail, encoded...)
		} else {
			head = append(head, encoded...)
		}
	}
	return append(head, tail...)
}

func pad(v []byte) []byte {
	n := (len(v) + abiWord - 1) / abiWord * abiWord
	result := make([]byte, n)
	copy(result, v)
	return result
}

func selector(signature string) []byte {
	h := sha3.NewLegacyKeccak256()
	_, _ = h.Write([]byte(signature))
	return h.Sum(nil)[:4]
}

func callData(signature string, args ...abiValue) []byte {
	return append(selector(signature), encodeTuple(args)...)
}

func constructor(code string, args ...abiValue) (string, error) {
	raw, err := decodeHex(code)
	if err != nil {
		return "", fmt.Errorf("creation code: %w", err)
	}
	raw = append(raw, encodeTuple(args)...)
	return encodeHex(raw), nil
}
