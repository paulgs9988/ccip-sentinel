package ccip

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"unicode/utf8"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const abiWord = 32

var errABI = errors.New("malformed ABI data")

type abiDecoder struct {
	data     []byte
	furthest *int
}

func eventDecoder(data []byte) abiDecoder {
	end := 0
	return abiDecoder{data: data, furthest: &end}
}

func (d abiDecoder) mark(end int) {
	if d.furthest != nil && end > *d.furthest {
		*d.furthest = end
	}
}

func (d abiDecoder) requireExhausted() error {
	if d.furthest == nil {
		return nil
	}
	if *d.furthest != len(d.data) {
		return fmt.Errorf("%w: event data leaves %d bytes", errABI, len(d.data)-*d.furthest)
	}
	return nil
}

func (d abiDecoder) word(off int) ([]byte, error) {
	if off < 0 || off > len(d.data)-abiWord {
		return nil, fmt.Errorf("%w: word at %d outside %d bytes", errABI, off, len(d.data))
	}
	d.mark(off + abiWord)
	return d.data[off : off+abiWord], nil
}

func (d abiDecoder) uint64(off int) (uint64, error) {
	w, err := d.word(off)
	if err != nil {
		return 0, err
	}
	if !allZero(w[:24]) {
		return 0, fmt.Errorf("%w: uint64 has non-zero high bytes", errABI)
	}
	return binary.BigEndian.Uint64(w[24:]), nil
}

func (d abiDecoder) sequence(off int) (uint64, error) {
	v, err := d.uint64(off)
	if err != nil {
		return 0, err
	}
	if v > math.MaxInt64 {
		return 0, errSequenceRange
	}
	return v, nil
}

func (d abiDecoder) uint32(off int) (uint32, error) {
	w, err := d.word(off)
	if err != nil {
		return 0, err
	}
	if !allZero(w[:28]) {
		return 0, fmt.Errorf("%w: uint32 has non-zero high bytes", errABI)
	}
	return binary.BigEndian.Uint32(w[28:]), nil
}

func (d abiDecoder) validateUint16(off int) error {
	w, err := d.word(off)
	if err != nil {
		return err
	}
	if !allZero(w[:30]) {
		return fmt.Errorf("%w: uint16 has non-zero high bytes", errABI)
	}
	return nil
}

func (d abiDecoder) uint8(off int) (uint8, error) {
	w, err := d.word(off)
	if err != nil {
		return 0, err
	}
	if !allZero(w[:31]) {
		return 0, fmt.Errorf("%w: uint8 has non-zero high bytes", errABI)
	}
	return w[31], nil
}

func (d abiDecoder) boolean(off int) (bool, error) {
	v, err := d.uint8(off)
	if err != nil {
		return false, err
	}
	switch v {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, fmt.Errorf("%w: bool is %d", errABI, v)
	}
}

func (d abiDecoder) address(off int) (core.Address, error) {
	var out core.Address
	w, err := d.word(off)
	if err != nil {
		return out, err
	}
	if !allZero(w[:12]) {
		return out, fmt.Errorf("%w: address has non-zero high bytes", errABI)
	}
	copy(out[:], w[12:])
	return out, nil
}

func (d abiDecoder) hash(off int) (core.Hash, error) {
	var out core.Hash
	w, err := d.word(off)
	if err != nil {
		return out, err
	}
	copy(out[:], w)
	return out, nil
}

func (d abiDecoder) bigInt(off int) (*big.Int, error) {
	w, err := d.word(off)
	if err != nil {
		return nil, err
	}
	return new(big.Int).SetBytes(w), nil
}

func (d abiDecoder) validateUint224(off int) error {
	w, err := d.word(off)
	if err != nil {
		return err
	}
	if !allZero(w[:4]) {
		return fmt.Errorf("%w: uint224 has non-zero high bytes", errABI)
	}
	return nil
}

func (d abiDecoder) relativeOffset(wordOff, base int) (int, error) {
	v, err := d.uint64(wordOff)
	if err != nil {
		return 0, err
	}
	if v%abiWord != 0 {
		return 0, fmt.Errorf("%w: unaligned offset %d", errABI, v)
	}
	// #nosec G115 -- v is checked against the input length before conversion.
	if v > uint64(len(d.data)) || base > len(d.data)-int(v) {
		return 0, fmt.Errorf("%w: offset %d outside %d bytes", errABI, v, len(d.data))
	}
	// #nosec G115 -- v is no larger than len(d.data), which is an int.
	return base + int(v), nil
}

func (d abiDecoder) dynamicBytes(wordOff, base int) ([]byte, error) {
	b, err := d.dynamicBytesView(wordOff, base)
	if err != nil {
		return nil, err
	}
	return bytes.Clone(b), nil
}

func (d abiDecoder) dynamicBytesView(wordOff, base int) ([]byte, error) {
	off, err := d.relativeOffset(wordOff, base)
	if err != nil {
		return nil, err
	}
	n, err := d.uint64(off)
	if err != nil {
		return nil, err
	}
	start := off + abiWord
	// #nosec G115 -- the non-negative input length always fits uint64.
	if start > len(d.data) || n > uint64(len(d.data)-start) {
		return nil, fmt.Errorf("%w: byte length %d outside %d bytes", errABI, n, len(d.data))
	}
	// #nosec G115 -- n is bounded by the remaining input length above.
	end := start + int(n)
	padded, ok := paddedSize(end)
	if !ok || padded > len(d.data) {
		return nil, fmt.Errorf("%w: padded bytes outside input", errABI)
	}
	if !allZero(d.data[end:padded]) {
		return nil, fmt.Errorf("%w: non-zero byte padding", errABI)
	}
	d.mark(padded)
	return d.data[start:end], nil
}

func (d abiDecoder) array(wordOff, base, minWordsPerItem int) (start, count int, err error) {
	off, err := d.relativeOffset(wordOff, base)
	if err != nil {
		return 0, 0, err
	}
	n, err := d.uint64(off)
	if err != nil {
		return 0, 0, err
	}
	start = off + abiWord
	minimum := minWordsPerItem * abiWord
	if minimum == 0 {
		minimum = abiWord
	}
	// #nosec G115 -- the non-negative input length always fits uint64.
	if n > uint64(len(d.data)/minimum) {
		return 0, 0, fmt.Errorf("%w: array length %d exceeds input", errABI, n)
	}
	// #nosec G115 -- n is bounded by an int-sized input length above.
	return start, int(n), nil
}

func (d abiDecoder) staticArray(wordOff, base, wordsPerItem int) (start, count int, err error) {
	start, count, err = d.array(wordOff, base, wordsPerItem)
	if err != nil {
		return 0, 0, err
	}
	size := count * wordsPerItem * abiWord
	if start > len(d.data)-size {
		return 0, 0, fmt.Errorf("%w: static array outside input", errABI)
	}
	return start, count, nil
}

func (d abiDecoder) dynamicArrayElements(wordOff, base int) (elements []int, err error) {
	start, count, err := d.array(wordOff, base, 1)
	if err != nil {
		return nil, err
	}
	if start > len(d.data)-count*abiWord {
		return nil, fmt.Errorf("%w: dynamic array head outside input", errABI)
	}
	elements = make([]int, count)
	for i := range count {
		elements[i], err = d.relativeOffset(start+i*abiWord, start)
		if err != nil {
			return nil, err
		}
	}
	return elements, nil
}

var (
	errTupleHeadOutside = errors.New("tuple head outside input")
	errTupleHeadOrder   = errors.New("tuple heads overlap or are out of order")
)

// tupleArrayElements returns the head offsets of a dynamic array of tuples
// whose heads are headWords long. Every head must lie inside the data, and
// the heads must follow one another without overlapping, as abi.encode lays
// them out. Refusing shared heads keeps the number of decoded elements, and so
// the memory a decode allocates, proportional to the size of the log
// (docs/spec/ARCHITECTURE.md 20.6).
func (d abiDecoder) tupleArrayElements(wordOff, base, headWords int) ([]int, error) {
	elements, err := d.dynamicArrayElements(wordOff, base)
	if err != nil {
		return nil, err
	}
	headSize := headWords * abiWord
	for i, element := range elements {
		if element > len(d.data)-headSize {
			return nil, fmt.Errorf("%w: %w", errABI, errTupleHeadOutside)
		}
		if i != 0 && element < elements[i-1]+headSize {
			return nil, fmt.Errorf("%w: %w", errABI, errTupleHeadOrder)
		}
	}
	return elements, nil
}

func (d abiDecoder) string(wordOff, base int) (string, error) {
	b, err := d.dynamicBytes(wordOff, base)
	if err != nil {
		return "", err
	}
	if !utf8.Valid(b) {
		return "", fmt.Errorf("%w: string is not UTF-8", errABI)
	}
	return string(b), nil
}

func paddedSize(n int) (int, bool) {
	if n < 0 || n > math.MaxInt-31 {
		return 0, false
	}
	return (n + 31) &^ 31, true
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func addressWord(a core.Address) []byte {
	w := make([]byte, abiWord)
	copy(w[12:], a[:])
	return w
}

func uint64Word(v uint64) []byte {
	w := make([]byte, abiWord)
	binary.BigEndian.PutUint64(w[24:], v)
	return w
}

func uint32Word(v uint32) []byte {
	w := make([]byte, abiWord)
	binary.BigEndian.PutUint32(w[28:], v)
	return w
}

func bigWord(v *big.Int) ([]byte, error) {
	w := make([]byte, abiWord)
	if v == nil || v.Sign() < 0 || v.BitLen() > 256 {
		return nil, fmt.Errorf("uint256 out of range")
	}
	v.FillBytes(w)
	return w, nil
}

func offsetWord(v int) []byte {
	// #nosec G115 -- encoder offsets are non-negative lengths of in-memory slices.
	return uint64Word(uint64(v))
}

func encodeBytes(v []byte) []byte {
	n, _ := paddedSize(len(v))
	out := make([]byte, abiWord+n)
	copy(out[:abiWord], uint64Word(uint64(len(v))))
	copy(out[abiWord:], v)
	return out
}

func encodeTuple(head [][]byte, tails [][]byte) []byte {
	size := len(head) * abiWord
	for _, tail := range tails {
		size += len(tail)
	}
	out := make([]byte, 0, size)
	for _, word := range head {
		out = append(out, word...)
	}
	for _, tail := range tails {
		out = append(out, tail...)
	}
	return out
}

func topicUint64(h core.Hash) (uint64, error) {
	if !allZero(h[:24]) {
		return 0, fmt.Errorf("indexed uint64 has non-zero high bytes")
	}
	return binary.BigEndian.Uint64(h[24:]), nil
}

func topicSequence(h core.Hash) (uint64, error) {
	v, err := topicUint64(h)
	if err != nil {
		return 0, err
	}
	if v > math.MaxInt64 {
		return 0, errSequenceRange
	}
	return v, nil
}

func topicAddress(h core.Hash) (core.Address, error) {
	var a core.Address
	if !allZero(h[:12]) {
		return a, fmt.Errorf("indexed address has non-zero high bytes")
	}
	copy(a[:], h[12:])
	return a, nil
}

var errSequenceRange = errors.New("sequence number exceeds int64")
