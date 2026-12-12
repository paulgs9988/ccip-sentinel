package ccip

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type token16 struct {
	sourcePool               core.Address
	destinationToken         []byte
	extraData                []byte
	amount                   *big.Int
	destinationExecutionData []byte
}

type message16 struct {
	messageID           core.Hash
	sourceSelector      uint64
	destinationSelector uint64
	sequence            uint64
	nonce               uint64
	sender              core.Address
	data                []byte
	receiver            []byte
	extraArgs           []byte
	feeToken            core.Address
	feeTokenAmount      *big.Int
	tokens              []token16
}

func decodeSend16(log core.Log) (Event, error) {
	if len(log.Topics) != 3 {
		return nil, decodeErr(ReasonTopics, "CCIPMessageSent 1.6 has %d topics, want 3", len(log.Topics))
	}
	topicDest, err := topicUint64(log.Topics[1])
	if err != nil {
		return nil, decodeErr(ReasonTopics, "destination selector: %v", err)
	}
	topicSequence, err := topicSequence(log.Topics[2])
	if err != nil {
		return nil, topicSequenceError(err)
	}

	d := eventDecoder(log.Data)
	base, err := d.relativeOffset(0, 0)
	if err != nil {
		return nil, layoutError("message tuple", err)
	}
	if base > len(log.Data)-13*abiWord {
		return nil, decodeErr(ReasonLayout, "message tuple head outside input")
	}
	m, err := decodeMessage16(d, base)
	if err != nil {
		if errors.Is(err, errSequenceRange) {
			return nil, decodeErr(ReasonValue, "%v", err)
		}
		return nil, layoutError("message", err)
	}
	if err := d.requireExhausted(); err != nil {
		return nil, layoutError("send", err)
	}
	if m.destinationSelector != topicDest || m.sequence != topicSequence {
		return nil, decodeErr(ReasonMismatch, "message header differs from indexed topics")
	}
	computed, err := messageID16(m, log.Address)
	if err != nil {
		return nil, layoutError("message id", err)
	}
	if computed != m.messageID {
		return nil, decodeErr(ReasonMessageID, "computed %s does not equal %s", computed, m.messageID)
	}

	var transfers []TokenTransfer
	if len(m.tokens) != 0 {
		transfers = make([]TokenTransfer, len(m.tokens))
	}
	for i, t := range m.tokens {
		transfers[i] = TokenTransfer{
			SourcePool:               t.sourcePool.Bytes(),
			DestinationToken:         bytes.Clone(t.destinationToken),
			Amount:                   new(big.Int).Set(t.amount),
			ExtraData:                bytes.Clone(t.extraData),
			DestinationExecutionData: bytes.Clone(t.destinationExecutionData),
		}
	}
	return Send{
		Version:             core.Version16,
		MessageID:           m.messageID,
		SourceSelector:      core.ChainSelector(m.sourceSelector),
		DestinationSelector: core.ChainSelector(m.destinationSelector),
		SequenceNumber:      m.sequence,
		Sender:              m.sender,
		Receiver:            bytes.Clone(m.receiver),
		FeeToken:            m.feeToken,
		FeeAmount:           new(big.Int).Set(m.feeTokenAmount),
		RequestedFinality:   RequestedFinality{Mode: core.RequestFinalized},
		TokenTransfers:      transfers,
		PayloadLength:       len(m.data),
		BodyDecoded:         true,
	}, nil
}

func decodeMessage16(d abiDecoder, base int) (message16, error) {
	var m message16
	var err error
	if m.messageID, err = d.hash(base); err != nil {
		return m, err
	}
	if m.sourceSelector, err = d.uint64(base + abiWord); err != nil {
		return m, err
	}
	if m.destinationSelector, err = d.uint64(base + 2*abiWord); err != nil {
		return m, err
	}
	if m.sequence, err = d.sequence(base + 3*abiWord); err != nil {
		return m, err
	}
	if m.nonce, err = d.uint64(base + 4*abiWord); err != nil {
		return m, err
	}
	if m.sender, err = d.address(base + 5*abiWord); err != nil {
		return m, err
	}
	if m.data, err = d.dynamicBytesView(base+6*abiWord, base); err != nil {
		return m, err
	}
	if m.receiver, err = d.dynamicBytesView(base+7*abiWord, base); err != nil {
		return m, err
	}
	if m.extraArgs, err = d.dynamicBytesView(base+8*abiWord, base); err != nil {
		return m, err
	}
	if m.feeToken, err = d.address(base + 9*abiWord); err != nil {
		return m, err
	}
	if m.feeTokenAmount, err = d.bigInt(base + 10*abiWord); err != nil {
		return m, err
	}
	// Word 11, feeValueJuels, is a uint256 that takes any value and is
	// neither hashed nor kept; the head check of the caller places it
	// inside the data.
	tokens, err := d.tupleArray(base+12*abiWord, base, 5)
	if err != nil {
		return m, err
	}
	if len(tokens.elements) != 0 {
		m.tokens = make([]token16, len(tokens.elements))
	}
	for i, element := range tokens.elements {
		t := &m.tokens[i]
		if t.sourcePool, err = d.address(element); err != nil {
			return m, err
		}
		var destinationEnd, extraEnd, execEnd int
		if t.destinationToken, destinationEnd, err = d.dynamicBytesSpan(element+abiWord, element); err != nil {
			return m, err
		}
		if t.extraData, extraEnd, err = d.dynamicBytesSpan(element+2*abiWord, element); err != nil {
			return m, err
		}
		if t.amount, err = d.bigInt(element + 3*abiWord); err != nil {
			return m, err
		}
		if t.destinationExecutionData, execEnd, err = d.dynamicBytesSpan(element+4*abiWord, element); err != nil {
			return m, err
		}
		if err := tokens.follows(i, tokens.elementEnd(element, destinationEnd, extraEnd, execEnd)); err != nil {
			return m, err
		}
	}
	// Byte values may share their encoding, so what the decoder copies and
	// encodes again can exceed the log. One budget bounds both: the bytes
	// the Send keeps and the canonical encoding of tokenAmounts that the
	// message id hashes. In a log laid out by abi.encode each byte value is
	// present once and the token amounts take as many bytes as their
	// canonical encoding less one word, so such a log never needs more than
	// twice its size here.
	if retained16(m) > allocationBudget16(len(d.data)) {
		return m, fmt.Errorf("%w: %w", errABI, errAllocationBudget)
	}
	return m, nil
}

var errAllocationBudget = errors.New("decoded values exceed the allocation budget")

// allocationBudget16 is the number of bytes a 1.6 send may copy and encode
// again for a log with n bytes of data.
func allocationBudget16(n int) int { return 2*n + 2*abiWord }

// retained16 is the number of bytes the decode of m copies (the receiver and
// the byte values of every token) plus the size of the canonical encoding of
// its token amounts. It saturates at the largest int.
func retained16(m message16) int {
	canonicalSize, ok := tokenAmounts16Size(m.tokens)
	// The token values sum to no more than canonicalSize, which holds them
	// padded, so the total is at most twice it plus the receiver.
	if !ok || canonicalSize > (math.MaxInt-len(m.receiver))/2 {
		return math.MaxInt
	}
	retained := canonicalSize + len(m.receiver)
	for _, token := range m.tokens {
		retained += len(token.destinationToken) + len(token.extraData) + len(token.destinationExecutionData)
	}
	return retained
}

func messageID16(m message16, onRamp core.Address) (core.Hash, error) {
	typeHash := keccak([]byte("EVM2AnyMessageHashV1"))
	metadata := make([]byte, 0, 4*abiWord)
	metadata = append(metadata, typeHash[:]...)
	metadata = append(metadata, uint64Word(m.sourceSelector)...)
	metadata = append(metadata, uint64Word(m.destinationSelector)...)
	metadata = append(metadata, addressWord(onRamp)...)
	metadataHash := keccak(metadata)

	fee, err := bigWord(m.feeTokenAmount)
	if err != nil {
		return core.Hash{}, err
	}
	fixed := make([]byte, 0, 5*abiWord)
	fixed = append(fixed, addressWord(m.sender)...)
	fixed = append(fixed, uint64Word(m.sequence)...)
	fixed = append(fixed, uint64Word(m.nonce)...)
	fixed = append(fixed, addressWord(m.feeToken)...)
	fixed = append(fixed, fee...)
	fixedHash := keccak(fixed)

	tokens, err := encodeTokenAmounts16(m.tokens)
	if err != nil {
		return core.Hash{}, err
	}
	receiverHash := keccak(m.receiver)
	dataHash := keccak(m.data)
	tokensHash := keccak(tokens)
	extraHash := keccak(m.extraArgs)
	preimage := make([]byte, 0, 7*abiWord)
	preimage = append(preimage, make([]byte, abiWord)...)
	preimage = append(preimage, metadataHash[:]...)
	preimage = append(preimage, fixedHash[:]...)
	preimage = append(preimage, receiverHash[:]...)
	preimage = append(preimage, dataHash[:]...)
	preimage = append(preimage, tokensHash[:]...)
	preimage = append(preimage, extraHash[:]...)
	return keccak(preimage), nil
}

// encodeTokenAmounts16 returns abi.encode(tokenAmounts), including the
// top-level offset for the single dynamic argument.
func encodeTokenAmounts16(tokens []token16) ([]byte, error) {
	size, ok := tokenAmounts16Size(tokens)
	if !ok {
		return nil, fmt.Errorf("token amount encoding is too large")
	}
	out := make([]byte, size)
	putUint64Word(out, 0, abiWord)
	putIntWord(out, abiWord, len(tokens))
	elementOff := 2*abiWord + len(tokens)*abiWord
	for i, t := range tokens {
		putIntWord(out, 2*abiWord+i*abiWord, elementOff-2*abiWord)
		destinationSize, _ := paddedSize(len(t.destinationToken))
		extraSize, _ := paddedSize(len(t.extraData))
		execSize, _ := paddedSize(len(t.destinationExecutionData))
		copy(out[elementOff+12:elementOff+abiWord], t.sourcePool[:])
		putUint64Word(out, elementOff+abiWord, 5*abiWord)
		putIntWord(out, elementOff+2*abiWord, 6*abiWord+destinationSize)
		amount, err := bigWord(t.amount)
		if err != nil {
			return nil, err
		}
		copy(out[elementOff+3*abiWord:], amount)
		putIntWord(out, elementOff+4*abiWord, 7*abiWord+destinationSize+extraSize)
		writeDynamicBytes(out, elementOff+5*abiWord, t.destinationToken)
		writeDynamicBytes(out, elementOff+6*abiWord+destinationSize, t.extraData)
		writeDynamicBytes(out, elementOff+7*abiWord+destinationSize+extraSize, t.destinationExecutionData)
		elementOff += 8*abiWord + destinationSize + extraSize + execSize
	}
	return out, nil
}

func tokenAmounts16Size(tokens []token16) (int, bool) {
	if len(tokens) > (int(^uint(0)>>1)-2*abiWord)/abiWord {
		return 0, false
	}
	size := 2*abiWord + len(tokens)*abiWord
	for _, token := range tokens {
		destination, ok := paddedSize(len(token.destinationToken))
		if !ok {
			return 0, false
		}
		extra, ok := paddedSize(len(token.extraData))
		if !ok {
			return 0, false
		}
		exec, ok := paddedSize(len(token.destinationExecutionData))
		if !ok || size > int(^uint(0)>>1)-(8*abiWord+destination+extra+exec) {
			return 0, false
		}
		size += 8*abiWord + destination + extra + exec
	}
	return size, true
}

func putIntWord(out []byte, off, value int) {
	// #nosec G115 -- callers pass offsets and lengths of in-memory slices, which are non-negative.
	putUint64Word(out, off, uint64(value))
}

func putUint64Word(out []byte, off int, value uint64) {
	binary.BigEndian.PutUint64(out[off+24:off+abiWord], value)
}

func writeDynamicBytes(out []byte, off int, value []byte) {
	putIntWord(out, off, len(value))
	copy(out[off+abiWord:], value)
}

func decodeCommit16(log core.Log) (Event, error) {
	if len(log.Topics) != 1 {
		return nil, decodeErr(ReasonTopics, "CommitReportAccepted has %d topics, want 1", len(log.Topics))
	}
	d := eventDecoder(log.Data)
	if len(log.Data) < 3*abiWord {
		return nil, decodeErr(ReasonLayout, "commit report head outside input")
	}
	blessed, err := decodeRoots16(d, 0, true)
	if err != nil {
		return nil, err
	}
	unblessed, err := decodeRoots16(d, abiWord, false)
	if err != nil {
		return nil, err
	}
	if err := validatePriceUpdates16(d, 2*abiWord); err != nil {
		return nil, layoutError("price updates", err)
	}
	if err := d.requireExhausted(); err != nil {
		return nil, layoutError("commit report", err)
	}
	return CommitReport{Roots: append(blessed, unblessed...)}, nil
}

func decodeRoots16(d abiDecoder, wordOff int, blessed bool) ([]MerkleRoot, error) {
	array, err := d.tupleArray(wordOff, 0, 5)
	if err != nil {
		return nil, layoutError("Merkle roots", err)
	}
	roots := make([]MerkleRoot, len(array.elements))
	for i, base := range array.elements {
		source, err := d.uint64(base)
		if err != nil {
			return nil, layoutError("root source selector", err)
		}
		onRampView, onRampEnd, err := d.dynamicBytesSpan(base+abiWord, base)
		if err != nil {
			return nil, layoutError("root OnRamp", err)
		}
		if err := array.follows(i, array.elementEnd(base, onRampEnd)); err != nil {
			return nil, layoutError("Merkle roots", err)
		}
		onRamp := bytes.Clone(onRampView)
		minSeq, err := d.sequence(base + 2*abiWord)
		if err != nil {
			if errors.Is(err, errSequenceRange) {
				return nil, decodeErr(ReasonValue, "%v", err)
			}
			return nil, layoutError("root minimum sequence", err)
		}
		maxSeq, err := d.sequence(base + 3*abiWord)
		if err != nil {
			if errors.Is(err, errSequenceRange) {
				return nil, decodeErr(ReasonValue, "%v", err)
			}
			return nil, layoutError("root maximum sequence", err)
		}
		if minSeq > maxSeq {
			return nil, decodeErr(ReasonValue, "root minimum %d exceeds maximum %d", minSeq, maxSeq)
		}
		root, err := d.hash(base + 4*abiWord)
		if err != nil {
			return nil, layoutError("Merkle root", err)
		}
		roots[i] = MerkleRoot{SourceSelector: core.ChainSelector(source), OnRamp: onRamp, MinSequence: minSeq, MaxSequence: maxSeq, Root: root, Blessed: blessed}
	}
	return roots, nil
}

func validatePriceUpdates16(d abiDecoder, wordOff int) error {
	base, err := d.relativeOffset(wordOff, 0)
	if err != nil {
		return err
	}
	if base > len(d.data)-2*abiWord {
		return fmt.Errorf("%w: price update head outside input", errABI)
	}
	tokenStart, tokenCount, err := d.staticArray(base, base, 2)
	if err != nil {
		return err
	}
	for i := range tokenCount {
		item := tokenStart + i*2*abiWord
		if _, err := d.address(item); err != nil {
			return err
		}
		if err := d.validateUint224(item + abiWord); err != nil {
			return err
		}
	}
	gasStart, gasCount, err := d.staticArray(base+abiWord, base, 2)
	if err != nil {
		return err
	}
	for i := range gasCount {
		item := gasStart + i*2*abiWord
		if _, err := d.uint64(item); err != nil {
			return err
		}
		if err := d.validateUint224(item + abiWord); err != nil {
			return err
		}
	}
	return nil
}
