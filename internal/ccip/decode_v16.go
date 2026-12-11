package ccip

import (
	"bytes"
	"errors"
	"fmt"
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
	feeValueJuels       *big.Int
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

	d := abiDecoder{data: log.Data}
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

	transfers := make([]TokenTransfer, len(m.tokens))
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
	if m.data, _, err = d.dynamicBytesView(base+6*abiWord, base); err != nil {
		return m, err
	}
	if m.receiver, _, err = d.dynamicBytesView(base+7*abiWord, base); err != nil {
		return m, err
	}
	if m.extraArgs, _, err = d.dynamicBytesView(base+8*abiWord, base); err != nil {
		return m, err
	}
	if m.feeToken, err = d.address(base + 9*abiWord); err != nil {
		return m, err
	}
	if m.feeTokenAmount, err = d.bigInt(base + 10*abiWord); err != nil {
		return m, err
	}
	if m.feeValueJuels, err = d.bigInt(base + 11*abiWord); err != nil {
		return m, err
	}
	elements, err := d.dynamicArrayElements(base+12*abiWord, base)
	if err != nil {
		return m, err
	}
	m.tokens = make([]token16, len(elements))
	for i, element := range elements {
		if element > len(d.data)-5*abiWord {
			return m, fmt.Errorf("%w: token amount head outside input", errABI)
		}
		t := &m.tokens[i]
		if t.sourcePool, err = d.address(element); err != nil {
			return m, err
		}
		if t.destinationToken, _, err = d.dynamicBytesView(element+abiWord, element); err != nil {
			return m, err
		}
		if t.extraData, _, err = d.dynamicBytesView(element+2*abiWord, element); err != nil {
			return m, err
		}
		if t.amount, err = d.bigInt(element + 3*abiWord); err != nil {
			return m, err
		}
		if t.destinationExecutionData, _, err = d.dynamicBytesView(element+4*abiWord, element); err != nil {
			return m, err
		}
	}
	retained := len(m.receiver)
	for _, token := range m.tokens {
		retained += len(token.destinationToken) + len(token.extraData) + len(token.destinationExecutionData)
		if retained > 4*len(d.data) {
			return m, fmt.Errorf("%w: decoded values exceed input allocation budget", errABI)
		}
	}
	return m, nil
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
	elements := make([][]byte, len(tokens))
	for i, t := range tokens {
		amount, err := bigWord(t.amount)
		if err != nil {
			return nil, err
		}
		destination := encodeBytes(t.destinationToken)
		extra := encodeBytes(t.extraData)
		exec := encodeBytes(t.destinationExecutionData)
		headSize := 5 * abiWord
		elements[i] = encodeTuple([][]byte{
			addressWord(t.sourcePool),
			offsetWord(headSize),
			offsetWord(headSize + len(destination)),
			amount,
			offsetWord(headSize + len(destination) + len(extra)),
		}, [][]byte{destination, extra, exec})
	}
	arrayHead := abiWord + len(elements)*abiWord
	array := make([]byte, 0, arrayHead)
	array = append(array, uint64Word(uint64(len(elements)))...)
	off := len(elements) * abiWord
	for _, element := range elements {
		array = append(array, offsetWord(off)...)
		off += len(element)
	}
	for _, element := range elements {
		array = append(array, element...)
	}
	return append(offsetWord(abiWord), array...), nil
}

func decodeCommit16(log core.Log) (Event, error) {
	if len(log.Topics) != 1 {
		return nil, decodeErr(ReasonTopics, "CommitReportAccepted has %d topics, want 1", len(log.Topics))
	}
	d := abiDecoder{data: log.Data}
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
	return CommitReport{Roots: append(blessed, unblessed...)}, nil
}

func decodeRoots16(d abiDecoder, wordOff int, blessed bool) ([]MerkleRoot, error) {
	elements, err := d.dynamicArrayElements(wordOff, 0)
	if err != nil {
		return nil, layoutError("Merkle roots", err)
	}
	roots := make([]MerkleRoot, len(elements))
	retained := 0
	for i, base := range elements {
		if base > len(d.data)-5*abiWord {
			return nil, decodeErr(ReasonLayout, "Merkle root head outside input")
		}
		source, err := d.uint64(base)
		if err != nil {
			return nil, layoutError("root source selector", err)
		}
		onRampView, _, err := d.dynamicBytesView(base+abiWord, base)
		if err != nil {
			return nil, layoutError("root OnRamp", err)
		}
		retained += len(onRampView)
		if retained > 4*len(d.data) {
			return nil, decodeErr(ReasonLayout, "decoded roots exceed input allocation budget")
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
