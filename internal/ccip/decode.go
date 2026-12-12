package ccip

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"golang.org/x/crypto/sha3"
)

// Decode dispatches a log by its event signature topic.
func Decode(log core.Log) (Event, error) {
	if len(log.Topics) == 0 {
		return nil, ErrNotCCIP
	}
	switch log.Topics[0] {
	case mustHash(TopicMessageSent20):
		return decodeSend20(log)
	case mustHash(TopicExecutionChanged20):
		return decodeExecution20(log)
	case mustHash(TopicMessageSent16):
		return decodeSend16(log)
	case mustHash(TopicCommitAccepted16):
		return decodeCommit16(log)
	case mustHash(TopicExecutionChanged16):
		return decodeExecution16(log)
	default:
		return nil, ErrNotCCIP
	}
}

func decodeSend20(log core.Log) (Event, error) {
	if len(log.Topics) != 4 {
		return nil, decodeErr(ReasonTopics, "CCIPMessageSent 2.0 has %d topics, want 4", len(log.Topics))
	}
	dest, err := topicUint64(log.Topics[1])
	if err != nil {
		return nil, decodeErr(ReasonTopics, "destination selector: %v", err)
	}
	sender, err := topicAddress(log.Topics[2])
	if err != nil {
		return nil, decodeErr(ReasonTopics, "sender: %v", err)
	}
	messageID := log.Topics[3]

	d := eventDecoder(log.Data)
	if len(log.Data) < 5*abiWord {
		return nil, decodeErr(ReasonLayout, "send head: %v", errABI)
	}
	feeToken, err := d.address(0)
	if err != nil {
		return nil, layoutError("fee token", err)
	}
	requestedAmount, err := d.bigInt(abiWord)
	if err != nil {
		return nil, layoutError("requested token amount", err)
	}
	encoded, err := d.dynamicBytes(2*abiWord, 0)
	if err != nil {
		return nil, layoutError("encoded message", err)
	}
	fee, err := decodeReceipts(d, 3*abiWord)
	if err != nil {
		return nil, layoutError("receipts", err)
	}
	if err := validateBytesArray(d, 4*abiWord, 0); err != nil {
		return nil, layoutError("verifier blobs", err)
	}
	if err := d.requireExhausted(); err != nil {
		return nil, layoutError("send", err)
	}

	actualID := keccak(encoded)
	if actualID != messageID {
		return nil, decodeErr(ReasonMessageID, "encoded message hash %s does not equal %s", actualID, messageID)
	}

	send := Send{
		Version:             core.Version20,
		MessageID:           messageID,
		DestinationSelector: core.ChainSelector(dest),
		Sender:              sender,
		FeeToken:            feeToken,
		FeeAmount:           fee,
		RequestedFinality:   RequestedFinality{Mode: core.RequestFinalized},
		BodyDecoded:         false,
	}
	if len(encoded) == 0 {
		return nil, decodeErr(ReasonLayout, "packed message is empty")
	}
	if encoded[0] != 1 {
		return send, nil
	}
	packed, err := DecodePackedMessage(encoded)
	if err != nil {
		return nil, err
	}
	if packed.DestinationSelector != core.ChainSelector(dest) {
		return nil, decodeErr(ReasonMismatch, "packed destination selector differs from topic")
	}
	if len(packed.Sender) != abiWord || !bytes.Equal(packed.Sender[12:], sender[:]) || !allZero(packed.Sender[:12]) {
		return nil, decodeErr(ReasonMismatch, "packed sender differs from topic")
	}
	if len(packed.OnRamp) != abiWord || !bytes.Equal(packed.OnRamp[12:], log.Address[:]) || !allZero(packed.OnRamp[:12]) {
		return nil, decodeErr(ReasonMismatch, "packed OnRamp differs from emitter")
	}
	if packed.MessageNumber > math.MaxInt64 {
		return nil, decodeErr(ReasonValue, "sequence number exceeds int64")
	}

	send.SourceSelector = packed.SourceSelector
	send.SequenceNumber = packed.MessageNumber
	send.Receiver = bytes.Clone(packed.Receiver)
	send.RequestedFinality = ParseRequestedFinality(packed.Finality)
	send.PayloadLength = len(packed.Data)
	send.BodyDecoded = true
	if packed.TokenTransfer != nil {
		t := packed.TokenTransfer
		send.TokenTransfers = []TokenTransfer{{
			SourcePool:           bytes.Clone(t.SourcePool),
			SourceToken:          bytes.Clone(t.SourceToken),
			DestinationToken:     bytes.Clone(t.DestinationToken),
			Receiver:             bytes.Clone(t.Receiver),
			Amount:               new(big.Int).Set(t.Amount),
			AmountBeforePoolFees: new(big.Int).Set(requestedAmount),
			ExtraData:            bytes.Clone(t.ExtraData),
		}}
	}
	return send, nil
}

func decodeReceipts(d abiDecoder, wordOff int) (*big.Int, error) {
	elements, err := d.tupleArrayElements(wordOff, 0, 5)
	if err != nil {
		return nil, err
	}
	total := new(big.Int)
	for _, base := range elements {
		if _, err := d.address(base); err != nil {
			return nil, err
		}
		if _, err := d.uint32(base + abiWord); err != nil {
			return nil, err
		}
		if _, err := d.uint32(base + 2*abiWord); err != nil {
			return nil, err
		}
		amount, err := d.bigInt(base + 3*abiWord)
		if err != nil {
			return nil, err
		}
		if _, err := d.dynamicBytesView(base+4*abiWord, base); err != nil {
			return nil, err
		}
		total.Add(total, amount)
		if total.BitLen() > 256 {
			return nil, decodeErr(ReasonValue, "receipt sum exceeds uint256")
		}
	}
	return total, nil
}

func validateBytesArray(d abiDecoder, wordOff, base int) error {
	elements, err := d.dynamicArrayElements(wordOff, base)
	if err != nil {
		return err
	}
	for _, off := range elements {
		// An array element offset points directly to the bytes length word.
		n, err := d.uint64(off)
		if err != nil {
			return err
		}
		start := off + abiWord
		// #nosec G115 -- the non-negative input length always fits uint64.
		if start > len(d.data) || n > uint64(len(d.data)-start) {
			return fmt.Errorf("%w: bytes array element outside input", errABI)
		}
		// #nosec G115 -- n is bounded by the remaining input length above.
		end := start + int(n)
		padded, ok := paddedSize(end)
		if !ok || padded > len(d.data) || !allZero(d.data[end:padded]) {
			return fmt.Errorf("%w: bytes array element padding", errABI)
		}
		d.mark(padded)
	}
	return nil
}

// ParseRequestedFinality applies the MessageV1 finality classification.
func ParseRequestedFinality(raw [4]byte) RequestedFinality {
	v := binary.BigEndian.Uint32(raw[:])
	out := RequestedFinality{Mode: core.RequestFinalized, Raw: bytes.Clone(raw[:])}
	switch {
	case v == 0x00010000:
		out.Mode = core.RequestSafe
	case v > 0 && v <= 0xffff:
		out.Mode = core.RequestDepth
		// #nosec G115 -- this branch bounds v to uint16.
		out.Depth = uint16(v)
	}
	return out
}

// DecodePackedMessage decodes a known MessageV1 representation.
func DecodePackedMessage(data []byte) (PackedMessage, error) {
	var out PackedMessage
	if len(data) < 79 {
		return out, decodeErr(ReasonLayout, "packed message is %d bytes, want at least 79", len(data))
	}
	off := 0
	out.Version = data[off]
	off++
	if out.Version != 1 {
		return PackedMessage{}, decodeErr(ReasonValue, "packed message version %d", out.Version)
	}
	out.SourceSelector = core.ChainSelector(binary.BigEndian.Uint64(data[off : off+8]))
	off += 8
	out.DestinationSelector = core.ChainSelector(binary.BigEndian.Uint64(data[off : off+8]))
	off += 8
	out.MessageNumber = binary.BigEndian.Uint64(data[off : off+8])
	off += 8
	out.ExecutionGasLimit = binary.BigEndian.Uint32(data[off : off+4])
	off += 4
	out.CCIPReceiveGasLimit = binary.BigEndian.Uint32(data[off : off+4])
	off += 4
	copy(out.Finality[:], data[off:off+4])
	off += 4
	copy(out.CCVAndExecutorHash[:], data[off:off+32])
	off += 32

	var err error
	if out.OnRamp, off, err = packedField8(data, off); err != nil {
		return PackedMessage{}, layoutError("packed OnRamp", err)
	}
	if out.OffRamp, off, err = packedField8(data, off); err != nil {
		return PackedMessage{}, layoutError("packed OffRamp", err)
	}
	if out.Sender, off, err = packedField8(data, off); err != nil {
		return PackedMessage{}, layoutError("packed sender", err)
	}
	if out.Receiver, off, err = packedField8(data, off); err != nil {
		return PackedMessage{}, layoutError("packed receiver", err)
	}
	if out.DestinationBlob, off, err = packedField16(data, off); err != nil {
		return PackedMessage{}, layoutError("packed destination blob", err)
	}
	var token []byte
	if token, off, err = packedField16(data, off); err != nil {
		return PackedMessage{}, layoutError("packed token transfer", err)
	}
	if len(token) != 0 {
		t, err := decodePackedToken(token)
		if err != nil {
			return PackedMessage{}, err
		}
		out.TokenTransfer = &t
	}
	if out.Data, off, err = packedField16(data, off); err != nil {
		return PackedMessage{}, layoutError("packed payload", err)
	}
	if off != len(data) {
		return PackedMessage{}, decodeErr(ReasonLayout, "packed message leaves %d bytes", len(data)-off)
	}
	return out, nil
}

func decodePackedToken(data []byte) (PackedTokenTransfer, error) {
	var out PackedTokenTransfer
	if len(data) < 39 {
		return out, decodeErr(ReasonLayout, "packed token transfer is too short")
	}
	off := 0
	out.Version = data[off]
	off++
	if out.Version != 1 {
		return out, decodeErr(ReasonValue, "packed token transfer version %d", out.Version)
	}
	out.Amount = new(big.Int).SetBytes(data[off : off+32])
	off += 32
	var err error
	if out.SourcePool, off, err = packedField8(data, off); err != nil {
		return PackedTokenTransfer{}, layoutError("token source pool", err)
	}
	if out.SourceToken, off, err = packedField8(data, off); err != nil {
		return PackedTokenTransfer{}, layoutError("token source token", err)
	}
	if out.DestinationToken, off, err = packedField8(data, off); err != nil {
		return PackedTokenTransfer{}, layoutError("token destination token", err)
	}
	if out.Receiver, off, err = packedField8(data, off); err != nil {
		return PackedTokenTransfer{}, layoutError("token receiver", err)
	}
	if out.ExtraData, off, err = packedField16(data, off); err != nil {
		return PackedTokenTransfer{}, layoutError("token extra data", err)
	}
	if off != len(data) {
		return PackedTokenTransfer{}, decodeErr(ReasonLayout, "packed token transfer leaves %d bytes", len(data)-off)
	}
	return out, nil
}

func packedField8(data []byte, off int) ([]byte, int, error) {
	if off >= len(data) {
		return nil, off, fmt.Errorf("length prefix outside input")
	}
	n := int(data[off])
	off++
	if n > len(data)-off {
		return nil, off, fmt.Errorf("field of %d bytes outside input", n)
	}
	return bytes.Clone(data[off : off+n]), off + n, nil
}

func packedField16(data []byte, off int) ([]byte, int, error) {
	if off > len(data)-2 {
		return nil, off, fmt.Errorf("length prefix outside input")
	}
	n := int(binary.BigEndian.Uint16(data[off : off+2]))
	off += 2
	if n > len(data)-off {
		return nil, off, fmt.Errorf("field of %d bytes outside input", n)
	}
	return bytes.Clone(data[off : off+n]), off + n, nil
}

// EncodePackedMessage encodes MessageV1 in its canonical packed form.
func EncodePackedMessage(m PackedMessage) ([]byte, error) {
	if m.Version != 1 {
		return nil, fmt.Errorf("packed message version must be 1")
	}
	if len(m.OnRamp) > 255 || len(m.OffRamp) > 255 || len(m.Sender) > 255 || len(m.Receiver) > 255 {
		return nil, fmt.Errorf("one-byte packed field is too long")
	}
	if len(m.DestinationBlob) > 65535 || len(m.Data) > 65535 {
		return nil, fmt.Errorf("two-byte packed field is too long")
	}
	token, err := encodePackedToken(m.TokenTransfer)
	if err != nil {
		return nil, err
	}
	if len(token) > 65535 {
		return nil, fmt.Errorf("packed token transfer is too long")
	}
	out := make([]byte, 0, 79+len(m.OnRamp)+len(m.OffRamp)+len(m.Sender)+len(m.Receiver)+len(m.DestinationBlob)+len(token)+len(m.Data))
	out = append(out, 1)
	out = binary.BigEndian.AppendUint64(out, uint64(m.SourceSelector))
	out = binary.BigEndian.AppendUint64(out, uint64(m.DestinationSelector))
	out = binary.BigEndian.AppendUint64(out, m.MessageNumber)
	out = binary.BigEndian.AppendUint32(out, m.ExecutionGasLimit)
	out = binary.BigEndian.AppendUint32(out, m.CCIPReceiveGasLimit)
	out = append(out, m.Finality[:]...)
	out = append(out, m.CCVAndExecutorHash[:]...)
	out = appendPacked8(out, m.OnRamp)
	out = appendPacked8(out, m.OffRamp)
	out = appendPacked8(out, m.Sender)
	out = appendPacked8(out, m.Receiver)
	out = appendPacked16(out, m.DestinationBlob)
	out = appendPacked16(out, token)
	out = appendPacked16(out, m.Data)
	return out, nil
}

func encodePackedToken(t *PackedTokenTransfer) ([]byte, error) {
	if t == nil {
		return nil, nil
	}
	if t.Version != 1 || t.Amount == nil || t.Amount.Sign() < 0 || t.Amount.BitLen() > 256 {
		return nil, fmt.Errorf("invalid packed token transfer")
	}
	if len(t.SourcePool) > 255 || len(t.SourceToken) > 255 || len(t.DestinationToken) > 255 || len(t.Receiver) > 255 || len(t.ExtraData) > 65535 {
		return nil, fmt.Errorf("packed token field is too long")
	}
	out := []byte{1}
	w := make([]byte, 32)
	t.Amount.FillBytes(w)
	out = append(out, w...)
	out = appendPacked8(out, t.SourcePool)
	out = appendPacked8(out, t.SourceToken)
	out = appendPacked8(out, t.DestinationToken)
	out = appendPacked8(out, t.Receiver)
	out = appendPacked16(out, t.ExtraData)
	return out, nil
}

func appendPacked8(out, value []byte) []byte {
	// #nosec G115 -- callers reject values longer than 255 bytes.
	out = append(out, byte(len(value)))
	return append(out, value...)
}

func appendPacked16(out, value []byte) []byte {
	// #nosec G115 -- callers reject values longer than 65535 bytes.
	out = binary.BigEndian.AppendUint16(out, uint16(len(value)))
	return append(out, value...)
}

func decodeExecution20(log core.Log) (Event, error) {
	if len(log.Topics) != 4 {
		return nil, decodeErr(ReasonTopics, "ExecutionStateChanged 2.0 has %d topics, want 4", len(log.Topics))
	}
	source, err := topicUint64(log.Topics[1])
	if err != nil {
		return nil, decodeErr(ReasonTopics, "source selector: %v", err)
	}
	seq, err := topicSequence(log.Topics[2])
	if err != nil {
		return nil, topicSequenceError(err)
	}
	d := eventDecoder(log.Data)
	state, err := d.uint8(0)
	if err != nil {
		return nil, layoutError("execution state", err)
	}
	if state != 2 && state != 3 {
		return nil, decodeErr(ReasonValue, "execution state %d", state)
	}
	returnData, err := d.dynamicBytes(abiWord, 0)
	if err != nil {
		return nil, layoutError("return data", err)
	}
	if err := d.requireExhausted(); err != nil {
		return nil, layoutError("execution", err)
	}
	if len(returnData) > 132 {
		return nil, decodeErr(ReasonValue, "return data is %d bytes", len(returnData))
	}
	return Execution{Version: core.Version20, MessageID: log.Topics[3], SourceSelector: core.ChainSelector(source), SequenceNumber: seq, State: state, ReturnData: returnData}, nil
}

func decodeExecution16(log core.Log) (Event, error) {
	if len(log.Topics) != 4 {
		return nil, decodeErr(ReasonTopics, "ExecutionStateChanged 1.6 has %d topics, want 4", len(log.Topics))
	}
	source, err := topicUint64(log.Topics[1])
	if err != nil {
		return nil, decodeErr(ReasonTopics, "source selector: %v", err)
	}
	seq, err := topicSequence(log.Topics[2])
	if err != nil {
		return nil, topicSequenceError(err)
	}
	d := eventDecoder(log.Data)
	messageHash, err := d.hash(0)
	if err != nil {
		return nil, layoutError("message hash", err)
	}
	state, err := d.uint8(abiWord)
	if err != nil {
		return nil, layoutError("execution state", err)
	}
	if state != 2 && state != 3 {
		return nil, decodeErr(ReasonValue, "execution state %d", state)
	}
	returnData, err := d.dynamicBytes(2*abiWord, 0)
	if err != nil {
		return nil, layoutError("return data", err)
	}
	gasUsed, err := d.bigInt(3 * abiWord)
	if err != nil {
		return nil, layoutError("gas used", err)
	}
	if err := d.requireExhausted(); err != nil {
		return nil, layoutError("execution", err)
	}
	return Execution{Version: core.Version16, MessageID: log.Topics[3], SourceSelector: core.ChainSelector(source), SequenceNumber: seq, State: state, ReturnData: returnData, MessageHash: messageHash, GasUsed: gasUsed}, nil
}

func layoutError(field string, err error) error {
	var de *DecodeError
	if errors.As(err, &de) {
		return err
	}
	return decodeErr(ReasonLayout, "%s: %w", field, err)
}

func topicSequenceError(err error) error {
	if errors.Is(err, errSequenceRange) {
		return decodeErr(ReasonValue, "%v", err)
	}
	return decodeErr(ReasonTopics, "sequence number: %v", err)
}

func keccak(data []byte) core.Hash {
	h := sha3.NewLegacyKeccak256()
	_, _ = h.Write(data)
	var out core.Hash
	h.Sum(out[:0])
	return out
}
