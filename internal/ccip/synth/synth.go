// Package synth generates deterministic, valid CCIP logs for tests and
// benchmarks.
package synth

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/big"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"golang.org/x/crypto/sha3"
)

const wordSize = 32

// Kind selects one of the five supported events.
type Kind uint8

const (
	Send16 Kind = iota
	Commit16
	Execution16
	Send20
	Execution20
)

// Config supplies the chains and contracts named by generated logs.
type Config struct {
	SourceChain         core.ChainID
	DestinationChain    core.ChainID
	SourceSelector      core.ChainSelector
	DestinationSelector core.ChainSelector
	OnRamp              core.Address
	OffRamp             core.Address
}

// Generated pairs a raw log with the values encoded into it.
type Generated struct {
	Log   core.Log
	Event ccip.Event
}

// HistoryConfig controls optional stages in a generated message history.
type HistoryConfig struct {
	Config
	Version        core.MessageVersion
	IncludeCommit  bool
	IncludeFailure bool
	IncludeSuccess bool
}

// History is a complete synthetic lifecycle in event order.
type History struct {
	Send       Generated
	Commit     *Generated
	Executions []Generated
}

// Generator is a deterministic generator with no shared state.
type Generator struct{ random *prng }

// New constructs a generator for seed.
func New(seed uint64) *Generator {
	return &Generator{random: &prng{state: seed}}
}

// Generate creates one event from a fresh generator.
func Generate(seed uint64, kind Kind, cfg Config) (Generated, error) {
	return New(seed).Generate(kind, cfg)
}

// GenerateAll creates one of each supported event in protocol order.
func GenerateAll(seed uint64, cfg Config) ([]Generated, error) {
	g := New(seed)
	result := make([]Generated, 0, 5)
	for _, kind := range []Kind{Send16, Commit16, Execution16, Send20, Execution20} {
		generated, err := g.Generate(kind, cfg)
		if err != nil {
			return nil, err
		}
		result = append(result, generated)
	}
	return result, nil
}

// GenerateHistory creates a send, an optional one-message commit root, and
// optional failed and successful execution attempts.
func GenerateHistory(seed uint64, cfg HistoryConfig) (History, error) {
	g := New(seed)
	return g.History(cfg)
}

// Generate creates the selected event and advances the generator.
func (g *Generator) Generate(kind Kind, cfg Config) (Generated, error) {
	switch kind {
	case Send16:
		return g.send16(cfg)
	case Commit16:
		return g.commit16(cfg, g.uint63(), g.hash(), false)
	case Execution16:
		return g.execution16(cfg, g.uint63(), g.hash(), g.hash(), 2)
	case Send20:
		return g.send20(cfg)
	case Execution20:
		return g.execution20(cfg, g.uint63(), g.hash(), 2)
	default:
		return Generated{}, fmt.Errorf("unknown synthetic event kind %d", kind)
	}
}

// History creates a connected lifecycle and advances the generator.
func (g *Generator) History(cfg HistoryConfig) (History, error) {
	var history History
	var err error
	switch cfg.Version {
	case core.Version16:
		history.Send, err = g.send16(cfg.Config)
	case core.Version20:
		history.Send, err = g.send20(cfg.Config)
	default:
		return history, fmt.Errorf("unsupported history version %q", cfg.Version)
	}
	if err != nil {
		return history, err
	}
	send := history.Send.Event.(ccip.Send)
	messageHash := g.hash()
	if cfg.Version == core.Version16 && cfg.IncludeCommit {
		commit, err := g.commit16(cfg.Config, send.SequenceNumber, messageHash, false)
		if err != nil {
			return history, err
		}
		history.Commit = &commit
	}
	if cfg.IncludeFailure {
		var generated Generated
		if cfg.Version == core.Version16 {
			generated, err = g.execution16(cfg.Config, send.SequenceNumber, send.MessageID, messageHash, 3)
		} else {
			generated, err = g.execution20(cfg.Config, send.SequenceNumber, send.MessageID, 3)
		}
		if err != nil {
			return history, err
		}
		history.Executions = append(history.Executions, generated)
	}
	if cfg.IncludeSuccess {
		var generated Generated
		if cfg.Version == core.Version16 {
			generated, err = g.execution16(cfg.Config, send.SequenceNumber, send.MessageID, messageHash, 2)
		} else {
			generated, err = g.execution20(cfg.Config, send.SequenceNumber, send.MessageID, 2)
		}
		if err != nil {
			return history, err
		}
		history.Executions = append(history.Executions, generated)
	}
	return history, nil
}

func (g *Generator) send20(cfg Config) (Generated, error) {
	sender := g.address()
	feeToken := g.address()
	sequence := g.uint63()
	requestedAmount := new(big.Int).SetUint64(g.random.Uint64())
	destinationAmount := new(big.Int).SetUint64(g.random.Uint64())
	if destinationAmount.Cmp(requestedAmount) == 0 {
		destinationAmount.Xor(destinationAmount, big.NewInt(1))
	}
	fee := new(big.Int).SetUint64(g.random.Uint64())
	var finality [4]byte
	switch g.random.uintN(4) {
	case 1:
		binary.BigEndian.PutUint32(finality[:], 0x00010000)
	case 2:
		binary.BigEndian.PutUint32(finality[:], g.random.uint32N(65535)+1)
	case 3:
		binary.BigEndian.PutUint32(finality[:], 0x00020000)
	}
	packed := ccip.PackedMessage{
		Version:             1,
		SourceSelector:      cfg.SourceSelector,
		DestinationSelector: cfg.DestinationSelector,
		MessageNumber:       sequence,
		ExecutionGasLimit:   g.random.Uint32(),
		CCIPReceiveGasLimit: g.random.Uint32(),
		Finality:            finality,
		CCVAndExecutorHash:  g.hash(),
		OnRamp:              paddedAddress(cfg.OnRamp),
		OffRamp:             cfg.OffRamp.Bytes(),
		Sender:              paddedAddress(sender),
		Receiver:            g.address().Bytes(),
		DestinationBlob:     g.bytes(12),
		Data:                g.bytes(48),
	}
	if g.random.uintN(2) == 1 {
		packed.TokenTransfer = &ccip.PackedTokenTransfer{
			Version:          1,
			Amount:           new(big.Int).Set(destinationAmount),
			SourcePool:       paddedAddress(g.address()),
			SourceToken:      paddedAddress(g.address()),
			DestinationToken: g.address().Bytes(),
			Receiver:         bytes.Clone(packed.Receiver),
			ExtraData:        g.bytes(40),
		}
	} else {
		requestedAmount.SetUint64(0)
	}
	encoded, err := ccip.EncodePackedMessage(packed)
	if err != nil {
		return Generated{}, err
	}
	messageID := hash(encoded)
	receipt := encodeReceipt(g.address(), g.random.Uint32(), g.random.Uint32(), fee, g.bytes(16))
	receipts := encodeDynamicArray([][]byte{receipt})
	blobs := encodeDynamicArray([][]byte{encodeBytes(g.bytes(10))})
	encodedTail := encodeBytes(encoded)
	headSize := 5 * wordSize
	data := encodeTuple([][]byte{
		addressWord(feeToken),
		bigWord(requestedAmount),
		offsetWord(headSize),
		offsetWord(headSize + len(encodedTail)),
		offsetWord(headSize + len(encodedTail) + len(receipts)),
	}, [][]byte{encodedTail, receipts, blobs})
	log := g.log(cfg.SourceChain, cfg.OnRamp, []core.Hash{
		mustHash(ccip.TopicMessageSent20),
		topicUint64(uint64(cfg.DestinationSelector)),
		topicAddress(sender),
		messageID,
	}, data)
	event := ccip.Send{
		Version:             core.Version20,
		MessageID:           messageID,
		SourceSelector:      cfg.SourceSelector,
		DestinationSelector: cfg.DestinationSelector,
		SequenceNumber:      sequence,
		Sender:              sender,
		Receiver:            bytes.Clone(packed.Receiver),
		FeeToken:            feeToken,
		FeeAmount:           new(big.Int).Set(fee),
		RequestedFinality:   ccip.ParseRequestedFinality(finality),
		PayloadLength:       len(packed.Data),
		BodyDecoded:         true,
	}
	if packed.TokenTransfer != nil {
		t := packed.TokenTransfer
		event.TokenTransfers = []ccip.TokenTransfer{{
			SourcePool:           bytes.Clone(t.SourcePool),
			SourceToken:          bytes.Clone(t.SourceToken),
			DestinationToken:     bytes.Clone(t.DestinationToken),
			Receiver:             bytes.Clone(t.Receiver),
			Amount:               new(big.Int).Set(t.Amount),
			AmountBeforePoolFees: new(big.Int).Set(requestedAmount),
			ExtraData:            bytes.Clone(t.ExtraData),
		}}
	}
	return Generated{Log: log, Event: event}, nil
}

func (g *Generator) send16(cfg Config) (Generated, error) {
	sequence := g.uint63()
	sender := g.address()
	feeToken := g.address()
	fee := new(big.Int).SetUint64(g.random.Uint64())
	nonce := g.random.Uint64()
	data := g.bytes(48)
	receiver := g.bytes(36)
	extraArgs := g.bytes(40)
	tokens := make([]token16, g.random.intN(3))
	for i := range tokens {
		tokens[i] = token16{
			sourcePool:       g.address(),
			destinationToken: g.bytes(36),
			extraData:        g.bytes(36),
			amount:           new(big.Int).SetUint64(g.random.Uint64()),
			destExecData:     g.bytes(36),
		}
	}
	messageID := computeMessageID16(cfg, sender, sequence, nonce, feeToken, fee, receiver, data, extraArgs, tokens)
	messageTuple := encodeMessage16(messageID, cfg, sender, sequence, nonce, data, receiver, extraArgs, feeToken, fee, new(big.Int).SetUint64(g.random.Uint64()), tokens)
	eventData := append(offsetWord(wordSize), messageTuple...)
	log := g.log(cfg.SourceChain, cfg.OnRamp, []core.Hash{
		mustHash(ccip.TopicMessageSent16),
		topicUint64(uint64(cfg.DestinationSelector)),
		topicUint64(sequence),
	}, eventData)
	var transfers []ccip.TokenTransfer
	if len(tokens) != 0 {
		transfers = make([]ccip.TokenTransfer, len(tokens))
	}
	for i, token := range tokens {
		transfers[i] = ccip.TokenTransfer{
			SourcePool:               token.sourcePool.Bytes(),
			DestinationToken:         bytes.Clone(token.destinationToken),
			Amount:                   new(big.Int).Set(token.amount),
			ExtraData:                bytes.Clone(token.extraData),
			DestinationExecutionData: bytes.Clone(token.destExecData),
		}
	}
	event := ccip.Send{
		Version:             core.Version16,
		MessageID:           messageID,
		SourceSelector:      cfg.SourceSelector,
		DestinationSelector: cfg.DestinationSelector,
		SequenceNumber:      sequence,
		Sender:              sender,
		Receiver:            bytes.Clone(receiver),
		FeeToken:            feeToken,
		FeeAmount:           new(big.Int).Set(fee),
		RequestedFinality:   ccip.RequestedFinality{Mode: core.RequestFinalized},
		TokenTransfers:      transfers,
		PayloadLength:       len(data),
		BodyDecoded:         true,
	}
	return Generated{Log: log, Event: event}, nil
}

func (g *Generator) commit16(cfg Config, sequence uint64, root core.Hash, blessed bool) (Generated, error) {
	rootTuple := encodeRoot16(cfg.SourceSelector, paddedAddress(cfg.OnRamp), sequence, sequence, root)
	roots := encodeDynamicArray([][]byte{rootTuple})
	emptyRoots := encodeDynamicArray(nil)
	priceUpdates := encodeTuple([][]byte{offsetWord(2 * wordSize), offsetWord(3 * wordSize)}, [][]byte{word(0), word(0)})
	headSize := 3 * wordSize
	var blessedRoots, unblessedRoots []byte
	if blessed {
		blessedRoots, unblessedRoots = roots, emptyRoots
	} else {
		blessedRoots, unblessedRoots = emptyRoots, roots
	}
	data := encodeTuple([][]byte{
		offsetWord(headSize),
		offsetWord(headSize + len(blessedRoots)),
		offsetWord(headSize + len(blessedRoots) + len(unblessedRoots)),
	}, [][]byte{blessedRoots, unblessedRoots, priceUpdates})
	log := g.log(cfg.DestinationChain, cfg.OffRamp, []core.Hash{mustHash(ccip.TopicCommitAccepted16)}, data)
	event := ccip.CommitReport{Roots: []ccip.MerkleRoot{{SourceSelector: cfg.SourceSelector, OnRamp: paddedAddress(cfg.OnRamp), MinSequence: sequence, MaxSequence: sequence, Root: root, Blessed: blessed}}}
	return Generated{Log: log, Event: event}, nil
}

func (g *Generator) execution20(cfg Config, sequence uint64, messageID core.Hash, state uint8) (Generated, error) {
	returnData := g.bytes(64)
	bytesTail := encodeBytes(returnData)
	data := encodeTuple([][]byte{word(uint64(state)), offsetWord(2 * wordSize)}, [][]byte{bytesTail})
	log := g.log(cfg.DestinationChain, cfg.OffRamp, []core.Hash{
		mustHash(ccip.TopicExecutionChanged20),
		topicUint64(uint64(cfg.SourceSelector)),
		topicUint64(sequence),
		messageID,
	}, data)
	event := ccip.Execution{Version: core.Version20, MessageID: messageID, SourceSelector: cfg.SourceSelector, SequenceNumber: sequence, State: state, ReturnData: bytes.Clone(returnData)}
	return Generated{Log: log, Event: event}, nil
}

func (g *Generator) execution16(cfg Config, sequence uint64, messageID, messageHash core.Hash, state uint8) (Generated, error) {
	returnData := g.bytes(64)
	gasUsed := new(big.Int).SetUint64(g.random.Uint64())
	bytesTail := encodeBytes(returnData)
	data := encodeTuple([][]byte{messageHash.Bytes(), word(uint64(state)), offsetWord(4 * wordSize), bigWord(gasUsed)}, [][]byte{bytesTail})
	log := g.log(cfg.DestinationChain, cfg.OffRamp, []core.Hash{
		mustHash(ccip.TopicExecutionChanged16),
		topicUint64(uint64(cfg.SourceSelector)),
		topicUint64(sequence),
		messageID,
	}, data)
	event := ccip.Execution{Version: core.Version16, MessageID: messageID, SourceSelector: cfg.SourceSelector, SequenceNumber: sequence, State: state, ReturnData: bytes.Clone(returnData), MessageHash: messageHash, GasUsed: new(big.Int).Set(gasUsed)}
	return Generated{Log: log, Event: event}, nil
}

type token16 struct {
	sourcePool       core.Address
	destinationToken []byte
	extraData        []byte
	amount           *big.Int
	destExecData     []byte
}

func encodeMessage16(messageID core.Hash, cfg Config, sender core.Address, sequence, nonce uint64, data, receiver, extraArgs []byte, feeToken core.Address, fee, feeValue *big.Int, tokens []token16) []byte {
	dataTail := encodeBytes(data)
	receiverTail := encodeBytes(receiver)
	extraTail := encodeBytes(extraArgs)
	tokenTail := encodeTokens16(tokens)
	headSize := 13 * wordSize
	return encodeTuple([][]byte{
		messageID.Bytes(),
		word(uint64(cfg.SourceSelector)),
		word(uint64(cfg.DestinationSelector)),
		word(sequence),
		word(nonce),
		addressWord(sender),
		offsetWord(headSize),
		offsetWord(headSize + len(dataTail)),
		offsetWord(headSize + len(dataTail) + len(receiverTail)),
		addressWord(feeToken),
		bigWord(fee),
		bigWord(feeValue),
		offsetWord(headSize + len(dataTail) + len(receiverTail) + len(extraTail)),
	}, [][]byte{dataTail, receiverTail, extraTail, tokenTail})
}

func encodeTokens16(tokens []token16) []byte {
	elements := make([][]byte, len(tokens))
	for i, token := range tokens {
		destination := encodeBytes(token.destinationToken)
		extra := encodeBytes(token.extraData)
		exec := encodeBytes(token.destExecData)
		headSize := 5 * wordSize
		elements[i] = encodeTuple([][]byte{
			addressWord(token.sourcePool),
			offsetWord(headSize),
			offsetWord(headSize + len(destination)),
			bigWord(token.amount),
			offsetWord(headSize + len(destination) + len(extra)),
		}, [][]byte{destination, extra, exec})
	}
	return encodeDynamicArray(elements)
}

func computeMessageID16(cfg Config, sender core.Address, sequence, nonce uint64, feeToken core.Address, fee *big.Int, receiver, data, extraArgs []byte, tokens []token16) core.Hash {
	typeHash := hash([]byte("EVM2AnyMessageHashV1"))
	metadata := append(typeHash.Bytes(), word(uint64(cfg.SourceSelector))...)
	metadata = append(metadata, word(uint64(cfg.DestinationSelector))...)
	metadata = append(metadata, addressWord(cfg.OnRamp)...)
	metadataHash := hash(metadata)
	fixed := append(addressWord(sender), word(sequence)...)
	fixed = append(fixed, word(nonce)...)
	fixed = append(fixed, addressWord(feeToken)...)
	fixed = append(fixed, bigWord(fee)...)
	fixedHash := hash(fixed)
	tokensHash := hash(append(offsetWord(wordSize), encodeTokens16(tokens)...))
	preimage := make([]byte, wordSize)
	preimage = append(preimage, metadataHash.Bytes()...)
	preimage = append(preimage, fixedHash.Bytes()...)
	preimage = append(preimage, hash(receiver).Bytes()...)
	preimage = append(preimage, hash(data).Bytes()...)
	preimage = append(preimage, tokensHash.Bytes()...)
	preimage = append(preimage, hash(extraArgs).Bytes()...)
	return hash(preimage)
}

func encodeRoot16(source core.ChainSelector, onRamp []byte, minSeq, maxSeq uint64, root core.Hash) []byte {
	onRampTail := encodeBytes(onRamp)
	return encodeTuple([][]byte{word(uint64(source)), offsetWord(5 * wordSize), word(minSeq), word(maxSeq), root.Bytes()}, [][]byte{onRampTail})
}

func encodeReceipt(issuer core.Address, gas, overhead uint32, fee *big.Int, extra []byte) []byte {
	extraTail := encodeBytes(extra)
	return encodeTuple([][]byte{addressWord(issuer), word(uint64(gas)), word(uint64(overhead)), bigWord(fee), offsetWord(5 * wordSize)}, [][]byte{extraTail})
}

func encodeDynamicArray(elements [][]byte) []byte {
	out := word(uint64(len(elements)))
	off := len(elements) * wordSize
	for _, element := range elements {
		out = append(out, offsetWord(off)...)
		off += len(element)
	}
	for _, element := range elements {
		out = append(out, element...)
	}
	return out
}

func encodeTuple(head, tails [][]byte) []byte {
	var out []byte
	for _, item := range head {
		out = append(out, item...)
	}
	for _, item := range tails {
		out = append(out, item...)
	}
	return out
}

func encodeBytes(value []byte) []byte {
	size := (len(value) + 31) &^ 31
	out := make([]byte, wordSize+size)
	copy(out[:wordSize], word(uint64(len(value))))
	copy(out[wordSize:], value)
	return out
}

func word(value uint64) []byte {
	out := make([]byte, wordSize)
	binary.BigEndian.PutUint64(out[24:], value)
	return out
}

func offsetWord(value int) []byte {
	// #nosec G115 -- encoder offsets are non-negative lengths of in-memory slices.
	return word(uint64(value))
}

func bigWord(value *big.Int) []byte {
	out := make([]byte, wordSize)
	value.FillBytes(out)
	return out
}

func addressWord(address core.Address) []byte {
	out := make([]byte, wordSize)
	copy(out[12:], address[:])
	return out
}

func paddedAddress(address core.Address) []byte { return addressWord(address) }

func topicUint64(value uint64) core.Hash {
	var out core.Hash
	binary.BigEndian.PutUint64(out[24:], value)
	return out
}

func topicAddress(address core.Address) core.Hash {
	var out core.Hash
	copy(out[12:], address[:])
	return out
}

func mustHash(value string) core.Hash {
	out, err := core.ParseHash(value)
	if err != nil {
		panic(err)
	}
	return out
}

func hash(value []byte) core.Hash {
	h := sha3.NewLegacyKeccak256()
	_, _ = h.Write(value)
	var out core.Hash
	h.Sum(out[:0])
	return out
}

func (g *Generator) bytes(max int) []byte {
	n := g.random.intN(max + 1)
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(g.random.Uint32() & 0xff)
	}
	return out
}

func (g *Generator) address() core.Address {
	var out core.Address
	for i := range out {
		out[i] = byte(g.random.Uint32() & 0xff)
	}
	return out
}

func (g *Generator) hash() core.Hash {
	var out core.Hash
	for i := range out {
		out[i] = byte(g.random.Uint32() & 0xff)
	}
	return out
}

func (g *Generator) uint63() uint64 { return g.random.Uint64() >> 1 }

// prng is SplitMix64. It is small, deterministic and local to one generator;
// generated values have no security role.
type prng struct{ state uint64 }

func (p *prng) Uint64() uint64 {
	p.state += 0x9e3779b97f4a7c15
	z := p.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (p *prng) Uint32() uint32 { return uint32(p.Uint64() >> 32) }

func (p *prng) uintN(n uint64) uint64 {
	if n == 0 {
		return 0
	}
	return p.Uint64() % n
}

func (p *prng) uint32N(n uint32) uint32 {
	if n == 0 {
		return 0
	}
	// #nosec G115 -- the modulus bounds the result to uint32.
	return uint32(p.Uint64() % uint64(n))
}

func (p *prng) intN(n int) int {
	if n <= 0 {
		return 0
	}
	// #nosec G115 -- n is positive and already represented as an int.
	modulus := uint64(n)
	// #nosec G115 -- the modulus bounds the result below the int n.
	return int(p.Uint64() % modulus)
}

func (g *Generator) log(chain core.ChainID, address core.Address, topics []core.Hash, data []byte) core.Log {
	return core.Log{
		ChainID:     chain,
		BlockNumber: g.random.Uint64() >> 1,
		BlockHash:   g.hash(),
		TxHash:      g.hash(),
		TxIndex:     g.random.Uint32() & math.MaxInt32,
		LogIndex:    g.random.Uint32() & math.MaxInt32,
		Address:     address,
		Topics:      append([]core.Hash(nil), topics...),
		Data:        bytes.Clone(data),
	}
}
