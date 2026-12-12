package ccip

import (
	"bytes"
	"errors"
	"math"
	"math/big"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Logs built word by word for the strictness and allocation tests. Each
// builder says which layout it produces; offsets are those of abi.encode
// unless the name says otherwise.

// assertLayoutCause checks that Decode refuses log as layout because of
// target.
func assertLayoutCause(t *testing.T, log core.Log, target error) {
	t.Helper()
	_, err := Decode(log)
	assertErrorReason(t, err, ReasonLayout)
	if !errors.Is(err, target) {
		t.Fatalf("error = %v, want one caused by %v", err, target)
	}
}

func send16Topics() []core.Hash {
	return []core.Hash{mustHash(TopicMessageSent16), topicHashUint64(22), topicHashUint64(33)}
}

// tokenAmounts16Log is a 1.6 send with count token amounts, each a five-word
// head with an amount of one followed by one zero word that its three empty
// byte values share. The message id is left zero.
func tokenAmounts16Log(count int) core.Log {
	base := abiWord
	sharedZero := base + 13*abiWord
	arrayBase := sharedZero + abiWord
	offsets := arrayBase + abiWord
	elements := offsets + count*abiWord
	elementSize := 6 * abiWord
	data := make([]byte, elements+count*elementSize)
	putWordInt(data, base)
	putWordUint64(data[base+2*abiWord:], 22)
	putWordUint64(data[base+3*abiWord:], 33)
	for _, w := range []int{base + 6*abiWord, base + 7*abiWord, base + 8*abiWord} {
		putWordInt(data[w:], sharedZero-base)
	}
	putWordInt(data[base+12*abiWord:], arrayBase-base)
	putWordInt(data[arrayBase:], count)
	for i := range count {
		head := elements + i*elementSize
		putWordInt(data[offsets+i*abiWord:], head-offsets)
		for _, w := range []int{head + abiWord, head + 2*abiWord, head + 4*abiWord} {
			putWordInt(data[w:], 5*abiWord)
		}
		putWordUint64(data[head+3*abiWord:], 1)
	}
	return core.Log{Topics: send16Topics(), Data: data}
}

// interleavedTokenAmounts16Log is tokenAmounts16Log(2) laid out so that the
// byte values of the first token are the first word of the second token's
// head (a zero source pool, read as a zero length). The values, and so the
// message id, are those of tokenAmounts16Log(2).
func interleavedTokenAmounts16Log(t *testing.T) core.Log {
	t.Helper()
	log := tokenAmounts16Log(2)
	d := abiDecoder{data: log.Data}
	elements, err := d.dynamicArrayElements(abiWord+12*abiWord, abiWord)
	if err != nil {
		t.Fatal(err)
	}
	first, second := elements[0], elements[1]
	if second != first+6*abiWord {
		t.Fatalf("unexpected layout %v", elements)
	}
	// Move the second token up by one word, over the first token's zero
	// word, and point the first token's values at its first word.
	copy(log.Data[first+5*abiWord:], log.Data[second:])
	log.Data = log.Data[:len(log.Data)-abiWord]
	offsetWordAt := abiWord + 13*abiWord + 2*abiWord + abiWord
	putWordInt(log.Data[offsetWordAt:], first+5*abiWord-(offsetWordAt-abiWord))
	canonical := withMessageID16(t, tokenAmounts16Log(2))
	copy(log.Data[abiWord:], canonical.Data[abiWord:2*abiWord])
	return log
}

// interleavedRootsCommit16 is a commit report with two blessed roots whose
// first OnRamp value is the first word of the second root (a zero source
// selector, read as a zero length).
func interleavedRootsCommit16() core.Log {
	root := func(onRampOffset int) []byte {
		return joinWords(uint64Word(0), offsetWord(onRampOffset), uint64Word(1), uint64Word(1), make([]byte, abiWord))
	}
	array := joinWords(uint64Word(2), offsetWord(2*abiWord), offsetWord(2*abiWord+5*abiWord), root(5*abiWord), root(5*abiWord), uint64Word(0))
	return commit16(array, uint64Word(0))
}

// interleavedReceipts20Log is a 2.0 send with two receipts at A and A+160:
// the first receipt's extraArgs offset is 160, so its length word (zero) is
// the second receipt's issuer word.
func interleavedReceipts20Log() core.Log {
	receipt := joinWords(uint64Word(0), uint32Word(1), uint32Word(2), uint64Word(3), offsetWord(5*abiWord))
	array := joinWords(uint64Word(2), offsetWord(2*abiWord), offsetWord(2*abiWord+5*abiWord), receipt, receipt, uint64Word(0))
	return send20Raw(uint64Word(0), array, uint64Word(0))
}

// withMessageID16 writes into the header of a 1.6 send the id that the
// OnRamp would have computed for it.
func withMessageID16(t *testing.T, log core.Log) core.Log {
	t.Helper()
	base := message16Base(t, log.Data)
	m, err := decodeMessage16(abiDecoder{data: log.Data}, base)
	if err != nil {
		t.Fatalf("decode message: %v", err)
	}
	id, err := messageID16(m, log.Address)
	if err != nil {
		t.Fatalf("message id: %v", err)
	}
	copy(log.Data[base:], id[:])
	return log
}

// largestSharedTokenBytes16Log is a valid 1.6 send with count token amounts
// whose three byte values all point at one shared value, as long as the
// allocation budget allows.
func largestSharedTokenBytes16Log(t *testing.T, count int) core.Log {
	t.Helper()
	var largest core.Log
	for byteCount := 0; ; byteCount++ {
		if byteCount > 4096 {
			t.Fatal("the allocation budget was never reached")
		}
		log := repeatedTokenBytes16Log(count, byteCount)
		_, err := decodeMessage16(abiDecoder{data: log.Data}, message16Base(t, log.Data))
		if errors.Is(err, errAllocationBudget) {
			break
		}
		if err != nil {
			t.Fatalf("decode message: %v", err)
		}
		largest = log
	}
	if largest.Data == nil {
		t.Fatal("no shared value fits the budget")
	}
	return withMessageID16(t, largest)
}

// commit16 lays out a commit report as head, empty price updates, blessed
// roots, unblessed roots.
func commit16(blessed, unblessed []byte) core.Log {
	price := joinWords(uint64Word(2*abiWord), uint64Word(3*abiWord), uint64Word(0), uint64Word(0))
	head := 3 * abiWord
	data := encodeTuple([][]byte{
		offsetWord(head + len(price)),
		offsetWord(head + len(price) + len(blessed)),
		offsetWord(head),
	}, [][]byte{price, blessed, unblessed})
	return core.Log{Topics: []core.Hash{mustHash(TopicCommitAccepted16)}, Data: data}
}

// rootsCommit16 is a commit report with count distinct blessed roots.
func rootsCommit16(count int) core.Log {
	elements := make([][]byte, count)
	for i := range elements {
		var root core.Hash
		root[0] = byte(i)
		elements[i] = encodeTuple([][]byte{
			uint64Word(1), offsetWord(5 * abiWord), uint64Word(uint64(i)), uint64Word(uint64(i)), root[:],
		}, [][]byte{encodeBytes(addressWord(testCoreAddress(0x11)))})
	}
	return commit16(encodeDynamicTestArray(elements...), uint64Word(0))
}

// overlappingRootsCommit16 is a commit report whose blessed and unblessed
// lists are one array of count roots that all point at one tuple.
func overlappingRootsCommit16(count int) core.Log {
	array := make([]byte, abiWord+count*abiWord)
	putWordInt(array, count)
	for i := range count {
		putWordInt(array[abiWord+i*abiWord:], count*abiWord)
	}
	array = append(array, joinWords(uint64Word(0), offsetWord(5*abiWord), uint64Word(0), uint64Word(0), uint64Word(0), uint64Word(0))...)
	log := commit16(array, nil)
	putWordUint64(log.Data[abiWord:], binaryWord(log.Data[:abiWord]))
	return log
}

// sharedOnRampRootsCommit16 is a commit report with count blessed roots, each
// with its own head, whose OnRamp values all point at one value of byteCount
// bytes.
func sharedOnRampRootsCommit16(count, byteCount int) core.Log {
	heads := abiWord + count*abiWord
	blob := heads + count*5*abiWord
	padded, _ := paddedSize(byteCount)
	array := make([]byte, blob+abiWord+padded)
	putWordInt(array, count)
	for i := range count {
		head := heads + i*5*abiWord
		putWordInt(array[abiWord+i*abiWord:], head-abiWord)
		putWordInt(array[head+abiWord:], blob-head)
	}
	putWordInt(array[blob:], byteCount)
	for i := range byteCount {
		array[blob+abiWord+i] = 0x5a
	}
	return commit16(array, uint64Word(0))
}

// shortRootCommit16 is a commit report whose one blessed root is the last four
// words of the data: a zero source selector, an OnRamp offset of zero, and
// sequence numbers above 2^63 - 1.
func shortRootCommit16() core.Log {
	array := joinWords(uint64Word(1), uint64Word(abiWord),
		uint64Word(0), uint64Word(0), uint64Word(uint64(math.MaxInt64)+1), uint64Word(uint64(math.MaxInt64)+1))
	log := commit16(uint64Word(0), array)
	// Swap the two lists so that the short root is the blessed one and ends
	// the data.
	blessed := binaryWord(log.Data[:abiWord])
	unblessed := binaryWord(log.Data[abiWord : 2*abiWord])
	putWordUint64(log.Data, unblessed)
	putWordUint64(log.Data[abiWord:], blessed)
	return log
}

type priceUpdateLayout struct {
	tokenAddress, tokenPrice, gasSelector, gasPrice int
}

// commitPriceUpdatesFirst16 is a commit report with no roots whose price
// updates, one token price and one gas price, come before both root lists.
func commitPriceUpdatesFirst16() (core.Log, priceUpdateLayout) {
	head := 3 * abiWord
	tokens := joinWords(uint64Word(1), addressWord(testCoreAddress(0x44)), uint64Word(9))
	gas := joinWords(uint64Word(1), uint64Word(5), uint64Word(7))
	price := encodeTuple([][]byte{offsetWord(2 * abiWord), offsetWord(2*abiWord + len(tokens))}, [][]byte{tokens, gas})
	empty := uint64Word(0)
	data := encodeTuple([][]byte{
		offsetWord(head + len(price)),
		offsetWord(head + len(price) + len(empty)),
		offsetWord(head),
	}, [][]byte{price, empty, empty})
	tokenItem := head + 2*abiWord + abiWord
	gasItem := head + 2*abiWord + len(tokens) + abiWord
	return core.Log{Topics: []core.Hash{mustHash(TopicCommitAccepted16)}, Data: data}, priceUpdateLayout{
		tokenAddress: tokenItem,
		tokenPrice:   tokenItem + abiWord,
		gasSelector:  gasItem,
		gasPrice:     gasItem + abiWord,
	}
}

// receipts20Log is a 2.0 send with an empty message, no verifier blobs, and
// count receipts that either have heads of their own or all point at one
// tuple. Its message id is zero, so it fails with message_id once the data
// is read.
func receipts20Log(count int, shared bool) core.Log {
	receipt := joinWords(addressWord(testCoreAddress(0x33)), uint32Word(1), uint32Word(2), uint64Word(3), offsetWord(5*abiWord), uint64Word(0))
	array := make([]byte, abiWord+count*abiWord)
	putWordInt(array, count)
	tuples := 1
	if !shared {
		tuples = count
	}
	for i := range count {
		element := count * abiWord
		if !shared {
			element += i * len(receipt)
		}
		putWordInt(array[abiWord+i*abiWord:], element)
	}
	for range tuples {
		array = append(array, receipt...)
	}
	return send20Raw(uint64Word(0), array, uint64Word(0))
}

func overlappingReceipts20Log(count int) core.Log { return receipts20Log(count, true) }

// shortReceiptSend20 is a 2.0 send whose one receipt is the last four words of
// the data.
func shortReceiptSend20() core.Log {
	return send20Raw(uint64Word(0), joinWords(uint64Word(1), uint64Word(abiWord), make([]byte, 4*abiWord)), uint64Word(0))
}

// send20Raw lays out a 2.0 send as head, encoded message, verifier blobs,
// receipts, with a zero fee token, sender and message id.
func send20Raw(encodedTail, receipts, blobs []byte) core.Log {
	head := 5 * abiWord
	data := encodeTuple([][]byte{
		addressWord(core.Address{}), uint64Word(0),
		offsetWord(head),
		offsetWord(head + len(encodedTail) + len(blobs)),
		offsetWord(head + len(encodedTail)),
	}, [][]byte{encodedTail, blobs, receipts})
	return core.Log{Topics: []core.Hash{mustHash(TopicMessageSent20), topicHashUint64(22), {}, {}}, Data: data}
}

// send20BlobsBeforeReceipts lays the tails of a canonical 2.0 send out again
// as encoded message, verifier blobs, receipts.
func send20BlobsBeforeReceipts(t *testing.T, log core.Log) core.Log {
	t.Helper()
	log = cloneLog(log)
	d := abiDecoder{data: log.Data}
	var offsets [3]int
	for i := range offsets {
		off, err := d.relativeOffset((2+i)*abiWord, 0)
		if err != nil {
			t.Fatal(err)
		}
		offsets[i] = off
	}
	if offsets[0] >= offsets[1] || offsets[1] >= offsets[2] {
		t.Fatalf("tails are not in canonical order: %v", offsets)
	}
	encoded := log.Data[offsets[0]:offsets[1]]
	receipts := log.Data[offsets[1]:offsets[2]]
	blobs := log.Data[offsets[2]:]
	head := 5 * abiWord
	log.Data = encodeTuple([][]byte{
		log.Data[:abiWord], log.Data[abiWord : 2*abiWord],
		offsetWord(head),
		offsetWord(head + len(encoded) + len(blobs)),
		offsetWord(head + len(encoded)),
	}, [][]byte{encoded, blobs, receipts})
	return log
}

// largestSend20Log is a valid 2.0 send whose packed message fills every
// variable field to its largest length.
func largestSend20Log(t *testing.T) core.Log {
	t.Helper()
	emitter := testCoreAddress(0x77)
	sender := testCoreAddress(0x88)
	filled := func(n int, fill byte) []byte { return bytes.Repeat([]byte{fill}, n) }
	packed := PackedMessage{
		Version:             1,
		SourceSelector:      11,
		DestinationSelector: 22,
		MessageNumber:       33,
		OnRamp:              addressWord(emitter),
		OffRamp:             filled(255, 1),
		Sender:              addressWord(sender),
		Receiver:            filled(255, 2),
		DestinationBlob:     filled(65535, 3),
		Data:                filled(65535, 4),
		TokenTransfer: &PackedTokenTransfer{
			Version:          1,
			Amount:           big.NewInt(1),
			SourcePool:       filled(32, 5),
			SourceToken:      filled(32, 6),
			DestinationToken: filled(255, 7),
			Receiver:         filled(255, 8),
			ExtraData:        filled(65535-613, 9),
		},
	}
	encoded, err := EncodePackedMessage(packed)
	if err != nil {
		t.Fatal(err)
	}
	receipt := encodeTuple([][]byte{addressWord(testCoreAddress(0x33)), uint32Word(1), uint32Word(2), uint64Word(3), offsetWord(5 * abiWord)}, [][]byte{encodeBytes(filled(1024, 10))})
	log := send20Raw(encodeBytes(encoded), encodeDynamicTestArray(receipt), encodeDynamicTestArray(encodeBytes(filled(1024, 11))))
	log.Address = emitter
	copy(log.Topics[2][12:], sender[:])
	log.Topics[3] = keccak(encoded)
	return log
}

func execution20WithReturnData(log core.Log, value []byte) core.Log {
	log = cloneLog(log)
	log.Data = encodeTuple([][]byte{uint64Word(2), offsetWord(2 * abiWord)}, [][]byte{encodeBytes(value)})
	return log
}

func execution16WithReturnData(n int) core.Log {
	data := encodeTuple([][]byte{make([]byte, abiWord), uint64Word(2), offsetWord(4 * abiWord), uint64Word(0)}, [][]byte{encodeBytes(bytes.Repeat([]byte{0x42}, n))})
	return core.Log{Topics: []core.Hash{mustHash(TopicExecutionChanged16), topicHashUint64(1), topicHashUint64(2), {}}, Data: data}
}

func binaryWord(word []byte) uint64 {
	value, err := (abiDecoder{data: word}).uint64(0)
	if err != nil {
		panic(err)
	}
	return value
}

func putWordInt(word []byte, value int) {
	// #nosec G115 -- test offsets, lengths and counts are small and non-negative.
	putWordUint64(word, uint64(value))
}
