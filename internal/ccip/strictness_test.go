package ccip

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"runtime"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestStrictness(t *testing.T) {
	exec20 := goldenLog(t, readGolden(t, "../../fixtures/golden/v2_0/execution_state_changed/ethereum-1.json"))
	send20 := goldenLog(t, readGolden(t, "../../fixtures/golden/v2_0/ccip_message_sent/base-1.json"))
	tokenSend20 := goldenLog(t, readGolden(t, "../../fixtures/golden/v2_0/ccip_message_sent/ethereum-1.json"))
	send16 := goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/ccip_message_sent/sepolia-2.json"))
	commit16 := goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/commit_report_accepted/ethereum-2.json"))
	exec16 := goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/execution_state_changed/ethereum-1.json"))

	t.Run("wrong topic count", func(t *testing.T) {
		log := cloneLog(exec20)
		log.Topics = log.Topics[:3]
		assertDecodeReason(t, log, ReasonTopics)
	})
	t.Run("indexed high bytes", func(t *testing.T) {
		log := cloneLog(exec20)
		log.Topics[1][0] = 1
		assertDecodeReason(t, log, ReasonTopics)
	})
	t.Run("indexed address high bytes", func(t *testing.T) {
		log := cloneLog(send20)
		log.Topics[2][0] = 1
		assertDecodeReason(t, log, ReasonTopics)
	})
	t.Run("uint64 data word high bytes", func(t *testing.T) {
		log := cloneLog(send16)
		base := message16Base(t, log.Data)
		log.Data[base+abiWord] = 1
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("narrow data word high bytes", func(t *testing.T) {
		log := cloneLog(exec20)
		log.Data[0] = 1
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("address word high bytes", func(t *testing.T) {
		log := cloneLog(send20)
		log.Data[0] = 1
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("uint32 word high bytes", func(t *testing.T) {
		log := cloneLog(send20)
		d := abiDecoder{data: log.Data}
		elements, err := d.dynamicArrayElements(3*abiWord, 0)
		if err != nil || len(elements) == 0 {
			t.Fatalf("locate receipt: %v", err)
		}
		log.Data[elements[0]+abiWord] = 1
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("non-zero dynamic padding", func(t *testing.T) {
		log := cloneLog(send20)
		d := abiDecoder{data: log.Data}
		off, err := d.relativeOffset(4*abiWord, 0)
		if err != nil {
			t.Fatal(err)
		}
		elements, err := d.dynamicArrayElements(4*abiWord, 0)
		if err != nil || len(elements) == 0 {
			t.Fatalf("verifier blobs at %d: %v", off, err)
		}
		n, err := d.uint64(elements[0])
		if err != nil {
			t.Fatal(err)
		}
		// #nosec G115 -- n was read from a fixture and is a short length.
		log.Data[elements[0]+abiWord+int(n)] = 1
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("missing final padding", func(t *testing.T) {
		log := cloneLog(send20)
		log.Data = log.Data[:len(log.Data)-1]
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("unaligned offset", func(t *testing.T) {
		// Read from byte 72, the length word is zero and its padding ends
		// exactly at the end of the data: only the alignment rule refuses it.
		log := cloneLog(exec20)
		log.Data = joinWords(uint64Word(2), uint64Word(72), make([]byte, 2*abiWord))
		assertDecodeReason(t, log, ReasonLayout)
		putWordUint64(log.Data[abiWord:], 2*abiWord)
		log.Data = log.Data[:3*abiWord]
		if _, err := Decode(log); err != nil {
			t.Fatalf("aligned control case: %v", err)
		}
	})
	t.Run("non-zero padding after dynamic bytes", func(t *testing.T) {
		log := execution20WithReturnData(exec20, []byte{1, 2, 3})
		if _, err := Decode(log); err != nil {
			t.Fatalf("control case: %v", err)
		}
		log.Data[len(log.Data)-1] = 1
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("missing final padding after dynamic bytes", func(t *testing.T) {
		log := execution20WithReturnData(exec20, []byte{1, 2, 3})
		log.Data = log.Data[:len(log.Data)-(abiWord-3)]
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("offset outside data", func(t *testing.T) {
		log := cloneLog(exec20)
		binary.BigEndian.PutUint64(log.Data[56:64], uint64(len(log.Data)+32))
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("length outside data", func(t *testing.T) {
		log := cloneLog(exec20)
		binary.BigEndian.PutUint64(log.Data[88:96], uint64(len(log.Data)+1))
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("sequence exceeds int64", func(t *testing.T) {
		log := cloneLog(exec20)
		binary.BigEndian.PutUint64(log.Topics[2][24:], uint64(math.MaxInt64)+1)
		assertDecodeReason(t, log, ReasonValue)
	})
	t.Run("invalid execution state", func(t *testing.T) {
		log := cloneLog(exec20)
		log.Data[31] = 1
		assertDecodeReason(t, log, ReasonValue)
	})
	t.Run("1.6 invalid execution state", func(t *testing.T) {
		log := cloneLog(exec16)
		log.Data[2*abiWord-1] = 1
		assertDecodeReason(t, log, ReasonValue)
	})
	t.Run("2.0 return data limit", func(t *testing.T) {
		log := cloneLog(exec20)
		value := bytes.Repeat([]byte{0x55}, 133)
		log.Data = encodeTuple([][]byte{uint64Word(2), offsetWord(2 * abiWord)}, [][]byte{encodeBytes(value)})
		assertDecodeReason(t, log, ReasonValue)
		if _, err := Decode(execution20WithReturnData(exec20, value[:132])); err != nil {
			t.Fatalf("132 bytes of return data refused: %v", err)
		}
	})
	t.Run("root minimum after maximum", func(t *testing.T) {
		log := cloneLog(commit16)
		d := abiDecoder{data: log.Data}
		elements, err := d.dynamicArrayElements(abiWord, 0)
		if err != nil || len(elements) != 1 {
			t.Fatalf("locate root: %v", err)
		}
		putWordUint64(log.Data[elements[0]+2*abiWord:], 2)
		putWordUint64(log.Data[elements[0]+3*abiWord:], 1)
		assertDecodeReason(t, log, ReasonValue)
	})
	t.Run("root sequence exceeds int64", func(t *testing.T) {
		log := cloneLog(commit16)
		elements, err := (abiDecoder{data: log.Data}).dynamicArrayElements(abiWord, 0)
		if err != nil || len(elements) != 1 {
			t.Fatalf("locate root: %v", err)
		}
		putWordUint64(log.Data[elements[0]+2*abiWord:], uint64(math.MaxInt64)+1)
		putWordUint64(log.Data[elements[0]+3*abiWord:], uint64(math.MaxInt64)+1)
		assertDecodeReason(t, log, ReasonValue)
	})
	t.Run("root maximum sequence exceeds int64", func(t *testing.T) {
		log := cloneLog(commit16)
		elements, err := (abiDecoder{data: log.Data}).dynamicArrayElements(abiWord, 0)
		if err != nil || len(elements) != 1 {
			t.Fatalf("locate root: %v", err)
		}
		putWordUint64(log.Data[elements[0]+3*abiWord:], uint64(math.MaxInt64)+1)
		assertDecodeReason(t, log, ReasonValue)
	})
	t.Run("1.6 header sequence exceeds int64", func(t *testing.T) {
		// The topic keeps its valid sequence number: without the range check
		// the header would be refused as a mismatch instead.
		log := cloneLog(send16)
		base := message16Base(t, log.Data)
		putWordUint64(log.Data[base+3*abiWord:], uint64(math.MaxInt64)+1)
		assertDecodeReason(t, log, ReasonValue)
	})
	t.Run("receipt fee sum exceeds uint256", func(t *testing.T) {
		log := cloneLog(send20)
		elements, err := (abiDecoder{data: log.Data}).dynamicArrayElements(3*abiWord, 0)
		if err != nil || len(elements) < 2 {
			t.Fatalf("locate receipts: %v", err)
		}
		for _, base := range elements[:2] {
			for i := range abiWord {
				log.Data[base+3*abiWord+i] = 0xff
			}
		}
		assertDecodeReason(t, log, ReasonValue)
	})

	t.Run("2.0 message id", func(t *testing.T) {
		log := cloneLog(send20)
		log.Topics[3][0] ^= 1
		assertDecodeReason(t, log, ReasonMessageID)
	})
	t.Run("2.0 destination mismatch", func(t *testing.T) {
		log := cloneLog(send20)
		packed := packedBytesInLog(t, &log)
		packed[16] ^= 1
		log.Topics[3] = keccak(packed)
		assertDecodeReason(t, log, ReasonMismatch)
	})
	t.Run("2.0 sender mismatch", func(t *testing.T) {
		log := cloneLog(send20)
		packed := packedBytesInLog(t, &log)
		starts := packedAddressStarts(t, packed)
		senderStart := starts[2]
		packed[senderStart+31] ^= 1
		log.Topics[3] = keccak(packed)
		assertDecodeReason(t, log, ReasonMismatch)
	})
	t.Run("2.0 OnRamp mismatch", func(t *testing.T) {
		log := cloneLog(send20)
		packed := packedBytesInLog(t, &log)
		onRampStart := packedAddressStarts(t, packed)[0]
		packed[onRampStart+31] ^= 1
		log.Topics[3] = keccak(packed)
		assertDecodeReason(t, log, ReasonMismatch)
	})
	t.Run("2.0 token version", func(t *testing.T) {
		log := cloneLog(tokenSend20)
		packed := packedBytesInLog(t, &log)
		tokenStart := packedTokenStart(t, packed)
		packed[tokenStart] = 2
		log.Topics[3] = keccak(packed)
		assertDecodeReason(t, log, ReasonValue)
	})
	t.Run("packed message number exceeds int64", func(t *testing.T) {
		log := cloneLog(send20)
		packed := packedBytesInLog(t, &log)
		packed[17] |= 0x80
		log.Topics[3] = keccak(packed)
		assertDecodeReason(t, log, ReasonValue)
	})
	t.Run("packed sender high bytes", func(t *testing.T) {
		log := cloneLog(send20)
		packed := packedBytesInLog(t, &log)
		packed[packedAddressStarts(t, packed)[2]] = 1
		log.Topics[3] = keccak(packed)
		assertDecodeReason(t, log, ReasonMismatch)
	})
	t.Run("packed OnRamp high bytes", func(t *testing.T) {
		log := cloneLog(send20)
		packed := packedBytesInLog(t, &log)
		packed[packedAddressStarts(t, packed)[0]] = 1
		log.Topics[3] = keccak(packed)
		assertDecodeReason(t, log, ReasonMismatch)
	})
	t.Run("packed field leaves bytes", func(t *testing.T) {
		log := cloneLog(tokenSend20)
		packed := packedBytesInLog(t, &log)
		tokenStart := packedTokenStart(t, packed)
		outerLength := binary.BigEndian.Uint16(packed[tokenStart-2 : tokenStart])
		binary.BigEndian.PutUint16(packed[tokenStart-2:tokenStart], outerLength+1)
		log.Topics[3] = keccak(packed)
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("unknown packed version", func(t *testing.T) {
		log := cloneLog(send20)
		packed := packedBytesInLog(t, &log)
		packed[0] = 2
		log.Topics[3] = keccak(packed)
		event, err := Decode(log)
		if err != nil {
			t.Fatal(err)
		}
		got := event.(Send)
		if got.BodyDecoded || got.RequestedFinality.Mode != core.RequestFinalized {
			t.Fatalf("unknown version decoded as %#v", got)
		}
	})
	t.Run("unknown packed version returns zero", func(t *testing.T) {
		data := make([]byte, 79)
		data[0] = 2
		got, err := DecodePackedMessage(data)
		assertErrorReason(t, err, ReasonValue)
		if !reflect.DeepEqual(got, PackedMessage{}) {
			t.Fatalf("partial packed message returned: %#v", got)
		}
	})

	t.Run("1.6 header mismatch", func(t *testing.T) {
		log := cloneLog(send16)
		base := message16Base(t, log.Data)
		log.Data[base+2*abiWord+31] ^= 1
		assertDecodeReason(t, log, ReasonMismatch)
	})
	t.Run("1.6 header sequence mismatch", func(t *testing.T) {
		log := cloneLog(send16)
		base := message16Base(t, log.Data)
		log.Data[base+3*abiWord+31] ^= 1
		assertDecodeReason(t, log, ReasonMismatch)
	})
	t.Run("1.6 message id", func(t *testing.T) {
		log := cloneLog(send16)
		base := message16Base(t, log.Data)
		log.Data[base+5*abiWord+31] ^= 1
		assertDecodeReason(t, log, ReasonMessageID)
	})

	for name, original := range map[string]core.Log{
		"2.0 send":      send20,
		"2.0 execution": exec20,
		"1.6 send":      send16,
		"1.6 commit":    commit16,
		"1.6 execution": exec16,
	} {
		t.Run(name+" trailing event data", func(t *testing.T) {
			log := cloneLog(original)
			log.Data = append(log.Data, make([]byte, abiWord)...)
			assertDecodeReason(t, log, ReasonLayout)
		})
	}
}

// TestDecodeAllocationBound measures what Decode allocates for inputs built
// to make it allocate much: elements that share one encoding, and the
// largest valid events of each kind. The bound is eight times the size of
// the log plus a constant (docs/spec/ARCHITECTURE.md 20.6).
func TestDecodeAllocationBound(t *testing.T) {
	tests := []struct {
		name string
		log  func(*testing.T) core.Log
		want DecodeReason // empty: the log decodes
	}{
		{"1.6 send whose token amounts share one tuple", func(*testing.T) core.Log { return overlappingTokenAmounts16Log(32700) }, ReasonLayout},
		{"commit report whose roots share one tuple in both lists", func(*testing.T) core.Log { return overlappingRootsCommit16(32700) }, ReasonLayout},
		{"2.0 send whose receipts share one tuple", func(*testing.T) core.Log { return overlappingReceipts20Log(32700) }, ReasonLayout},
		{"1.6 send with the most token amounts", func(t *testing.T) core.Log { return withMessageID16(t, tokenAmounts16Log(5400)) }, ""},
		{"1.6 send whose token values share bytes up to the budget", func(t *testing.T) core.Log { return largestSharedTokenBytes16Log(t, 2048) }, ""},
		{"2.0 send with the largest packed message", largestSend20Log, ""},
		{"1.6 execution with a megabyte of return data", func(t *testing.T) core.Log { return execution16WithReturnData(1 << 20) }, ""},
		{"commit report with the most roots", func(*testing.T) core.Log { return rootsCommit16(5400) }, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			log := test.log(t)
			var err error
			allocated := allocatedBytes(func() { _, err = Decode(log) })
			if test.want == "" && err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if test.want != "" {
				assertErrorReason(t, err, test.want)
			}
			limit := uint64(8*logWireSize(log) + allocationSlack) // #nosec G115 -- a size is non-negative.
			if allocated > limit {
				t.Fatalf("Decode allocated %d bytes for a %d-byte log; limit %d", allocated, logWireSize(log), limit)
			}
			t.Logf("%d bytes allocated for a %d-byte log (%.2f times)", allocated, logWireSize(log), float64(allocated)/float64(logWireSize(log)))
		})
	}
}

func TestAllocationBudgets(t *testing.T) {
	t.Run("1.6 token values", func(t *testing.T) {
		log := repeatedTokenBytes16Log(12, 64<<10)
		assertLayoutCause(t, log, errAllocationBudget)
	})
	t.Run("1.6 token values above twice the data", func(t *testing.T) {
		// 3072 bytes of data; the copies and the canonical token encoding
		// take 2304 + 4672 = 6976 bytes, more than 2*3072 + 64 = 6208.
		log := repeatedTokenBytes16Log(8, 96)
		if len(log.Data) != 3072 {
			t.Fatalf("data is %d bytes", len(log.Data))
		}
		assertLayoutCause(t, log, errAllocationBudget)
	})
	t.Run("1.6 token values at the budget", func(t *testing.T) {
		if _, err := Decode(largestSharedTokenBytes16Log(t, 8)); err != nil {
			t.Fatalf("Decode: %v", err)
		}
	})
	t.Run("commit root OnRamps shared between roots", func(t *testing.T) {
		assertLayoutCause(t, sharedOnRampRootsCommit16(64, 4<<10), errElementOrder)
	})
}

// TestTupleHeads checks that every element of an array of tuples has its
// whole head inside the data, and that heads neither overlap nor go back.
func TestTupleHeads(t *testing.T) {
	t.Run("1.6 send needs all thirteen head words", func(t *testing.T) {
		// Read without the head check, the sequence number would be refused
		// as a value before the missing word is reached.
		data := make([]byte, abiWord+12*abiWord)
		putWordUint64(data, abiWord)
		putWordUint64(data[abiWord+3*abiWord:], uint64(math.MaxInt64)+1)
		log := core.Log{Topics: []core.Hash{mustHash(TopicMessageSent16), topicHashUint64(22), topicHashUint64(33)}, Data: data}
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("1.6 token amount head outside the data", func(t *testing.T) {
		log := overlappingTokenAmounts16Log(1)
		arrayBase, err := (abiDecoder{data: log.Data}).relativeOffset(abiWord+12*abiWord, abiWord)
		if err != nil {
			t.Fatal(err)
		}
		arrayOffsets := arrayBase + abiWord
		putWordInt(log.Data[arrayOffsets:], len(log.Data)-4*abiWord-arrayOffsets)
		assertLayoutCause(t, log, errTupleHeadOutside)
	})
	t.Run("commit root head outside the data", func(t *testing.T) {
		// The root has four words: a zero source selector, an OnRamp offset of
		// zero (its length is that zero word), and a minimum sequence number
		// that would be refused as a value if the head check were missing.
		log := shortRootCommit16()
		assertLayoutCause(t, log, errTupleHeadOutside)
	})
	t.Run("receipt head outside the data", func(t *testing.T) {
		assertLayoutCause(t, shortReceiptSend20(), errTupleHeadOutside)
	})
	t.Run("1.6 token amounts share a head", func(t *testing.T) {
		assertLayoutCause(t, overlappingTokenAmounts16Log(2), errElementOrder)
	})
	t.Run("commit roots share a head", func(t *testing.T) {
		assertLayoutCause(t, overlappingRootsCommit16(2), errElementOrder)
	})
	t.Run("receipts share a head", func(t *testing.T) {
		assertLayoutCause(t, overlappingReceipts20Log(2), errElementOrder)
	})
	t.Run("distinct heads are accepted", func(t *testing.T) {
		if _, err := Decode(withMessageID16(t, tokenAmounts16Log(3))); err != nil {
			t.Fatalf("1.6 send: %v", err)
		}
		if _, err := Decode(rootsCommit16(3)); err != nil {
			t.Fatalf("commit report: %v", err)
		}
		// The receipts decode; the empty message then fails its id.
		assertDecodeReason(t, receipts20Log(2, false), ReasonMessageID)
	})
}

// TestArrayElementExtents checks the rule of 20.6 for arrays that locate
// their elements by offsets: each element, with its dynamic members, ends at
// or before the next one begins, and the first begins after the offsets.
func TestArrayElementExtents(t *testing.T) {
	t.Run("receipt extraArgs is the next receipt's head", func(t *testing.T) {
		assertLayoutCause(t, interleavedReceipts20Log(), errElementOrder)
	})
	t.Run("token amount values are the next token's head", func(t *testing.T) {
		assertLayoutCause(t, interleavedTokenAmounts16Log(t), errElementOrder)
	})
	t.Run("token destination is the next token's head", func(t *testing.T) {
		// Only the first token's destination token is moved onto the second
		// token's head; its other values stay in its own zero word.
		log := tokenAmounts16Log(2)
		elements, err := (abiDecoder{data: log.Data}).dynamicArrayElements(abiWord+12*abiWord, abiWord)
		if err != nil {
			t.Fatal(err)
		}
		putWordInt(log.Data[elements[0]+abiWord:], elements[1]-elements[0])
		// The values are unchanged, so the message id is the canonical one.
		copy(log.Data[abiWord:2*abiWord], withMessageID16(t, tokenAmounts16Log(2)).Data[abiWord:])
		assertLayoutCause(t, log, errElementOrder)
	})
	t.Run("root OnRamp is the next root's head", func(t *testing.T) {
		assertLayoutCause(t, interleavedRootsCommit16(), errElementOrder)
	})
	t.Run("receipt inside the offsets", func(t *testing.T) {
		// The receipt's offset is zero: its issuer word is the offset itself.
		array := joinWords(uint64Word(1), uint64Word(0), uint32Word(1), uint32Word(2), uint64Word(3), offsetWord(5*abiWord), uint64Word(0))
		assertLayoutCause(t, send20Raw(uint64Word(0), array, uint64Word(0)), errElementOrder)
	})
	t.Run("verifier blob inside the offsets", func(t *testing.T) {
		// The blob's offset is zero: its length word is the offset itself.
		blobs := joinWords(uint64Word(1), uint64Word(0))
		assertLayoutCause(t, send20Raw(uint64Word(0), uint64Word(0), blobs), errElementOrder)
	})
	t.Run("verifier blobs that name one value", func(t *testing.T) {
		blobs := joinWords(uint64Word(2), offsetWord(2*abiWord), offsetWord(2*abiWord), uint64Word(1), make([]byte, abiWord))
		assertLayoutCause(t, send20Raw(uint64Word(0), uint64Word(0), blobs), errElementOrder)
	})
	t.Run("valid arrays still decode", func(t *testing.T) {
		for name, log := range map[string]core.Log{
			"no token amounts": withMessageID16(t, tokenAmounts16Log(0)),
			"one token amount": withMessageID16(t, tokenAmounts16Log(1)),
			"token amounts":    withMessageID16(t, tokenAmounts16Log(2)),
			"no roots":         rootsCommit16(0),
			"one root":         rootsCommit16(1),
			"roots":            rootsCommit16(3),
		} {
			if _, err := Decode(log); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}
		for name, log := range map[string]core.Log{
			"no receipts":         receipts20Log(0, false),
			"one receipt":         receipts20Log(1, false),
			"receipts":            receipts20Log(3, false),
			"blobs with values":   send20Raw(uint64Word(0), uint64Word(0), encodeDynamicTestArray(encodeBytes([]byte{1}), encodeBytes(bytes.Repeat([]byte{2}, 33)))),
			"blobs, empty values": send20Raw(uint64Word(0), uint64Word(0), encodeDynamicTestArray(encodeBytes(nil), encodeBytes(nil))),
		} {
			// The arrays decode; the empty message then fails its id.
			t.Run(name, func(t *testing.T) { assertDecodeReason(t, log, ReasonMessageID) })
		}
		// The 1.6 values that share one word within a single token are
		// accepted: the rule is about distinct elements.
		if _, err := Decode(withMessageID16(t, repeatedTokenBytes16Log(2, 4))); err != nil {
			t.Errorf("values shared within one token: %v", err)
		}
	})
}

// TestPriceUpdateValidation reads a commit report whose price updates come
// before its roots, so that no other rule reaches the words checked here.
func TestPriceUpdateValidation(t *testing.T) {
	control, layout := commitPriceUpdatesFirst16()
	if _, err := Decode(control); err != nil {
		t.Fatalf("control case: %v", err)
	}
	tests := []struct {
		name string
		at   int
	}{
		{"token address high bytes", layout.tokenAddress},
		{"token price uint224 high bytes", layout.tokenPrice},
		{"gas selector uint64 high bytes", layout.gasSelector},
		{"gas price uint224 high bytes", layout.gasPrice},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			log := cloneLog(control)
			log.Data[test.at] = 1
			assertDecodeReason(t, log, ReasonLayout)
		})
	}
}

// TestVerifierBlobValidation reads a 2.0 send whose verifier blobs come before
// its receipts, so that the rule for trailing bytes does not reach them.
func TestVerifierBlobValidation(t *testing.T) {
	control := send20BlobsBeforeReceipts(t, goldenLog(t, readGolden(t, "../../fixtures/golden/v2_0/ccip_message_sent/ethereum-1.json")))
	if _, err := Decode(control); err != nil {
		t.Fatalf("control case: %v", err)
	}
	d := abiDecoder{data: control.Data}
	elements, err := d.dynamicArrayElements(4*abiWord, 0)
	if err != nil || len(elements) == 0 {
		t.Fatalf("locate verifier blob: %v", err)
	}
	n, err := d.uint64(elements[0])
	if err != nil || n%abiWord == 0 {
		t.Fatalf("verifier blob of %d bytes has no padding: %v", n, err)
	}
	t.Run("non-zero padding", func(t *testing.T) {
		log := cloneLog(control)
		// #nosec G115 -- n was read from a fixture and is a short length.
		log.Data[elements[0]+abiWord+int(n)] = 1
		assertDecodeReason(t, log, ReasonLayout)
	})
	t.Run("length outside the data", func(t *testing.T) {
		log := cloneLog(control)
		putWordInt(log.Data[elements[0]:], len(log.Data))
		assertDecodeReason(t, log, ReasonLayout)
	})
}

func TestPackedStrictness(t *testing.T) {
	fixture := readGolden(t, "../../fixtures/golden/v2_0/ccip_message_sent/ethereum-1.json")
	packed := hexBytes(t, fixture.Decoded.EncodedMessage)

	t.Run("packed message leaves bytes", func(t *testing.T) {
		_, err := DecodePackedMessage(append(bytes.Clone(packed), 0))
		assertErrorReason(t, err, ReasonLayout)
	})
	t.Run("packed token leaves bytes", func(t *testing.T) {
		start := packedTokenStart(t, packed)
		length := int(binary.BigEndian.Uint16(packed[start-2 : start]))
		token := append(bytes.Clone(packed[start:start+length]), 0)
		_, err := decodePackedToken(token)
		assertErrorReason(t, err, ReasonLayout)
	})
	t.Run("packed field8 consumes prefix and value", func(t *testing.T) {
		value, end, err := packedField8([]byte{1, 0xaa}, 0)
		if err != nil || end != 2 || !bytes.Equal(value, []byte{0xaa}) {
			t.Fatalf("packedField8 = %x, %d, %v", value, end, err)
		}
	})
	t.Run("packed field8 exact bound", func(t *testing.T) {
		_, _, err := packedField8([]byte{2, 0xaa}, 0)
		if err == nil {
			t.Fatal("accepted field extending one byte past input")
		}
	})
}

func TestABILayoutBounds(t *testing.T) {
	t.Run("array length uses minimum item width", func(t *testing.T) {
		data := joinWords(uint64Word(abiWord), uint64Word(2))
		if _, _, err := (abiDecoder{data: data}).array(0, 0, 2); err == nil {
			t.Fatal("accepted an array count larger than its minimum encoded width")
		}
	})
	t.Run("offset cannot exceed data", func(t *testing.T) {
		data := uint64Word(2 * abiWord)
		if _, err := (abiDecoder{data: data}).relativeOffset(0, 0); err == nil {
			t.Fatal("accepted offset beyond input")
		}
	})
	t.Run("offset from a base cannot exceed data", func(t *testing.T) {
		data := joinWords(uint64Word(2*abiWord), make([]byte, 2*abiWord))
		d := abiDecoder{data: data}
		if off, err := d.relativeOffset(0, abiWord); err != nil || off != len(data) {
			t.Fatalf("offset to the end of the data = %d, %v", off, err)
		}
		if _, err := d.relativeOffset(0, 2*abiWord); err == nil {
			t.Fatal("accepted base plus offset beyond input")
		}
	})
}

func TestMessageID16Inputs(t *testing.T) {
	withData := goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/ccip_message_sent/sepolia-1.json"))
	withToken := goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/ccip_message_sent/sepolia-2.json"))

	tests := []struct {
		name   string
		base   core.Log
		mutate func(*testing.T, *core.Log, int)
	}{
		{"source selector", withToken, func(_ *testing.T, log *core.Log, base int) { log.Data[base+abiWord+31] ^= 1 }},
		{"destination selector", withToken, func(_ *testing.T, log *core.Log, base int) {
			log.Data[base+2*abiWord+31] ^= 1
			log.Topics[1][31] ^= 1
		}},
		{"emitter", withToken, func(_ *testing.T, log *core.Log, _ int) { log.Address[19] ^= 1 }},
		{"sender", withToken, func(_ *testing.T, log *core.Log, base int) { log.Data[base+5*abiWord+31] ^= 1 }},
		{"sequence", withToken, func(_ *testing.T, log *core.Log, base int) {
			log.Data[base+3*abiWord+31] ^= 1
			log.Topics[2][31] ^= 1
		}},
		{"nonce", withToken, func(_ *testing.T, log *core.Log, base int) { log.Data[base+4*abiWord+31] ^= 1 }},
		{"fee token", withToken, func(_ *testing.T, log *core.Log, base int) { log.Data[base+9*abiWord+31] ^= 1 }},
		{"fee amount", withToken, func(_ *testing.T, log *core.Log, base int) { log.Data[base+10*abiWord+31] ^= 1 }},
		{"receiver", withToken, func(t *testing.T, log *core.Log, base int) { flipDynamicByte(t, log.Data, base+7*abiWord, base) }},
		{"data", withData, func(t *testing.T, log *core.Log, base int) { flipDynamicByte(t, log.Data, base+6*abiWord, base) }},
		{"extra args", withToken, func(t *testing.T, log *core.Log, base int) { flipDynamicByte(t, log.Data, base+8*abiWord, base) }},
		{"token amount", withToken, func(t *testing.T, log *core.Log, base int) {
			element := firstToken16(t, log.Data, base)
			log.Data[element+3*abiWord+31] ^= 1
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			log := cloneLog(test.base)
			base := message16Base(t, log.Data)
			test.mutate(t, &log, base)
			assertDecodeReason(t, log, ReasonMessageID)
		})
	}
}

func TestMessageID16CanonicalTokenEncoding(t *testing.T) {
	log := cloneLog(goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/ccip_message_sent/sepolia-2.json")))
	base := message16Base(t, log.Data)
	d := abiDecoder{data: log.Data}
	array, err := d.relativeOffset(base+12*abiWord, base)
	if err != nil {
		t.Fatal(err)
	}
	shifted := make([]byte, 0, len(log.Data)+abiWord)
	shifted = append(shifted, log.Data[:array]...)
	shifted = append(shifted, make([]byte, abiWord)...)
	shifted = append(shifted, log.Data[array:]...)
	oldOffset := binary.BigEndian.Uint64(shifted[base+12*abiWord+24 : base+13*abiWord])
	binary.BigEndian.PutUint64(shifted[base+12*abiWord+24:base+13*abiWord], oldOffset+abiWord)
	log.Data = shifted
	if _, err := Decode(log); err != nil {
		t.Fatalf("non-canonical but valid token offset: %v", err)
	}
}

func assertDecodeReason(t *testing.T, log core.Log, want DecodeReason) {
	t.Helper()
	_, err := Decode(log)
	var decodeError *DecodeError
	if !errors.As(err, &decodeError) {
		t.Fatalf("error = %v, want *DecodeError", err)
	}
	if decodeError.Reason != want {
		t.Fatalf("reason = %q, want %q (%v)", decodeError.Reason, want, err)
	}
}

func cloneLog(log core.Log) core.Log {
	log.Topics = append([]core.Hash(nil), log.Topics...)
	log.Data = append([]byte(nil), log.Data...)
	return log
}

func putWordUint64(word []byte, value uint64) {
	clear(word[:abiWord])
	binary.BigEndian.PutUint64(word[24:abiWord], value)
}

func packedBytesInLog(t *testing.T, log *core.Log) []byte {
	t.Helper()
	d := abiDecoder{data: log.Data}
	off, err := d.relativeOffset(2*abiWord, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := d.uint64(off)
	if err != nil {
		t.Fatal(err)
	}
	// #nosec G115 -- the non-negative input length always fits uint64.
	remaining := uint64(len(log.Data) - off - abiWord)
	if n > remaining {
		t.Fatal("packed message outside log data")
	}
	// #nosec G115 -- n is bounded by the remaining input length above.
	return log.Data[off+abiWord : off+abiWord+int(n)]
}

func packedAddressStarts(t *testing.T, packed []byte) [4]int {
	t.Helper()
	off := 69
	var starts [4]int
	for i := range starts {
		if off >= len(packed) {
			t.Fatal("packed address outside message")
		}
		n := int(packed[off])
		off++
		starts[i] = off
		off += n
	}
	return starts
}

func packedTokenStart(t *testing.T, packed []byte) int {
	t.Helper()
	receiver := packedAddressStarts(t, packed)[3]
	off := receiver - 1
	off += 1 + int(packed[off])
	if off > len(packed)-2 {
		t.Fatal("destination blob length outside input")
	}
	off += 2 + int(binary.BigEndian.Uint16(packed[off:off+2]))
	if off > len(packed)-2 {
		t.Fatal("token length outside input")
	}
	if binary.BigEndian.Uint16(packed[off:off+2]) == 0 {
		t.Fatal("message has no token")
	}
	return off + 2
}

func message16Base(t *testing.T, data []byte) int {
	t.Helper()
	base, err := (abiDecoder{data: data}).relativeOffset(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return base
}

func flipDynamicByte(t *testing.T, data []byte, wordOff, base int) {
	t.Helper()
	d := abiDecoder{data: data}
	off, err := d.relativeOffset(wordOff, base)
	if err != nil {
		t.Fatal(err)
	}
	n, err := d.uint64(off)
	if err != nil || n == 0 {
		t.Fatalf("dynamic field is empty: %v", err)
	}
	data[off+abiWord] ^= 1
}

func firstToken16(t *testing.T, data []byte, base int) int {
	t.Helper()
	elements, err := (abiDecoder{data: data}).dynamicArrayElements(base+12*abiWord, base)
	if err != nil || len(elements) == 0 {
		t.Fatalf("token element: %v", err)
	}
	return elements[0]
}

const allocationSlack = 64 << 10

func allocatedBytes(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func logWireSize(log core.Log) int {
	return len(log.Address) + len(log.Topics)*len(core.Hash{}) + len(log.Data)
}

func overlappingTokenAmounts16Log(count int) core.Log {
	base := abiWord
	headEnd := base + 13*abiWord
	sharedZero := headEnd
	arrayBase := sharedZero + abiWord
	arrayOffsets := arrayBase + abiWord
	tupleBase := arrayOffsets + count*abiWord
	data := make([]byte, tupleBase+6*abiWord)
	putWordInt(data, base)
	putWordUint64(data[base+abiWord:], 11)
	putWordUint64(data[base+2*abiWord:], 22)
	putWordUint64(data[base+3*abiWord:], 33)
	for _, wordOff := range []int{base + 6*abiWord, base + 7*abiWord, base + 8*abiWord} {
		putWordInt(data[wordOff:], sharedZero-base)
	}
	putWordInt(data[base+12*abiWord:], arrayBase-base)
	putWordInt(data[arrayBase:], count)
	for i := range count {
		putWordInt(data[arrayOffsets+i*abiWord:], tupleBase-arrayOffsets)
	}
	for _, wordOff := range []int{tupleBase + abiWord, tupleBase + 2*abiWord, tupleBase + 4*abiWord} {
		putWordUint64(data[wordOff:], 5*abiWord)
	}
	return core.Log{
		Topics: []core.Hash{mustHash(TopicMessageSent16), topicHashUint64(22), topicHashUint64(33)},
		Data:   data,
	}
}

// repeatedTokenBytes16Log is a 1.6 send with count token amounts, each
// followed by one value of byteCount bytes that its three byte members share.
func repeatedTokenBytes16Log(count, byteCount int) core.Log {
	base := abiWord
	headEnd := base + 13*abiWord
	sharedZero := headEnd
	arrayBase := sharedZero + abiWord
	arrayOffsets := arrayBase + abiWord
	elementsBase := arrayOffsets + count*abiWord
	padded, _ := paddedSize(byteCount)
	elementSize := 5*abiWord + abiWord + padded
	data := make([]byte, elementsBase+count*elementSize)
	putWordInt(data, base)
	putWordUint64(data[base+abiWord:], 11)
	putWordUint64(data[base+2*abiWord:], 22)
	putWordUint64(data[base+3*abiWord:], 33)
	for _, wordOff := range []int{base + 6*abiWord, base + 7*abiWord, base + 8*abiWord} {
		putWordInt(data[wordOff:], sharedZero-base)
	}
	putWordInt(data[base+12*abiWord:], arrayBase-base)
	putWordInt(data[arrayBase:], count)
	for i := range count {
		head := elementsBase + i*elementSize
		putWordInt(data[arrayOffsets+i*abiWord:], head-arrayOffsets)
		putWordInt(data[head+abiWord:], 5*abiWord)
		putWordInt(data[head+2*abiWord:], 5*abiWord)
		putWordInt(data[head+4*abiWord:], 5*abiWord)
		value := head + 5*abiWord
		putWordInt(data[value:], byteCount)
		for j := range byteCount {
			data[value+abiWord+j] = 0x5a
		}
	}
	return core.Log{
		Topics: []core.Hash{mustHash(TopicMessageSent16), topicHashUint64(22), topicHashUint64(33)},
		Data:   data,
	}
}

func topicHashUint64(value uint64) core.Hash {
	var out core.Hash
	binary.BigEndian.PutUint64(out[24:], value)
	return out
}

func assertErrorReason(t *testing.T, err error, want DecodeReason) {
	t.Helper()
	var decodeError *DecodeError
	if !errors.As(err, &decodeError) || decodeError.Reason != want {
		t.Fatalf("error = %v, want reason %q", err, want)
	}
}
