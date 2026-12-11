package ccip

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestStrictness(t *testing.T) {
	exec20 := goldenLog(t, readGolden(t, "../../fixtures/golden/v2_0/execution_state_changed/ethereum-1.json"))
	send20 := goldenLog(t, readGolden(t, "../../fixtures/golden/v2_0/ccip_message_sent/base-1.json"))
	tokenSend20 := goldenLog(t, readGolden(t, "../../fixtures/golden/v2_0/ccip_message_sent/ethereum-1.json"))
	send16 := goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/ccip_message_sent/sepolia-2.json"))
	commit16 := goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/commit_report_accepted/ethereum-2.json"))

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

	t.Run("1.6 header mismatch", func(t *testing.T) {
		log := cloneLog(send16)
		base := message16Base(t, log.Data)
		log.Data[base+2*abiWord+31] ^= 1
		assertDecodeReason(t, log, ReasonMismatch)
	})
	t.Run("1.6 message id", func(t *testing.T) {
		log := cloneLog(send16)
		base := message16Base(t, log.Data)
		log.Data[base+5*abiWord+31] ^= 1
		assertDecodeReason(t, log, ReasonMessageID)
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
