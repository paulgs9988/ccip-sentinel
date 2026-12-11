package ccip

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type goldenFixture struct {
	Log struct {
		Address string   `json:"address"`
		Topics  []string `json:"topics"`
		Data    string   `json:"data"`
	} `json:"log"`
	Decoded goldenDecoded `json:"decoded"`
}

type goldenDecoded struct {
	DestinationSelector string `json:"destChainSelector"`
	SourceSelector      string `json:"sourceChainSelector"`
	SequenceNumber      string `json:"sequenceNumber"`
	MessageNumber       string `json:"messageNumber"`
	MessageID           string `json:"messageId"`
	Sender              string `json:"sender"`
	FeeToken            string `json:"feeToken"`
	TokenBefore         string `json:"tokenAmountBeforeTokenPoolFees"`
	EncodedMessage      string `json:"encodedMessage"`
	Receipts            []struct {
		Fee string `json:"feeTokenAmount"`
	} `json:"receipts"`
	State       string `json:"state"`
	ReturnData  string `json:"returnData"`
	MessageHash string `json:"messageHash"`
	GasUsed     string `json:"gasUsed"`
	Message     struct {
		Header struct {
			MessageID           string `json:"messageId"`
			SourceSelector      string `json:"sourceChainSelector"`
			DestinationSelector string `json:"destChainSelector"`
			SequenceNumber      string `json:"sequenceNumber"`
		} `json:"header"`
		Sender         string `json:"sender"`
		Data           string `json:"data"`
		Receiver       string `json:"receiver"`
		FeeToken       string `json:"feeToken"`
		FeeTokenAmount string `json:"feeTokenAmount"`
		TokenAmounts   []struct {
			SourcePool               string `json:"sourcePoolAddress"`
			DestinationToken         string `json:"destTokenAddress"`
			ExtraData                string `json:"extraData"`
			Amount                   string `json:"amount"`
			DestinationExecutionData string `json:"destExecData"`
		} `json:"tokenAmounts"`
	} `json:"message"`
	Blessed   []goldenRoot `json:"blessedMerkleRoots"`
	Unblessed []goldenRoot `json:"unblessedMerkleRoots"`
}

type goldenRoot struct {
	SourceSelector string `json:"sourceChainSelector"`
	OnRamp         string `json:"onRampAddress"`
	Min            string `json:"minSeqNr"`
	Max            string `json:"maxSeqNr"`
	Root           string `json:"merkleRoot"`
}

func TestGoldenFixtures(t *testing.T) {
	patterns := []string{
		"../../fixtures/golden/v1_6/ccip_message_sent/*.json",
		"../../fixtures/golden/v1_6/commit_report_accepted/*.json",
		"../../fixtures/golden/v1_6/execution_state_changed/*.json",
		"../../fixtures/golden/v2_0/ccip_message_sent/*.json",
		"../../fixtures/golden/v2_0/execution_state_changed/*.json",
	}
	var paths []string
	for _, pattern := range patterns {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		paths = append(paths, matches...)
	}
	for _, path := range paths {
		t.Run(strings.TrimSuffix(filepath.Base(path), ".json")+"/"+filepath.Base(filepath.Dir(path)), func(t *testing.T) {
			fixture := readGolden(t, path)
			log := goldenLog(t, fixture)
			event, err := Decode(log)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			assertGoldenEvent(t, event, fixture.Decoded)
		})
	}
}

func TestGoldenScenarios(t *testing.T) {
	t.Run("2.0 data and token histories", func(t *testing.T) {
		pairs := [][2]string{
			{"../../fixtures/golden/v2_0/ccip_message_sent/base-1.json", "../../fixtures/golden/v2_0/execution_state_changed/ethereum-1.json"},
			{"../../fixtures/golden/v2_0/ccip_message_sent/ethereum-1.json", "../../fixtures/golden/v2_0/execution_state_changed/arbitrum-1.json"},
		}
		for _, pair := range pairs {
			sendEvent, err := Decode(goldenLog(t, readGolden(t, pair[0])))
			if err != nil {
				t.Fatal(err)
			}
			executionEvent, err := Decode(goldenLog(t, readGolden(t, pair[1])))
			if err != nil {
				t.Fatal(err)
			}
			send := sendEvent.(Send)
			execution := executionEvent.(Execution)
			if send.MessageID != execution.MessageID || send.SourceSelector != execution.SourceSelector || send.SequenceNumber != execution.SequenceNumber {
				t.Errorf("scenario does not join: %#v %#v", send, execution)
			}
		}
	})
	t.Run("1.6 commit and execution", func(t *testing.T) {
		commitEvent, err := Decode(goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/commit_report_accepted/ethereum-2.json")))
		if err != nil {
			t.Fatal(err)
		}
		executionEvent, err := Decode(goldenLog(t, readGolden(t, "../../fixtures/golden/v1_6/execution_state_changed/ethereum-1.json")))
		if err != nil {
			t.Fatal(err)
		}
		root := commitEvent.(CommitReport).Roots[0]
		execution := executionEvent.(Execution)
		if root.SourceSelector != execution.SourceSelector || execution.SequenceNumber < root.MinSequence || execution.SequenceNumber > root.MaxSequence || root.Root != execution.MessageHash {
			t.Errorf("scenario does not join: %#v %#v", root, execution)
		}
	})
}

func readGolden(t *testing.T, path string) goldenFixture {
	t.Helper()
	// #nosec G304 -- path comes from fixed repository fixture globs.
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out goldenFixture
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func goldenLog(t *testing.T, fixture goldenFixture) core.Log {
	t.Helper()
	a, err := core.ParseAddress(fixture.Log.Address)
	if err != nil {
		t.Fatal(err)
	}
	topics := make([]core.Hash, len(fixture.Log.Topics))
	for i, value := range fixture.Log.Topics {
		topics[i], err = core.ParseHash(value)
		if err != nil {
			t.Fatal(err)
		}
	}
	return core.Log{Address: a, Topics: topics, Data: hexBytes(t, fixture.Log.Data)}
}

func assertGoldenEvent(t *testing.T, event Event, want goldenDecoded) {
	t.Helper()
	switch got := event.(type) {
	case Send:
		wantID := want.MessageID
		if wantID == "" {
			wantID = want.Message.Header.MessageID
		}
		if got.MessageID.Hex() != wantID {
			t.Errorf("MessageID = %s, want %s", got.MessageID, wantID)
		}
		if got.Version == core.Version20 {
			assertSend20(t, got, want)
		} else {
			assertSend16(t, got, want)
		}
	case Execution:
		if got.MessageID.Hex() != want.MessageID || got.SourceSelector.String() != want.SourceSelector || strconv.FormatUint(got.SequenceNumber, 10) != firstNonempty(want.SequenceNumber, want.MessageNumber) || strconv.Itoa(int(got.State)) != want.State || !bytes.Equal(got.ReturnData, hexBytes(t, want.ReturnData)) {
			t.Errorf("execution mismatch: %#v", got)
		}
		if got.Version == core.Version16 {
			if got.MessageHash.Hex() != want.MessageHash || got.GasUsed.String() != want.GasUsed {
				t.Errorf("1.6 execution details mismatch: %#v", got)
			}
		}
	case CommitReport:
		wantRoots := append(append([]goldenRoot(nil), want.Blessed...), want.Unblessed...)
		if len(got.Roots) != len(wantRoots) {
			t.Fatalf("roots = %d, want %d", len(got.Roots), len(wantRoots))
		}
		for i, root := range got.Roots {
			w := wantRoots[i]
			if root.SourceSelector.String() != w.SourceSelector || stringHex(root.OnRamp) != w.OnRamp || strconv.FormatUint(root.MinSequence, 10) != w.Min || strconv.FormatUint(root.MaxSequence, 10) != w.Max || root.Root.Hex() != w.Root || root.Blessed != (i < len(want.Blessed)) {
				t.Errorf("root %d mismatch: %#v", i, root)
			}
		}
	default:
		t.Fatalf("unexpected event type %T", event)
	}
}

func assertSend20(t *testing.T, got Send, want goldenDecoded) {
	t.Helper()
	packedBytes := hexBytes(t, want.EncodedMessage)
	packed, err := DecodePackedMessage(packedBytes)
	if err != nil {
		t.Fatal(err)
	}
	reencoded, err := EncodePackedMessage(packed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(reencoded, packedBytes) {
		t.Error("packed message did not round trip")
	}
	fee := new(big.Int)
	for _, receipt := range want.Receipts {
		v, ok := new(big.Int).SetString(receipt.Fee, 10)
		if !ok {
			t.Fatal("bad receipt amount")
		}
		fee.Add(fee, v)
	}
	if got.DestinationSelector.String() != want.DestinationSelector || got.SourceSelector != packed.SourceSelector || got.SequenceNumber != packed.MessageNumber || got.Sender.Hex() != want.Sender || got.FeeToken.Hex() != want.FeeToken || got.FeeAmount.Cmp(fee) != 0 || !bytes.Equal(got.Receiver, packed.Receiver) || got.PayloadLength != len(packed.Data) || !got.BodyDecoded {
		t.Errorf("2.0 send mismatch: %#v", got)
	}
	if len(got.TokenTransfers) != boolInt(packed.TokenTransfer != nil) {
		t.Fatalf("token transfers = %d", len(got.TokenTransfers))
	}
	if packed.TokenTransfer != nil {
		tf := got.TokenTransfers[0]
		if tf.Amount.Cmp(packed.TokenTransfer.Amount) != 0 || tf.AmountBeforePoolFees.String() != want.TokenBefore || !bytes.Equal(tf.SourcePool, packed.TokenTransfer.SourcePool) || !bytes.Equal(tf.SourceToken, packed.TokenTransfer.SourceToken) || !bytes.Equal(tf.DestinationToken, packed.TokenTransfer.DestinationToken) || !bytes.Equal(tf.Receiver, packed.TokenTransfer.Receiver) {
			t.Errorf("2.0 token mismatch: %#v", tf)
		}
	}
}

func assertSend16(t *testing.T, got Send, want goldenDecoded) {
	t.Helper()
	m := want.Message
	if got.SourceSelector.String() != m.Header.SourceSelector || got.DestinationSelector.String() != m.Header.DestinationSelector || strconv.FormatUint(got.SequenceNumber, 10) != m.Header.SequenceNumber || got.Sender.Hex() != m.Sender || !bytes.Equal(got.Receiver, hexBytes(t, m.Receiver)) || got.FeeToken.Hex() != m.FeeToken || got.FeeAmount.String() != m.FeeTokenAmount || got.PayloadLength != len(hexBytes(t, m.Data)) || !got.BodyDecoded {
		t.Errorf("1.6 send mismatch: %#v", got)
	}
	if len(got.TokenTransfers) != len(m.TokenAmounts) {
		t.Fatalf("transfers = %d, want %d", len(got.TokenTransfers), len(m.TokenAmounts))
	}
	for i, transfer := range got.TokenTransfers {
		w := m.TokenAmounts[i]
		if stringHex(transfer.SourcePool) != w.SourcePool || stringHex(transfer.DestinationToken) != w.DestinationToken || stringHex(transfer.ExtraData) != w.ExtraData || transfer.Amount.String() != w.Amount || stringHex(transfer.DestinationExecutionData) != w.DestinationExecutionData {
			t.Errorf("transfer %d mismatch: %#v", i, transfer)
		}
	}
}

func hexBytes(t *testing.T, value string) []byte {
	t.Helper()
	value = strings.TrimPrefix(value, "0x")
	b, err := hex.DecodeString(value)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func stringHex(value []byte) string { return "0x" + hex.EncodeToString(value) }
func firstNonempty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
