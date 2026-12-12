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
	Decoded       goldenDecoded       `json:"decoded"`
	PackedMessage goldenPackedMessage `json:"packedMessage"`
}

type goldenPackedMessage struct {
	Version             string `json:"version"`
	SourceSelector      string `json:"sourceChainSelector"`
	DestinationSelector string `json:"destChainSelector"`
	MessageNumber       string `json:"messageNumber"`
	ExecutionGasLimit   string `json:"executionGasLimit"`
	CCIPReceiveGasLimit string `json:"ccipReceiveGasLimit"`
	Finality            string `json:"finality"`
	CCVAndExecutorHash  string `json:"ccvAndExecutorHash"`
	OnRamp              string `json:"onRampAddress"`
	OffRamp             string `json:"offRampAddress"`
	Sender              string `json:"sender"`
	Receiver            string `json:"receiver"`
	DestinationBlob     string `json:"destBlob"`
	Data                string `json:"data"`
	TokenTransfer       *struct {
		Version          string `json:"version"`
		Amount           string `json:"amount"`
		SourcePool       string `json:"sourcePoolAddress"`
		SourceToken      string `json:"sourceTokenAddress"`
		DestinationToken string `json:"destTokenAddress"`
		Receiver         string `json:"tokenReceiver"`
		ExtraData        string `json:"extraData"`
	} `json:"tokenTransfer"`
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
			assertGoldenEvent(t, event, fixture.Decoded, fixture.PackedMessage)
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

func assertGoldenEvent(t *testing.T, event Event, want goldenDecoded, packed goldenPackedMessage) {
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
			assertSend20(t, got, want, packed)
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

func assertSend20(t *testing.T, got Send, want goldenDecoded, wantPacked goldenPackedMessage) {
	t.Helper()
	packedBytes := hexBytes(t, want.EncodedMessage)
	packed, err := DecodePackedMessage(packedBytes)
	if err != nil {
		t.Fatal(err)
	}
	expected := packedFromGolden(t, wantPacked)
	reencoded, err := EncodePackedMessage(expected)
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
	if !equalPackedMessage(packed, expected) {
		t.Errorf("packed message mismatch:\n got: %#v\nwant: %#v", packed, expected)
	}
	wantFinality := ParseRequestedFinality(expected.Finality)
	if got.Version != core.Version20 || got.DestinationSelector != expected.DestinationSelector {
		t.Errorf("2.0 send version or destination: %#v", got)
	}
	if got.DestinationSelector.String() != want.DestinationSelector || got.SourceSelector != expected.SourceSelector || got.SequenceNumber != expected.MessageNumber || got.Sender.Hex() != want.Sender || got.FeeToken.Hex() != want.FeeToken || got.FeeAmount.Cmp(fee) != 0 || !bytes.Equal(got.Receiver, expected.Receiver) || got.PayloadLength != len(expected.Data) || got.RequestedFinality.Mode != wantFinality.Mode || got.RequestedFinality.Depth != wantFinality.Depth || !bytes.Equal(got.RequestedFinality.Raw, wantFinality.Raw) || !got.BodyDecoded {
		t.Errorf("2.0 send mismatch: %#v", got)
	}
	if len(got.TokenTransfers) != boolInt(expected.TokenTransfer != nil) {
		t.Fatalf("token transfers = %d", len(got.TokenTransfers))
	}
	if expected.TokenTransfer == nil && got.TokenTransfers != nil {
		t.Fatal("tokenless 2.0 send has a non-nil empty transfer slice")
	}
	if expected.TokenTransfer != nil {
		tf := got.TokenTransfers[0]
		if tf.Amount.Cmp(expected.TokenTransfer.Amount) != 0 || tf.AmountBeforePoolFees.String() != want.TokenBefore || !bytes.Equal(tf.SourcePool, expected.TokenTransfer.SourcePool) || !bytes.Equal(tf.SourceToken, expected.TokenTransfer.SourceToken) || !bytes.Equal(tf.DestinationToken, expected.TokenTransfer.DestinationToken) || !bytes.Equal(tf.Receiver, expected.TokenTransfer.Receiver) || !bytes.Equal(tf.ExtraData, expected.TokenTransfer.ExtraData) || tf.DestinationExecutionData != nil {
			t.Errorf("2.0 token mismatch: %#v", tf)
		}
	}
}

func packedFromGolden(t *testing.T, value goldenPackedMessage) PackedMessage {
	t.Helper()
	parseUint := func(name, raw string, bits int) uint64 {
		t.Helper()
		v, err := strconv.ParseUint(raw, 10, bits)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return v
	}
	var finality [4]byte
	copy(finality[:], hexBytes(t, value.Finality))
	hash, err := core.ParseHash(value.CCVAndExecutorHash)
	if err != nil {
		t.Fatal(err)
	}
	// #nosec G115 -- parseUint bounds each value to the width it is converted to.
	out := PackedMessage{
		Version:             uint8(parseUint("version", value.Version, 8)),
		SourceSelector:      core.ChainSelector(parseUint("source selector", value.SourceSelector, 64)),
		DestinationSelector: core.ChainSelector(parseUint("destination selector", value.DestinationSelector, 64)),
		MessageNumber:       parseUint("message number", value.MessageNumber, 64),
		ExecutionGasLimit:   uint32(parseUint("execution gas", value.ExecutionGasLimit, 32)),
		CCIPReceiveGasLimit: uint32(parseUint("receive gas", value.CCIPReceiveGasLimit, 32)),
		Finality:            finality,
		CCVAndExecutorHash:  hash,
		OnRamp:              hexBytes(t, value.OnRamp),
		OffRamp:             hexBytes(t, value.OffRamp),
		Sender:              hexBytes(t, value.Sender),
		Receiver:            hexBytes(t, value.Receiver),
		DestinationBlob:     hexBytes(t, value.DestinationBlob),
		Data:                hexBytes(t, value.Data),
	}
	if value.TokenTransfer != nil {
		amount, ok := new(big.Int).SetString(value.TokenTransfer.Amount, 10)
		if !ok {
			t.Fatal("invalid packed token amount")
		}
		// #nosec G115 -- parseUint bounds the version to eight bits.
		out.TokenTransfer = &PackedTokenTransfer{
			Version:          uint8(parseUint("token version", value.TokenTransfer.Version, 8)),
			Amount:           amount,
			SourcePool:       hexBytes(t, value.TokenTransfer.SourcePool),
			SourceToken:      hexBytes(t, value.TokenTransfer.SourceToken),
			DestinationToken: hexBytes(t, value.TokenTransfer.DestinationToken),
			Receiver:         hexBytes(t, value.TokenTransfer.Receiver),
			ExtraData:        hexBytes(t, value.TokenTransfer.ExtraData),
		}
	}
	return out
}

func equalPackedMessage(got, want PackedMessage) bool {
	if got.Version != want.Version || got.SourceSelector != want.SourceSelector || got.DestinationSelector != want.DestinationSelector || got.MessageNumber != want.MessageNumber || got.ExecutionGasLimit != want.ExecutionGasLimit || got.CCIPReceiveGasLimit != want.CCIPReceiveGasLimit || got.Finality != want.Finality || got.CCVAndExecutorHash != want.CCVAndExecutorHash || !bytes.Equal(got.OnRamp, want.OnRamp) || !bytes.Equal(got.OffRamp, want.OffRamp) || !bytes.Equal(got.Sender, want.Sender) || !bytes.Equal(got.Receiver, want.Receiver) || !bytes.Equal(got.DestinationBlob, want.DestinationBlob) || !bytes.Equal(got.Data, want.Data) || (got.TokenTransfer == nil) != (want.TokenTransfer == nil) {
		return false
	}
	if got.TokenTransfer == nil {
		return true
	}
	g, w := got.TokenTransfer, want.TokenTransfer
	return g.Version == w.Version && g.Amount.Cmp(w.Amount) == 0 && bytes.Equal(g.SourcePool, w.SourcePool) && bytes.Equal(g.SourceToken, w.SourceToken) && bytes.Equal(g.DestinationToken, w.DestinationToken) && bytes.Equal(g.Receiver, w.Receiver) && bytes.Equal(g.ExtraData, w.ExtraData)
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
	if len(m.TokenAmounts) == 0 && got.TokenTransfers != nil {
		t.Fatal("tokenless 1.6 send has a non-nil empty transfer slice")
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
