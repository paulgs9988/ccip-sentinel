package ccip_test

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type fuzzFixture struct {
	Log struct {
		Address string   `json:"address"`
		Topics  []string `json:"topics"`
		Data    string   `json:"data"`
	} `json:"log"`
	Decoded struct {
		EncodedMessage string `json:"encodedMessage"`
	} `json:"decoded"`
}

func FuzzDecode(f *testing.F) {
	for _, fixture := range fuzzFixtures(f) {
		address := mustHex(f, fixture.Log.Address)
		var topics []byte
		for _, topic := range fixture.Log.Topics {
			topics = append(topics, mustHex(f, topic)...)
		}
		f.Add(address, topics, mustHex(f, fixture.Log.Data))
	}
	cfg := fuzzSynthConfig()
	generated, err := synth.GenerateAll(1, cfg)
	if err != nil {
		f.Fatal(err)
	}
	for _, item := range generated {
		var topics []byte
		for _, topic := range item.Log.Topics {
			topics = append(topics, topic[:]...)
		}
		f.Add(item.Log.Address.Bytes(), topics, item.Log.Data)
	}
	f.Fuzz(func(_ *testing.T, addressBytes, topicBytes, data []byte) {
		var address core.Address
		copy(address[:], addressBytes)
		count := len(topicBytes) / len(core.Hash{})
		topics := make([]core.Hash, count)
		for i := range topics {
			copy(topics[i][:], topicBytes[i*32:(i+1)*32])
		}
		_, _ = ccip.Decode(core.Log{Address: address, Topics: topics, Data: data})
	})
}

func FuzzPackedMessage(f *testing.F) {
	for _, fixture := range fuzzFixtures(f) {
		if fixture.Decoded.EncodedMessage != "" {
			f.Add(mustHex(f, fixture.Decoded.EncodedMessage))
		}
	}
	generated, err := synth.Generate(2, synth.Send20, fuzzSynthConfig())
	if err != nil {
		f.Fatal(err)
	}
	data := generated.Log.Data
	if len(data) >= 3*32 {
		offValue := bytesUint64(data[2*32 : 3*32])
		// #nosec G115 -- synthetic offsets are bounded by the input below.
		off := int(offValue)
		if off >= 0 && off+32 <= len(data) {
			nValue := bytesUint64(data[off : off+32])
			// #nosec G115 -- synthetic lengths are bounded by the input below.
			n := int(nValue)
			if n >= 0 && off+32+n <= len(data) {
				f.Add(data[off+32 : off+32+n])
			}
		}
	}
	f.Fuzz(func(_ *testing.T, data []byte) {
		message, err := ccip.DecodePackedMessage(data)
		if err == nil {
			_, _ = ccip.EncodePackedMessage(message)
		}
	})
}

func fuzzFixtures(t testing.TB) []fuzzFixture {
	t.Helper()
	patterns := []string{
		"../../fixtures/golden/v1_6/ccip_message_sent/*.json",
		"../../fixtures/golden/v1_6/commit_report_accepted/*.json",
		"../../fixtures/golden/v1_6/execution_state_changed/*.json",
		"../../fixtures/golden/v2_0/ccip_message_sent/*.json",
		"../../fixtures/golden/v2_0/execution_state_changed/*.json",
	}
	var result []fuzzFixture
	for _, pattern := range patterns {
		paths, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			// #nosec G304 -- path comes from fixed repository fixture globs.
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var fixture fuzzFixture
			if err := json.Unmarshal(data, &fixture); err != nil {
				t.Fatal(err)
			}
			result = append(result, fixture)
		}
	}
	return result
}

func mustHex(t testing.TB, value string) []byte {
	t.Helper()
	data, err := hex.DecodeString(strings.TrimPrefix(value, "0x"))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func bytesUint64(word []byte) uint64 {
	var value uint64
	for _, b := range word[len(word)-8:] {
		value = value<<8 | uint64(b)
	}
	return value
}

func fuzzSynthConfig() synth.Config {
	var onRamp, offRamp core.Address
	for i := range onRamp {
		onRamp[i] = 0x11
		offRamp[i] = 0x22
	}
	return synth.Config{SourceChain: 1, DestinationChain: 2, SourceSelector: 111, DestinationSelector: 222, OnRamp: onRamp, OffRamp: offRamp}
}
