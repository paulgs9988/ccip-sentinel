package config

import (
	"slices"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type preset struct {
	Name             string
	ChainID          core.ChainID
	Selector         core.ChainSelector
	DisplayName      string
	NetworkType      NetworkType
	Finality         core.FinalityPolicy
	Router           string
	PollInterval     time.Duration
	LiveLagBlocks    uint64
	HeadStallAfter   time.Duration
	ExpectedFinality time.Duration
}

// Router addresses are transcribed from docs/research/official-docs.md
// section 3. All other fields are from docs/spec/ARCHITECTURE.md section 24.
var presets = map[string]preset{
	"ethereum-mainnet": {
		Name: "ethereum-mainnet", ChainID: 1, Selector: 5009297550715157269,
		DisplayName: "Ethereum", NetworkType: NetworkMainnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true},
		Router:       "0x80226fc0Ee2b096224EeAc085Bb9a8cba1146f7D",
		PollInterval: 6 * time.Second, LiveLagBlocks: 5, HeadStallAfter: 3 * time.Minute,
		ExpectedFinality: 16 * time.Minute,
	},
	"arbitrum-mainnet": {
		Name: "arbitrum-mainnet", ChainID: 42161, Selector: 4949039107694359620,
		DisplayName: "Arbitrum One", NetworkType: NetworkMainnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true},
		Router:       "0x141fa059441E0ca23ce184B6A78bafD2A517DdE8",
		PollInterval: 2 * time.Second, LiveLagBlocks: 240, HeadStallAfter: 0,
		ExpectedFinality: 19 * time.Minute,
	},
	"base-mainnet": {
		Name: "base-mainnet", ChainID: 8453, Selector: 15971525489660198786,
		DisplayName: "Base", NetworkType: NetworkMainnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true},
		Router:       "0x881e3A65B4d4a04dD529061dd0071cf975F58bCD",
		PollInterval: 2 * time.Second, LiveLagBlocks: 300, HeadStallAfter: 2 * time.Minute,
		ExpectedFinality: 18 * time.Minute,
	},
	"optimism-mainnet": {
		Name: "optimism-mainnet", ChainID: 10, Selector: 3734403246176062136,
		DisplayName: "OP Mainnet", NetworkType: NetworkMainnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true},
		Router:       "0x3206695CaE29952f4b0c22a169725a865bc8Ce0f",
		PollInterval: 2 * time.Second, LiveLagBlocks: 30, HeadStallAfter: 2 * time.Minute,
		ExpectedFinality: 20 * time.Minute,
	},
	"polygon-mainnet": {
		Name: "polygon-mainnet", ChainID: 137, Selector: 4051577828743386545,
		DisplayName: "Polygon PoS", NetworkType: NetworkMainnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 500, SafeTag: true},
		Router:       "0x849c5ED5a80F5B408Dd4969b78c2C8fdf0565Bfe",
		PollInterval: 3 * time.Second, LiveLagBlocks: 40, HeadStallAfter: 2 * time.Minute,
		ExpectedFinality: 17 * time.Minute,
	},
	"avalanche-mainnet": {
		Name: "avalanche-mainnet", ChainID: 43114, Selector: 6433500567565415381,
		DisplayName: "Avalanche C-Chain", NetworkType: NetworkMainnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: 2, SafeTag: true},
		Router:       "0xF4c7E640EdA248ef95972845a62bdC74237805dB",
		PollInterval: 2 * time.Second, LiveLagBlocks: 60, HeadStallAfter: 2 * time.Minute,
		ExpectedFinality: 10 * time.Second,
	},
	"bsc-mainnet": {
		Name: "bsc-mainnet", ChainID: 56, Selector: 11344663589394136015,
		DisplayName: "BNB Smart Chain", NetworkType: NetworkMainnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: 2, SafeTag: true},
		Router:       "0x34B03Cb9086d7D758AC55af71584F81A598759FE",
		PollInterval: 2 * time.Second, LiveLagBlocks: 130, HeadStallAfter: 2 * time.Minute,
		ExpectedFinality: 10 * time.Second,
	},
	"ethereum-sepolia": {
		Name: "ethereum-sepolia", ChainID: 11155111, Selector: 16015286601757825753,
		DisplayName: "Ethereum Sepolia", NetworkType: NetworkTestnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true},
		Router:       "0x0BF3dE8c5D3e8A2B34D2BEeB17ABfCeBaf363A59",
		PollInterval: 6 * time.Second, LiveLagBlocks: 5, HeadStallAfter: 3 * time.Minute,
		ExpectedFinality: 18 * time.Minute,
	},
	"arbitrum-sepolia": {
		Name: "arbitrum-sepolia", ChainID: 421614, Selector: 3478487238524512106,
		DisplayName: "Arbitrum Sepolia", NetworkType: NetworkTestnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true},
		Router:       "0x2a9C5afB0d0e4BAb2BCdaE109EC4b0c4Be15a165",
		PollInterval: 2 * time.Second, LiveLagBlocks: 240, HeadStallAfter: 0,
		ExpectedFinality: 17 * time.Minute,
	},
	"base-sepolia": {
		Name: "base-sepolia", ChainID: 84532, Selector: 10344971235874465080,
		DisplayName: "Base Sepolia", NetworkType: NetworkTestnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true},
		Router:       "0xD3b06cEbF099CE7DA4AcCf578aaebFDBd6e88a93",
		PollInterval: 2 * time.Second, LiveLagBlocks: 300, HeadStallAfter: 2 * time.Minute,
		ExpectedFinality: 24 * time.Minute,
	},
	"optimism-sepolia": {
		Name: "optimism-sepolia", ChainID: 11155420, Selector: 5224473277236331295,
		DisplayName: "OP Sepolia", NetworkType: NetworkTestnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, SafeTag: true},
		Router:       "0x114A20A10b43D4115e5aeef7345a1A71d2a60C57",
		PollInterval: 2 * time.Second, LiveLagBlocks: 30, HeadStallAfter: 2 * time.Minute,
		ExpectedFinality: 26 * time.Minute,
	},
	"avalanche-fuji": {
		Name: "avalanche-fuji", ChainID: 43113, Selector: 14767482510784806043,
		DisplayName: "Avalanche Fuji", NetworkType: NetworkTestnet,
		Finality:     core.FinalityPolicy{Mode: core.FinalityByTag, TagOffset: 2, SafeTag: true},
		Router:       "0xF694E193200268f9a4868e4Aa017A0118C9a8177",
		PollInterval: 2 * time.Second, LiveLagBlocks: 60, HeadStallAfter: 2 * time.Minute,
		ExpectedFinality: 10 * time.Second,
	},
}

// PresetChainIDs returns every chain id reserved by a built-in network preset.
func PresetChainIDs() []uint64 {
	result := make([]uint64, 0, len(presets))
	for _, configured := range presets {
		result = append(result, uint64(configured.ChainID))
	}
	slices.Sort(result)
	return result
}
