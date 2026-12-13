package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/rpc"
	"go.yaml.in/yaml/v3"
)

const exampleYAML = `
database:
  urlEnv: SENTINEL_DATABASE_URL
http:
  listen: 127.0.0.1:8080
log: { level: info, format: json }
chains:
  - preset: ethereum-mainnet
    providers:
      - name: publicnode
        url: https://ethereum-rpc.publicnode.com
      - name: private
        urlEnv: ETHEREUM_RPC_URL
        optional: true
        ratePerSecond: 25
        maxRange: 10000
  - name: local-a
    chainId: 31337
    selector: "3379446385462418246"
    networkType: local
    finality: { mode: tag }
    router: "0x5FbDB2315678afecb367f032d93F642f64180aa3"
    pollInterval: 500ms
    liveLagBlocks: 20
    headStallAfter: 0s
    expectedFinality: 10s
    providers: [ { name: anvil, url: http://127.0.0.1:8545 } ]
alert:
  delayedAfter: 15m
  stalledAfter: 2h
  lanes:
    - { source: ethereum-mainnet, dest: "4949039107694359620", delayedAfter: 25m }
  rules:
    lane_disabled: { enabled: false }
  channels:
    - { name: log, type: log }
    - name: ops
      type: webhook
      urlEnv: SENTINEL_WEBHOOK_URL
      secretEnv: SENTINEL_WEBHOOK_SECRET
      minSeverity: warning
      dataSources: [live]
`

func testEnv(values map[string]string) Env {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

func exampleEnv() Env {
	return testEnv(map[string]string{
		"SENTINEL_DATABASE_URL":   "postgres://sentinel.invalid/database",
		"SENTINEL_WEBHOOK_URL":    "https://hooks.invalid/sentinel",
		"SENTINEL_WEBHOOK_SECRET": "signing-value",
	})
}

func TestParseExample(t *testing.T) {
	t.Parallel()
	config, err := Parse([]byte(exampleYAML), exampleEnv())
	if err != nil {
		t.Fatal(err)
	}
	if len(config.Chains) != 2 || config.Chains[0].Name != "ethereum-mainnet" {
		t.Fatalf("chains = %#v", config.Chains)
	}
	if config.Chains[0].ChainID != 1 || config.Chains[0].Selector != 5009297550715157269 {
		t.Fatalf("ethereum identity = %d/%s", config.Chains[0].ChainID, config.Chains[0].Selector)
	}
	if len(config.Chains[0].Providers) != 2 || !config.Chains[0].Providers[1].Excluded {
		t.Fatalf("optional provider was not retained as excluded: %#v", config.Chains[0].Providers)
	}
	if config.Chains[1].DataSource != core.DataSimulated || config.Chains[1].Finality.SafeTag != true {
		t.Fatalf("local defaults = %#v", config.Chains[1])
	}
	if config.RPC.MaxAttempts != 4 || config.Ingest.InitialSpan != 2000 ||
		config.Lifecycle.EnrichRetryBase != 15*time.Second || config.API.QueryTimeout != 5*time.Second ||
		config.API.CommitRootLimit != 20 {
		t.Fatalf("defaults not applied: %#v %#v %#v", config.RPC, config.Ingest, config.API)
	}
	thresholds := config.LaneThresholds(5009297550715157269, 4949039107694359620)
	if thresholds.DelayedAfter != 25*time.Minute || thresholds.StalledAfter != 2*time.Hour {
		t.Fatalf("lane thresholds = %#v", thresholds)
	}
	if config.Alert.Rules[core.IncidentLaneDisabled].Enabled {
		t.Fatal("lane_disabled should be disabled")
	}
}

func TestLoad(t *testing.T) {
	t.Parallel()
	path := t.TempDir() + "/sentinel.yaml"
	if err := os.WriteFile(path, []byte(exampleYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	config, err := Load(path, exampleEnv())
	if err != nil {
		t.Fatal(err)
	}
	if len(config.Chains) != 2 {
		t.Fatalf("chains = %d", len(config.Chains))
	}
}

func TestStrictKeysAndDuplicates(t *testing.T) {
	t.Parallel()
	tests := map[string]string{
		"top unknown":        "unexpected: x",
		"top duplicate":      "database:\n  urlEnv: DB\ndatabase:\n  urlEnv: DB",
		"chain unknown":      "chains:\n- preset: ethereum-mainnet\n  unexpected: bad",
		"provider unknown":   "chains:\n- preset: ethereum-mainnet\n  providers:\n  - name: x\n    url: https://x.invalid\n    unexpected: bad",
		"finality unknown":   "chains:\n- preset: ethereum-mainnet\n  finality: {mode: tag, dept: 1}",
		"alert unknown":      "alert: {delayedAfte: 1m}",
		"lane unknown":       "alert:\n  lanes: [{source: '1', dest: '2', delaydAfter: 1m}]",
		"rule unknown":       "alert:\n  rules:\n    lane_disabled: {enabld: false}",
		"channel unknown":    "alert:\n  channels: [{name: x, type: log, typ: log}]",
		"chain duplicate":    "chains:\n- preset: ethereum-mainnet\n  name: a\n  name: b",
		"provider duplicate": "chains:\n- preset: ethereum-mainnet\n  providers:\n  - name: a\n    name: b\n    url: https://x.invalid",
		"finality duplicate": "chains:\n- preset: ethereum-mainnet\n  finality: {mode: tag, mode: depth}",
		"alert duplicate":    "alert:\n  delayedAfter: 1m\n  delayedAfter: 2m",
		"lane duplicate":     "alert:\n  lanes: [{source: '1', source: '2', dest: '3'}]",
		"rule duplicate":     "alert:\n  rules:\n    lane_disabled: {enabled: true, enabled: false}",
		"channel duplicate":  "alert:\n  channels: [{name: x, name: y, type: log}]",
	}
	for name, fragment := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse([]byte(fragment), nil)
			if err == nil {
				t.Fatal("expected error")
			}
			want := strings.Fields(name)[0]
			if want == "top" {
				want = strings.Split(fragment, ":")[0]
			}
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error %q does not contain %q", err, want)
			}
		})
	}
}

func TestValidationRules(t *testing.T) {
	t.Parallel()
	base := func(extra string) string {
		return `database: {urlEnv: DB}
chains:
- name: local
  chainId: 1
  selector: "1"
  networkType: local
  finality: {mode: tag}
  router: "0x0000000000000000000000000000000000000001"
  pollInterval: 1s
  liveLagBlocks: 1
  headStallAfter: 0s
  expectedFinality: 1s
  providers: [{name: p, url: https://rpc.invalid}]
` + extra
	}
	env := testEnv(map[string]string{"DB": "postgres://db.invalid/x"})
	tests := []struct{ name, extra, path string }{
		{"local live", "  dataSource: live\n", "chains[0].dataSource"},
		{"depth zero", "  finality: {mode: depth, depth: 0}\n", "chains[0].finality.depth"},
		{"tag depth", "  finality: {mode: tag, depth: 2}\n", "chains[0].finality.depth"},
		{"no provider", "  providers: []\n", "chains[0].providers"},
		{"short delayed", "alert: {delayedAfter: 59s}\n", "alert.delayedAfter"},
		{"delay beyond stall", "alert: {delayedAfter: 3h, stalledAfter: 2h}\n", "alert.delayedAfter"},
		{"delayed lookback", "alert: {stalledAfter: 192h}\n", "alert.delayedLookback"},
		{"failed lookback", "alert: {failedAfter: 25h}\n", "alert.failedLookback"},
		{"commit lookback", "alert: {commitExecutionBudget: 192h}\n", "alert.commitLookback"},
		{"delivery timeout", "coord: {outboxVisibility: 10s, deliveryTimeout: 6s}\n", "coord.deliveryTimeout"},
		{"observation gap", "lifecycle: {maxObservationGap: 1s}\n", "lifecycle.maxObservationGap"},
		{"literal credentials", "  providers: [{name: p, url: 'https://u:p@rpc.invalid'}]\n", "chains[0].providers[0].url"},
		{"literal query", "  providers: [{name: p, url: 'https://rpc.invalid/?key=x'}]\n", "chains[0].providers[0].url"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			input := base(test.extra)
			if strings.Contains(test.extra, "  finality:") {
				input = strings.Replace(input, "  finality: {mode: tag}\n", "", 1)
			}
			if strings.Contains(test.extra, "  providers:") {
				input = strings.Replace(input, "  providers: [{name: p, url: https://rpc.invalid}]\n", "", 1)
			}
			_, err := Parse([]byte(input), env)
			if err == nil || !strings.Contains(err.Error(), test.path) {
				t.Fatalf("error = %v, want path %s", err, test.path)
			}
		})
	}
}

func TestReportsEveryProblem(t *testing.T) {
	t.Parallel()
	data := `database: {urlEnv: DB}
chains:
- name: BAD
  chainId: 1
  selector: "1"
  networkType: local
  dataSource: live
  finality: {mode: depth, depth: 0}
  router: bad
  pollInterval: 20s
  liveLagBlocks: 1
  headStallAfter: 0s
  expectedFinality: 1s
  providers: []
lifecycle: {maxObservationGap: 1s}
`
	_, err := Parse([]byte(data), testEnv(map[string]string{"DB": "postgres://db.invalid/x"}))
	var validation *ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("error type = %T: %v", err, err)
	}
	if len(validation.Problems) != 6 {
		t.Fatalf("problems = %d: %v", len(validation.Problems), err)
	}
}

func TestUniquenessRules(t *testing.T) {
	t.Parallel()
	env := exampleEnv()
	tests := []struct {
		name, data, path string
	}{
		{"chain name", strings.Replace(exampleYAML, "name: local-a", "name: ethereum-mainnet", 1), "chains[1].name"},
		{"chain id", strings.Replace(exampleYAML, "chainId: 31337", "chainId: 1", 1), "chains[1].chainId"},
		{"selector", strings.Replace(exampleYAML, `selector: "3379446385462418246"`, `selector: "5009297550715157269"`, 1), "chains[1].selector"},
		{"provider name", strings.Replace(exampleYAML, "- name: private", "- name: publicnode", 1), "chains[0].providers[1].name"},
		{"channel name", strings.Replace(exampleYAML, "name: ops", "name: log", 1), "alert.channels[1].name"},
		{"lane", strings.Replace(exampleYAML, "  rules:\n", "    - { source: ethereum-mainnet, dest: \"4949039107694359620\" }\n  rules:\n", 1), "alert.lanes[1]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse([]byte(test.data), env)
			if err == nil || !strings.Contains(err.Error(), test.path) {
				t.Fatalf("error = %v, want path %s", err, test.path)
			}
		})
	}
}

func TestFormatsAndEnumerations(t *testing.T) {
	t.Parallel()
	base := `database: {urlEnv: DB}
chains:
- name: local
  chainId: 1
  selector: "1"
  networkType: local
  finality: {mode: tag}
  router: "0x0000000000000000000000000000000000000001"
  pollInterval: 1s
  liveLagBlocks: 1
  headStallAfter: 0s
  expectedFinality: 1s
  providers: [{name: p, url: https://rpc.invalid}]
`
	env := testEnv(map[string]string{"DB": "postgres://db.invalid/x"})
	tests := []struct {
		name, old, replacement, addition, path string
	}{
		{"chain name format", "name: local", "name: INVALID_name", "", "chains[0].name"},
		{"selector type", `selector: "1"`, "selector: 1", "", "chains[0].selector"},
		{"selector format", `selector: "1"`, `selector: "+1"`, "", "chains[0].selector"},
		{"address format", `router: "0x0000000000000000000000000000000000000001"`, "router: short", "", "chains[0].router"},
		{"network enum", "networkType: local", "networkType: staging", "", "chains[0].networkType"},
		{"data enum", "networkType: local", "networkType: local\n  dataSource: unknown", "", "chains[0].dataSource"},
		{"finality enum", "finality: {mode: tag}", "finality: {mode: instant}", "", "chains[0].finality.mode"},
		{"tag offset mode", "finality: {mode: tag}", "finality: {mode: depth, depth: 1, tagOffset: 1}", "", "chains[0].finality.tagOffset"},
		{"duration format", "pollInterval: 1s", "pollInterval: tomorrow", "", "chains[0].pollInterval"},
		{"provider scheme", "url: https://rpc.invalid", "url: ftp://rpc.invalid", "", "chains[0].providers[0].url"},
		{"optional literal", "url: https://rpc.invalid", "url: https://rpc.invalid, optional: true", "", "chains[0].providers[0].optional"},
		{"extra role", "", "", "  extraContracts: [{address: \"0x0000000000000000000000000000000000000002\", role: bad, family: \"1.6\", remoteSelector: \"2\"}]\n", "chains[0].extraContracts[0].role"},
		{"extra family", "", "", "  extraContracts: [{address: \"0x0000000000000000000000000000000000000002\", role: onramp, family: \"3.0\", remoteSelector: \"2\"}]\n", "chains[0].extraContracts[0].family"},
		{"rule kind", "", "", "alert: {rules: {unknown: {enabled: true}}}\n", "alert.rules.unknown"},
		{"channel type", "", "", "alert: {channels: [{name: x, type: email}]}\n", "alert.channels[0].type"},
		{"channel severity", "", "", "alert: {channels: [{name: x, type: log, minSeverity: urgent}]}\n", "alert.channels[0].minSeverity"},
		{"channel kind", "", "", "alert: {channels: [{name: x, type: log, kinds: [unknown]}]}\n", "alert.channels[0].kinds[0]"},
		{"channel source", "", "", "alert: {channels: [{name: x, type: log, dataSources: [unknown]}]}\n", "alert.channels[0].dataSources[0]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			data := base
			if test.old != "" {
				data = strings.Replace(data, test.old, test.replacement, 1)
			}
			data += test.addition
			_, err := Parse([]byte(data), env)
			if err == nil || !strings.Contains(err.Error(), test.path) {
				t.Fatalf("error = %v, want path %s", err, test.path)
			}
		})
	}
}

func TestEnvironmentURLMayContainCredentialsAndQuery(t *testing.T) {
	t.Parallel()
	data := strings.Replace(exampleYAML, "optional: true", "optional: false", 1)
	credentials := "user:" + "value"
	env := testEnv(map[string]string{
		"SENTINEL_DATABASE_URL":   "postgres://db.invalid/x",
		"ETHEREUM_RPC_URL":        "https://" + credentials + "@rpc.invalid/path?key=value",
		"SENTINEL_WEBHOOK_URL":    "https://" + credentials + "@hooks.invalid/path?key=value",
		"SENTINEL_WEBHOOK_SECRET": "secret",
	})
	if _, err := Parse([]byte(data), env); err != nil {
		t.Fatal(err)
	}
}

func TestPresets(t *testing.T) {
	t.Parallel()
	expected := []struct {
		name, display, researchName, blockInterval, router string
		id, selector, depth, offset, liveLag               uint64
		network                                            NetworkType
		mode                                               core.FinalityMode
		poll, headStall, expectedFinality                  time.Duration
	}{
		{"ethereum-mainnet", "Ethereum", "Ethereum (1)", "12 s", "0x80226fc0Ee2b096224EeAc085Bb9a8cba1146f7D", 1, 5009297550715157269, 0, 0, 5, NetworkMainnet, core.FinalityByTag, 6 * time.Second, 3 * time.Minute, 16 * time.Minute},
		{"arbitrum-mainnet", "Arbitrum One", "Arbitrum One (42161)", "0.25 s", "0x141fa059441E0ca23ce184B6A78bafD2A517DdE8", 42161, 4949039107694359620, 0, 0, 240, NetworkMainnet, core.FinalityByTag, 2 * time.Second, 0, 19 * time.Minute},
		{"base-mainnet", "Base", "Base (8453)", "0.2 s", "0x881e3A65B4d4a04dD529061dd0071cf975F58bCD", 8453, 15971525489660198786, 0, 0, 300, NetworkMainnet, core.FinalityByTag, 2 * time.Second, 2 * time.Minute, 18 * time.Minute},
		{"optimism-mainnet", "OP Mainnet", "OP Mainnet (10)", "2 s", "0x3206695CaE29952f4b0c22a169725a865bc8Ce0f", 10, 3734403246176062136, 0, 0, 30, NetworkMainnet, core.FinalityByTag, 2 * time.Second, 2 * time.Minute, 20 * time.Minute},
		{"polygon-mainnet", "Polygon PoS", "Polygon PoS (137)", "1.5 s", "0x849c5ED5a80F5B408Dd4969b78c2C8fdf0565Bfe", 137, 4051577828743386545, 500, 0, 40, NetworkMainnet, core.FinalityByDepth, 3 * time.Second, 2 * time.Minute, 17 * time.Minute},
		{"avalanche-mainnet", "Avalanche C-Chain", "Avalanche C (43114)", "1 s", "0xF4c7E640EdA248ef95972845a62bdC74237805dB", 43114, 6433500567565415381, 0, 2, 60, NetworkMainnet, core.FinalityByTag, 2 * time.Second, 2 * time.Minute, 10 * time.Second},
		{"bsc-mainnet", "BNB Smart Chain", "BNB Smart Chain (56)", "0.45 s", "0x34B03Cb9086d7D758AC55af71584F81A598759FE", 56, 11344663589394136015, 0, 2, 130, NetworkMainnet, core.FinalityByTag, 2 * time.Second, 2 * time.Minute, 10 * time.Second},
		{"ethereum-sepolia", "Ethereum Sepolia", "Sepolia (11155111)", "12 s", "0x0BF3dE8c5D3e8A2B34D2BEeB17ABfCeBaf363A59", 11155111, 16015286601757825753, 0, 0, 5, NetworkTestnet, core.FinalityByTag, 6 * time.Second, 3 * time.Minute, 18 * time.Minute},
		{"arbitrum-sepolia", "Arbitrum Sepolia", "Arbitrum Sepolia (421614)", "0.3 s", "0x2a9C5afB0d0e4BAb2BCdaE109EC4b0c4Be15a165", 421614, 3478487238524512106, 0, 0, 240, NetworkTestnet, core.FinalityByTag, 2 * time.Second, 0, 17 * time.Minute},
		{"base-sepolia", "Base Sepolia", "Base Sepolia (84532)", "0.2 s", "0xD3b06cEbF099CE7DA4AcCf578aaebFDBd6e88a93", 84532, 10344971235874465080, 0, 0, 300, NetworkTestnet, core.FinalityByTag, 2 * time.Second, 2 * time.Minute, 24 * time.Minute},
		{"optimism-sepolia", "OP Sepolia", "OP Sepolia (11155420)", "2 s", "0x114A20A10b43D4115e5aeef7345a1A71d2a60C57", 11155420, 5224473277236331295, 0, 0, 30, NetworkTestnet, core.FinalityByTag, 2 * time.Second, 2 * time.Minute, 26 * time.Minute},
		{"avalanche-fuji", "Avalanche Fuji", "Avalanche Fuji (43113)", "1 s", "0xF694E193200268f9a4868e4Aa017A0118C9a8177", 43113, 14767482510784806043, 0, 2, 60, NetworkTestnet, core.FinalityByTag, 2 * time.Second, 2 * time.Minute, 10 * time.Second},
	}
	research, err := os.ReadFile("../../docs/research/official-docs.md")
	if err != nil {
		t.Fatal(err)
	}
	architecture, err := os.ReadFile("../../docs/spec/ARCHITECTURE.md")
	if err != nil {
		t.Fatal(err)
	}
	routers := make(map[string]string)
	for _, line := range strings.Split(string(research), "\n") {
		columns := strings.Split(line, "|")
		if len(columns) >= 6 && strings.HasPrefix(strings.TrimSpace(columns[4]), "0x") {
			routers[strings.TrimSpace(columns[1])] = strings.TrimSpace(columns[4])
		}
	}
	for _, want := range expected {
		got, ok := presets[want.name]
		if !ok {
			t.Errorf("missing preset %s", want.name)
			continue
		}
		if got.Name != want.name || got.DisplayName != want.display || got.NetworkType != want.network ||
			uint64(got.ChainID) != want.id || uint64(got.Selector) != want.selector || got.Finality.Mode != want.mode ||
			got.Finality.Depth != want.depth || got.Finality.TagOffset != want.offset || got.PollInterval != want.poll ||
			got.LiveLagBlocks != want.liveLag || got.HeadStallAfter != want.headStall || got.ExpectedFinality != want.expectedFinality {
			t.Errorf("%s = %#v", want.name, got)
		}
		if !got.Finality.SafeTag {
			t.Errorf("%s safeTag = false", want.name)
		}
		if got.Router != want.router || !strings.EqualFold(routers[want.researchName], want.router) {
			t.Errorf("%s Router = %s, research row = %s, want %s", want.name, got.Router, routers[want.researchName], want.router)
		}
		policy := "`tag`"
		if want.depth != 0 {
			policy = "`depth`, 500 blocks"
		} else if want.offset != 0 {
			policy = "`tag`, offset 2"
		}
		identityRow := fmt.Sprintf("| %s | `%s` | %d | %d | %s |", want.display, want.name, want.id, want.selector, policy)
		if !bytes.Contains(architecture, []byte(identityRow)) {
			t.Errorf("section 24 identity row absent: %s", identityRow)
		}
		compactDuration := func(value time.Duration) string {
			if value >= time.Minute && value%time.Minute == 0 {
				return fmt.Sprintf("%dm", value/time.Minute)
			}
			return value.String()
		}
		head := compactDuration(want.headStall)
		if want.headStall == 0 {
			head = "off"
		}
		timingRow := fmt.Sprintf("| %s | %s | %s | %d | %s | %s |", want.display, want.blockInterval, compactDuration(want.poll), want.liveLag, head, compactDuration(want.expectedFinality))
		if !bytes.Contains(architecture, []byte(timingRow)) {
			t.Errorf("section 24 timing row absent: %s", timingRow)
		}
	}
	if len(presets) != len(expected) {
		t.Errorf("preset count = %d, want %d", len(presets), len(expected))
	}
}

func TestSecretRepresentationsAndRedaction(t *testing.T) {
	t.Parallel()
	secretValue := strings.Join([]string{"deterministic", "secret", "4d781753a324ad6e"}, "-")
	host := secretValue + ".invalid"
	providerURL := "https://" + host + "/rpc/" + secretValue
	env := testEnv(map[string]string{
		"SENTINEL_DATABASE_URL":   "postgres://" + secretValue + "@db.invalid/x",
		"ETHEREUM_RPC_URL":        providerURL,
		"SENTINEL_WEBHOOK_URL":    "https://hooks.invalid/" + secretValue,
		"SENTINEL_WEBHOOK_SECRET": secretValue,
	})
	data := strings.Replace(exampleYAML, "optional: true", "optional: true\n        hideHost: true", 1)
	config, err := Parse([]byte(data), env)
	if err != nil {
		t.Fatal(err)
	}
	secret, _ := config.Alert.Channels[1].Secret.Reveal()
	if secret != secretValue {
		t.Fatal("Reveal did not return the value")
	}
	values := []string{
		fmt.Sprintf("%v", config), fmt.Sprintf("%+v", config), fmt.Sprintf("%#v", config),
		fmt.Sprintf("%s", config.Alert.Channels[1].Secret), fmt.Sprintf("%q", config.Alert.Channels[1].Secret),
		string(config.Redacted()),
	}
	jsonValue, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	values = append(values, string(jsonValue))
	yamlValue, err := yaml.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	values = append(values, string(yamlValue))
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	logger.Info("config", "secret", config.Alert.Channels[1].Secret, "provider", config.Chains[0].Providers[1])
	values = append(values, logBuffer.String())
	for _, value := range values {
		for _, forbidden := range []string{secretValue, providerURL, host} {
			if strings.Contains(value, forbidden) {
				t.Fatalf("representation leaked %q: %s", forbidden, value)
			}
		}
	}
}

func TestRedactedRoundTrip(t *testing.T) {
	t.Parallel()
	config, err := Parse([]byte(exampleYAML), exampleEnv())
	if err != nil {
		t.Fatal(err)
	}
	redacted := config.Redacted()
	got, err := Parse(redacted, exampleEnv())
	if err != nil {
		t.Fatalf("redacted parse: %v\n%s", err, redacted)
	}
	if !reflect.DeepEqual(config, got) {
		t.Fatalf("round trip differs\nwant: %#v\n got: %#v", config, got)
	}
}

func TestEveryKeyEffectiveRoundTrip(t *testing.T) {
	t.Parallel()
	data := `database: {urlEnv: DB, maxConns: 9}
http: {listen: "127.0.0.1:9000", staticDir: web/dist, corsOrigins: [https://ui.invalid]}
log: {level: debug, format: text}
rpc:
  timeout: 1s
  maxAttempts: 2
  baseBackoff: 3ms
  maxBackoff: 4s
  maxRetryAfter: 5s
  ratePerSecond: 6.5
  burst: 7
  maxConcurrency: 8
  failureThreshold: 9
  openFor: 10s
  maxOpenFor: 11s
  maxHeadLag: 12s
  probeInterval: 13s
  maxBatch: 14
  maxRange: 15
  methodFailureThreshold: 16
  methodCooldown: 17s
  maxMethodCooldown: 18s
  historyFloorSlack: 19
  maxResponseBytes: 20000
  statusWindow: 21s
chain: {walkBatchSize: 22}
ingest:
  initialSpan: 23
  maxSpan: 24
  maxLogsPerBatch: 25
  spanMemory: 26s
  backfillWorkers: 27
  backfillSegment: 28
  staleObservations: 29
  poisonAttempts: 30
  haltedRetryInterval: 31s
  degradedAfter: 32s
  reconcileInterval: 33s
coord:
  leaseTTL: 34s
  standbyInterval: 35s
  txStatementTimeout: 36s
  outboxVisibility: 80s
  deliveryTimeout: 39s
  outboxMaxAttempts: 40
maintenance:
  outboxRetention: 41h
  reconcileRunRetention: 42h
  orphanedLogRetention: 43h
  retentionBatch: 44
  retentionInterval: 44s
registry: {refreshInterval: 45s, statusInterval: 46s}
lifecycle: {maxObservationGap: 47s, advanceBatch: 48, maxRootSpan: 49, enrichAttempts: 50, enrichRetryBase: 51s}
api: {queryTimeout: 52s, flagScanLimit: 53, commitRootLimit: 54, streamCoalesce: 55ms, streamMaxClients: 56}
chains:
- preset: ethereum-mainnet
  name: first
  chainId: 1001
  selector: "1001"
  displayName: First
  networkType: local
  dataSource: simulated
  finality: {mode: tag, tagOffset: 3, safeTag: false}
  router: "0x0000000000000000000000000000000000000001"
  pollInterval: 2s
  liveLagBlocks: 55
  headStallAfter: 56s
  expectedFinality: 57s
  finalityStallAfter: 58s
  start: {block: 59}
  remoteSelectors: ["60"]
  extraContracts:
  - {address: "0x0000000000000000000000000000000000000002", role: onramp, family: "1.6", remoteSelector: "61"}
  providers:
  - name: secret
    urlEnv: RPC
    optional: false
    hideHost: true
    timeout: 62s
    ratePerSecond: 63.5
    burst: 64
    maxConcurrency: 65
    maxBatch: 66
    maxRange: 67
    maxResponseBytes: 68000
- name: second
  chainId: 1002
  selector: "1002"
  displayName: Second
  networkType: local
  dataSource: simulated
  finality: {mode: depth, depth: 2, safeTag: true}
  router: "0x0000000000000000000000000000000000000003"
  pollInterval: 3s
  liveLagBlocks: 69
  headStallAfter: 0s
  expectedFinality: 70s
  start: {headMinus: 71}
  providers: [{name: public, url: https://rpc.invalid}]
alert:
  evaluateInterval: 72s
  delayedAfter: 73m
  stalledAfter: 74m
  delayedLookback: 100m
  failedAfter: 76m
  failedLookback: 77m
  commitExecutionBudget: 78m
  commitLookback: 79m
  evidenceLimit: 80
  scanLimit: 81
  lanes: [{source: first, dest: second, delayedAfter: 82m, stalledAfter: 83m}]
  rules: {messages_delayed: {enabled: false}}
  channels:
  - name: hook
    type: webhook
    minSeverity: critical
    kinds: [messages_delayed]
    dataSources: [simulated]
    urlEnv: HOOK
    secretEnv: SIGN
`
	env := testEnv(map[string]string{
		"DB": "postgres://db.invalid/x", "RPC": "https://private.invalid/key",
		"HOOK": "https://hooks.invalid/path", "SIGN": "signing-secret",
	})
	config, err := Parse([]byte(data), env)
	if err != nil {
		t.Fatal(err)
	}
	redacted := config.Effective()
	if !bytes.Contains(redacted, []byte("<set>")) || bytes.Contains(redacted, []byte("signing-secret")) {
		t.Fatalf("redaction markers are wrong:\n%s", redacted)
	}
	got, err := Parse(redacted, env)
	if err != nil {
		t.Fatalf("redacted parse: %v\n%s", err, redacted)
	}
	if !reflect.DeepEqual(config, got) {
		t.Fatalf("every-key round trip differs\nwant: %#v\n got: %#v", config, got)
	}
}

func TestMappings(t *testing.T) {
	t.Parallel()
	data := strings.Replace(exampleYAML, "ratePerSecond: 25", `timeout: 3s
        ratePerSecond: 25
        burst: 7
        maxConcurrency: 8
        maxBatch: 9
        maxResponseBytes: 12345`, 1)
	data += `
rpc:
  timeout: 4s
  maxAttempts: 6
  baseBackoff: 1s
  maxBackoff: 2s
  maxRetryAfter: 3s
  ratePerSecond: 12
  burst: 13
  maxConcurrency: 14
  failureThreshold: 15
  openFor: 16s
  maxOpenFor: 17s
  maxHeadLag: 18s
  probeInterval: 19s
  maxBatch: 20
  maxRange: 21
  methodFailureThreshold: 22
  methodCooldown: 23s
  maxMethodCooldown: 24s
  historyFloorSlack: 25
  maxResponseBytes: 26000
  statusWindow: 27s
coord:
  leaseTTL: 31s
  standbyInterval: 32s
  txStatementTimeout: 33s
  outboxVisibility: 70s
  deliveryTimeout: 34s
  outboxMaxAttempts: 35
`
	env := testEnv(map[string]string{
		"SENTINEL_DATABASE_URL":   "postgres://db.invalid/x",
		"ETHEREUM_RPC_URL":        "https://private.invalid/rpc",
		"SENTINEL_WEBHOOK_URL":    "https://hooks.invalid/x",
		"SENTINEL_WEBHOOK_SECRET": "secret",
	})
	config, err := Parse([]byte(data), env)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := config.RPCPool(core.ChainSelector(5009297550715157269))
	if err != nil {
		t.Fatal(err)
	}
	wantPool := rpc.PoolConfig{
		Timeout: 4 * time.Second, MaxAttempts: 6, BaseBackoff: time.Second,
		MaxBackoff: 2 * time.Second, MaxRetryAfter: 3 * time.Second,
		RatePerSecond: 12, Burst: 13, MaxConcurrency: 14, FailureThreshold: 15,
		OpenFor: 16 * time.Second, MaxOpenFor: 17 * time.Second,
		MaxHeadLag: 18 * time.Second, ProbeInterval: 19 * time.Second,
		MaxBatch: 20, MaxRange: 21, MethodFailureThreshold: 22,
		MethodCooldown: 23 * time.Second, MaxMethodCooldown: 24 * time.Second,
		HistoryFloorSlack: 25, MaxResponseBytes: 26000, StatusWindow: 27 * time.Second,
		RequireFinalizedTag: true,
	}
	if !reflect.DeepEqual(pool, wantPool) {
		t.Fatalf("pool = %#v, want %#v", pool, wantPool)
	}
	providers, err := config.Providers(core.ChainSelector(5009297550715157269))
	if err != nil {
		t.Fatal(err)
	}
	wantProvider := rpc.ProviderConfig{
		Name: "private", URL: "https://private.invalid/rpc", Timeout: 3 * time.Second,
		MaxBatch: 9, MaxRange: 10000, MaxResponseBytes: 12345,
		RatePerSecond: 25, Burst: 7, MaxConcurrency: 8,
	}
	// Headers, Gate, and Observer are supplied by runtime wiring, not the file.
	if len(providers) != 2 || !reflect.DeepEqual(providers[1], wantProvider) ||
		providers[1].Headers != nil || providers[1].Gate != nil || providers[1].Observer != nil {
		t.Fatalf("providers = %#v", providers)
	}
	coord := config.Coord()
	if coord.LeaseTTL != 31*time.Second || coord.StandbyInterval != 32*time.Second || coord.TxStatementTimeout != 33*time.Second || coord.OutboxVisibility != 70*time.Second || coord.DeliveryTimeout != 34*time.Second || coord.OutboxMaxAttempts != 35 || coord.Rand != nil {
		t.Fatalf("coord = %#v", coord)
	}
}

func FuzzParse(f *testing.F) {
	f.Add([]byte(exampleYAML))
	f.Add([]byte("{}"))
	f.Add([]byte("chains: ["))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = Parse(data, exampleEnv())
	})
}
