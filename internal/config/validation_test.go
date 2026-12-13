package config

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"go.yaml.in/yaml/v3"
)

const validConfig = `database: {urlEnv: DB}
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

var validEnv = testEnv(map[string]string{"DB": "postgres://db.invalid/x"})

func requireProblemPath(t *testing.T, data, path string) {
	t.Helper()
	_, err := Parse([]byte(data), validEnv)
	if err == nil || !strings.Contains(err.Error(), path+":") {
		t.Fatalf("error = %v, want problem at %s", err, path)
	}
}

func TestAmendedValueBoundaries(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, addition, path string
	}{
		{"pool rate zero", "rpc: {ratePerSecond: 0}\n", "rpc.ratePerSecond"},
		{"pool rate below one", "rpc: {ratePerSecond: 0.999}\n", "rpc.ratePerSecond"},
		{"pool rate nan", "rpc: {ratePerSecond: .nan}\n", "rpc.ratePerSecond"},
		{"pool rate positive infinity", "rpc: {ratePerSecond: .inf}\n", "rpc.ratePerSecond"},
		{"provider rate zero", "", "chains[0].providers[0].ratePerSecond"},
		{"provider rate below one", "", "chains[0].providers[0].ratePerSecond"},
		{"provider rate nan", "", "chains[0].providers[0].ratePerSecond"},
		{"provider rate positive infinity", "", "chains[0].providers[0].ratePerSecond"},
		{"base backoff zero", "rpc: {baseBackoff: 0s}\n", "rpc.baseBackoff"},
		{"max head lag zero", "rpc: {maxHeadLag: 0s}\n", "rpc.maxHeadLag"},
		{"failed after zero", "alert: {failedAfter: 0s}\n", "alert.failedAfter"},
		{"failed after negative", "alert: {failedAfter: -1ns}\n", "alert.failedAfter"},
		{"commit budget zero", "alert: {commitExecutionBudget: 0s}\n", "alert.commitExecutionBudget"},
		{"commit budget negative", "alert: {commitExecutionBudget: -1ns}\n", "alert.commitExecutionBudget"},
		{"pool max range zero", "rpc: {maxRange: 0}\n", "rpc.maxRange"},
		{"provider max range zero", "", "chains[0].providers[0].maxRange"},
		{"provider timeout zero", "", "chains[0].providers[0].timeout"},
		{"provider burst zero", "", "chains[0].providers[0].burst"},
		{"provider concurrency zero", "", "chains[0].providers[0].maxConcurrency"},
		{"provider batch zero", "", "chains[0].providers[0].maxBatch"},
		{"provider response limit zero", "", "chains[0].providers[0].maxResponseBytes"},
		{"initial span above max", "ingest: {initialSpan: 2, maxSpan: 1}\n", "ingest.initialSpan"},
		{"live lag zero", "", "chains[0].liveLagBlocks"},
		{"poll interval zero", "", "chains[0].pollInterval"},
		{"expected finality zero", "", "chains[0].expectedFinality"},
		{"retention interval zero", "maintenance: {retentionInterval: 0s}\n", "maintenance.retentionInterval"},
		{"observation below twice poll", "lifecycle: {maxObservationGap: 1999ms}\n", "lifecycle.maxObservationGap"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			data := validConfig + test.addition
			switch test.name {
			case "provider rate zero":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, ratePerSecond: 0", 1)
			case "provider rate below one":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, ratePerSecond: 0.999", 1)
			case "provider rate nan":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, ratePerSecond: .nan", 1)
			case "provider rate positive infinity":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, ratePerSecond: .inf", 1)
			case "provider max range zero":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, maxRange: 0", 1)
			case "provider timeout zero":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, timeout: 0s", 1)
			case "provider burst zero":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, burst: 0", 1)
			case "provider concurrency zero":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, maxConcurrency: 0", 1)
			case "provider batch zero":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, maxBatch: 0", 1)
			case "provider response limit zero":
				data = strings.Replace(data, "url: https://rpc.invalid", "url: https://rpc.invalid, maxResponseBytes: 0", 1)
			case "live lag zero":
				data = strings.Replace(data, "liveLagBlocks: 1", "liveLagBlocks: 0", 1)
			case "poll interval zero":
				data = strings.Replace(data, "pollInterval: 1s", "pollInterval: 0s", 1)
			case "expected finality zero":
				data = strings.Replace(data, "expectedFinality: 1s", "expectedFinality: 0s", 1)
			}
			requireProblemPath(t, data, test.path)
		})
	}
}

func TestAmendedValueAllowedBoundaries(t *testing.T) {
	t.Parallel()
	data := strings.Replace(validConfig, "url: https://rpc.invalid", "url: https://rpc.invalid, ratePerSecond: 1, maxRange: 1", 1)
	data += `rpc: {ratePerSecond: 1, maxRange: 1, historyFloorSlack: 0}
lifecycle: {maxObservationGap: 2s}
maintenance: {retentionInterval: 1ns}
`
	config, err := Parse([]byte(data), validEnv)
	if err != nil {
		t.Fatal(err)
	}
	if config.RPC.RatePerSecond != 1 || config.RPC.MaxRange != 1 || !config.RPC.MaxRangeSet ||
		config.RPC.HistoryFloorSlack != 0 || config.Chains[0].Providers[0].MaxRange != 1 {
		t.Fatalf("boundary values = %#v / %#v", config.RPC, config.Chains[0].Providers[0])
	}

	withoutRange, err := Parse([]byte(validConfig), validEnv)
	if err != nil {
		t.Fatal(err)
	}
	if withoutRange.RPC.MaxRangeSet || withoutRange.Chains[0].Providers[0].MaxRangeSet {
		t.Fatal("absent maxRange was marked present")
	}
	if strings.Contains(string(withoutRange.Redacted()), "maxRange:") {
		t.Fatalf("absent maxRange appeared in redaction:\n%s", withoutRange.Redacted())
	}
}

func TestEveryPositiveParameterRejectsZero(t *testing.T) {
	t.Parallel()
	tests := []struct{ path, value string }{
		{"rpc.timeout", "0s"}, {"rpc.maxAttempts", "0"}, {"rpc.maxBackoff", "0s"},
		{"rpc.maxRetryAfter", "0s"}, {"rpc.burst", "0"}, {"rpc.maxConcurrency", "0"},
		{"rpc.failureThreshold", "0"}, {"rpc.openFor", "0s"}, {"rpc.maxOpenFor", "0s"},
		{"rpc.probeInterval", "0s"}, {"rpc.maxBatch", "0"}, {"rpc.methodFailureThreshold", "0"},
		{"rpc.methodCooldown", "0s"}, {"rpc.maxMethodCooldown", "0s"}, {"rpc.maxResponseBytes", "0"},
		{"rpc.statusWindow", "0s"}, {"chain.walkBatchSize", "0"}, {"ingest.initialSpan", "0"},
		{"ingest.maxSpan", "0"}, {"ingest.maxLogsPerBatch", "0"}, {"ingest.spanMemory", "0s"},
		{"ingest.backfillWorkers", "0"}, {"ingest.backfillSegment", "0"}, {"ingest.staleObservations", "0"},
		{"ingest.poisonAttempts", "0"}, {"ingest.haltedRetryInterval", "0s"}, {"ingest.degradedAfter", "0s"},
		{"ingest.reconcileInterval", "0s"}, {"coord.leaseTTL", "0s"}, {"coord.standbyInterval", "0s"},
		{"coord.txStatementTimeout", "0s"}, {"coord.outboxVisibility", "0s"}, {"coord.deliveryTimeout", "0s"},
		{"coord.outboxMaxAttempts", "0"}, {"maintenance.outboxRetention", "0s"},
		{"maintenance.reconcileRunRetention", "0s"}, {"maintenance.orphanedLogRetention", "0s"},
		{"maintenance.retentionBatch", "0"}, {"registry.refreshInterval", "0s"},
		{"registry.statusInterval", "0s"}, {"lifecycle.maxObservationGap", "0s"},
		{"lifecycle.advanceBatch", "0"}, {"lifecycle.maxRootSpan", "0"}, {"lifecycle.enrichAttempts", "0"},
		{"lifecycle.enrichRetryBase", "0s"},
		{"alert.evaluateInterval", "0s"}, {"alert.delayedAfter", "0s"}, {"alert.stalledAfter", "0s"}, {"alert.delayedLookback", "0s"},
		{"alert.failedLookback", "0s"}, {"alert.commitLookback", "0s"}, {"alert.evidenceLimit", "0"},
		{"alert.scanLimit", "0"}, {"api.queryTimeout", "0s"}, {"api.flagScanLimit", "0"},
		{"api.commitRootLimit", "0"},
		{"api.streamCoalesce", "0s"}, {"api.streamMaxClients", "0"},
	}
	for _, test := range tests {
		t.Run(test.path, func(t *testing.T) {
			t.Parallel()
			parts := strings.Split(test.path, ".")
			data := validConfig + parts[0] + ": {" + parts[1] + ": " + test.value + "}\n"
			requireProblemPath(t, data, test.path)
		})
	}
}

func TestOneDocumentAndYAMLGraphRestrictions(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, data, path string }{
		{"second document", validConfig + "---\nbogus: 1\n", "file must contain exactly one YAML document"},
		{"anchor", "database: &db {urlEnv: DB}\nchains: []\n", "database"},
		{"alias", "database: &db {urlEnv: DB}\nhttp: *db\nchains: []\n", "http"},
		{"merge", "database: &db {urlEnv: DB}\nhttp: {<<: *db}\nchains: []\n", "http.<<"},
		{"non string struct key", "? [database]\n: {urlEnv: DB}\n", "mapping keys must be strings"},
		{"non string map key", "alert:\n  rules:\n    ? [a]\n    : {enabled: true}\n", "alert.rules"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse([]byte(test.data), validEnv)
			if err == nil || !strings.Contains(err.Error(), test.path) {
				t.Fatalf("error = %v, want %q", err, test.path)
			}
		})
	}
}

func TestEmptyInputIsAValidationProblem(t *testing.T) {
	t.Parallel()
	for name, data := range map[string]string{
		"empty": "", "spaces": " \n   \n", "comments": "# first\n  # second\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse([]byte(data), validEnv)
			var validation *ValidationError
			if !errors.As(err, &validation) {
				t.Fatalf("error = %T %v, want *ValidationError", err, err)
			}
			if len(validation.Problems) != 1 || validation.Problems[0].Path != "" ||
				validation.Problems[0].Message != "empty document" {
				t.Fatalf("problems = %#v", validation.Problems)
			}
		})
	}
}

func TestUnknownKeysAreRemovedBeforeDecode(t *testing.T) {
	t.Parallel()
	const unknowns = 64
	var input strings.Builder
	input.WriteString("database: {urlEnv: DB}\nchains: []\n")
	for i := range unknowns {
		input.WriteString("unknown")
		fmt.Fprint(&input, i)
		input.WriteString(": value\n")
	}
	var document yaml.Node
	if err := yaml.NewDecoder(strings.NewReader(input.String())).Decode(&document); err != nil {
		t.Fatal(err)
	}
	locations := sourceLocations{"": document.Content[0].Line}
	errs := errorList{loc: locations, seen: make(map[[2]string]bool), invalid: make(map[string]bool)}
	checkShape(document.Content[0], reflect.TypeFor[rawConfig](), "", locations, &errs)
	if got := len(document.Content[0].Content) / 2; got != 2 {
		t.Fatalf("mapping pairs handed to decoder = %d, want 2 known pairs", got)
	}
	if len(errs.problems) != unknowns {
		t.Fatalf("problems = %d, want %d", len(errs.problems), unknowns)
	}
}

func TestRootShapeErrorHasNoDerivedProblems(t *testing.T) {
	t.Parallel()
	for name, data := range map[string]string{"scalar": "value\n", "sequence": "[value]\n"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse([]byte(data), validEnv)
			var validation *ValidationError
			if !errors.As(err, &validation) {
				t.Fatalf("error = %T %v, want *ValidationError", err, err)
			}
			if len(validation.Problems) != 1 || validation.Problems[0].Path != "" ||
				validation.Problems[0].Message != "must be a mapping" {
				t.Fatalf("problems = %#v", validation.Problems)
			}
		})
	}
}

func TestShapeAndRuleProblemsAggregateInFileOrder(t *testing.T) {
	t.Parallel()
	data := `bogus: 1
rpc:
  timeout: 3
  maxRange: -1
  maxAttempts: 0
database: {urlEnv: DB}
chains:
- preset: ethereum-mainnet
  providers: [{name: p, url: https://rpc.invalid}]
`
	_, err := Parse([]byte(data), validEnv)
	var validation *ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("error = %T %v", err, err)
	}
	want := []string{"bogus", "rpc.timeout", "rpc.maxRange", "rpc.maxAttempts"}
	if len(validation.Problems) != len(want) {
		t.Fatalf("problems = %#v", validation.Problems)
	}
	for i, path := range want {
		if validation.Problems[i].Path != path {
			t.Fatalf("problem %d = %s, want %s: %v", i, validation.Problems[i].Path, path, err)
		}
	}
}

func TestProblemsAreSortedByFileOrderAcrossValidationPhases(t *testing.T) {
	t.Parallel()
	data := `alert:
  lanes: [{source: "1", dest: "1", delayedAfter: 30s}]
database: {urlEnv: DB}
chains:
- name: local
  chainId: 1
  selector: "1"
  networkType: local
  dataSource: live
  finality: {mode: tag}
  router: "0x0000000000000000000000000000000000000001"
  pollInterval: 1s
  liveLagBlocks: 1
  headStallAfter: 0s
  expectedFinality: 1s
  providers: [{name: p, url: https://rpc.invalid}]
`
	_, err := Parse([]byte(data), validEnv)
	var validation *ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("error = %T %v, want *ValidationError", err, err)
	}
	want := []string{"alert.lanes[0].delayedAfter", "chains[0].dataSource"}
	if len(validation.Problems) != len(want) {
		t.Fatalf("problems = %#v", validation.Problems)
	}
	for i, path := range want {
		if validation.Problems[i].Path != path {
			t.Fatalf("problem %d = %s, want %s", i, validation.Problems[i].Path, path)
		}
	}
}

func TestInheritedInvalidPoolValuesAreReportedOnce(t *testing.T) {
	t.Parallel()
	for name, addition := range map[string]string{
		"rate":      "rpc: {ratePerSecond: 0.5}\n",
		"max range": "rpc: {maxRange: 0}\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse([]byte(validConfig+addition), validEnv)
			var validation *ValidationError
			if !errors.As(err, &validation) {
				t.Fatalf("error = %T %v, want *ValidationError", err, err)
			}
			if len(validation.Problems) != 1 || !strings.HasPrefix(validation.Problems[0].Path, "rpc.") {
				t.Fatalf("problems = %#v", validation.Problems)
			}
		})
	}
}

func TestRedactedCommentsPreserveMultilineAndUnsetProvider(t *testing.T) {
	t.Parallel()
	data := strings.Replace(validConfig, "  networkType: local", "  displayName: |-\n    a\n    urlEnv: b\n  networkType: local", 1)
	data = strings.Replace(data, "providers: [{name: p, url: https://rpc.invalid}]", `providers:
  - {name: p, url: https://rpc.invalid}
  - {name: optional, urlEnv: OPTIONAL_RPC, optional: true}`, 1)
	config, err := Parse([]byte(data), validEnv)
	if err != nil {
		t.Fatal(err)
	}
	redacted := config.Redacted()
	if !strings.Contains(string(redacted), "name: optional") || !strings.Contains(string(redacted), "# <unset>") {
		t.Fatalf("unset optional provider missing:\n%s", redacted)
	}
	got, err := Parse(redacted, validEnv)
	if err != nil {
		t.Fatalf("redacted parse: %v\n%s", err, redacted)
	}
	if !reflect.DeepEqual(config, got) {
		t.Fatalf("round trip differs\nwant %#v\n got %#v\n%s", config, got, redacted)
	}
	providers, err := config.Providers(1)
	if err != nil {
		t.Fatal(err)
	}
	if len(providers) != 1 || providers[0].Name != "p" {
		t.Fatalf("runtime providers = %#v", providers)
	}
}

func TestRuleRegressionCases(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, data, path string }{
		{"chain unknown", strings.Replace(validConfig, "  chainId", "  unexpected: typo\n  chainId", 1), "chains[0].unexpected"},
		{"rules duplicate map key", validConfig + "alert:\n  rules:\n    lane_disabled: {enabled: true}\n    lane_disabled: {enabled: false}\n", "alert.rules.lane_disabled"},
		{"mainnet simulated", strings.Replace(strings.Replace(validConfig, "networkType: local", "networkType: mainnet", 1), "expectedFinality", "dataSource: simulated\n  expectedFinality", 1), "chains[0].dataSource"},
		{"testnet simulated", strings.Replace(strings.Replace(validConfig, "networkType: local", "networkType: testnet", 1), "expectedFinality", "dataSource: simulated\n  expectedFinality", 1), "chains[0].dataSource"},
		{"database literal user info", strings.Replace(validConfig, "urlEnv: DB", "url: 'postgres://u:p@db.invalid/x'", 1), "database.url"},
		{"literal empty query", strings.Replace(validConfig, "https://rpc.invalid", "'https://rpc.invalid?'", 1), "chains[0].providers[0].url"},
		{"literal fragment", strings.Replace(validConfig, "https://rpc.invalid", "'https://rpc.invalid/#key'", 1), "chains[0].providers[0].url"},
		{"webhook scheme", validConfig + "alert: {channels: [{name: x, type: webhook, urlEnv: HOOK}]}\n", "alert.channels[0].urlEnv"},
		{"start exclusive", strings.Replace(validConfig, "  providers:", "  start: {block: 1, headMinus: 2}\n  providers:", 1), "chains[0].start"},
		{"remote selector required", strings.Replace(validConfig, "  providers:", "  extraContracts: [{address: \"0x0000000000000000000000000000000000000002\", role: onramp, family: \"1.6\"}]\n  providers:", 1), "chains[0].extraContracts[0].remoteSelector"},
		{"finality stall positive", strings.Replace(validConfig, "  providers:", "  finalityStallAfter: 0s\n  providers:", 1), "chains[0].finalityStallAfter"},
		{"hide host literal", strings.Replace(validConfig, "url: https://rpc.invalid", "url: https://rpc.invalid, hideHost: true", 1), "chains[0].providers[0].hideHost"},
		{"unconfigured lane preset", validConfig + "alert: {lanes: [{source: ethereum-mainnet, dest: local}]}\n", "alert.lanes[0].source"},
	}
	env := testEnv(map[string]string{"DB": "postgres://db.invalid/x", "HOOK": "ftp://hooks.invalid/x"})
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse([]byte(test.data), env)
			if err == nil || !strings.Contains(err.Error(), test.path+":") {
				t.Fatalf("error = %v, want %s", err, test.path)
			}
		})
	}
}

func TestDefaultsAndDerivedFinalityFloor(t *testing.T) {
	t.Parallel()
	config, err := Parse([]byte(validConfig), validEnv)
	if err != nil {
		t.Fatal(err)
	}
	if config.Database.MaxConns != 20 || config.RPC.StatusWindow != 5*time.Minute ||
		config.Maintenance.RetentionInterval != 10*time.Minute {
		t.Fatalf("defaults = database %d, status %s, retention %s", config.Database.MaxConns, config.RPC.StatusWindow, config.Maintenance.RetentionInterval)
	}
	if config.Chains[0].FinalityStallAfter != 10*time.Minute {
		t.Fatalf("finalityStallAfter = %s", config.Chains[0].FinalityStallAfter)
	}
	channelConfig, err := Parse([]byte(validConfig+"alert: {channels: [{name: log, type: log}]}\n"), validEnv)
	if err != nil {
		t.Fatal(err)
	}
	if channelConfig.Alert.Channels[0].MinSeverity != core.SeverityInfo {
		t.Fatalf("default severity = %s", channelConfig.Alert.Channels[0].MinSeverity)
	}
}

func TestWebhookSigningSecretEnvironmentVariableMustNotBeEmpty(t *testing.T) {
	t.Parallel()
	data := validConfig + `alert:
  channels:
    - {name: ops, type: webhook, urlEnv: HOOK, secretEnv: SIGN}
`
	env := testEnv(map[string]string{
		"DB":   "postgres://db.invalid/x",
		"HOOK": "https://hooks.invalid/x",
		"SIGN": "",
	})
	_, err := Parse([]byte(data), env)
	if err == nil || !strings.Contains(err.Error(), "alert.channels[0].secretEnv: environment variable is empty") {
		t.Fatalf("error = %v", err)
	}
}

func TestMappingRejectsUnknownChainAndMapsFlags(t *testing.T) {
	t.Parallel()
	data := strings.Replace(validConfig, "finality: {mode: tag}", "finality: {mode: depth, depth: 1}", 1)
	data = strings.Replace(data, "url: https://rpc.invalid", "urlEnv: RPC, hideHost: true", 1)
	config, err := Parse([]byte(data), testEnv(map[string]string{
		"DB": "postgres://db.invalid/x", "RPC": "https://hidden.invalid/x",
	}))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := config.RPCPool(1)
	if err != nil {
		t.Fatal(err)
	}
	if pool.RequireFinalizedTag {
		t.Fatal("depth policy requested finalized tags")
	}
	providers, err := config.Providers(1)
	if err != nil {
		t.Fatal(err)
	}
	if len(providers) != 1 || !providers[0].HideHost {
		t.Fatalf("providers = %#v", providers)
	}
	if _, err := config.RPCPool(999); err == nil {
		t.Fatal("unknown pool selector succeeded")
	}
	if _, err := config.Providers(999); err == nil {
		t.Fatal("unknown provider selector succeeded")
	}
	retention := config.Retention()
	if retention.RetentionInterval != 10*time.Minute {
		t.Fatalf("retention mapping = %#v", retention)
	}
}

func TestLaneOverrideDurationsRejectZero(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"delayedAfter", "stalledAfter"} {
		data := validConfig + "alert: {lanes: [{source: local, dest: local, " + key + ": 0s}]}\n"
		requireProblemPath(t, data, "alert.lanes[0]."+key)
	}
}

func TestUnresolvedLanesDoNotDuplicate(t *testing.T) {
	t.Parallel()
	data := validConfig + `alert:
  lanes:
  - {source: missing-a, dest: local}
  - {source: missing-b, dest: local}
`
	_, err := Parse([]byte(data), validEnv)
	if err == nil || strings.Contains(err.Error(), "duplicates alert.lanes") {
		t.Fatalf("error = %v", err)
	}
}

func TestBackoffAndCooldownErrorsUseTheirOwnPaths(t *testing.T) {
	t.Parallel()
	for _, test := range []struct{ addition, path string }{
		{"rpc: {maxBackoff: 0s}\n", "rpc.maxBackoff"},
		{"rpc: {maxOpenFor: 0s}\n", "rpc.maxOpenFor"},
		{"rpc: {maxMethodCooldown: 0s}\n", "rpc.maxMethodCooldown"},
	} {
		requireProblemPath(t, validConfig+test.addition, test.path)
	}
}

func TestRateHelperRejectsAllNonFiniteValues(t *testing.T) {
	t.Parallel()
	for _, value := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if finiteAtLeastOne(value) {
			t.Fatalf("accepted %v", value)
		}
	}
}

func TestSecretCommentsAreOnReferenceLines(t *testing.T) {
	t.Parallel()
	config, err := Parse([]byte(validConfig), validEnv)
	if err != nil {
		t.Fatal(err)
	}
	redacted := string(config.Redacted())
	if strings.Count(redacted, "urlEnv: DB # <set>") != 1 {
		t.Fatalf("secret reference comment is misplaced:\n%s", redacted)
	}
}

func TestEveryRawLeafHasARedactedPath(t *testing.T) {
	t.Parallel()
	config, err := Parse([]byte(exampleYAML), exampleEnv())
	if err != nil {
		t.Fatal(err)
	}
	config.RPC.MaxRange, config.RPC.MaxRangeSet = 99, true
	config.Chains[0].Start = StartConfig{Kind: StartBlock, Value: 1}
	config.Chains[1].Start = StartConfig{Kind: StartHeadMinus, Value: 2}
	config.Chains[1].Finality = core.FinalityPolicy{Mode: core.FinalityByDepth, Depth: 1, SafeTag: true}
	config.Chains[0].ExtraContracts = []ExtraContract{{
		Address: mustAddress("0x0000000000000000000000000000000000000002"),
		Role:    "onramp", Family: core.Version16, RemoteSelector: 2,
	}}

	actual := make(map[string]bool)
	collectYAMLPaths(t, config.Effective(), actual)
	literal := *config
	literal.Database = DatabaseConfig{URL: secret("postgres://db.invalid/x", true), Literal: true, MaxConns: 20}
	collectYAMLPaths(t, literal.Effective(), actual)

	expected := make(map[string]bool)
	collectRawLeafPaths(reflect.TypeFor[rawConfig](), "", expected)
	for path := range expected {
		if !actual[path] {
			t.Errorf("raw leaf %s is absent from Effective()", path)
		}
	}
}

func collectRawLeafPaths(typ reflect.Type, path string, result map[string]bool) {
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ == reflect.TypeFor[rawStart]() {
		result[path+".block"] = true
		result[path+".headMinus"] = true
		return
	}
	switch typ.Kind() { //nolint:exhaustive // Raw leaves are the default; only structs, maps, and slices recurse.
	case reflect.Struct:
		for i := range typ.NumField() {
			field := typ.Field(i)
			name := strings.Split(field.Tag.Get("yaml"), ",")[0]
			child := name
			if path != "" {
				child = path + "." + name
			}
			collectRawLeafPaths(field.Type, child, result)
		}
	case reflect.Slice:
		collectRawLeafPaths(typ.Elem(), path+"[]", result)
	case reflect.Map:
		collectRawLeafPaths(typ.Elem(), path+".*", result)
	default:
		result[path] = true
	}
}

func collectYAMLPaths(t *testing.T, data []byte, result map[string]bool) {
	t.Helper()
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		t.Fatal(err)
	}
	var walk func(*yaml.Node, string)
	walk = func(node *yaml.Node, path string) {
		switch node.Kind { //nolint:exhaustive // Scalars and aliases are terminal paths for this assertion helper.
		case yaml.DocumentNode:
			for _, child := range node.Content {
				walk(child, path)
			}
		case yaml.MappingNode:
			for i := 0; i+1 < len(node.Content); i += 2 {
				name := node.Content[i].Value
				if path == "alert.rules" {
					name = "*"
				}
				child := name
				if path != "" {
					child = path + "." + name
				}
				walk(node.Content[i+1], child)
			}
		case yaml.SequenceNode:
			result[path+"[]"] = true
			for _, child := range node.Content {
				walk(child, path+"[]")
			}
		default:
			result[path] = true
		}
	}
	walk(&document, "")
}
