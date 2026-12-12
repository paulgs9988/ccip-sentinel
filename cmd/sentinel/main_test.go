package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestUnknownCommandsAndFlagsAreUsageErrors(t *testing.T) {
	t.Parallel()
	app := application{stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: closedEnv}
	for _, args := range [][]string{{"unknown"}, {"version", "--unknown"}, {"run", "--unknown"}} {
		err := app.execute(context.Background(), args)
		var usage *usageError
		if !errors.As(err, &usage) || usage.usage == "" {
			t.Fatalf("execute(%q) error = %v, want usage error", args, err)
		}
	}
}

func TestConfigCheckPrintsEffectiveConfigurationWithoutSecrets(t *testing.T) {
	t.Parallel()
	path := writeConfig(t, validConfig("127.0.0.1:0", "depth: 2"))
	var output bytes.Buffer
	app := application{
		stdout: &output, stderr: &bytes.Buffer{}, clock: core.SystemClock{},
		env: valuesEnv(map[string]string{
			"TEST_DATABASE_URL": "postgres://private-database-value",
			"TEST_WEBHOOK_URL":  "https://private-webhook-value.invalid",
			"TEST_WEBHOOK_KEY":  "private-signing-value",
		}),
	}
	if err := app.execute(context.Background(), []string{"config", "check", "--config", path}); err != nil {
		t.Fatal(err)
	}
	printed := output.String()
	for _, secret := range []string{"private-database-value", "private-webhook-value", "private-signing-value"} {
		if strings.Contains(printed, secret) {
			t.Fatalf("effective configuration contains secret %q", secret)
		}
	}
	for _, marker := range []string{"urlEnv: TEST_DATABASE_URL", "<set>", "maxAttempts: 7", "walkBatchSize: 71"} {
		if !strings.Contains(printed, marker) {
			t.Fatalf("effective configuration missing %q:\n%s", marker, printed)
		}
	}
}

func TestConfigCheckReportsEveryProblem(t *testing.T) {
	t.Parallel()
	contents := strings.ReplaceAll(validConfig("127.0.0.1:0", "depth: 2"),
		"level: debug", "level: verbose")
	contents = strings.ReplaceAll(contents, "maxConns: 11", "maxConns: 0")
	path := writeConfig(t, contents)
	app := application{stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: testEnv}
	err := app.execute(context.Background(), []string{"config", "check", "--config", path})
	if err == nil || !strings.Contains(err.Error(), "database.maxConns") || !strings.Contains(err.Error(), "log.level") {
		t.Fatalf("config check error = %v, want both independent problems", err)
	}
}

func TestRunRefusesUnknownRoleBeforeOpeningDatabase(t *testing.T) {
	t.Parallel()
	app := application{stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: testEnv}
	err := app.runService(context.Background(), []string{"--config", "does-not-exist", "--roles", "writer"})
	if err == nil || !strings.Contains(err.Error(), `unknown role "writer"`) {
		t.Fatalf("run error = %v", err)
	}
}

func TestRunRefusesWrongSchemaVersion(t *testing.T) {
	pool, databaseURL := testkit.NewDBURL(t)
	if _, err := pool.Exec(context.Background(), `DELETE FROM schema_migrations WHERE version = $1`, embeddedSchemaVersion()); err != nil {
		t.Fatal(err)
	}
	pool.Close()
	path := writeConfig(t, validConfig("127.0.0.1:0", "depth: 2"))
	app := application{
		stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{},
		env: valuesEnv(map[string]string{
			"TEST_DATABASE_URL": databaseURL, "TEST_WEBHOOK_URL": "https://hooks.invalid",
			"TEST_WEBHOOK_KEY": "key",
		}),
	}
	err := app.runService(context.Background(), []string{"--config", path, "--roles", "api"})
	if err == nil || !strings.Contains(err.Error(), "this binary expects version") {
		t.Fatalf("run error = %v, want schema refusal", err)
	}
}

func TestRunRefusesAndAcceptsStoredFinalityChange(t *testing.T) {
	pool, databaseURL := testkit.NewDBURL(t)
	env := valuesEnv(map[string]string{
		"TEST_DATABASE_URL": databaseURL, "TEST_WEBHOOK_URL": "https://hooks.invalid",
		"TEST_WEBHOOK_KEY": "key",
	})
	initial, err := config.Parse([]byte(validConfig("bad address", "depth: 2")), env)
	if err != nil {
		t.Fatal(err)
	}
	if err := syncConfiguredChains(context.Background(), pool, initial, false, core.SystemClock{}.Now()); err != nil {
		t.Fatal(err)
	}
	pool.Close()

	changedPath := writeConfig(t, validConfig("bad address", "depth: 3"))
	app := application{stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: env}
	err = app.runService(context.Background(), []string{"--config", changedPath, "--roles", "indexer"})
	if err == nil || !strings.Contains(err.Error(), "finality depth stored=2 configured=3") {
		t.Fatalf("run without consent error = %v", err)
	}
	err = app.runService(context.Background(), []string{
		"--config", changedPath, "--roles", "indexer", "--accept-chain-change",
	})
	if err == nil || !strings.Contains(err.Error(), "listen on bad address") {
		t.Fatalf("run with consent error = %v, want later listener refusal", err)
	}

	check, err := config.Parse([]byte(validConfig("127.0.0.1:0", "depth: 3")), env)
	if err != nil {
		t.Fatal(err)
	}
	checkPool, _, err := openConfiguredDatabase(context.Background(), check, "chain-change-check")
	if err != nil {
		t.Fatal(err)
	}
	defer checkPool.Close()
	var depth int64
	if err := checkPool.QueryRow(context.Background(), `SELECT finality_depth FROM chains WHERE chain_id = 111`).Scan(&depth); err != nil {
		t.Fatal(err)
	}
	if depth != 3 {
		t.Fatalf("stored finality depth = %d, want 3", depth)
	}
}

func TestRunComponentsJoinsEveryGoroutine(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	var running atomic.Int64
	exited := make(chan struct{}, 2)
	component := func(ctx context.Context) error {
		running.Add(1)
		defer func() {
			running.Add(-1)
			exited <- struct{}{}
		}()
		<-ctx.Done()
		return ctx.Err()
	}
	cancel()
	if err := runComponents(ctx, &http.Server{ReadHeaderTimeout: time.Second}, []namedComponent{
		{name: "one", run: component}, {name: "two", run: component},
	}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		<-exited
	}
	if count := running.Load(); count != 0 {
		t.Fatalf("%d component goroutines still running after run returned", count)
	}
}

func writeConfig(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sentinel.yaml")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func valuesEnv(values map[string]string) config.Env {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

func closedEnv(string) (string, bool) { return "", false }

func testEnv(name string) (string, bool) {
	return valuesEnv(map[string]string{
		"TEST_DATABASE_URL": "postgres://database.invalid/sentinel",
		"TEST_WEBHOOK_URL":  "https://hooks.invalid",
		"TEST_WEBHOOK_KEY":  "key",
	})(name)
}

func validConfig(listen, finality string) string {
	return `database:
  urlEnv: TEST_DATABASE_URL
  maxConns: 11
http:
  listen: ` + listen + `
  corsOrigins: [https://dashboard.invalid]
log: {level: debug, format: text}
rpc:
  timeout: 3s
  maxAttempts: 7
  baseBackoff: 100ms
  maxBackoff: 4s
  maxRetryAfter: 5s
  ratePerSecond: 12
  burst: 13
  maxConcurrency: 3
  failureThreshold: 4
  openFor: 6s
  maxOpenFor: 7s
  maxHeadLag: 8s
  probeInterval: 9s
  maxBatch: 5
  maxRange: 900
  methodFailureThreshold: 6
  methodCooldown: 10s
  maxMethodCooldown: 20s
  historyFloorSlack: 17
  maxResponseBytes: 100000
  statusWindow: 30s
chain: {walkBatchSize: 71}
ingest:
  initialSpan: 20
  maxSpan: 30
  maxLogsPerBatch: 40
  spanMemory: 41s
  backfillWorkers: 2
  backfillSegment: 43
  staleObservations: 3
  poisonAttempts: 4
  haltedRetryInterval: 44s
  degradedAfter: 45s
  reconcileInterval: 46s
coord:
  leaseTTL: 47s
  standbyInterval: 48s
  txStatementTimeout: 4s
  outboxVisibility: 50s
  deliveryTimeout: 20s
  outboxMaxAttempts: 9
maintenance:
  outboxRetention: 51h
  reconcileRunRetention: 52h
  orphanedLogRetention: 53h
  retentionBatch: 54
  retentionInterval: 55s
registry: {refreshInterval: 56s, statusInterval: 57s}
lifecycle:
  maxObservationGap: 58s
  advanceBatch: 59
  maxRootSpan: 60
  enrichAttempts: 6
alert:
  evaluateInterval: 61s
  delayedAfter: 2m
  stalledAfter: 3m
  delayedLookback: 4m
  failedAfter: 62s
  failedLookback: 5m
  commitExecutionBudget: 63s
  commitLookback: 6m
  evidenceLimit: 64
  scanLimit: 65
  lanes:
    - {source: local-a, dest: "222", delayedAfter: 2m30s, stalledAfter: 3m30s}
  rules:
    lane_disabled: {enabled: false}
  channels:
    - name: webhook
      type: webhook
      minSeverity: warning
      kinds: [messages_delayed]
      dataSources: [simulated]
      urlEnv: TEST_WEBHOOK_URL
      secretEnv: TEST_WEBHOOK_KEY
api:
  queryTimeout: 66s
  flagScanLimit: 67
  streamCoalesce: 68ms
  streamMaxClients: 69
chains:
  - name: local-a
    chainId: 111
    selector: "1111"
    displayName: Local A
    networkType: local
    dataSource: simulated
    finality: {mode: depth, ` + finality + `, safeTag: true}
    router: "0x0000000000000000000000000000000000000001"
    pollInterval: 10s
    liveLagBlocks: 12
    headStallAfter: 13s
    expectedFinality: 14s
    finalityStallAfter: 15m
    start: {headMinus: 16}
    remoteSelectors: ["222"]
    extraContracts:
      - address: "0x0000000000000000000000000000000000000002"
        role: onramp
        family: "2.0"
        remoteSelector: "222"
    providers:
      - name: scripted
        url: http://127.0.0.1:18545
        timeout: 17s
        ratePerSecond: 18
        burst: 19
        maxConcurrency: 2
        maxBatch: 3
        maxRange: 400
        maxResponseBytes: 500000
`
}
