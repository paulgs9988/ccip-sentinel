package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/ingest"
)

func TestEveryConfigurationKeyHasAWiringDestination(t *testing.T) {
	t.Parallel()
	keys := config.KnownKeys()
	if len(keys) == 0 {
		t.Fatal("configuration package returned no accepted keys")
	}
	for _, key := range keys {
		destination := wiringDestination(key)
		if destination == "" {
			t.Errorf("accepted configuration key %q has no wiring destination", key)
		}
	}
	wantGaps := map[string]string{
		"api.commitRootLimit":       "internal/api.Config has no CommitRootLimit field",
		"lifecycle.enrichRetryBase": "internal/config has no file field for lifecycle.Config.EnrichRetryBase",
	}
	if gaps := config.UnsupportedParameters(); !reflect.DeepEqual(gaps, wantGaps) {
		t.Fatalf("unsupported section 17 parameters = %#v, want %#v", gaps, wantGaps)
	}
}

func TestEffectiveValuesReachOwningPackageConfigurations(t *testing.T) {
	t.Parallel()
	configured, err := config.Parse([]byte(validConfig("127.0.0.1:0", "depth: 2")), testEnv)
	if err != nil {
		t.Fatal(err)
	}
	chainConfig := configured.Chains[0]

	rpcConfig, err := configured.RPCPool(chainConfig.Selector)
	if err != nil {
		t.Fatal(err)
	}
	if rpcConfig.MaxAttempts != 7 || rpcConfig.HistoryFloorSlack != 17 || rpcConfig.MaxRange != 900 ||
		rpcConfig.StatusWindow != 30*time.Second || rpcConfig.RequireFinalizedTag {
		t.Fatalf("RPC mapping dropped a value: %#v", rpcConfig)
	}
	providers, err := configured.Providers(chainConfig.Selector)
	if err != nil {
		t.Fatal(err)
	}
	if len(providers) != 1 || providers[0].Timeout != 17*time.Second || providers[0].MaxRange != 400 ||
		providers[0].RatePerSecond != 18 || providers[0].MaxResponseBytes != 500000 {
		t.Fatalf("provider mapping dropped a value: %#v", providers)
	}
	if observation := configured.ChainObservation(chainConfig); observation.WalkBatchSize != 71 || observation.ChainName != "local-a" {
		t.Fatalf("chain mapping = %#v", observation)
	}
	ingestion := configured.Ingestion(chainConfig)
	if ingestion.Start != ingest.HeadMinusStart(16) || ingestion.InitialSpan != 20 || ingestion.MaxSpan != 30 ||
		ingestion.MaxLogsPerBatch != 40 || ingestion.BackfillWorkers != 2 || ingestion.ReconcileInterval != 46*time.Second ||
		ingestion.LiveLagBlocks != 12 || ingestion.HeadStallAfter != 13*time.Second || ingestion.MaxHeadLag != 8*time.Second ||
		ingestion.LogRetryLimit != 54 {
		t.Fatalf("ingest mapping dropped a value: %#v", ingestion)
	}
	coordination := configured.Coord()
	if coordination.LeaseTTL != 47*time.Second || coordination.DeliveryTimeout != 20*time.Second ||
		coordination.OutboxMaxAttempts != 9 {
		t.Fatalf("coord mapping dropped a value: %#v", coordination)
	}
	registryConfig := configured.RegistryFor(chainConfig)
	if registryConfig.Router != chainConfig.Router || registryConfig.RefreshInterval != 56*time.Second ||
		len(registryConfig.Watched) != 1 || registryConfig.Watched[0] != 222 || len(registryConfig.ExtraContracts) != 1 {
		t.Fatalf("registry mapping dropped a value: %#v", registryConfig)
	}
	lifecycleConfig := configured.LifecycleProjector()
	if lifecycleConfig.MaxObservationGap != 58*time.Second || lifecycleConfig.AdvanceBatch != 59 ||
		lifecycleConfig.MaxRootSpan != 60 || lifecycleConfig.EnrichAttempts != 6 {
		t.Fatalf("lifecycle mapping dropped a value: %#v", lifecycleConfig)
	}
	evaluator := configured.AlertEvaluator()
	if evaluator.EvaluateInterval != 61*time.Second || evaluator.DelayedAfter != 2*time.Minute ||
		evaluator.ScanLimit != 65 || len(evaluator.Lanes) != 1 || len(evaluator.Chains) != 1 ||
		evaluator.Rules[core.IncidentLaneDisabled] {
		t.Fatalf("alert mapping dropped a value: %#v", evaluator)
	}
	deliveryConfig, channels := configured.Delivery()
	if deliveryConfig.OutboxVisibility != 50*time.Second || deliveryConfig.DeliveryTimeout != 20*time.Second ||
		len(channels) != 1 || channels[0].Name != "webhook" || channels[0].Filter.MinSeverity != core.SeverityWarning {
		t.Fatalf("delivery mapping dropped a value: config=%#v channels=%#v", deliveryConfig, channels)
	}
	apiConfig := configured.HTTPAPI()
	thresholds := apiConfig.LaneThresholds["1111-222"]
	if apiConfig.QueryTimeout != 66*time.Second || apiConfig.FlagScanLimit != 67 ||
		apiConfig.DelayedLookback != 4*time.Minute || thresholds.DelayedAfter != 150*time.Second ||
		apiConfig.DataMode != "simulated" || len(apiConfig.AlertChannels) != 1 {
		t.Fatalf("API mapping dropped a value: %#v", apiConfig)
	}
	if job := configured.MaintenanceJob(); job.RetentionBatch != 54 || job.RetentionInterval != 55*time.Second {
		t.Fatalf("maintenance mapping dropped a value: %#v", job)
	}
	stored := configured.ConfiguredChains()
	if len(stored) != 1 || stored[0].ChainID != 111 || stored[0].Finality.Depth != 2 || stored[0].DisplayName != "Local A" {
		t.Fatalf("chain registry mapping dropped a value: %#v", stored)
	}
}

func wiringDestination(key string) string {
	switch key {
	case "database", "database.maxConns", "database.url", "database.urlEnv",
		"http", "http.corsOrigins", "http.listen", "http.staticDir",
		"log", "log.format", "log.level":
		return "cmd/sentinel"
	case "rpc", "rpc.baseBackoff", "rpc.burst", "rpc.failureThreshold", "rpc.historyFloorSlack",
		"rpc.maxAttempts", "rpc.maxBackoff", "rpc.maxBatch", "rpc.maxConcurrency", "rpc.maxHeadLag",
		"rpc.maxMethodCooldown", "rpc.maxOpenFor", "rpc.maxRange", "rpc.maxResponseBytes",
		"rpc.maxRetryAfter", "rpc.methodCooldown", "rpc.methodFailureThreshold", "rpc.openFor",
		"rpc.probeInterval", "rpc.ratePerSecond", "rpc.statusWindow", "rpc.timeout":
		return "internal/rpc"
	case "chain", "chain.walkBatchSize":
		return "internal/chain"
	case "ingest", "ingest.backfillSegment", "ingest.backfillWorkers", "ingest.degradedAfter",
		"ingest.haltedRetryInterval", "ingest.initialSpan", "ingest.maxLogsPerBatch", "ingest.maxSpan",
		"ingest.poisonAttempts", "ingest.reconcileInterval", "ingest.spanMemory", "ingest.staleObservations":
		return "internal/ingest"
	case "coord", "coord.deliveryTimeout", "coord.leaseTTL", "coord.outboxMaxAttempts",
		"coord.outboxVisibility", "coord.standbyInterval", "coord.txStatementTimeout":
		return "internal/coord and internal/alert/delivery"
	case "maintenance", "maintenance.orphanedLogRetention", "maintenance.outboxRetention",
		"maintenance.reconcileRunRetention", "maintenance.retentionBatch", "maintenance.retentionInterval":
		return "internal/maintenance and table owners"
	case "registry", "registry.refreshInterval", "registry.statusInterval":
		return "internal/registry"
	case "lifecycle", "lifecycle.advanceBatch", "lifecycle.enrichAttempts",
		"lifecycle.maxObservationGap", "lifecycle.maxRootSpan":
		return "internal/lifecycle"
	case "alert", "alert.channels", "alert.channels[].dataSources", "alert.channels[].kinds",
		"alert.channels[].minSeverity", "alert.channels[].name", "alert.channels[].secretEnv",
		"alert.channels[].type", "alert.channels[].urlEnv", "alert.commitExecutionBudget",
		"alert.commitLookback", "alert.delayedAfter", "alert.delayedLookback", "alert.evaluateInterval",
		"alert.evidenceLimit", "alert.failedAfter", "alert.failedLookback", "alert.lanes",
		"alert.lanes[].delayedAfter", "alert.lanes[].dest", "alert.lanes[].source",
		"alert.lanes[].stalledAfter", "alert.rules", "alert.rules.*.enabled", "alert.scanLimit",
		"alert.stalledAfter":
		return "internal/alert, internal/alert/delivery and internal/api"
	case "api", "api.flagScanLimit", "api.queryTimeout", "api.streamCoalesce", "api.streamMaxClients":
		return "internal/api"
	case "chains", "chains[].chainId", "chains[].dataSource", "chains[].displayName",
		"chains[].expectedFinality", "chains[].extraContracts", "chains[].extraContracts[].address",
		"chains[].extraContracts[].family", "chains[].extraContracts[].remoteSelector",
		"chains[].extraContracts[].role", "chains[].finality", "chains[].finality.depth",
		"chains[].finality.mode", "chains[].finality.safeTag", "chains[].finality.tagOffset",
		"chains[].finalityStallAfter", "chains[].headStallAfter", "chains[].liveLagBlocks",
		"chains[].name", "chains[].networkType", "chains[].pollInterval", "chains[].preset",
		"chains[].providers", "chains[].providers[].burst", "chains[].providers[].hideHost",
		"chains[].providers[].maxBatch", "chains[].providers[].maxConcurrency",
		"chains[].providers[].maxRange", "chains[].providers[].maxResponseBytes",
		"chains[].providers[].name", "chains[].providers[].optional",
		"chains[].providers[].ratePerSecond", "chains[].providers[].timeout",
		"chains[].providers[].url", "chains[].providers[].urlEnv", "chains[].remoteSelectors",
		"chains[].router", "chains[].selector", "chains[].start":
		return "internal/chain, internal/rpc, internal/ingest, internal/registry, internal/alert and internal/api"
	default:
		return ""
	}
}
