package config

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

var chainNamePattern = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)

func validate(config *Config, errs *errorList) {
	validateTop(config, errs)
	validateChains(config, errs)
	validateAlerts(config, errs)
	validateParameters(config, errs)
}

func validateTop(config *Config, errs *errorList) {
	if config.Database.MaxConns < 1 {
		errs.at("database.maxConns", "must be positive")
	}
	if config.HTTP.Listen == "" {
		errs.at("http.listen", "must not be empty")
	}
	if !slices.Contains([]string{"debug", "info", "warn", "error"}, config.Log.Level) {
		errs.at("log.level", "must be debug, info, warn, or error")
	}
	if !slices.Contains([]string{"json", "text"}, config.Log.Format) {
		errs.at("log.format", "must be json or text")
	}
	if len(config.Chains) == 0 {
		errs.at("chains", "at least one chain is required for the indexer role")
	}
}

func validateChains(config *Config, errs *errorList) {
	names := map[string]int{}
	ids := map[core.ChainID]int{}
	selectors := map[core.ChainSelector]int{}
	longestPoll := time.Duration(0)
	for i := range config.Chains {
		chain := &config.Chains[i]
		path := fmt.Sprintf("chains[%d]", i)
		if !chainNamePattern.MatchString(chain.Name) {
			errs.at(path+".name", "must contain only a-z, 0-9, or -, and be at most 32 characters")
		}
		if previous, ok := names[chain.Name]; ok {
			errs.at(path+".name", fmt.Sprintf("duplicates chains[%d].name", previous))
		} else {
			names[chain.Name] = i
		}
		if previous, ok := ids[chain.ChainID]; ok {
			errs.at(path+".chainId", fmt.Sprintf("duplicates chains[%d].chainId", previous))
		} else {
			ids[chain.ChainID] = i
		}
		if previous, ok := selectors[chain.Selector]; ok {
			errs.at(path+".selector", fmt.Sprintf("duplicates chains[%d].selector", previous))
		} else {
			selectors[chain.Selector] = i
		}
		if !slices.Contains([]NetworkType{NetworkMainnet, NetworkTestnet, NetworkLocal}, chain.NetworkType) {
			errs.at(path+".networkType", "must be mainnet, testnet, or local")
		}
		if !slices.Contains([]core.DataSource{core.DataLive, core.DataSimulated}, chain.DataSource) {
			errs.at(path+".dataSource", "must be live or simulated")
		}
		if chain.NetworkType == NetworkLocal && chain.DataSource != core.DataSimulated {
			errs.at(path+".dataSource", "must be simulated when networkType is local")
		}
		if (chain.NetworkType == NetworkMainnet || chain.NetworkType == NetworkTestnet) && chain.DataSource != core.DataLive {
			errs.at(path+".dataSource", "must be live when networkType is mainnet or testnet")
		}
		validateFinality(chain.Finality, path+".finality", errs)
		if chain.PollInterval <= 0 {
			errs.at(path+".pollInterval", "must be positive")
		}
		if chain.PollInterval > longestPoll {
			longestPoll = chain.PollInterval
		}
		if chain.ExpectedFinality <= 0 {
			errs.at(path+".expectedFinality", "must be positive")
		}
		if chain.HeadStallAfter < 0 {
			errs.at(path+".headStallAfter", "must not be negative")
		}
		if chain.FinalityStallAfter <= 0 {
			errs.at(path+".finalityStallAfter", "must be positive")
		}
		if chain.LiveLagBlocks < 1 {
			errs.at(path+".liveLagBlocks", "must be at least one")
		}
		available := 0
		for _, provider := range chain.Providers {
			if !provider.Optional || !provider.Excluded {
				available++
			}
		}
		if available == 0 {
			errs.at(path+".providers", "at least one available provider is required")
		}
		validateProviders(chain, path, errs)
		validateExtraContracts(chain, path, errs)
	}
	if config.Lifecycle.MaxObservationGap < 2*longestPoll {
		errs.at("lifecycle.maxObservationGap", "must be at least twice the longest pollInterval")
	}
}

func validateFinality(policy core.FinalityPolicy, path string, errs *errorList) {
	switch policy.Mode {
	case core.FinalityByDepth:
		if policy.Depth < 1 {
			errs.at(path+".depth", "must be at least one in depth mode")
		}
		if policy.TagOffset != 0 {
			errs.at(path+".tagOffset", "is allowed only in tag mode")
		}
	case core.FinalityByTag:
		if policy.Depth != 0 {
			errs.at(path+".depth", "is allowed only in depth mode")
		}
	default:
		errs.at(path+".mode", "must be tag or depth")
	}
}

func validateProviders(chain *ChainConfig, chainPath string, errs *errorList) {
	for i := range chain.Providers {
		provider := &chain.Providers[i]
		path := fmt.Sprintf("%s.providers[%d]", chainPath, i)
		if provider.Name == "" {
			errs.at(path+".name", "must not be empty")
		}
		if provider.Timeout <= 0 {
			errs.at(path+".timeout", "must be positive")
		}
		if !finiteAtLeastOne(provider.RatePerSecond) {
			errs.at(path+".ratePerSecond", "must be finite and at least one")
		}
		if provider.Burst < 1 {
			errs.at(path+".burst", "must be positive")
		}
		if provider.MaxConcurrency < 1 {
			errs.at(path+".maxConcurrency", "must be positive")
		}
		if provider.MaxBatch < 1 {
			errs.at(path+".maxBatch", "must be positive")
		}
		if provider.MaxResponseBytes < 1 {
			errs.at(path+".maxResponseBytes", "must be positive")
		}
		if provider.MaxRangeSet && provider.MaxRange < 1 {
			errs.at(path+".maxRange", "must be at least one when set")
		}
	}
}

func validateExtraContracts(chain *ChainConfig, chainPath string, errs *errorList) {
	for i, contract := range chain.ExtraContracts {
		path := fmt.Sprintf("%s.extraContracts[%d]", chainPath, i)
		if contract.Role != "onramp" && contract.Role != "offramp" {
			errs.at(path+".role", "must be onramp or offramp")
		}
		if contract.Family != core.Version16 && contract.Family != core.Version20 {
			errs.at(path+".family", `must be "1.6" or "2.0"`)
		}
	}
}

func validateAlerts(config *Config, errs *errorList) {
	positiveDuration(errs, "alert.evaluateInterval", config.Alert.EvaluateInterval)
	positiveDuration(errs, "alert.delayedAfter", config.Alert.DelayedAfter)
	positiveDuration(errs, "alert.stalledAfter", config.Alert.StalledAfter)
	positiveDuration(errs, "alert.delayedLookback", config.Alert.DelayedLookback)
	positiveDuration(errs, "alert.failedAfter", config.Alert.FailedAfter)
	positiveDuration(errs, "alert.failedLookback", config.Alert.FailedLookback)
	positiveDuration(errs, "alert.commitExecutionBudget", config.Alert.CommitExecutionBudget)
	positiveDuration(errs, "alert.commitLookback", config.Alert.CommitLookback)
	if config.Alert.DelayedAfter < time.Minute {
		errs.at("alert.delayedAfter", "must be at least one minute")
	}
	if config.Alert.DelayedAfter > config.Alert.StalledAfter {
		errs.at("alert.delayedAfter", "must not exceed stalledAfter")
	}
	largestStalled := config.Alert.StalledAfter
	lanes := map[[2]core.ChainSelector]int{}
	for i, lane := range config.Alert.Lanes {
		path := fmt.Sprintf("alert.lanes[%d]", i)
		positiveDuration(errs, path+".delayedAfter", lane.DelayedAfter)
		positiveDuration(errs, path+".stalledAfter", lane.StalledAfter)
		if lane.DelayedAfter < time.Minute {
			errs.at(path+".delayedAfter", "must be at least one minute")
		}
		if lane.DelayedAfter > lane.StalledAfter {
			errs.at(path+".delayedAfter", "must not exceed stalledAfter")
		}
		if lane.StalledAfter > largestStalled {
			largestStalled = lane.StalledAfter
		}
		if lane.sourceResolved && lane.destResolved {
			key := [2]core.ChainSelector{lane.Source, lane.Dest}
			if previous, ok := lanes[key]; ok {
				errs.at(path, fmt.Sprintf("duplicates alert.lanes[%d]", previous))
			} else {
				lanes[key] = i
			}
		}
	}
	if config.Alert.DelayedLookback <= largestStalled {
		errs.at("alert.delayedLookback", "must be longer than every stalledAfter")
	}
	if config.Alert.FailedLookback <= config.Alert.FailedAfter {
		errs.at("alert.failedLookback", "must be longer than failedAfter")
	}
	if config.Alert.CommitLookback <= config.Alert.CommitExecutionBudget {
		errs.at("alert.commitLookback", "must be longer than commitExecutionBudget")
	}
	validateChannels(config.Alert.Channels, errs)
}

func validateChannels(channels []ChannelConfig, errs *errorList) {
	names := map[string]int{}
	allKinds := core.IncidentKinds()
	for i, channel := range channels {
		path := fmt.Sprintf("alert.channels[%d]", i)
		if channel.Name == "" {
			errs.at(path+".name", "must not be empty")
		}
		if previous, ok := names[channel.Name]; ok {
			errs.at(path+".name", fmt.Sprintf("duplicates alert.channels[%d].name", previous))
		} else {
			names[channel.Name] = i
		}
		if channel.Type != "log" && channel.Type != "webhook" {
			errs.at(path+".type", "must be log or webhook")
		}
		if !slices.Contains([]core.Severity{core.SeverityInfo, core.SeverityWarning, core.SeverityCritical}, channel.MinSeverity) {
			errs.at(path+".minSeverity", "must be info, warning, or critical")
		}
		for j, kind := range channel.Kinds {
			if !slices.Contains(allKinds, kind) {
				errs.at(fmt.Sprintf("%s.kinds[%d]", path, j), "unknown incident kind")
			}
		}
		for j, source := range channel.DataSources {
			if source != core.DataLive && source != core.DataSimulated {
				errs.at(fmt.Sprintf("%s.dataSources[%d]", path, j), "must be live or simulated")
			}
		}
	}
}

func validateParameters(config *Config, errs *errorList) {
	positiveDuration(errs, "rpc.timeout", config.RPC.Timeout)
	positiveInt(errs, "rpc.maxAttempts", config.RPC.MaxAttempts)
	positiveDuration(errs, "rpc.baseBackoff", config.RPC.BaseBackoff)
	positiveDuration(errs, "rpc.maxBackoff", config.RPC.MaxBackoff)
	if config.RPC.BaseBackoff > 0 && config.RPC.MaxBackoff > 0 && config.RPC.BaseBackoff > config.RPC.MaxBackoff {
		errs.at("rpc.baseBackoff", "must not exceed maxBackoff")
	}
	positiveDuration(errs, "rpc.maxRetryAfter", config.RPC.MaxRetryAfter)
	if !finiteAtLeastOne(config.RPC.RatePerSecond) {
		errs.at("rpc.ratePerSecond", "must be finite and at least one")
	}
	positiveInt(errs, "rpc.burst", config.RPC.Burst)
	positiveInt(errs, "rpc.maxConcurrency", config.RPC.MaxConcurrency)
	positiveInt(errs, "rpc.failureThreshold", config.RPC.FailureThreshold)
	positiveDuration(errs, "rpc.openFor", config.RPC.OpenFor)
	positiveDuration(errs, "rpc.maxOpenFor", config.RPC.MaxOpenFor)
	if config.RPC.OpenFor > 0 && config.RPC.MaxOpenFor > 0 && config.RPC.MaxOpenFor < config.RPC.OpenFor {
		errs.at("rpc.maxOpenFor", "must not be shorter than openFor")
	}
	positiveDuration(errs, "rpc.maxHeadLag", config.RPC.MaxHeadLag)
	positiveDuration(errs, "rpc.probeInterval", config.RPC.ProbeInterval)
	positiveInt(errs, "rpc.maxBatch", config.RPC.MaxBatch)
	positiveInt(errs, "rpc.methodFailureThreshold", config.RPC.MethodFailureThreshold)
	positiveDuration(errs, "rpc.methodCooldown", config.RPC.MethodCooldown)
	positiveDuration(errs, "rpc.maxMethodCooldown", config.RPC.MaxMethodCooldown)
	if config.RPC.MethodCooldown > 0 && config.RPC.MaxMethodCooldown > 0 && config.RPC.MaxMethodCooldown < config.RPC.MethodCooldown {
		errs.at("rpc.maxMethodCooldown", "must not be shorter than methodCooldown")
	}
	if config.RPC.MaxResponseBytes < 1 {
		errs.at("rpc.maxResponseBytes", "must be positive")
	}
	positiveDuration(errs, "rpc.statusWindow", config.RPC.StatusWindow)
	if config.RPC.MaxRangeSet && config.RPC.MaxRange < 1 {
		errs.at("rpc.maxRange", "must be at least one when set")
	}
	positiveInt(errs, "chain.walkBatchSize", config.Chain.WalkBatchSize)
	positiveUint(errs, "ingest.initialSpan", config.Ingest.InitialSpan)
	positiveUint(errs, "ingest.maxSpan", config.Ingest.MaxSpan)
	if config.Ingest.InitialSpan > 0 && config.Ingest.MaxSpan > 0 && config.Ingest.InitialSpan > config.Ingest.MaxSpan {
		errs.at("ingest.initialSpan", "must not exceed maxSpan")
	}
	positiveInt(errs, "ingest.maxLogsPerBatch", config.Ingest.MaxLogsPerBatch)
	positiveDuration(errs, "ingest.spanMemory", config.Ingest.SpanMemory)
	positiveInt(errs, "ingest.backfillWorkers", config.Ingest.BackfillWorkers)
	positiveUint(errs, "ingest.backfillSegment", config.Ingest.BackfillSegment)
	positiveInt(errs, "ingest.staleObservations", config.Ingest.StaleObservations)
	positiveInt(errs, "ingest.poisonAttempts", config.Ingest.PoisonAttempts)
	positiveDuration(errs, "ingest.haltedRetryInterval", config.Ingest.HaltedRetryInterval)
	positiveDuration(errs, "ingest.degradedAfter", config.Ingest.DegradedAfter)
	positiveDuration(errs, "ingest.reconcileInterval", config.Ingest.ReconcileInterval)
	positiveDuration(errs, "coord.leaseTTL", config.Coordination.LeaseTTL)
	positiveDuration(errs, "coord.standbyInterval", config.Coordination.StandbyInterval)
	positiveDuration(errs, "coord.txStatementTimeout", config.Coordination.TxStatementTimeout)
	positiveDuration(errs, "coord.outboxVisibility", config.Coordination.OutboxVisibility)
	positiveDuration(errs, "coord.deliveryTimeout", config.Coordination.DeliveryTimeout)
	if config.Coordination.DeliveryTimeout > config.Coordination.OutboxVisibility/2 {
		errs.at("coord.deliveryTimeout", "must be at most half of outboxVisibility")
	}
	positiveInt(errs, "coord.outboxMaxAttempts", config.Coordination.OutboxMaxAttempts)
	positiveDuration(errs, "maintenance.outboxRetention", config.Maintenance.OutboxRetention)
	positiveDuration(errs, "maintenance.reconcileRunRetention", config.Maintenance.ReconcileRunRetention)
	positiveDuration(errs, "maintenance.orphanedLogRetention", config.Maintenance.OrphanedLogRetention)
	positiveInt(errs, "maintenance.retentionBatch", config.Maintenance.RetentionBatch)
	positiveDuration(errs, "maintenance.retentionInterval", config.Maintenance.RetentionInterval)
	positiveDuration(errs, "registry.refreshInterval", config.Registry.RefreshInterval)
	positiveDuration(errs, "registry.statusInterval", config.Registry.StatusInterval)
	positiveDuration(errs, "lifecycle.maxObservationGap", config.Lifecycle.MaxObservationGap)
	positiveInt(errs, "lifecycle.advanceBatch", config.Lifecycle.AdvanceBatch)
	positiveUint(errs, "lifecycle.maxRootSpan", config.Lifecycle.MaxRootSpan)
	positiveInt(errs, "lifecycle.enrichAttempts", config.Lifecycle.EnrichAttempts)
	positiveInt(errs, "alert.evidenceLimit", config.Alert.EvidenceLimit)
	positiveInt(errs, "alert.scanLimit", config.Alert.ScanLimit)
	positiveDuration(errs, "api.queryTimeout", config.API.QueryTimeout)
	positiveInt(errs, "api.flagScanLimit", config.API.FlagScanLimit)
	positiveDuration(errs, "api.streamCoalesce", config.API.StreamCoalesce)
	positiveInt(errs, "api.streamMaxClients", config.API.StreamMaxClients)
}

func finiteAtLeastOne(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 1
}

func positiveDuration(errs *errorList, path string, value time.Duration) {
	if value <= 0 {
		errs.at(path, "must be positive")
	}
}

func positiveInt(errs *errorList, path string, value int) {
	if value < 1 {
		errs.at(path, "must be positive")
	}
}

func positiveUint(errs *errorList, path string, value uint64) {
	if value == 0 {
		errs.at(path, "must be positive")
	}
}
