package config

import (
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"go.yaml.in/yaml/v3"
)

// Redacted returns the fully effective configuration without secret values.
func (c *Config) Redacted() []byte {
	if c == nil {
		return nil
	}
	top := map[string]any{
		"database": redactDatabase(c.Database),
		"http":     map[string]any{"listen": c.HTTP.Listen, "staticDir": c.HTTP.StaticDir, "corsOrigins": c.HTTP.CORSOrigins},
		"log":      map[string]any{"level": c.Log.Level, "format": c.Log.Format},
		"rpc":      redactRPC(c.RPC),
		"chain":    map[string]any{"walkBatchSize": c.Chain.WalkBatchSize},
		"ingest": map[string]any{
			"initialSpan": c.Ingest.InitialSpan, "maxSpan": c.Ingest.MaxSpan,
			"maxLogsPerBatch": c.Ingest.MaxLogsPerBatch, "spanMemory": durationString(c.Ingest.SpanMemory),
			"backfillWorkers": c.Ingest.BackfillWorkers, "backfillSegment": c.Ingest.BackfillSegment,
			"staleObservations": c.Ingest.StaleObservations, "poisonAttempts": c.Ingest.PoisonAttempts,
			"haltedRetryInterval": durationString(c.Ingest.HaltedRetryInterval),
			"degradedAfter":       durationString(c.Ingest.DegradedAfter),
			"reconcileInterval":   durationString(c.Ingest.ReconcileInterval),
		},
		"coord": map[string]any{
			"leaseTTL":           durationString(c.Coordination.LeaseTTL),
			"standbyInterval":    durationString(c.Coordination.StandbyInterval),
			"txStatementTimeout": durationString(c.Coordination.TxStatementTimeout),
			"outboxVisibility":   durationString(c.Coordination.OutboxVisibility),
			"deliveryTimeout":    durationString(c.Coordination.DeliveryTimeout),
			"outboxMaxAttempts":  c.Coordination.OutboxMaxAttempts,
		},
		"maintenance": map[string]any{
			"outboxRetention":       durationString(c.Maintenance.OutboxRetention),
			"reconcileRunRetention": durationString(c.Maintenance.ReconcileRunRetention),
			"orphanedLogRetention":  durationString(c.Maintenance.OrphanedLogRetention),
			"retentionBatch":        c.Maintenance.RetentionBatch,
			"retentionInterval":     durationString(c.Maintenance.RetentionInterval),
		},
		"registry": map[string]any{
			"refreshInterval": durationString(c.Registry.RefreshInterval),
			"statusInterval":  durationString(c.Registry.StatusInterval),
		},
		"lifecycle": map[string]any{
			"maxObservationGap": durationString(c.Lifecycle.MaxObservationGap),
			"advanceBatch":      c.Lifecycle.AdvanceBatch, "maxRootSpan": c.Lifecycle.MaxRootSpan,
			"enrichAttempts": c.Lifecycle.EnrichAttempts,
		},
		"api": map[string]any{
			"queryTimeout": durationString(c.API.QueryTimeout), "flagScanLimit": c.API.FlagScanLimit,
			"streamCoalesce":   durationString(c.API.StreamCoalesce),
			"streamMaxClients": c.API.StreamMaxClients,
		},
	}
	chains := make([]any, 0, len(c.Chains))
	for i := range c.Chains {
		chains = append(chains, redactChain(c.Chains[i]))
	}
	top["chains"] = chains
	top["alert"] = redactAlert(c.Alert)
	var document yaml.Node
	if err := document.Encode(top); err != nil {
		return nil
	}
	states := make(map[string]string)
	addSecretState(states, c.Database.URLEnv, c.Database.URL)
	for i := range c.Chains {
		for j := range c.Chains[i].Providers {
			addSecretState(states, c.Chains[i].Providers[j].URLEnv, c.Chains[i].Providers[j].URL)
		}
	}
	for i := range c.Alert.Channels {
		addSecretState(states, c.Alert.Channels[i].URLEnv, c.Alert.Channels[i].URL)
		addSecretState(states, c.Alert.Channels[i].SecretEnv, c.Alert.Channels[i].Secret)
	}
	annotateSecretReferences(&document, states)
	result, err := yaml.Marshal(&document)
	if err != nil {
		return nil
	}
	return result
}

func addSecretState(states map[string]string, name string, secret Secret) {
	if name == "" {
		return
	}
	_, ok := secret.Reveal()
	if ok {
		states[name] = "<set>"
	} else {
		states[name] = "<unset>"
	}
}

func annotateSecretReferences(node *yaml.Node, states map[string]string) {
	if node.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(node.Content); i += 2 {
			key, value := node.Content[i], node.Content[i+1]
			if key.Value == "urlEnv" || key.Value == "secretEnv" {
				value.LineComment = states[value.Value]
			}
		}
	}
	for _, child := range node.Content {
		annotateSecretReferences(child, states)
	}
}

func redactDatabase(config DatabaseConfig) map[string]any {
	result := map[string]any{"maxConns": config.MaxConns}
	if config.Literal {
		value, _ := config.URL.Reveal()
		result["url"] = value
	} else {
		result["urlEnv"] = config.URLEnv
	}
	return result
}

func redactRPC(config RPCConfig) map[string]any {
	result := map[string]any{
		"timeout": durationString(config.Timeout), "maxAttempts": config.MaxAttempts,
		"baseBackoff": durationString(config.BaseBackoff), "maxBackoff": durationString(config.MaxBackoff),
		"maxRetryAfter": durationString(config.MaxRetryAfter), "ratePerSecond": config.RatePerSecond,
		"burst": config.Burst, "maxConcurrency": config.MaxConcurrency,
		"failureThreshold": config.FailureThreshold, "openFor": durationString(config.OpenFor),
		"maxOpenFor": durationString(config.MaxOpenFor), "maxHeadLag": durationString(config.MaxHeadLag),
		"probeInterval": durationString(config.ProbeInterval), "maxBatch": config.MaxBatch,
		"methodFailureThreshold": config.MethodFailureThreshold,
		"methodCooldown":         durationString(config.MethodCooldown),
		"maxMethodCooldown":      durationString(config.MaxMethodCooldown),
		"historyFloorSlack":      config.HistoryFloorSlack, "maxResponseBytes": config.MaxResponseBytes,
		"statusWindow": durationString(config.StatusWindow),
	}
	if config.MaxRangeSet {
		result["maxRange"] = config.MaxRange
	}
	return result
}

func redactChain(chain ChainConfig) map[string]any {
	result := map[string]any{
		"name": chain.Name, "chainId": uint64(chain.ChainID), "selector": chain.Selector.String(),
		"displayName": chain.DisplayName, "networkType": string(chain.NetworkType),
		"dataSource": string(chain.DataSource), "router": chain.Router.Hex(),
		"pollInterval": durationString(chain.PollInterval), "liveLagBlocks": chain.LiveLagBlocks,
		"headStallAfter":     durationString(chain.HeadStallAfter),
		"expectedFinality":   durationString(chain.ExpectedFinality),
		"finalityStallAfter": durationString(chain.FinalityStallAfter),
		"remoteSelectors":    selectorStrings(chain.RemoteSelectors),
	}
	if chain.Preset != "" {
		result["preset"] = chain.Preset
	}
	finality := map[string]any{"mode": string(chain.Finality.Mode), "safeTag": chain.Finality.SafeTag}
	if chain.Finality.Mode == "depth" {
		finality["depth"] = chain.Finality.Depth
	} else {
		finality["tagOffset"] = chain.Finality.TagOffset
	}
	result["finality"] = finality
	if chain.Start.Kind == StartFinalized {
		result["start"] = "finalized"
	} else {
		result["start"] = map[string]any{string(chain.Start.Kind): chain.Start.Value}
	}
	extra := make([]any, 0, len(chain.ExtraContracts))
	for _, contract := range chain.ExtraContracts {
		extra = append(extra, map[string]any{
			"address": contract.Address.Hex(), "role": contract.Role, "family": string(contract.Family),
			"remoteSelector": contract.RemoteSelector.String(),
		})
	}
	result["extraContracts"] = extra
	providers := make([]any, 0, len(chain.Providers))
	for _, provider := range chain.Providers {
		item := map[string]any{
			"name": provider.Name, "optional": provider.Optional, "hideHost": provider.HideHost,
			"timeout": durationString(provider.Timeout), "ratePerSecond": provider.RatePerSecond,
			"burst": provider.Burst, "maxConcurrency": provider.MaxConcurrency,
			"maxBatch":         provider.MaxBatch,
			"maxResponseBytes": provider.MaxResponseBytes,
		}
		if provider.MaxRangeSet {
			item["maxRange"] = provider.MaxRange
		}
		if provider.URLEnv != "" {
			item["urlEnv"] = provider.URLEnv
		} else {
			item["url"] = provider.LiteralURL
		}
		providers = append(providers, item)
	}
	result["providers"] = providers
	return result
}

func redactAlert(config AlertConfig) map[string]any {
	rules := make(map[string]any, len(config.Rules))
	for kind, rule := range config.Rules {
		rules[string(kind)] = map[string]any{"enabled": rule.Enabled}
	}
	lanes := make([]any, 0, len(config.Lanes))
	for _, lane := range config.Lanes {
		lanes = append(lanes, map[string]any{
			"source": lane.SourceRef, "dest": lane.DestRef,
			"delayedAfter": durationString(lane.DelayedAfter),
			"stalledAfter": durationString(lane.StalledAfter),
		})
	}
	channels := make([]any, 0, len(config.Channels))
	for _, channel := range config.Channels {
		item := map[string]any{
			"name": channel.Name, "type": channel.Type, "minSeverity": string(channel.MinSeverity),
			"kinds": incidentKindStrings(channel.Kinds), "dataSources": dataSourceStrings(channel.DataSources),
		}
		if channel.URLEnv != "" {
			item["urlEnv"] = channel.URLEnv
		}
		if channel.SecretEnv != "" {
			item["secretEnv"] = channel.SecretEnv
		}
		channels = append(channels, item)
	}
	return map[string]any{
		"evaluateInterval": durationString(config.EvaluateInterval),
		"delayedAfter":     durationString(config.DelayedAfter), "stalledAfter": durationString(config.StalledAfter),
		"delayedLookback": durationString(config.DelayedLookback),
		"failedAfter":     durationString(config.FailedAfter), "failedLookback": durationString(config.FailedLookback),
		"commitExecutionBudget": durationString(config.CommitExecutionBudget),
		"commitLookback":        durationString(config.CommitLookback), "evidenceLimit": config.EvidenceLimit,
		"scanLimit": config.ScanLimit, "lanes": lanes, "rules": rules, "channels": channels,
	}
}

func durationString(value time.Duration) string { return value.String() }

func selectorStrings(values []core.ChainSelector) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = value.String()
	}
	return result
}

func incidentKindStrings(values []core.IncidentKind) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = string(value)
	}
	return result
}

func dataSourceStrings(values []core.DataSource) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = string(value)
	}
	return result
}
