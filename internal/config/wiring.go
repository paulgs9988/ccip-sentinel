package config

import (
	"reflect"
	"slices"
	"strings"

	"github.com/paulgs9988/ccip-sentinel/internal/alert"
	"github.com/paulgs9988/ccip-sentinel/internal/alert/delivery"
	"github.com/paulgs9988/ccip-sentinel/internal/api"
	"github.com/paulgs9988/ccip-sentinel/internal/chain"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/ingest"
	"github.com/paulgs9988/ccip-sentinel/internal/lifecycle"
	"github.com/paulgs9988/ccip-sentinel/internal/maintenance"
	"github.com/paulgs9988/ccip-sentinel/internal/registry"
)

// KnownKeys returns the configuration paths accepted by the file decoder.
// Sequence elements are denoted by [] and map entries by *. Container paths
// are included because their presence is itself part of the file format.
func KnownKeys() []string {
	var keys []string
	walkKnownKeys(reflect.TypeFor[rawConfig](), "", &keys)
	slices.Sort(keys)
	return slices.Compact(keys)
}

// UnsupportedParameters lists section 17 parameters which the current
// implementation cannot honour end to end. Keeping them beside KnownKeys
// makes incomplete behaviour visible even when an owner accepts the value.
func UnsupportedParameters() map[string]string {
	return map[string]string{
		"ingest.backfillWorkers": "internal/ingest accepts the count but does not yet run back-fill workers",
	}
}

func walkKnownKeys(value reflect.Type, prefix string, keys *[]string) {
	for value.Kind() == reflect.Pointer {
		value = value.Elem()
	}
	if value == reflect.TypeFor[rawStart]() {
		return
	}
	if value.Kind() != reflect.Struct {
		return
	}
	for i := range value.NumField() {
		field := value.Field(i)
		name := strings.Split(field.Tag.Get("yaml"), ",")[0]
		if name == "" || name == "-" {
			continue
		}
		path := name
		if prefix != "" {
			path = prefix + "." + name
		}
		*keys = append(*keys, path)
		fieldType := field.Type
		for fieldType.Kind() == reflect.Pointer {
			fieldType = fieldType.Elem()
		}
		if fieldType.Kind() == reflect.Struct {
			walkKnownKeys(fieldType, path, keys)
			continue
		}
		if fieldType.Kind() != reflect.Slice && fieldType.Kind() != reflect.Map {
			continue
		}
		element := fieldType.Elem()
		for element.Kind() == reflect.Pointer {
			element = element.Elem()
		}
		if element.Kind() == reflect.Struct {
			suffix := "[]"
			if fieldType.Kind() == reflect.Map {
				suffix = ".*"
			}
			walkKnownKeys(element, path+suffix, keys)
		}
	}
}

// ConfiguredChains maps the file's chain registry values to the table owner.
func (c *Config) ConfiguredChains() []chain.ConfiguredChain {
	result := make([]chain.ConfiguredChain, 0, len(c.Chains))
	for _, configured := range c.Chains {
		result = append(result, chain.ConfiguredChain{
			ChainID: configured.ChainID, Selector: configured.Selector, Name: configured.Name,
			DisplayName: configured.DisplayName, NetworkType: chain.NetworkType(configured.NetworkType),
			DataSource: configured.DataSource, Finality: configured.Finality,
		})
	}
	return result
}

// ChainObservation maps the file's observation parameters for one chain.
func (c *Config) ChainObservation(configured ChainConfig) chain.Config {
	return chain.Config{ChainName: configured.Name, WalkBatchSize: c.Chain.WalkBatchSize}
}

// Ingestion maps every engine parameter for one chain.
func (c *Config) Ingestion(configured ChainConfig) ingest.Config {
	start := ingest.FinalizedStart()
	switch configured.Start.Kind {
	case StartFinalized:
	case StartBlock:
		start = ingest.BlockStart(configured.Start.Value)
	case StartHeadMinus:
		start = ingest.HeadMinusStart(configured.Start.Value)
	}
	return ingest.Config{
		ChainName: configured.Name, DataSource: configured.DataSource, Start: start,
		PollInterval: configured.PollInterval, InitialSpan: c.Ingest.InitialSpan,
		MaxSpan: c.Ingest.MaxSpan, MaxLogsPerBatch: c.Ingest.MaxLogsPerBatch,
		SpanMemory: c.Ingest.SpanMemory, BackfillWorkers: c.Ingest.BackfillWorkers,
		BackfillSegment: c.Ingest.BackfillSegment, StaleObservations: c.Ingest.StaleObservations,
		PoisonAttempts: c.Ingest.PoisonAttempts, HaltedRetryInterval: c.Ingest.HaltedRetryInterval,
		LiveLagBlocks: configured.LiveLagBlocks, DegradedAfter: c.Ingest.DegradedAfter,
		HeadStallAfter: configured.HeadStallAfter, ReconcileInterval: c.Ingest.ReconcileInterval,
		MaxHeadLag: c.RPC.MaxHeadLag, LogRetryLimit: c.Maintenance.RetentionBatch,
	}
}

// RegistryFor maps discovery and lane-status settings for one chain.
func (c *Config) RegistryFor(configured ChainConfig) registry.ChainConfig {
	watched := append([]core.ChainSelector(nil), configured.RemoteSelectors...)
	for _, candidate := range c.Chains {
		if candidate.Selector != configured.Selector {
			watched = append(watched, candidate.Selector)
		}
	}
	slices.Sort(watched)
	watched = slices.Compact(watched)
	extra := make([]registry.ExtraContract, 0, len(configured.ExtraContracts))
	for _, contract := range configured.ExtraContracts {
		extra = append(extra, registry.ExtraContract{
			Address: contract.Address, Role: registry.Role(contract.Role), Family: contract.Family,
			RemoteSelector: contract.RemoteSelector,
		})
	}
	return registry.ChainConfig{
		ChainID: configured.ChainID, ChainName: configured.Name, Selector: configured.Selector,
		Router: configured.Router, DataSource: configured.DataSource, Watched: watched,
		ExtraContracts: extra, RefreshInterval: c.Registry.RefreshInterval,
		StatusInterval: c.Registry.StatusInterval,
	}
}

// Lifecycle maps the lifecycle projector's configurable bounds.
func (c *Config) LifecycleProjector() lifecycle.Config {
	return lifecycle.Config{
		MaxObservationGap: c.Lifecycle.MaxObservationGap,
		AdvanceBatch:      c.Lifecycle.AdvanceBatch, MaxRootSpan: c.Lifecycle.MaxRootSpan,
		EnrichAttempts: c.Lifecycle.EnrichAttempts, EnrichRetryBase: c.Lifecycle.EnrichRetryBase,
	}
}

// LifecycleChains maps configured identities used by projection.
func (c *Config) LifecycleChains() []lifecycle.Chain {
	result := make([]lifecycle.Chain, 0, len(c.Chains))
	for _, configured := range c.Chains {
		result = append(result, lifecycle.Chain{
			ID: configured.ChainID, Selector: configured.Selector,
			Name: configured.Name, DataSource: configured.DataSource,
		})
	}
	return result
}

// AlertEvaluator maps thresholds shared by the evaluator and API.
func (c *Config) AlertEvaluator() alert.Config {
	result := alert.Config{
		EvaluateInterval: c.Alert.EvaluateInterval, DelayedAfter: c.Alert.DelayedAfter,
		StalledAfter: c.Alert.StalledAfter, DelayedLookback: c.Alert.DelayedLookback,
		FailedAfter: c.Alert.FailedAfter, FailedLookback: c.Alert.FailedLookback,
		CommitExecutionBudget: c.Alert.CommitExecutionBudget, CommitLookback: c.Alert.CommitLookback,
		EvidenceLimit: c.Alert.EvidenceLimit, ScanLimit: c.Alert.ScanLimit,
		Rules: make(map[core.IncidentKind]bool, len(c.Alert.Rules)),
	}
	for kind, rule := range c.Alert.Rules {
		result.Rules[kind] = rule.Enabled
	}
	for _, lane := range c.Alert.Lanes {
		result.Lanes = append(result.Lanes, alert.LaneConfig{
			Source: lane.Source, Dest: lane.Dest,
			DelayedAfter: lane.DelayedAfter, StalledAfter: lane.StalledAfter,
		})
	}
	for _, configured := range c.Chains {
		result.Chains = append(result.Chains, alert.ChainConfig{
			ChainID: configured.ChainID, Selector: configured.Selector,
			FinalityMode: configured.Finality.Mode, ExpectedFinality: configured.ExpectedFinality,
			FinalityStallAfter: configured.FinalityStallAfter, HeadStallAfter: configured.HeadStallAfter,
		})
	}
	return result
}

// Delivery maps outbox timing and configured destinations.
func (c *Config) Delivery() (delivery.Config, []delivery.Channel) {
	worker := delivery.Config{
		ConsumerPrefix: "sentinel", OutboxVisibility: c.Coordination.OutboxVisibility,
		DeliveryTimeout:   c.Coordination.DeliveryTimeout,
		OutboxMaxAttempts: c.Coordination.OutboxMaxAttempts,
	}
	channels := make([]delivery.Channel, 0, len(c.Alert.Channels))
	for _, configured := range c.Alert.Channels {
		url, _ := configured.URL.Reveal()
		secret, _ := configured.Secret.Reveal()
		channels = append(channels, delivery.Channel{
			Name: configured.Name, Type: delivery.ChannelType(configured.Type),
			Filter: delivery.Filter{MinSeverity: configured.MinSeverity,
				Kinds:       append([]core.IncidentKind(nil), configured.Kinds...),
				DataSources: append([]core.DataSource(nil), configured.DataSources...)},
			URL: delivery.Secret(url), SigningSecret: delivery.Secret(secret),
		})
	}
	return worker, channels
}

// MaintenanceJob maps the retention job's own scheduling parameters.
func (c *Config) MaintenanceJob() maintenance.Config {
	return maintenance.Config{
		RetentionBatch:    c.Maintenance.RetentionBatch,
		RetentionInterval: c.Maintenance.RetentionInterval,
	}
}

// HTTPAPI maps process configuration that is served or consumed by the API.
func (c *Config) HTTPAPI() api.Config {
	result := api.Config{
		QueryTimeout: c.API.QueryTimeout, FlagScanLimit: c.API.FlagScanLimit,
		CommitRootLimit: c.API.CommitRootLimit,
		StreamCoalesce:  c.API.StreamCoalesce, StreamMaxClients: c.API.StreamMaxClients,
		DataMode: dataMode(c.Chains), Policies: make(map[core.ChainID]api.PolicyConfig, len(c.Chains)),
		DefaultThresholds: core.LaneThresholds{
			DelayedAfter: c.Alert.DelayedAfter, StalledAfter: c.Alert.StalledAfter,
		},
		DelayedLookback: c.Alert.DelayedLookback,
		LaneThresholds:  make(map[string]core.LaneThresholds, len(c.Alert.Lanes)),
	}
	for _, configured := range c.Chains {
		source := "configured"
		if configured.Preset != "" {
			source = "preset"
		}
		result.Policies[configured.ChainID] = api.PolicyConfig{
			Source: source, ExpectedFinalitySeconds: int64(configured.ExpectedFinality.Seconds()),
		}
	}
	for _, lane := range c.Alert.Lanes {
		result.LaneThresholds[lane.Source.String()+"-"+lane.Dest.String()] = core.LaneThresholds{
			DelayedAfter: lane.DelayedAfter, StalledAfter: lane.StalledAfter,
		}
	}
	result.AlertRules = apiRules(c)
	for _, channel := range c.Alert.Channels {
		result.AlertChannels = append(result.AlertChannels, api.AlertChannel{
			Name: channel.Name, Type: channel.Type, MinSeverity: channel.MinSeverity,
			Kinds:       append([]core.IncidentKind(nil), channel.Kinds...),
			DataSources: append([]core.DataSource(nil), channel.DataSources...),
		})
	}
	return result
}

func dataMode(chains []ChainConfig) api.DataMode {
	hasLive, hasSimulated := false, false
	for _, configured := range chains {
		hasLive = hasLive || configured.DataSource == core.DataLive
		hasSimulated = hasSimulated || configured.DataSource == core.DataSimulated
	}
	if hasLive && hasSimulated {
		return api.DataModeMixed
	}
	if hasSimulated {
		return api.DataModeSimulated
	}
	return api.DataModeLive
}

func apiRules(c *Config) []api.AlertRule {
	var result []api.AlertRule
	for _, kind := range core.IncidentKinds() {
		if !kind.EvaluatorOwned() {
			continue
		}
		rule := api.AlertRule{Kind: kind, Enabled: c.Alert.Rules[kind].Enabled}
		add := func(name string, seconds float64) {
			rule.Thresholds = append(rule.Thresholds, api.Threshold{Name: name, Seconds: seconds})
		}
		switch kind {
		case core.IncidentAllProvidersDown, core.IncidentChainHalted,
			core.IncidentReorgBeyondFinality, core.IncidentReconciliationMismatch,
			core.IncidentUnsupportedContract, core.IncidentDecodeFailures,
			core.IncidentLaneCursed, core.IncidentLaneDisabled:
		case core.IncidentMessagesDelayed:
			add("delayedAfter", c.Alert.DelayedAfter.Seconds())
			add("stalledAfter", c.Alert.StalledAfter.Seconds())
			add("delayedLookback", c.Alert.DelayedLookback.Seconds())
			for _, lane := range c.Alert.Lanes {
				laneID := lane.Source.String() + "-" + lane.Dest.String()
				rule.Thresholds = append(rule.Thresholds,
					api.Threshold{Name: "delayedAfter", Seconds: lane.DelayedAfter.Seconds(), LaneID: &laneID},
					api.Threshold{Name: "stalledAfter", Seconds: lane.StalledAfter.Seconds(), LaneID: &laneID})
			}
		case core.IncidentExecutionsFailed:
			add("failedAfter", c.Alert.FailedAfter.Seconds())
			add("failedLookback", c.Alert.FailedLookback.Seconds())
		case core.IncidentCommitUnexecuted:
			add("commitExecutionBudget", c.Alert.CommitExecutionBudget.Seconds())
			add("commitLookback", c.Alert.CommitLookback.Seconds())
		case core.IncidentFinalityStalled, core.IncidentHeadStalled:
			for _, configured := range c.Chains {
				selector := configured.Selector.String()
				name, seconds := "finalityStallAfter", configured.FinalityStallAfter.Seconds()
				if kind == core.IncidentHeadStalled {
					name, seconds = "headStallAfter", configured.HeadStallAfter.Seconds()
				}
				rule.Thresholds = append(rule.Thresholds, api.Threshold{
					Name: name, Seconds: seconds, ChainSelector: &selector,
				})
			}
		}
		result = append(result, rule)
	}
	return result
}

// ChainByName returns one configured chain for operator commands.
func (c *Config) ChainByName(name string) (ChainConfig, bool) {
	for _, configured := range c.Chains {
		if configured.Name == name {
			return configured, true
		}
	}
	return ChainConfig{}, false
}
