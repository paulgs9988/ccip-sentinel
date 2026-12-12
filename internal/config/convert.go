package config

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

var selectorPattern = regexp.MustCompile(`^[0-9]+$`)

func parseSelector(value string) (core.ChainSelector, error) {
	if !selectorPattern.MatchString(value) {
		return 0, fmt.Errorf("not decimal")
	}
	return core.ParseChainSelector(value)
}

func convertChain(raw *rawChain, index int, rpcDefaults RPCConfig, env Env, errs *errorList) ChainConfig {
	path := fmt.Sprintf("chains[%d]", index)
	chain := ChainConfig{Start: StartConfig{Kind: StartFinalized}}
	if raw.Preset != nil {
		chain.Preset = *raw.Preset
		value, ok := presets[*raw.Preset]
		if !ok {
			errs.at(path+".preset", "unknown preset")
		} else {
			chain.Name = value.Name
			chain.ChainID = value.ChainID
			chain.Selector = value.Selector
			chain.DisplayName = value.DisplayName
			chain.NetworkType = value.NetworkType
			chain.Finality = value.Finality
			chain.Router = mustAddress(value.Router)
			chain.PollInterval = value.PollInterval
			chain.LiveLagBlocks = value.LiveLagBlocks
			chain.HeadStallAfter = value.HeadStallAfter
			chain.ExpectedFinality = value.ExpectedFinality
		}
	}
	if raw.Name != nil {
		chain.Name = *raw.Name
	}
	if raw.ChainID != nil {
		chain.ChainID = core.ChainID(*raw.ChainID)
	}
	if raw.Selector != nil {
		selector, err := parseSelector(*raw.Selector)
		if err != nil {
			errs.at(path+".selector", "must be an unsigned decimal string")
		} else {
			chain.Selector = selector
		}
	}
	if raw.DisplayName != nil {
		chain.DisplayName = *raw.DisplayName
	}
	if raw.NetworkType != nil {
		chain.NetworkType = NetworkType(*raw.NetworkType)
	}
	if raw.DataSource != nil {
		chain.DataSource = core.DataSource(*raw.DataSource)
	}
	if raw.Finality != nil {
		convertFinality(raw.Finality, &chain.Finality, path+".finality", errs)
	}
	if raw.Router != nil {
		address, err := core.ParseAddress(*raw.Router)
		if err != nil {
			errs.at(path+".router", "must be a 20-byte 0x-prefixed hexadecimal address")
		} else {
			chain.Router = address
		}
	}
	chain.PollInterval = durationOr(raw.PollInterval, chain.PollInterval)
	setUint(raw.LiveLagBlocks, &chain.LiveLagBlocks)
	chain.HeadStallAfter = durationOr(raw.HeadStallAfter, chain.HeadStallAfter)
	chain.ExpectedFinality = durationOr(raw.ExpectedFinality, chain.ExpectedFinality)
	if raw.FinalityStallAfter != nil {
		chain.FinalityStallAfter = time.Duration(*raw.FinalityStallAfter)
	} else {
		chain.FinalityStallAfter = max(3*chain.ExpectedFinality, 10*time.Minute)
	}
	if raw.Start != nil {
		convertStart(raw.Start, &chain.Start, path+".start", errs)
	}
	for i, value := range raw.RemoteSelectors {
		selector, err := parseSelector(value)
		if err != nil {
			errs.at(fmt.Sprintf("%s.remoteSelectors[%d]", path, i), "must be an unsigned decimal string")
			continue
		}
		chain.RemoteSelectors = append(chain.RemoteSelectors, selector)
	}
	for i := range raw.ExtraContracts {
		extraPath := fmt.Sprintf("%s.extraContracts[%d]", path, i)
		extra := convertExtra(&raw.ExtraContracts[i], extraPath, errs)
		chain.ExtraContracts = append(chain.ExtraContracts, extra)
	}
	providerNames := make(map[string]int)
	for i := range raw.Providers {
		if raw.Providers[i].Name != nil {
			if previous, ok := providerNames[*raw.Providers[i].Name]; ok {
				errs.at(fmt.Sprintf("%s.providers[%d].name", path, i),
					fmt.Sprintf("duplicates %s.providers[%d].name", path, previous))
			} else {
				providerNames[*raw.Providers[i].Name] = i
			}
		}
		provider := convertProvider(&raw.Providers[i], rpcDefaults,
			fmt.Sprintf("%s.providers[%d]", path, i), env, errs)
		chain.Providers = append(chain.Providers, provider)
	}

	if chain.DisplayName == "" {
		chain.DisplayName = chain.Name
	}
	if chain.DataSource == "" {
		if chain.NetworkType == NetworkLocal {
			chain.DataSource = core.DataSimulated
		} else {
			chain.DataSource = core.DataLive
		}
	}
	if raw.Preset == nil {
		requiredChainFields(raw, path, errs)
	}
	return chain
}

func requiredChainFields(raw *rawChain, path string, errs *errorList) {
	fields := []struct {
		name   string
		absent bool
	}{
		{"name", raw.Name == nil}, {"chainId", raw.ChainID == nil}, {"selector", raw.Selector == nil},
		{"networkType", raw.NetworkType == nil}, {"finality", raw.Finality == nil},
		{"router", raw.Router == nil}, {"pollInterval", raw.PollInterval == nil},
		{"liveLagBlocks", raw.LiveLagBlocks == nil}, {"headStallAfter", raw.HeadStallAfter == nil},
		{"expectedFinality", raw.ExpectedFinality == nil},
	}
	for _, field := range fields {
		if field.absent {
			errs.at(path+"."+field.name, "is required without a preset")
		}
	}
}

func convertFinality(raw *rawFinality, out *core.FinalityPolicy, path string, errs *errorList) {
	hadPreset := out.Mode != ""
	if raw.Mode != nil {
		newMode := core.FinalityMode(*raw.Mode)
		if newMode != out.Mode {
			out.Depth = 0
			out.TagOffset = 0
		}
		out.Mode = newMode
	}
	if raw.Depth != nil {
		out.Depth = *raw.Depth
	}
	if raw.TagOffset != nil {
		out.TagOffset = *raw.TagOffset
	}
	if raw.SafeTag != nil {
		out.SafeTag = *raw.SafeTag
	} else if !hadPreset {
		out.SafeTag = true
	}
	if raw.Mode == nil && out.Mode == "" {
		errs.at(path+".mode", "is required")
	}
	if out.Mode == core.FinalityByTag && raw.Depth != nil {
		errs.at(path+".depth", "is allowed only in depth mode")
	}
	if out.Mode == core.FinalityByDepth && raw.TagOffset != nil {
		errs.at(path+".tagOffset", "is allowed only in tag mode")
	}
}

func convertStart(raw *rawStart, out *StartConfig, path string, errs *errorList) {
	count := 0
	if raw.Finalized {
		count++
		out.Kind = StartFinalized
		out.Value = 0
	}
	if raw.Block != nil {
		count++
		out.Kind = StartBlock
		out.Value = *raw.Block
	}
	if raw.HeadMinus != nil {
		count++
		out.Kind = StartHeadMinus
		out.Value = *raw.HeadMinus
	}
	if count != 1 {
		errs.at(path, "must be exactly one of finalized, block, or headMinus")
	}
}

func convertExtra(raw *rawExtraContract, path string, errs *errorList) ExtraContract {
	var out ExtraContract
	if raw.Address == nil {
		errs.at(path+".address", "is required")
	} else if address, err := core.ParseAddress(*raw.Address); err != nil {
		errs.at(path+".address", "must be a 20-byte 0x-prefixed hexadecimal address")
	} else {
		out.Address = address
	}
	if raw.Role == nil {
		errs.at(path+".role", "is required")
	} else {
		out.Role = *raw.Role
	}
	if raw.Family == nil {
		errs.at(path+".family", "is required")
	} else {
		out.Family = core.MessageVersion(*raw.Family)
	}
	if raw.RemoteSelector == nil {
		errs.at(path+".remoteSelector", "is required")
	} else if selector, err := parseSelector(*raw.RemoteSelector); err != nil {
		errs.at(path+".remoteSelector", "must be an unsigned decimal string")
	} else {
		out.RemoteSelector = selector
	}
	return out
}

func convertProvider(raw *rawProvider, defaults RPCConfig, path string, env Env, errs *errorList) ProviderConfig {
	out := ProviderConfig{
		Timeout: defaults.Timeout, RatePerSecond: defaults.RatePerSecond, Burst: defaults.Burst,
		MaxConcurrency: defaults.MaxConcurrency, MaxBatch: defaults.MaxBatch,
		MaxRange: defaults.MaxRange, MaxRangeSet: defaults.MaxRangeSet,
		MaxResponseBytes: defaults.MaxResponseBytes,
	}
	if raw.Name == nil {
		errs.at(path+".name", "is required")
	} else {
		out.Name = *raw.Name
	}
	if raw.Optional != nil {
		out.Optional = *raw.Optional
	}
	if raw.HideHost != nil {
		out.HideHost = *raw.HideHost
	}
	switch {
	case (raw.URL == nil) == (raw.URLEnv == nil):
		errs.at(path, "exactly one of url and urlEnv is required")
	case raw.URL != nil:
		out.LiteralURL = *raw.URL
		out.URL = secret(*raw.URL, true)
		if err := validateLiteralURL(*raw.URL, true); err != nil {
			errs.at(path+".url", err.Error())
		}
	default:
		out.URLEnv = *raw.URLEnv
		value, ok := env(*raw.URLEnv)
		if !ok && out.Optional {
			out.Excluded = true
		}
		out.URL = secret(value, ok)
		if !ok && !out.Optional {
			errs.at(path+".urlEnv", "environment variable is not set")
		} else if err := validateSecretURL(value); err != nil {
			if ok {
				errs.at(path+".urlEnv", err.Error())
			}
		}
	}
	if out.Optional && raw.URLEnv == nil {
		errs.at(path+".optional", "is allowed only with urlEnv")
	}
	if out.HideHost && raw.URLEnv == nil {
		errs.at(path+".hideHost", "is allowed only with urlEnv")
	}
	out.Timeout = durationOr(raw.Timeout, out.Timeout)
	setFloat(raw.RatePerSecond, &out.RatePerSecond)
	setInt(raw.Burst, &out.Burst)
	setInt(raw.MaxConcurrency, &out.MaxConcurrency)
	setInt(raw.MaxBatch, &out.MaxBatch)
	if raw.MaxRange != nil {
		out.MaxRange = *raw.MaxRange
		out.MaxRangeSet = true
	}
	setInt64(raw.MaxResponseBytes, &out.MaxResponseBytes)
	validateProviderOverrides(raw, &out, path, errs)
	return out
}

func validateProviderOverrides(raw *rawProvider, provider *ProviderConfig, path string, errs *errorList) {
	if raw.Timeout != nil && provider.Timeout <= 0 {
		errs.at(path+".timeout", "must be positive")
	}
	if raw.RatePerSecond != nil && !finiteAtLeastOne(provider.RatePerSecond) {
		errs.at(path+".ratePerSecond", "must be finite and at least one")
	}
	if raw.Burst != nil && provider.Burst < 1 {
		errs.at(path+".burst", "must be positive")
	}
	if raw.MaxConcurrency != nil && provider.MaxConcurrency < 1 {
		errs.at(path+".maxConcurrency", "must be positive")
	}
	if raw.MaxBatch != nil && provider.MaxBatch < 1 {
		errs.at(path+".maxBatch", "must be positive")
	}
	if raw.MaxResponseBytes != nil && provider.MaxResponseBytes < 1 {
		errs.at(path+".maxResponseBytes", "must be positive")
	}
	if raw.MaxRange != nil && provider.MaxRange < 1 {
		errs.at(path+".maxRange", "must be at least one when set")
	}
}

func validateSecretURL(value string) error {
	parsed, err := url.Parse(value)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return fmt.Errorf("environment variable must contain a valid HTTP(S) URL")
	}
	return nil
}

func convertAlert(raw *rawAlert, out *AlertConfig, chains []ChainConfig, env Env, errs *errorList) {
	out.EvaluateInterval = durationOr(raw.EvaluateInterval, out.EvaluateInterval)
	out.DelayedAfter = durationOr(raw.DelayedAfter, out.DelayedAfter)
	out.StalledAfter = durationOr(raw.StalledAfter, out.StalledAfter)
	out.DelayedLookback = durationOr(raw.DelayedLookback, out.DelayedLookback)
	out.FailedAfter = durationOr(raw.FailedAfter, out.FailedAfter)
	out.FailedLookback = durationOr(raw.FailedLookback, out.FailedLookback)
	out.CommitExecutionBudget = durationOr(raw.CommitExecutionBudget, out.CommitExecutionBudget)
	out.CommitLookback = durationOr(raw.CommitLookback, out.CommitLookback)
	setInt(raw.EvidenceLimit, &out.EvidenceLimit)
	setInt(raw.ScanLimit, &out.ScanLimit)

	for kind, rule := range raw.Rules {
		incidentKind := core.IncidentKind(kind)
		if !slices.Contains(evaluatorKinds(), incidentKind) {
			errs.at("alert.rules."+kind, "unknown rule kind")
			continue
		}
		enabled := true
		if rule.Enabled != nil {
			enabled = *rule.Enabled
		}
		out.Rules[incidentKind] = RuleConfig{Enabled: enabled}
	}

	for i := range raw.Lanes {
		path := fmt.Sprintf("alert.lanes[%d]", i)
		lane := LaneConfig{DelayedAfter: out.DelayedAfter, StalledAfter: out.StalledAfter}
		if raw.Lanes[i].Source == nil {
			errs.at(path+".source", "is required")
		} else {
			lane.SourceRef = *raw.Lanes[i].Source
			lane.Source, lane.sourceResolved = resolveSelector(*raw.Lanes[i].Source, chains, path+".source", errs)
		}
		if raw.Lanes[i].Dest == nil {
			errs.at(path+".dest", "is required")
		} else {
			lane.DestRef = *raw.Lanes[i].Dest
			lane.Dest, lane.destResolved = resolveSelector(*raw.Lanes[i].Dest, chains, path+".dest", errs)
		}
		lane.DelayedAfter = durationOr(raw.Lanes[i].DelayedAfter, lane.DelayedAfter)
		lane.StalledAfter = durationOr(raw.Lanes[i].StalledAfter, lane.StalledAfter)
		out.Lanes = append(out.Lanes, lane)
	}
	for i := range raw.Channels {
		out.Channels = append(out.Channels, convertChannel(&raw.Channels[i], i, env, errs))
	}
}

func resolveSelector(value string, chains []ChainConfig, path string, errs *errorList) (core.ChainSelector, bool) {
	for _, chain := range chains {
		if chain.Name == value {
			return chain.Selector, true
		}
	}
	selector, err := parseSelector(value)
	if err != nil {
		errs.at(path, "must name a configured chain or be an unsigned decimal selector")
		return 0, false
	}
	return selector, true
}

func convertChannel(raw *rawChannel, index int, env Env, errs *errorList) ChannelConfig {
	path := fmt.Sprintf("alert.channels[%d]", index)
	out := ChannelConfig{
		MinSeverity: core.SeverityInfo, Kinds: core.IncidentKinds(),
		DataSources: []core.DataSource{core.DataLive, core.DataSimulated},
	}
	if raw.Name == nil {
		errs.at(path+".name", "is required")
	} else {
		out.Name = *raw.Name
	}
	if raw.Type == nil {
		errs.at(path+".type", "is required")
	} else {
		out.Type = *raw.Type
	}
	if raw.MinSeverity != nil {
		out.MinSeverity = core.Severity(*raw.MinSeverity)
	}
	if raw.Kinds != nil {
		out.Kinds = make([]core.IncidentKind, len(raw.Kinds))
		for i, kind := range raw.Kinds {
			out.Kinds[i] = core.IncidentKind(kind)
		}
	}
	if raw.DataSources != nil {
		out.DataSources = make([]core.DataSource, len(raw.DataSources))
		for i, source := range raw.DataSources {
			out.DataSources[i] = core.DataSource(source)
		}
	}
	if raw.URLEnv != nil {
		out.URLEnv = *raw.URLEnv
		value, ok := env(*raw.URLEnv)
		out.URL = secret(value, ok)
		if !ok {
			errs.at(path+".urlEnv", "environment variable is not set")
		} else if err := validateSecretURL(value); err != nil {
			errs.at(path+".urlEnv", err.Error())
		}
	}
	if raw.SecretEnv != nil {
		out.SecretEnv = *raw.SecretEnv
		value, ok := env(*raw.SecretEnv)
		out.Secret = secret(value, ok)
		if !ok {
			errs.at(path+".secretEnv", "environment variable is not set")
		} else if value == "" {
			errs.at(path+".secretEnv", "environment variable is empty")
		}
	}
	if out.Type == "webhook" && raw.URLEnv == nil {
		errs.at(path+".urlEnv", "is required for webhook channels")
	}
	if out.Type != "webhook" && raw.URLEnv != nil {
		errs.at(path+".urlEnv", "is allowed only for webhook channels")
	}
	if out.Type != "webhook" && raw.SecretEnv != nil {
		errs.at(path+".secretEnv", "is allowed only for webhook channels")
	}
	return out
}

func evaluatorKinds() []core.IncidentKind {
	return []core.IncidentKind{
		core.IncidentMessagesDelayed, core.IncidentExecutionsFailed, core.IncidentCommitUnexecuted,
		core.IncidentFinalityStalled, core.IncidentHeadStalled, core.IncidentLaneCursed,
		core.IncidentLaneDisabled,
	}
}

func mustAddress(value string) core.Address {
	address, err := core.ParseAddress(value)
	if err != nil {
		panic("invalid built-in Router address")
	}
	return address
}
