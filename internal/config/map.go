package config

import (
	"strconv"

	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/rpc"
)

// RPCPool maps the effective RPC parameters for chain to the owning package.
// chain may be a ChainConfig, selector, chain name, or chain index.
func (c *Config) RPCPool(chain any) rpc.PoolConfig {
	selected, _ := c.findChain(chain)
	return rpc.PoolConfig{
		Timeout: c.RPC.Timeout, MaxAttempts: c.RPC.MaxAttempts,
		BaseBackoff: c.RPC.BaseBackoff, MaxBackoff: c.RPC.MaxBackoff,
		MaxRetryAfter: c.RPC.MaxRetryAfter, RatePerSecond: c.RPC.RatePerSecond,
		Burst: c.RPC.Burst, MaxConcurrency: c.RPC.MaxConcurrency,
		FailureThreshold: c.RPC.FailureThreshold, OpenFor: c.RPC.OpenFor,
		MaxOpenFor: c.RPC.MaxOpenFor, MaxHeadLag: c.RPC.MaxHeadLag,
		ProbeInterval: c.RPC.ProbeInterval, MaxBatch: c.RPC.MaxBatch,
		MaxRange: c.RPC.MaxRange, MethodFailureThreshold: c.RPC.MethodFailureThreshold,
		MethodCooldown: c.RPC.MethodCooldown, MaxMethodCooldown: c.RPC.MaxMethodCooldown,
		HistoryFloorSlack: c.RPC.HistoryFloorSlack, MaxResponseBytes: c.RPC.MaxResponseBytes,
		StatusWindow:        c.RPC.StatusWindow,
		RequireFinalizedTag: selected != nil && selected.Finality.Mode == core.FinalityByTag,
	}
}

// Providers maps the effective provider parameters for chain to rpc configs.
// Headers, Gate, and Observer are runtime concerns and remain unset.
func (c *Config) Providers(chain any) []rpc.ProviderConfig {
	selected, ok := c.findChain(chain)
	if !ok {
		return nil
	}
	result := make([]rpc.ProviderConfig, 0, len(selected.Providers))
	for _, provider := range selected.Providers {
		value, _ := provider.URL.Reveal()
		result = append(result, rpc.ProviderConfig{
			Name: provider.Name, URL: value, Timeout: provider.Timeout,
			MaxBatch: provider.MaxBatch, MaxRange: provider.MaxRange,
			MaxResponseBytes: provider.MaxResponseBytes,
			RatePerSecond:    provider.RatePerSecond, Burst: provider.Burst,
			MaxConcurrency: provider.MaxConcurrency, HideHost: provider.HideHost,
		})
	}
	return result
}

// Coord maps coordination parameters to the owning package. Rand is a
// runtime-injected jitter source and remains nil.
func (c *Config) Coord() coord.Config {
	return coord.Config{
		LeaseTTL: c.Coordination.LeaseTTL, StandbyInterval: c.Coordination.StandbyInterval,
		TxStatementTimeout: c.Coordination.TxStatementTimeout,
		OutboxVisibility:   c.Coordination.OutboxVisibility,
		DeliveryTimeout:    c.Coordination.DeliveryTimeout,
		OutboxMaxAttempts:  c.Coordination.OutboxMaxAttempts,
	}
}

// LaneThresholds returns the defaults with the matching lane override.
func (c *Config) LaneThresholds(source, dest core.ChainSelector) core.LaneThresholds {
	result := core.LaneThresholds{
		DelayedAfter: c.Alert.DelayedAfter,
		StalledAfter: c.Alert.StalledAfter,
	}
	for _, lane := range c.Alert.Lanes {
		if lane.Source == source && lane.Dest == dest {
			result.DelayedAfter = lane.DelayedAfter
			result.StalledAfter = lane.StalledAfter
			break
		}
	}
	return result
}

func (c *Config) findChain(value any) (*ChainConfig, bool) {
	if c == nil {
		return nil, false
	}
	switch typed := value.(type) {
	case ChainConfig:
		return c.findChain(typed.Selector)
	case *ChainConfig:
		if typed == nil {
			return nil, false
		}
		return c.findChain(typed.Selector)
	case int:
		if typed >= 0 && typed < len(c.Chains) {
			return &c.Chains[typed], true
		}
		return nil, false
	case string:
		for i := range c.Chains {
			if c.Chains[i].Name == typed || strconv.FormatUint(uint64(c.Chains[i].Selector), 10) == typed {
				return &c.Chains[i], true
			}
		}
		return nil, false
	case core.ChainSelector:
		for i := range c.Chains {
			if c.Chains[i].Selector == typed {
				return &c.Chains[i], true
			}
		}
		return nil, false
	}
	return nil, false
}
