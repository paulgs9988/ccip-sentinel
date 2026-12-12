package config

import (
	"fmt"

	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/rpc"
)

// RPCPool maps the effective RPC parameters for a configured chain to the
// owning package.
func (c *Config) RPCPool(selector core.ChainSelector) (rpc.PoolConfig, error) {
	selected, ok := c.findChain(selector)
	if !ok {
		return rpc.PoolConfig{}, fmt.Errorf("chain selector %s is not configured", selector)
	}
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
		RequireFinalizedTag: selected.Finality.Mode == core.FinalityByTag,
	}, nil
}

// Providers maps the effective provider parameters for chain to rpc configs.
// Headers, Gate, and Observer are runtime concerns and remain unset.
func (c *Config) Providers(selector core.ChainSelector) ([]rpc.ProviderConfig, error) {
	selected, ok := c.findChain(selector)
	if !ok {
		return nil, fmt.Errorf("chain selector %s is not configured", selector)
	}
	result := make([]rpc.ProviderConfig, 0, len(selected.Providers))
	for _, provider := range selected.Providers {
		if provider.Excluded {
			continue
		}
		value, _ := provider.URL.Reveal()
		result = append(result, rpc.ProviderConfig{
			Name: provider.Name, URL: value, Timeout: provider.Timeout,
			MaxBatch: provider.MaxBatch, MaxRange: provider.MaxRange,
			MaxResponseBytes: provider.MaxResponseBytes,
			RatePerSecond:    provider.RatePerSecond, Burst: provider.Burst,
			MaxConcurrency: provider.MaxConcurrency, HideHost: provider.HideHost,
		})
	}
	return result, nil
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

// Retention returns the effective settings consumed by the retention job.
// The maintenance package is not yet present, so its parameter type lives in
// this package as required by docs/spec/ARCHITECTURE.md section 17.
func (c *Config) Retention() MaintenanceConfig { return c.Maintenance }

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

func (c *Config) findChain(selector core.ChainSelector) (*ChainConfig, bool) {
	if c == nil {
		return nil, false
	}
	for i := range c.Chains {
		if c.Chains[i].Selector == selector {
			return &c.Chains[i], true
		}
	}
	return nil, false
}
