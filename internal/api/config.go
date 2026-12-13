// Package api serves the read-only HTTP API and its event stream.
package api

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const (
	defaultQueryTimeout     = 5 * time.Second
	defaultFlagScanLimit    = 10_000
	defaultCommitRootLimit  = 20
	defaultStreamCoalesce   = 500 * time.Millisecond
	defaultStreamMaxClients = 200
	defaultStreamRetryAfter = 5
	streamClientBuffer      = 256
	streamHeartbeat         = 15 * time.Second
	defaultPageLimit        = 50
	maximumPageLimit        = 200
	maximumWindowSeconds    = 30 * 24 * 60 * 60
)

// DataMode says which kinds of chains the process was configured with.
type DataMode string

const (
	// DataModeLive means every configured chain is a public network.
	DataModeLive DataMode = "live"
	// DataModeSimulated means every configured chain is local or synthetic.
	DataModeSimulated DataMode = "simulated"
	// DataModeMixed means live and simulated chains are both configured.
	DataModeMixed DataMode = "mixed"
)

// PolicyConfig carries the parts of a chain policy that come from process
// configuration rather than the database.
type PolicyConfig struct {
	Source                  string
	ExpectedFinalitySeconds int64
}

// Threshold is one configured alert threshold as returned by the API.
type Threshold struct {
	Name          string  `json:"name"`
	Seconds       float64 `json:"seconds"`
	LaneID        *string `json:"laneId"`
	ChainSelector *string `json:"chainSelector"`
}

// AlertRule is one configured alert rule as returned by the API.
type AlertRule struct {
	Kind       core.IncidentKind `json:"kind"`
	Enabled    bool              `json:"enabled"`
	Thresholds []Threshold       `json:"thresholds"`
}

// AlertChannel is the public, secret-free part of a configured channel.
type AlertChannel struct {
	Name        string              `json:"name"`
	Type        string              `json:"type"`
	MinSeverity core.Severity       `json:"minSeverity"`
	Kinds       []core.IncidentKind `json:"kinds"`
	DataSources []core.DataSource   `json:"dataSources"`
}

// MetaConfig is build and process metadata returned by /api/v1/meta.
type MetaConfig struct {
	Version   string
	Commit    string
	BuiltAt   time.Time
	StartedAt time.Time
}

// Config controls the API and carries configuration-derived response values.
// Zero timing and limit values receive the documented defaults.
type Config struct {
	QueryTimeout     time.Duration
	FlagScanLimit    int
	CommitRootLimit  int
	StreamCoalesce   time.Duration
	StreamMaxClients int
	StreamRetryAfter int

	DataMode DataMode
	Meta     MetaConfig
	// Policies is keyed by EVM chain id.
	Policies map[core.ChainID]PolicyConfig
	// DefaultThresholds applies to lanes absent from LaneThresholds.
	DefaultThresholds core.LaneThresholds
	// DelayedLookback bounds messages_delayed candidates by readiness time.
	DelayedLookback time.Duration
	// LaneThresholds is keyed by "<source selector>-<destination selector>".
	LaneThresholds map[string]core.LaneThresholds
	AlertRules     []AlertRule
	AlertChannels  []AlertChannel
}

// DefaultConfig returns the API defaults from the architecture specification.
func DefaultConfig() Config {
	return Config{
		QueryTimeout:     defaultQueryTimeout,
		FlagScanLimit:    defaultFlagScanLimit,
		CommitRootLimit:  defaultCommitRootLimit,
		StreamCoalesce:   defaultStreamCoalesce,
		StreamMaxClients: defaultStreamMaxClients,
		StreamRetryAfter: defaultStreamRetryAfter,
		DataMode:         DataModeLive,
		DefaultThresholds: core.LaneThresholds{
			DelayedAfter: 15 * time.Minute,
			StalledAfter: 2 * time.Hour,
		},
		DelayedLookback: 7 * 24 * time.Hour,
	}
}

// Validate reports configuration that cannot serve the API contract.
func (c Config) Validate() error {
	if c.QueryTimeout <= 0 {
		return fmt.Errorf("api: query timeout must be positive")
	}
	if c.FlagScanLimit <= 0 {
		return fmt.Errorf("api: flag scan limit must be positive")
	}
	if c.CommitRootLimit <= 0 {
		return fmt.Errorf("api: commit root limit must be positive")
	}
	if c.StreamCoalesce <= 0 {
		return fmt.Errorf("api: stream coalesce duration must be positive")
	}
	if c.StreamMaxClients <= 0 {
		return fmt.Errorf("api: stream maximum clients must be positive")
	}
	if c.StreamRetryAfter <= 0 {
		return fmt.Errorf("api: stream retry-after must be positive")
	}
	if c.DataMode != DataModeLive && c.DataMode != DataModeSimulated && c.DataMode != DataModeMixed {
		return fmt.Errorf("api: invalid data mode %q", c.DataMode)
	}
	if c.DefaultThresholds.DelayedAfter < 0 ||
		c.DefaultThresholds.StalledAfter < c.DefaultThresholds.DelayedAfter {
		return fmt.Errorf("api: invalid default lane thresholds")
	}
	if c.DelayedLookback <= 0 {
		return fmt.Errorf("api: delayed lookback must be positive")
	}
	for lane, thresholds := range c.LaneThresholds {
		if thresholds.DelayedAfter < 0 || thresholds.StalledAfter < thresholds.DelayedAfter {
			return fmt.Errorf("api: invalid thresholds for lane %q", lane)
		}
	}
	for chain, policy := range c.Policies {
		if policy.Source != "preset" && policy.Source != "configured" {
			return fmt.Errorf("api: invalid policy source for chain %s", chain)
		}
		if policy.ExpectedFinalitySeconds <= 0 {
			return fmt.Errorf("api: expected finality must be positive for chain %s", chain)
		}
	}
	seenRules := make(map[core.IncidentKind]struct{}, len(c.AlertRules))
	for _, rule := range c.AlertRules {
		if !rule.Kind.EvaluatorOwned() {
			return fmt.Errorf("api: invalid alert rule kind %q", rule.Kind)
		}
		if _, exists := seenRules[rule.Kind]; exists {
			return fmt.Errorf("api: duplicate alert rule kind %q", rule.Kind)
		}
		seenRules[rule.Kind] = struct{}{}
		for _, threshold := range rule.Thresholds {
			if !validThresholdName(threshold.Name) || threshold.Seconds < 0 ||
				math.IsNaN(threshold.Seconds) || math.IsInf(threshold.Seconds, 0) {
				return fmt.Errorf("api: invalid threshold %q", threshold.Name)
			}
			if threshold.LaneID != nil && !validLaneID(*threshold.LaneID) {
				return fmt.Errorf("api: invalid threshold lane %q", *threshold.LaneID)
			}
			if threshold.ChainSelector != nil {
				if _, err := parseSelector(*threshold.ChainSelector); err != nil {
					return fmt.Errorf("api: invalid threshold chain %q", *threshold.ChainSelector)
				}
			}
		}
	}
	for _, channel := range c.AlertChannels {
		if channel.Type != "log" && channel.Type != "webhook" {
			return fmt.Errorf("api: invalid alert channel type %q", channel.Type)
		}
		if channel.MinSeverity != core.SeverityInfo && channel.MinSeverity != core.SeverityWarning &&
			channel.MinSeverity != core.SeverityCritical {
			return fmt.Errorf("api: invalid alert channel severity %q", channel.MinSeverity)
		}
		for _, kind := range channel.Kinds {
			if !validIncidentKind(string(kind)) {
				return fmt.Errorf("api: invalid alert channel kind %q", kind)
			}
		}
		for _, source := range channel.DataSources {
			if source != core.DataLive && source != core.DataSimulated {
				return fmt.Errorf("api: invalid alert channel data source %q", source)
			}
		}
	}
	return nil
}

func configWithDefaults(c Config) (Config, error) {
	defaults := DefaultConfig()
	if c.QueryTimeout == 0 {
		c.QueryTimeout = defaults.QueryTimeout
	}
	if c.FlagScanLimit == 0 {
		c.FlagScanLimit = defaults.FlagScanLimit
	}
	if c.CommitRootLimit == 0 {
		c.CommitRootLimit = defaults.CommitRootLimit
	}
	if c.StreamCoalesce == 0 {
		c.StreamCoalesce = defaults.StreamCoalesce
	}
	if c.StreamMaxClients == 0 {
		c.StreamMaxClients = defaults.StreamMaxClients
	}
	if c.StreamRetryAfter == 0 {
		c.StreamRetryAfter = defaults.StreamRetryAfter
	}
	if c.DataMode == "" {
		c.DataMode = defaults.DataMode
	}
	if c.DefaultThresholds == (core.LaneThresholds{}) {
		c.DefaultThresholds = defaults.DefaultThresholds
	}
	if c.DelayedLookback == 0 {
		c.DelayedLookback = defaults.DelayedLookback
	}
	if c.Policies == nil {
		c.Policies = make(map[core.ChainID]PolicyConfig)
	}
	if c.LaneThresholds == nil {
		c.LaneThresholds = make(map[string]core.LaneThresholds)
	}
	c.AlertRules = append([]AlertRule(nil), c.AlertRules...)
	for index := range c.AlertRules {
		c.AlertRules[index].Thresholds = append([]Threshold{}, c.AlertRules[index].Thresholds...)
	}
	c.AlertChannels = append([]AlertChannel(nil), c.AlertChannels...)
	for index := range c.AlertChannels {
		c.AlertChannels[index].Kinds = append([]core.IncidentKind{}, c.AlertChannels[index].Kinds...)
		c.AlertChannels[index].DataSources = append([]core.DataSource{}, c.AlertChannels[index].DataSources...)
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func validThresholdName(name string) bool {
	switch name {
	case "delayedAfter", "stalledAfter", "delayedLookback", "failedAfter", "failedLookback",
		"commitExecutionBudget", "commitLookback", "finalityStallAfter", "headStallAfter":
		return true
	default:
		return false
	}
}

func validLaneID(value string) bool {
	parts := strings.Split(value, "-")
	if len(parts) != 2 {
		return false
	}
	if _, err := parseSelector(parts[0]); err != nil {
		return false
	}
	_, err := parseSelector(parts[1])
	return err == nil
}

func (c Config) thresholds(lane string) core.LaneThresholds {
	if thresholds, ok := c.LaneThresholds[lane]; ok {
		return thresholds
	}
	return c.DefaultThresholds
}
