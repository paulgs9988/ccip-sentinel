// Package alert evaluates the detection rules from architecture section 25.
package alert

import (
	"errors"
	"fmt"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const (
	defaultEvaluateInterval      = 30 * time.Second
	defaultDelayedAfter          = 15 * time.Minute
	defaultStalledAfter          = 2 * time.Hour
	defaultDelayedLookback       = 7 * 24 * time.Hour
	defaultFailedAfter           = 10 * time.Minute
	defaultFailedLookback        = 24 * time.Hour
	defaultCommitExecutionBudget = time.Hour
	defaultCommitLookback        = 7 * 24 * time.Hour
	defaultEvidenceLimit         = 20
	defaultScanLimit             = 10_000
	minimumDelayedAfter          = time.Minute
	minimumFinalityStallAfter    = 10 * time.Minute
)

// LaneConfig overrides the default execution-delay thresholds for one lane.
type LaneConfig struct {
	Source       core.ChainSelector
	Dest         core.ChainSelector
	DelayedAfter time.Duration
	StalledAfter time.Duration
}

// ChainConfig holds the detection settings which are configured per chain.
type ChainConfig struct {
	ChainID            core.ChainID
	Selector           core.ChainSelector
	FinalityMode       core.FinalityMode
	ExpectedFinality   time.Duration
	FinalityStallAfter time.Duration
	HeadStallAfter     time.Duration
}

// Config controls alert evaluation. The configuration package maps plain
// file values onto this struct; this package does not read files or the
// environment.
type Config struct {
	EvaluateInterval      time.Duration
	DelayedAfter          time.Duration
	StalledAfter          time.Duration
	DelayedLookback       time.Duration
	FailedAfter           time.Duration
	FailedLookback        time.Duration
	CommitExecutionBudget time.Duration
	CommitLookback        time.Duration
	EvidenceLimit         int
	ScanLimit             int
	Lanes                 []LaneConfig
	Chains                []ChainConfig
	// Rules contains explicit enablement overrides. A kind absent from the
	// map is enabled. Only evaluator-owned kinds are accepted.
	Rules map[core.IncidentKind]bool
}

// DefaultConfig returns the defaults from architecture section 17.
func DefaultConfig() Config {
	return Config{
		EvaluateInterval:      defaultEvaluateInterval,
		DelayedAfter:          defaultDelayedAfter,
		StalledAfter:          defaultStalledAfter,
		DelayedLookback:       defaultDelayedLookback,
		FailedAfter:           defaultFailedAfter,
		FailedLookback:        defaultFailedLookback,
		CommitExecutionBudget: defaultCommitExecutionBudget,
		CommitLookback:        defaultCommitLookback,
		EvidenceLimit:         defaultEvidenceLimit,
		ScanLimit:             defaultScanLimit,
	}
}

// WithDefaults replaces zero-valued global parameters with their documented
// defaults and derives each omitted finality-stall threshold.
func (c Config) WithDefaults() Config {
	d := DefaultConfig()
	if c.EvaluateInterval == 0 {
		c.EvaluateInterval = d.EvaluateInterval
	}
	if c.DelayedAfter == 0 {
		c.DelayedAfter = d.DelayedAfter
	}
	if c.StalledAfter == 0 {
		c.StalledAfter = d.StalledAfter
	}
	if c.DelayedLookback == 0 {
		c.DelayedLookback = d.DelayedLookback
	}
	if c.FailedAfter == 0 {
		c.FailedAfter = d.FailedAfter
	}
	if c.FailedLookback == 0 {
		c.FailedLookback = d.FailedLookback
	}
	if c.CommitExecutionBudget == 0 {
		c.CommitExecutionBudget = d.CommitExecutionBudget
	}
	if c.CommitLookback == 0 {
		c.CommitLookback = d.CommitLookback
	}
	if c.EvidenceLimit == 0 {
		c.EvidenceLimit = d.EvidenceLimit
	}
	if c.ScanLimit == 0 {
		c.ScanLimit = d.ScanLimit
	}
	for i := range c.Lanes {
		if c.Lanes[i].DelayedAfter == 0 {
			c.Lanes[i].DelayedAfter = c.DelayedAfter
		}
		if c.Lanes[i].StalledAfter == 0 {
			c.Lanes[i].StalledAfter = c.StalledAfter
		}
	}
	for i := range c.Chains {
		if c.Chains[i].FinalityStallAfter == 0 && c.Chains[i].ExpectedFinality > 0 {
			c.Chains[i].FinalityStallAfter = max(3*c.Chains[i].ExpectedFinality, minimumFinalityStallAfter)
		}
	}
	return c
}

// Validate reports all invalid alert settings together.
func (c Config) Validate() error {
	var problems []error
	positiveDuration := func(name string, value time.Duration) {
		if value <= 0 {
			problems = append(problems, fmt.Errorf("alert: %s must be positive", name))
		}
	}
	positiveDuration("evaluate interval", c.EvaluateInterval)
	positiveDuration("delayed after", c.DelayedAfter)
	positiveDuration("stalled after", c.StalledAfter)
	positiveDuration("delayed lookback", c.DelayedLookback)
	positiveDuration("failed after", c.FailedAfter)
	positiveDuration("failed lookback", c.FailedLookback)
	positiveDuration("commit execution budget", c.CommitExecutionBudget)
	positiveDuration("commit lookback", c.CommitLookback)
	if c.DelayedAfter < minimumDelayedAfter {
		problems = append(problems, fmt.Errorf("alert: delayed after must be at least one minute"))
	}
	if c.DelayedAfter > c.StalledAfter {
		problems = append(problems, fmt.Errorf("alert: delayed after must not exceed stalled after"))
	}
	if c.DelayedLookback <= c.StalledAfter {
		problems = append(problems, fmt.Errorf("alert: delayed lookback must be longer than stalled after"))
	}
	if c.FailedLookback <= c.FailedAfter {
		problems = append(problems, fmt.Errorf("alert: failed lookback must be longer than failed after"))
	}
	if c.CommitLookback <= c.CommitExecutionBudget {
		problems = append(problems, fmt.Errorf("alert: commit lookback must be longer than commit execution budget"))
	}
	if c.EvidenceLimit < 1 {
		problems = append(problems, fmt.Errorf("alert: evidence limit must be at least one"))
	}
	if c.ScanLimit < 1 {
		problems = append(problems, fmt.Errorf("alert: scan limit must be at least one"))
	}
	lanes := make(map[string]struct{}, len(c.Lanes))
	maxStalled := c.StalledAfter
	for i, lane := range c.Lanes {
		name := fmt.Sprintf("lane %d", i)
		if lane.Source == 0 || lane.Dest == 0 {
			problems = append(problems, fmt.Errorf("alert: %s selectors must be nonzero", name))
		}
		key := laneKey(lane.Source, lane.Dest)
		if _, exists := lanes[key]; exists {
			problems = append(problems, fmt.Errorf("alert: duplicate lane %s", key))
		}
		lanes[key] = struct{}{}
		if lane.DelayedAfter < minimumDelayedAfter {
			problems = append(problems, fmt.Errorf("alert: %s delayed after must be at least one minute", name))
		}
		if lane.StalledAfter <= 0 || lane.DelayedAfter > lane.StalledAfter {
			problems = append(problems, fmt.Errorf("alert: %s delayed after must not exceed positive stalled after", name))
		}
		maxStalled = max(maxStalled, lane.StalledAfter)
	}
	if c.DelayedLookback <= maxStalled {
		problems = append(problems, fmt.Errorf("alert: delayed lookback must be longer than every stalled after"))
	}
	chains := make(map[core.ChainID]struct{}, len(c.Chains))
	selectors := make(map[core.ChainSelector]struct{}, len(c.Chains))
	for i, chain := range c.Chains {
		name := fmt.Sprintf("chain %d", i)
		if chain.ChainID == 0 || chain.Selector == 0 {
			problems = append(problems, fmt.Errorf("alert: %s id and selector must be nonzero", name))
		}
		if _, exists := chains[chain.ChainID]; exists {
			problems = append(problems, fmt.Errorf("alert: duplicate chain id %s", chain.ChainID))
		}
		chains[chain.ChainID] = struct{}{}
		if _, exists := selectors[chain.Selector]; exists {
			problems = append(problems, fmt.Errorf("alert: duplicate chain selector %s", chain.Selector))
		}
		selectors[chain.Selector] = struct{}{}
		if chain.FinalityMode != core.FinalityByTag && chain.FinalityMode != core.FinalityByDepth {
			problems = append(problems, fmt.Errorf("alert: %s finality mode must be tag or depth", name))
		}
		positiveDuration(name+" expected finality", chain.ExpectedFinality)
		positiveDuration(name+" finality stall after", chain.FinalityStallAfter)
		if chain.FinalityStallAfter < minimumFinalityStallAfter {
			problems = append(problems, fmt.Errorf("alert: %s finality stall after must be at least ten minutes", name))
		}
		if chain.HeadStallAfter < 0 {
			problems = append(problems, fmt.Errorf("alert: %s head stall after must not be negative", name))
		}
	}
	for kind := range c.Rules {
		if !kind.EvaluatorOwned() {
			problems = append(problems, fmt.Errorf("alert: rule %q is not evaluator-owned", kind))
		}
	}
	return errors.Join(problems...)
}

func (c Config) enabled(kind core.IncidentKind) bool {
	enabled, configured := c.Rules[kind]
	return !configured || enabled
}

func (c Config) thresholds(source, dest core.ChainSelector) core.LaneThresholds {
	for _, lane := range c.Lanes {
		if lane.Source == source && lane.Dest == dest {
			return core.LaneThresholds{DelayedAfter: lane.DelayedAfter, StalledAfter: lane.StalledAfter}
		}
	}
	return core.LaneThresholds{DelayedAfter: c.DelayedAfter, StalledAfter: c.StalledAfter}
}

func laneKey(source, dest core.ChainSelector) string {
	return source.String() + "-" + dest.String()
}
