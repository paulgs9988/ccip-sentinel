package registry

import (
	"fmt"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Role is the role in which the Router named a ramp.
type Role string

const (
	RoleOnRamp  Role = "onramp"
	RoleOffRamp Role = "offramp"
)

// ExtraContract is a ramp configured by an operator rather than returned by
// the Router. It is trusted and confirmed immediately.
type ExtraContract struct {
	Address        core.Address
	Role           Role
	Family         core.MessageVersion
	RemoteSelector core.ChainSelector
}

// Warning reports a configured contract whose self-description disagrees
// with configuration. Configured contracts remain trusted and followed.
type Warning struct {
	Address core.Address
	Step    string
	Message string
}

// ChainConfig contains the registry-owned configuration for one chain.
type ChainConfig struct {
	ChainID         core.ChainID
	ChainName       string
	Selector        core.ChainSelector
	Router          core.Address
	DataSource      core.DataSource
	Watched         []core.ChainSelector
	ExtraContracts  []ExtraContract
	Warn            func(Warning)
	RefreshInterval time.Duration
	StatusInterval  time.Duration
}

func (c ChainConfig) withDefaults() (ChainConfig, error) {
	if c.RefreshInterval == 0 {
		c.RefreshInterval = 5 * time.Minute
	}
	if c.StatusInterval == 0 {
		c.StatusInterval = time.Minute
	}
	if c.ChainID == 0 || c.Selector == 0 || c.Router.IsZero() || c.ChainName == "" {
		return ChainConfig{}, fmt.Errorf("registry: chain id, name, selector and Router are required")
	}
	if c.DataSource != core.DataLive && c.DataSource != core.DataSimulated {
		return ChainConfig{}, fmt.Errorf("registry: invalid data source %q", c.DataSource)
	}
	if c.RefreshInterval <= 0 || c.StatusInterval <= 0 {
		return ChainConfig{}, fmt.Errorf("registry: intervals must be positive")
	}
	seen := make(map[pairKey]struct{}, len(c.ExtraContracts))
	for _, extra := range c.ExtraContracts {
		if extra.Address.IsZero() || extra.RemoteSelector == 0 {
			return ChainConfig{}, fmt.Errorf("registry: configured ramp address and remote selector are required")
		}
		if extra.Role != RoleOnRamp && extra.Role != RoleOffRamp {
			return ChainConfig{}, fmt.Errorf("registry: invalid configured ramp role %q", extra.Role)
		}
		if extra.Family != core.Version16 && extra.Family != core.Version20 {
			return ChainConfig{}, fmt.Errorf("registry: invalid configured ramp family %q", extra.Family)
		}
		key := pairKey{role: extra.Role, remote: extra.RemoteSelector, address: extra.Address}
		if _, ok := seen[key]; ok {
			return ChainConfig{}, fmt.Errorf("registry: duplicate configured ramp %s", extra.Address)
		}
		seen[key] = struct{}{}
	}
	return c, nil
}

type pairKey struct {
	role    Role
	remote  core.ChainSelector
	address core.Address
}

type pairRecord struct {
	pairKey
	active    bool
	confirmed bool
	watched   bool
	named     core.BlockRef
}

type contractRecord struct {
	address          core.Address
	role             Role
	family           core.MessageVersion
	supported        bool
	reason           string
	typeAndVersion   *string
	rmnRemote        *core.Address
	feeQuoter        *core.Address
	originConfigured bool
}

// Truth is a three-valued answer from a lane gate.
type Truth uint8

const (
	TruthUnknown Truth = iota
	TruthFalse
	TruthTrue
)

// SideAnswers are the stored gate answers of one lane side.
type SideAnswers struct {
	Role             Role
	Enabled          Truth
	FeeQuoterEnabled Truth
	Cursed           Truth
	GloballyCursed   Truth
	RouterCursed     Truth
}

// ConfigConclusion is the configuration conclusion of lane-status/v1.
type ConfigConclusion string

const (
	ConfigUnknown  ConfigConclusion = "unknown"
	ConfigEnabled  ConfigConclusion = "enabled"
	ConfigDisabled ConfigConclusion = "disabled"
)

// CurseConclusion is the curse conclusion of lane-status/v1.
type CurseConclusion string

const (
	CurseUnknown CurseConclusion = "unknown"
	CurseClear   CurseConclusion = "not_cursed"
	CurseActive  CurseConclusion = "cursed"
)

// Conclusion applies lane-status/v1 to one side's answers.
func Conclusion(answers SideAnswers) (ConfigConclusion, CurseConclusion) {
	configuration := []Truth{answers.Enabled}
	if answers.Role == RoleOnRamp {
		configuration = append(configuration, answers.FeeQuoterEnabled)
	}
	config := ConfigEnabled
	for _, answer := range configuration {
		if answer == TruthFalse {
			config = ConfigDisabled
			break
		}
		if answer == TruthUnknown {
			config = ConfigUnknown
		}
	}

	curse := CurseClear
	for _, answer := range []Truth{answers.Cursed, answers.GloballyCursed, answers.RouterCursed} {
		if answer == TruthTrue {
			curse = CurseActive
			break
		}
		if answer == TruthUnknown {
			curse = CurseUnknown
		}
	}
	return config, curse
}
