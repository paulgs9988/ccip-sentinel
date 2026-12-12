package alert

import (
	"strings"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestConfigDefaultsAndValidation(t *testing.T) {
	cfg := (Config{Chains: []ChainConfig{{
		ChainID: 1, Selector: 100, FinalityMode: core.FinalityByTag,
		ExpectedFinality: 4 * time.Minute,
	}}}).WithDefaults()
	if cfg.EvaluateInterval != 30*time.Second || cfg.DelayedAfter != 15*time.Minute ||
		cfg.StalledAfter != 2*time.Hour || cfg.EvidenceLimit != 20 || cfg.ScanLimit != 10_000 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.Chains[0].FinalityStallAfter != 12*time.Minute {
		t.Fatalf("finality default = %s, want 12m", cfg.Chains[0].FinalityStallAfter)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate defaults: %v", err)
	}
	explicit := cfg
	explicit.Chains = append([]ChainConfig(nil), cfg.Chains...)
	explicit.Chains[0].FinalityStallAfter = time.Minute
	if err := explicit.Validate(); err != nil {
		t.Fatalf("explicit positive finality threshold below default floor: %v", err)
	}

	bad := cfg
	bad.DelayedAfter = 30 * time.Second
	bad.DelayedLookback = 2 * time.Hour
	bad.FailedLookback = bad.FailedAfter
	bad.Lanes = []LaneConfig{
		{Source: 1, Dest: 2, DelayedAfter: time.Minute, StalledAfter: 3 * time.Hour},
		{Source: 1, Dest: 2, DelayedAfter: time.Minute, StalledAfter: 3 * time.Hour},
	}
	err := bad.Validate()
	for _, text := range []string{"at least one minute", "failed lookback", "duplicate lane", "longer than every stalled"} {
		if err == nil || !strings.Contains(err.Error(), text) {
			t.Errorf("validation error %q does not contain %q", err, text)
		}
	}
}
