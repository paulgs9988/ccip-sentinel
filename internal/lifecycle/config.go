// Package lifecycle projects decoded CCIP logs into event rows and message
// summaries.
package lifecycle

import (
	"fmt"
	"math"
	"time"
)

const (
	defaultMaxObservationGap = 30 * time.Second
	defaultAdvanceBatch      = 5_000
	defaultMaxRootSpan       = 4_096
	defaultEnrichAttempts    = 5
	defaultEnrichRetryBase   = 15 * time.Second
)

// Config controls bounded lifecycle projection work. Zero-valued fields take
// the documented defaults.
type Config struct {
	MaxObservationGap time.Duration
	AdvanceBatch      int
	MaxRootSpan       uint64
	EnrichAttempts    int
	EnrichRetryBase   time.Duration
}

// DefaultConfig returns the lifecycle defaults from the architecture
// specification.
func DefaultConfig() Config {
	return Config{
		MaxObservationGap: defaultMaxObservationGap,
		AdvanceBatch:      defaultAdvanceBatch,
		MaxRootSpan:       defaultMaxRootSpan,
		EnrichAttempts:    defaultEnrichAttempts,
		EnrichRetryBase:   defaultEnrichRetryBase,
	}
}

// Validate reports invalid lifecycle bounds.
func (c Config) Validate() error {
	if c.MaxObservationGap <= 0 {
		return fmt.Errorf("lifecycle: maximum observation gap must be positive")
	}
	if c.AdvanceBatch <= 0 {
		return fmt.Errorf("lifecycle: advance batch must be positive")
	}
	if c.MaxRootSpan == 0 {
		return fmt.Errorf("lifecycle: maximum root span must be positive")
	}
	if c.MaxRootSpan > math.MaxInt64 {
		return fmt.Errorf("lifecycle: maximum root span exceeds the stored sequence range")
	}
	if c.EnrichAttempts <= 0 {
		return fmt.Errorf("lifecycle: enrichment attempts must be positive")
	}
	if c.EnrichRetryBase <= 0 {
		return fmt.Errorf("lifecycle: enrichment retry base must be positive")
	}
	return nil
}

func configWithDefaults(c Config) (Config, error) {
	defaults := DefaultConfig()
	if c.MaxObservationGap == 0 {
		c.MaxObservationGap = defaults.MaxObservationGap
	}
	if c.AdvanceBatch == 0 {
		c.AdvanceBatch = defaults.AdvanceBatch
	}
	if c.MaxRootSpan == 0 {
		c.MaxRootSpan = defaults.MaxRootSpan
	}
	if c.EnrichAttempts == 0 {
		c.EnrichAttempts = defaults.EnrichAttempts
	}
	if c.EnrichRetryBase == 0 {
		c.EnrichRetryBase = defaults.EnrichRetryBase
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}
