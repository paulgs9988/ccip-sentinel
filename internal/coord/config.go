package coord

import (
	"fmt"
	rand "math/rand/v2" //nolint:depguard // The v2 seeded generator is the injected jitter source required by section 12.
	"time"
)

const (
	defaultLeaseTTL           = 30 * time.Second
	defaultStandbyInterval    = 5 * time.Second
	defaultTxStatementTimeout = 10 * time.Second
	defaultOutboxVisibility   = 60 * time.Second
	defaultDeliveryTimeout    = 20 * time.Second
	defaultOutboxMaxAttempts  = 10
)

// Config controls lease timing and the database timeout used by lease
// renewal. Zero-valued fields take the documented defaults.
type Config struct {
	LeaseTTL           time.Duration
	StandbyInterval    time.Duration
	TxStatementTimeout time.Duration
	OutboxVisibility   time.Duration
	DeliveryTimeout    time.Duration
	OutboxMaxAttempts  int
	// Rand is the caller-seeded source for standby jitter. NewRunner takes
	// ownership of it; callers must not use it after construction. NewLeases
	// does not use it.
	Rand *rand.Rand
}

// DefaultConfig returns the coordination defaults from the architecture
// specification.
func DefaultConfig() Config {
	return Config{
		LeaseTTL:           defaultLeaseTTL,
		StandbyInterval:    defaultStandbyInterval,
		TxStatementTimeout: defaultTxStatementTimeout,
		OutboxVisibility:   defaultOutboxVisibility,
		DeliveryTimeout:    defaultDeliveryTimeout,
		OutboxMaxAttempts:  defaultOutboxMaxAttempts,
	}
}

// Validate reports invalid coordination timing.
func (c Config) Validate() error {
	if c.LeaseTTL <= 0 {
		return fmt.Errorf("coord: lease TTL must be positive")
	}
	if c.StandbyInterval <= 0 {
		return fmt.Errorf("coord: standby interval must be positive")
	}
	if c.TxStatementTimeout <= 0 {
		return fmt.Errorf("coord: transaction statement timeout must be positive")
	}
	if c.OutboxVisibility <= 0 {
		return fmt.Errorf("coord: outbox visibility must be positive")
	}
	if c.DeliveryTimeout <= 0 {
		return fmt.Errorf("coord: delivery timeout must be positive")
	}
	if c.DeliveryTimeout > c.OutboxVisibility/2 {
		return fmt.Errorf("coord: delivery timeout must not exceed half the outbox visibility")
	}
	if c.OutboxMaxAttempts <= 0 {
		return fmt.Errorf("coord: outbox max attempts must be positive")
	}
	return nil
}

func configWithDefaults(c Config) (Config, error) {
	defaults := DefaultConfig()
	if c.LeaseTTL == 0 {
		c.LeaseTTL = defaults.LeaseTTL
	}
	if c.StandbyInterval == 0 {
		c.StandbyInterval = defaults.StandbyInterval
	}
	if c.TxStatementTimeout == 0 {
		c.TxStatementTimeout = defaults.TxStatementTimeout
	}
	if c.OutboxVisibility == 0 {
		c.OutboxVisibility = defaults.OutboxVisibility
	}
	if c.DeliveryTimeout == 0 {
		c.DeliveryTimeout = defaults.DeliveryTimeout
	}
	if c.OutboxMaxAttempts == 0 {
		c.OutboxMaxAttempts = defaults.OutboxMaxAttempts
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}
