package coord

import (
	"testing"
	"time"
)

func TestDefaultConfigIncludesOutboxDeliverySettings(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.OutboxVisibility != 60*time.Second {
		t.Errorf("OutboxVisibility = %v, want 60s", cfg.OutboxVisibility)
	}
	if cfg.DeliveryTimeout != 20*time.Second {
		t.Errorf("DeliveryTimeout = %v, want 20s", cfg.DeliveryTimeout)
	}
	if cfg.OutboxMaxAttempts != 10 {
		t.Errorf("OutboxMaxAttempts = %d, want 10", cfg.OutboxMaxAttempts)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config: %v", err)
	}
}

func TestConfigRejectsDeliveryTimeoutOverHalfVisibility(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DeliveryTimeout = cfg.OutboxVisibility/2 + time.Nanosecond
	if err := cfg.Validate(); err == nil {
		t.Fatal("Validate accepted delivery timeout over half visibility")
	}
}
