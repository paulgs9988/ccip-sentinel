package sim_test

import (
	"path/filepath"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/sim"
)

func TestSimulatedConfiguration(t *testing.T) {
	t.Parallel()
	path := filepath.Join("..", "..", "config", "simulated.yaml")
	loaded, err := config.Load(path, func(name string) (string, bool) {
		if name == "SENTINEL_DATABASE_URL" {
			return "postgres://sentinel.invalid/sentinel", true
		}
		return "", false
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Chains) != 2 {
		t.Fatalf("chains = %d, want 2", len(loaded.Chains))
	}
	want := mustAddress(t, sim.RouterAddress)
	for _, chain := range loaded.Chains {
		if chain.Router != want {
			t.Errorf("%s Router = %s, want %s", chain.Name, chain.Router, want)
		}
		if chain.NetworkType != config.NetworkLocal || chain.DataSource != core.DataSimulated {
			t.Errorf("%s classification = %s/%s", chain.Name, chain.NetworkType, chain.DataSource)
		}
	}
}

func mustAddress(t *testing.T, value string) core.Address {
	t.Helper()
	address, err := core.ParseAddress(value)
	if err != nil {
		t.Fatal(err)
	}
	return address
}
