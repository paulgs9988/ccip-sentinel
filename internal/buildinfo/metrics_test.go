package buildinfo

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestRegisterExposesOneSampleWithBuildLabels(t *testing.T) {
	reg := prometheus.NewRegistry()
	if err := Register(reg); err != nil {
		t.Fatalf("Register: %v", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	if len(families) != 1 || families[0].GetName() != "sentinel_build_info" {
		t.Fatalf("families = %v, want only sentinel_build_info", families)
	}
	metrics := families[0].GetMetric()
	if len(metrics) != 1 {
		t.Fatalf("samples = %d, want 1", len(metrics))
	}
	if got := metrics[0].GetGauge().GetValue(); got != 1 {
		t.Fatalf("value = %v, want 1", got)
	}
	want := Current()
	labels := map[string]string{}
	for _, pair := range metrics[0].GetLabel() {
		labels[pair.GetName()] = pair.GetValue()
	}
	if labels["version"] != want.Version || labels["commit"] != want.Commit || len(labels) != 2 {
		t.Fatalf("labels = %v, want version=%q commit=%q", labels, want.Version, want.Commit)
	}
}

func TestRegisterTwiceFails(t *testing.T) {
	reg := prometheus.NewRegistry()
	if err := Register(reg); err != nil {
		t.Fatalf("first Register: %v", err)
	}
	if err := Register(reg); err == nil {
		t.Fatal("second Register succeeded, want an already-registered error")
	}
}
