//go:build e2e

package sim_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	localsim "github.com/paulgs9988/ccip-sentinel/internal/sim"
)

func TestTrafficGeneratorMatchesFourTickPlan(t *testing.T) {
	a := startNode(t, 31337, 101)
	b := startNode(t, 31338, 202)
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	requireNoError(t, err)
	// #nosec G204 -- all arguments are local URLs selected by this test and fixed literals.
	command := exec.CommandContext(t.Context(), "go", "run", "./cmd/simulator",
		"-node-a", a.url, "-node-b", b.url,
		"-chain-id-a", "31337", "-chain-id-b", "31338",
		"-seed", "77", "-ticks", "4", "-tick", "1ms",
		"-failure-rate", "0", "-unexecuted-rate", "0", "-reorg-rate", "0", "-curse-rate", "0")
	command.Dir = root
	command.Env = withoutGOROOT(os.Environ())
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("traffic generator: %v\n%s", err, output)
	}
	assertTrafficCounts(t, a.client, localsim.DeterministicDeployment(localsim.LocalASelector, localsim.LocalBSelector))
	assertTrafficCounts(t, b.client, localsim.DeterministicDeployment(localsim.LocalBSelector, localsim.LocalASelector))
}

func withoutGOROOT(environment []string) []string {
	result := make([]string, 0, len(environment))
	for _, value := range environment {
		if strings.HasPrefix(value, "GOROOT=") {
			continue
		}
		result = append(result, value)
	}
	return result
}

func assertTrafficCounts(t *testing.T, client *localsim.Client, deployment localsim.Deployment) {
	t.Helper()
	head, err := client.Block(t.Context(), "latest")
	requireNoError(t, err)
	logs, err := client.Logs(t.Context(), 0, head.Number, []core.Address{deployment.OnRamp20, deployment.OnRamp16, deployment.OffRamp20, deployment.OffRamp16})
	requireNoError(t, err)
	counts := map[string]int{}
	for _, log := range logs {
		event, err := ccip.Decode(log)
		requireNoError(t, err)
		switch value := event.(type) {
		case ccip.Send:
			counts["send-"+string(value.Version)]++
		case ccip.Execution:
			if value.State != 2 {
				t.Fatalf("traffic execution state = %d", value.State)
			}
			counts["execution-"+string(value.Version)]++
		case ccip.CommitReport:
			counts["commit"] += len(value.Roots)
		}
	}
	for _, key := range []string{"send-2.0", "send-1.6", "execution-2.0", "execution-1.6", "commit"} {
		if counts[key] != 1 {
			t.Errorf("%s count = %d, want 1 (all %v)", key, counts[key], counts)
		}
	}
}
