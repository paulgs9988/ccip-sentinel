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
	"golang.org/x/crypto/sha3"
)

func TestTrafficGeneratorExercisesFullPlanAndAttaches(t *testing.T) {
	a := startNode(t, 31337, 101)
	b := startNode(t, 31338, 202)
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	requireNoError(t, err)
	// #nosec G204 -- all arguments are local URLs selected by this test and fixed literals.
	command := exec.CommandContext(t.Context(), "go", "run", "./cmd/simulator",
		"-node-a", a.url, "-node-b", b.url,
		"-chain-id-a", "31337", "-chain-id-b", "31338",
		"-seed", "77", "-ticks", "60", "-tick", "1ms", "-curse-min-duration", "2ms",
		"-failure-rate", "1", "-unexecuted-rate", "1", "-reorg-rate", "1", "-curse-rate", "0.1")
	command.Dir = root
	command.Env = withoutGOROOT(os.Environ())
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("traffic generator: %v\n%s", err, output)
	}
	for _, marker := range []string{"failure_retry", "leave_unexecuted", "source_reorg", "curse_and_lift", `kind=retry`, `kind=lift`} {
		if !strings.Contains(string(output), marker) {
			t.Fatalf("traffic output has no %q action:\n%s", marker, output)
		}
	}
	counts := trafficCounts{}
	counts.add(assertTrafficCoverage(t, a.client, localsim.DeterministicDeployment(localsim.LocalASelector, localsim.LocalBSelector)))
	counts.add(assertTrafficCoverage(t, b.client, localsim.DeterministicDeployment(localsim.LocalBSelector, localsim.LocalASelector)))
	for _, family := range []core.MessageVersion{core.Version20, core.Version16} {
		if counts.executions[family][2] == 0 || counts.executions[family][3] == 0 {
			t.Errorf("execution coverage for %s = %v", family, counts.executions[family])
		}
	}
	if counts.curses == 0 || counts.lifts == 0 {
		t.Errorf("curse/lift events = %d/%d", counts.curses, counts.lifts)
	}
	if counts.sends <= counts.successes {
		t.Errorf("sends = %d, successful executions = %d; no message was left unexecuted", counts.sends, counts.successes)
	}

	// A second process must attach to the exact deployment instead of trying
	// to deploy again on nodes whose account nonce is no longer zero.
	// #nosec G204 -- all arguments are local URLs selected by this test and fixed literals.
	attach := exec.CommandContext(t.Context(), "go", "run", "./cmd/simulator",
		"-node-a", a.url, "-node-b", b.url,
		"-chain-id-a", "31337", "-chain-id-b", "31338",
		"-seed", "78", "-ticks", "1", "-tick", "1ms",
		"-failure-rate", "0", "-unexecuted-rate", "0", "-reorg-rate", "0", "-curse-rate", "0")
	attach.Dir = root
	attach.Env = withoutGOROOT(os.Environ())
	if attachedOutput, err := attach.CombinedOutput(); err != nil {
		t.Fatalf("traffic generator attach: %v\n%s", err, attachedOutput)
	}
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

type trafficCounts struct {
	sends, successes int
	curses, lifts    int
	executions       map[core.MessageVersion]map[uint8]int
}

func (c *trafficCounts) add(other trafficCounts) {
	if c.executions == nil {
		c.executions = map[core.MessageVersion]map[uint8]int{core.Version20: {}, core.Version16: {}}
	}
	c.sends += other.sends
	c.successes += other.successes
	c.curses += other.curses
	c.lifts += other.lifts
	for family, states := range other.executions {
		for state, count := range states {
			c.executions[family][state] += count
		}
	}
}

func assertTrafficCoverage(t *testing.T, client *localsim.Client, deployment localsim.Deployment) trafficCounts {
	t.Helper()
	head, err := client.Block(t.Context(), "latest")
	requireNoError(t, err)
	logs, err := client.Logs(t.Context(), 0, head.Number, []core.Address{deployment.OnRamp20, deployment.OnRamp16, deployment.OffRamp20, deployment.OffRamp16, deployment.RampRMN})
	requireNoError(t, err)
	counts := trafficCounts{executions: map[core.MessageVersion]map[uint8]int{core.Version20: {}, core.Version16: {}}}
	cursedTopic := topicHash("Cursed(bytes16[])")
	uncursedTopic := topicHash("Uncursed(bytes16[])")
	for _, log := range logs {
		if log.Address == deployment.RampRMN {
			if len(log.Topics) > 0 && log.Topics[0] == cursedTopic {
				counts.curses++
			}
			if len(log.Topics) > 0 && log.Topics[0] == uncursedTopic {
				counts.lifts++
			}
			continue
		}
		event, err := ccip.Decode(log)
		requireNoError(t, err)
		switch value := event.(type) {
		case ccip.Send:
			counts.sends++
		case ccip.Execution:
			counts.executions[value.Version][value.State]++
			if value.State == 2 {
				counts.successes++
			}
		}
	}
	for _, family := range []core.MessageVersion{core.Version20, core.Version16} {
		if counts.executions[family][2] == 0 || counts.executions[family][3] == 0 {
			t.Errorf("chain %d %s execution states = %v, want success, failure, and retry", deployment.ChainSelector, family, counts.executions[family])
		}
	}
	return counts
}

func topicHash(signature string) core.Hash {
	h := sha3.NewLegacyKeccak256()
	_, _ = h.Write([]byte(signature))
	var result core.Hash
	h.Sum(result[:0])
	return result
}
