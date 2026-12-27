//go:build integration

package operator_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/paulgs9988/ccip-sentinel/test/integration/harness"
)

const operatorDeadline = 20 * time.Second

type commandResult struct {
	stdout string
	stderr string
	exit   int
}

func TestFinalityViolationIsInspectedAndRewoundWhileServiceRuns(t *testing.T) {
	h := harness.New(t)
	kept, err := h.GenerateHistory(8101)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := h.GenerateHistory(8103)
	if err != nil {
		t.Fatal(err)
	}
	mineSend(t, h, kept, "kept-send")
	agreement := h.Source.Chain.Head()
	recordedFinalized, _ := h.Source.Chain.MineBlock()
	h.Source.Chain.SetFinalized(recordedFinalized.Number)
	h.Start("indexer,api")
	waitReady(t, h)
	keptBefore := waitMessage(t, h, messageID(kept))

	replacementLog := replacement.Send.Log
	h.Source.Chain.ReorgFinalized(1, []testkit.LogSpec{{
		Address: replacementLog.Address, Topics: replacementLog.Topics,
		Data: replacementLog.Data, Tx: "replacement-send",
	}})
	waitChain(t, h, func(chain map[string]any) bool { return chain["status"] == "halted" })
	waitIncident(t, h, "open")

	inspect := runCommand(t, h, "chain", "inspect", "--config", h.ConfigPath,
		"--chain", h.Source.Name)
	wantInspect := fmt.Sprintf("chain=source\nprovider=scripted\nstate=determined\n"+
		"recorded_finalized_block=2\nagreement_block=1\nagreement_hash=%s\n"+
		"mismatch_block=2\nmismatch_stored_hash=%s\nEvidence supports --rewind-to 1.\n",
		agreement.Hash.Hex(), recordedFinalized.Hash.Hex())
	if inspect.exit != 0 || inspect.stderr != "" || inspect.stdout != wantInspect {
		t.Fatalf("chain inspect result = exit %d stdout %q stderr %q", inspect.exit, inspect.stdout, inspect.stderr)
	}

	resume := runCommand(t, h, "chain", "resume", "--config", h.ConfigPath,
		"--chain", h.Source.Name, "--rewind-to", "1")
	wantResume := "chain=source stream=live rewound_to=1 cursor_next_block=2 resumed\n"
	if resume.exit != 0 || resume.stderr != "" || resume.stdout != wantResume {
		t.Fatalf("chain resume result = exit %d stdout %q stderr %q", resume.exit, resume.stdout, resume.stderr)
	}

	waitChain(t, h, func(chain map[string]any) bool {
		head, _ := chain["head"].(map[string]any)
		return chain["status"] != "halted" && number(head["number"]) == h.Source.Chain.Head().Number
	})
	waitIncident(t, h, "resolved")
	waitMessage(t, h, messageID(replacement))
	keptAfter := waitMessage(t, h, messageID(kept))
	if !reflect.DeepEqual(withoutObservationTimes(keptAfter), withoutObservationTimes(keptBefore)) {
		before, _ := json.Marshal(keptBefore)
		after, _ := json.Marshal(keptAfter)
		t.Fatalf("message at the rewind block changed\nbefore: %s\nafter:  %s", before, after)
	}
	stop(t, h)
}

func TestResumeActiveChainIsRefusedWithoutDisturbingService(t *testing.T) {
	h := harness.New(t)
	first, err := h.GenerateHistory(8201)
	if err != nil {
		t.Fatal(err)
	}
	mineSend(t, h, first, "first-send")
	h.Start("indexer,api")
	waitReady(t, h)
	waitMessage(t, h, messageID(first))

	result := runCommand(t, h, "chain", "resume", "--config", h.ConfigPath,
		"--chain", h.Source.Name)
	if result.exit != 1 || result.stdout != "" ||
		!strings.Contains(result.stderr, "live stream resume refused") ||
		!strings.Contains(result.stderr, "nothing was changed") {
		t.Fatalf("refused resume = exit %d stdout %q stderr %q", result.exit, result.stdout, result.stderr)
	}

	second, err := h.GenerateHistory(8202)
	if err != nil {
		t.Fatal(err)
	}
	mineSend(t, h, second, "second-send")
	waitMessage(t, h, messageID(second))
	waitChain(t, h, func(chain map[string]any) bool {
		head, _ := chain["head"].(map[string]any)
		return chain["status"] != "halted" && number(head["number"]) == h.Source.Chain.Head().Number
	})
	stop(t, h)
}

func runCommand(t *testing.T, h *harness.Harness, arguments ...string) commandResult {
	t.Helper()
	binaryPath := os.Getenv("SENTINEL_BIN")
	if binaryPath == "" {
		t.Fatal("SENTINEL_BIN is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, binaryPath, arguments...) // #nosec G204 G702 -- the test runner supplies SENTINEL_BIN.
	command.Env = append(os.Environ(),
		"SENTINEL_DATABASE_URL="+h.DatabaseURL,
		"SENTINEL_ALERT_URL=https://alerts.invalid/operator-test",
		"SENTINEL_ALERT_SECRET=operator-test-secret",
	)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	err := command.Run()
	result := commandResult{stdout: stdout.String(), stderr: stderr.String()}
	if err == nil {
		return result
	}
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		result.exit = exitError.ExitCode()
		return result
	}
	t.Fatalf("run sentinel command: %v", err)
	return commandResult{}
}

func waitReady(t *testing.T, h *harness.Harness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operatorDeadline)
	defer cancel()
	if err := h.WaitReady(ctx); err != nil {
		t.Fatalf("wait for service readiness: %v\nlogs:\n%s", err, h.Logs())
	}
}

func waitChain(t *testing.T, h *harness.Harness, accept func(map[string]any) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operatorDeadline)
	defer cancel()
	path := "/api/v1/chains/" + h.Source.Selector.String()
	err := h.Poll(ctx, path, func(status int, body []byte) bool {
		if status != 200 {
			return false
		}
		var candidate map[string]any
		if json.Unmarshal(body, &candidate) != nil || !accept(candidate) {
			return false
		}
		return true
	})
	if err != nil {
		t.Fatalf("wait for source chain: %v\nlogs:\n%s", err, h.Logs())
	}
}

func waitIncident(t *testing.T, h *harness.Harness, status string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operatorDeadline)
	defer cancel()
	path := "/api/v1/incidents?kind=reorg_beyond_finality&status=" + status
	err := h.Poll(ctx, path, func(responseStatus int, body []byte) bool {
		if responseStatus != 200 {
			return false
		}
		var page struct {
			Items []map[string]any `json:"items"`
		}
		if json.Unmarshal(body, &page) != nil || len(page.Items) == 0 {
			return false
		}
		return page.Items[0]["status"] == status
	})
	if err != nil {
		t.Fatalf("wait for %s finality incident: %v\nlogs:\n%s", status, err, h.Logs())
	}
}

func waitMessage(t *testing.T, h *harness.Harness, id core.Hash) map[string]any {
	t.Helper()
	var result map[string]any
	ctx, cancel := context.WithTimeout(context.Background(), operatorDeadline)
	defer cancel()
	err := h.Poll(ctx, "/api/v1/messages/"+id.Hex(), func(status int, body []byte) bool {
		if status != 200 {
			return false
		}
		var candidate map[string]any
		if json.Unmarshal(body, &candidate) != nil || candidate["state"] != "source_finalized" {
			return false
		}
		result = candidate
		return true
	})
	if err != nil {
		t.Fatalf("wait for finalized source message %s: %v\nlogs:\n%s", id, err, h.Logs())
	}
	return result
}

func stop(t *testing.T, h *harness.Harness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operatorDeadline)
	defer cancel()
	if err := h.Stop(ctx, harness.TermSignal); err != nil {
		t.Fatalf("stop service: %v\nlogs:\n%s", err, h.Logs())
	}
}

func messageID(history synth.History) core.Hash {
	send, ok := history.Send.Event.(ccip.Send)
	if !ok {
		panic(fmt.Sprintf("synthetic send has type %T", history.Send.Event))
	}
	return send.MessageID
}

func mineSend(t *testing.T, h *harness.Harness, history synth.History, transaction string) {
	t.Helper()
	log := history.Send.Log
	header, _ := h.Source.Chain.MineBlock(testkit.LogSpec{
		Address: log.Address, Topics: log.Topics, Data: log.Data, Tx: transaction,
	})
	h.Source.Chain.SetFinalized(header.Number)
}

func number(value any) uint64 {
	valueAsFloat, _ := value.(float64)
	return uint64(valueAsFloat) // #nosec G115 -- JSON block numbers in this test are small exact integers.
}

func withoutObservationTimes(value map[string]any) map[string]any {
	body, _ := json.Marshal(value)
	var cloned map[string]any
	_ = json.Unmarshal(body, &cloned)
	var remove func(any)
	remove = func(current any) {
		switch typed := current.(type) {
		case map[string]any:
			delete(typed, "seenAt")
			for _, child := range typed {
				remove(child)
			}
		case []any:
			for _, child := range typed {
				remove(child)
			}
		}
	}
	remove(cloned)
	return cloned
}
