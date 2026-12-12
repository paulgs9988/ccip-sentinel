//go:build e2e

package sim_test

import (
	"bytes"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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
		"-seed", "77", "-ticks", "24", "-tick", "1ms", "-curse-min-duration", "4ms",
		"-failure-rate", "1", "-unexecuted-rate", "1", "-reorg-rate", "1", "-curse-rate", "0.1")
	command.Dir = root
	command.Env = withoutGOROOT(os.Environ())
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("traffic generator: %v\n%s", err, output)
	}
	outputText := string(output)
	for _, marker := range []string{"failure_retry", "leave_unexecuted", "source_reorg", "curse_and_lift", `kind=retry`, `kind=lift`} {
		if !strings.Contains(outputText, marker) {
			t.Fatalf("traffic output has no %q action:\n%s", marker, output)
		}
	}

	deploymentA := localsim.DeterministicDeployment(localsim.LocalASelector, localsim.LocalBSelector)
	deploymentB := localsim.DeterministicDeployment(localsim.LocalBSelector, localsim.LocalASelector)
	nodes := map[core.ChainSelector]*localsim.Client{localsim.LocalASelector: a.client, localsim.LocalBSelector: b.client}
	deployments := map[core.ChainSelector]localsim.Deployment{localsim.LocalASelector: deploymentA, localsim.LocalBSelector: deploymentB}
	counts := trafficCounts{}
	counts.add(assertTrafficCoverage(t, a.client, deploymentA))
	counts.add(assertTrafficCoverage(t, b.client, deploymentB))
	for _, family := range []core.MessageVersion{core.Version20, core.Version16} {
		if counts.executions[family][2] == 0 || counts.executions[family][3] == 0 {
			t.Errorf("execution coverage for %s = %v", family, counts.executions[family])
		}
	}
	if counts.curses == 0 || counts.lifts == 0 {
		t.Errorf("curse/lift events = %d/%d", counts.curses, counts.lifts)
	}

	executions := records(outputText, "simulator execution")
	assertExecutionEvidence(t, executions, nodes, deployments, counts)
	assertAbandonEvidence(t, records(outputText, "simulator abandon"), nodes, deployments)
	assertReorganizationEvidence(t, records(outputText, "simulator reorganization"), nodes, deployments)
	assertLaneCurseEvidence(t, outputText, executions)

	// A second process must attach only to the exact deployment instead of
	// trying to deploy again on nodes whose account nonce is no longer zero.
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

func assertExecutionEvidence(t *testing.T, records []logRecord, nodes map[core.ChainSelector]*localsim.Client, deployments map[core.ChainSelector]localsim.Deployment, counts trafficCounts) {
	t.Helper()
	if len(records) == 0 {
		t.Fatal("traffic produced no execution evidence")
	}
	if len(records) != counts.executionTotal() {
		t.Fatalf("execution evidence records = %d, chain execution events = %d", len(records), counts.executionTotal())
	}
	for _, record := range records {
		source := record.selector(t, "source")
		destination := record.selector(t, "destination")
		sendBlock := record.uint64(t, "sendBlock")
		finalBlock := record.uint64(t, "finalBlock")
		if finalBlock < sendBlock {
			t.Errorf("message %s executed with source final block %d below send block %d", record["messageID"], finalBlock, sendBlock)
		}
		finalRef, err := nodes[source].Block(t.Context(), quantity(finalBlock))
		requireNoError(t, err)
		if finalRef.Hash.Hex() != record["finalHash"] {
			t.Errorf("message %s final block hash = %s, logged %s", record["messageID"], finalRef.Hash, record["finalHash"])
		}
		executionBlock := record.uint64(t, "executionBlock")
		deployment := deployments[destination]
		logs, err := nodes[destination].Logs(t.Context(), executionBlock, executionBlock, []core.Address{deployment.OffRamp20, deployment.OffRamp16})
		requireNoError(t, err)
		found := false
		for _, log := range logs {
			event, decodeErr := ccip.Decode(log)
			execution, ok := event.(ccip.Execution)
			if decodeErr == nil && ok && execution.MessageID.Hex() == record["messageID"] && uint64(execution.State) == record.uint64(t, "state") && string(execution.Version) == record["version"] {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("message %s has no matching execution event in destination block %d", record["messageID"], executionBlock)
		}
	}
}

func assertAbandonEvidence(t *testing.T, records []logRecord, nodes map[core.ChainSelector]*localsim.Client, deployments map[core.ChainSelector]localsim.Deployment) {
	t.Helper()
	if len(records) == 0 {
		t.Fatal("traffic produced no abandoned-message evidence")
	}
	executed := executionIDs(t, nodes, deployments)
	for _, record := range records {
		source := record.selector(t, "source")
		block := record.uint64(t, "sendBlock")
		logs, err := nodes[source].Logs(t.Context(), block, block, []core.Address{deployments[source].OnRamp20})
		requireNoError(t, err)
		assertPayloadSend(t, logs, record, "sim-abandon-")
		if executed[record["messageID"]] {
			t.Errorf("abandoned message %s has a destination execution", record["messageID"])
		}
	}
}

func assertReorganizationEvidence(t *testing.T, records []logRecord, nodes map[core.ChainSelector]*localsim.Client, deployments map[core.ChainSelector]localsim.Deployment) {
	t.Helper()
	if len(records) == 0 {
		t.Fatal("traffic produced no reorganization evidence")
	}
	for _, record := range records {
		source := record.selector(t, "source")
		client := nodes[source]
		removed := strings.Split(record["removedBlockHashes"], ",")
		replacements := strings.Split(record["replacementBlockHashes"], ",")
		if len(removed) != 2 || len(replacements) != 2 {
			t.Fatalf("reorganization hashes = removed %v replacements %v", removed, replacements)
		}
		for _, encoded := range removed {
			hash, err := core.ParseHash(encoded)
			requireNoError(t, err)
			exists, err := client.HasBlockHash(t.Context(), hash)
			requireNoError(t, err)
			if exists {
				t.Errorf("removed block %s still exists", hash)
			}
		}
		blockNumber := record.uint64(t, "blockNumber")
		for i, encoded := range replacements {
			block, err := client.Block(t.Context(), quantity(blockNumber-1+uint64(i)))
			requireNoError(t, err)
			if block.Hash.Hex() != encoded {
				t.Errorf("replacement block %d hash = %s, want %s", block.Number, block.Hash, encoded)
			}
		}
		logs, err := client.Logs(t.Context(), blockNumber, blockNumber, []core.Address{deployments[source].OnRamp20})
		requireNoError(t, err)
		assertPayloadSend(t, logs, record, "sim-reorg-")
	}
}

func assertPayloadSend(t *testing.T, logs []core.Log, record logRecord, prefix string) {
	t.Helper()
	for _, log := range logs {
		event, err := ccip.Decode(log)
		send, ok := event.(ccip.Send)
		if err != nil || !ok || send.MessageID.Hex() != record["messageID"] || log.TxHash.Hex() != record["transactionHash"] {
			continue
		}
		encoded, err := dynamicEventBytes(log.Data, 2)
		requireNoError(t, err)
		message, err := ccip.DecodePackedMessage(encoded)
		requireNoError(t, err)
		if string(message.Data) != record["payload"] || !strings.HasPrefix(string(message.Data), prefix) {
			t.Errorf("message %s payload = %q, want logged %q with prefix %q", send.MessageID, message.Data, record["payload"], prefix)
		}
		return
	}
	t.Errorf("no matching payload send for message %s transaction %s", record["messageID"], record["transactionHash"])
}

func assertLaneCurseEvidence(t *testing.T, output string, executions []logRecord) {
	t.Helper()
	curses := records(output, "simulator curse")
	lifts := recordsWhere(output, "simulator delayed action", "kind", "lift")
	if len(curses) == 0 || len(curses) != len(lifts) {
		t.Fatalf("curse records = %d, lift records = %d", len(curses), len(lifts))
	}
	resumed := records(output, "simulator held action resumed")
	held := heldRecords(output)
	if len(held) == 0 || len(resumed) != len(held) {
		t.Fatalf("held actions = %d, resumed actions = %d", len(held), len(resumed))
	}
	heldByLane := map[string][]logRecord{}
	resumedByLane := map[string][]logRecord{}
	for _, record := range held {
		heldByLane[record["lane"]] = append(heldByLane[record["lane"]], record)
	}
	for _, record := range resumed {
		resumedByLane[record["lane"]] = append(resumedByLane[record["lane"]], record)
	}
	for lane, queued := range heldByLane {
		finished := resumedByLane[lane]
		if len(queued) != len(finished) {
			t.Fatalf("lane %s held actions = %d, resumed actions = %d", lane, len(queued), len(finished))
		}
		for i := range queued {
			if queued[i]["kind"] != finished[i]["kind"] || queued[i]["originalTick"] != finished[i]["originalTick"] {
				t.Fatalf("lane %s held action %d = %v, resumed out of FIFO order as %v", lane, i, queued[i], finished[i])
			}
		}
	}
	liftsByLane := map[string][]logRecord{}
	for _, lift := range lifts {
		liftsByLane[lift["lane"]] = append(liftsByLane[lift["lane"]], lift)
	}
	continuedReverse := false
	for _, curse := range curses {
		lane := curse["lane"]
		if len(liftsByLane[lane]) == 0 {
			t.Fatalf("lane %s curse has no lift", lane)
		}
		lift := liftsByLane[lane][0]
		liftsByLane[lane] = liftsByLane[lane][1:]
		curseBlock := curse.uint64(t, "blockNumber")
		liftBlock := lift.uint64(t, "blockNumber")
		for _, execution := range executions {
			block := execution.uint64(t, "executionBlock")
			if execution["destination"] == curse["source"] && block > curseBlock && block < liftBlock {
				continuedReverse = true
			}
		}
	}
	if !continuedReverse {
		t.Error("no reverse-lane execution continued while the other lane was cursed")
	}
	abandons := records(output, "simulator abandon")
	reorganizations := records(output, "simulator reorganization")
	usedExecutions := map[int]bool{}
	usedAbandons := map[int]bool{}
	usedReorganizations := map[int]bool{}
	for _, resumedAction := range resumed {
		liftBlock, ok := matchingLiftBlock(t, lifts, resumedAction)
		if !ok {
			t.Errorf("resumed action %v has no same-tick lane lift", resumedAction)
			continue
		}
		if !hasResumedEvidence(t, resumedAction, liftBlock, executions, abandons, reorganizations, usedExecutions, usedAbandons, usedReorganizations) {
			t.Errorf("resumed action %v has no on-chain action after lift block %d", resumedAction, liftBlock)
		}
	}
}

func matchingLiftBlock(t *testing.T, lifts []logRecord, resumed logRecord) (uint64, bool) {
	t.Helper()
	for _, lift := range lifts {
		if lift["lane"] == resumed["lane"] && lift["tick"] == resumed["tick"] {
			return lift.uint64(t, "blockNumber"), true
		}
	}
	return 0, false
}

func hasResumedEvidence(t *testing.T, resumed logRecord, liftBlock uint64, executions, abandons, reorganizations []logRecord, usedExecutions, usedAbandons, usedReorganizations map[int]bool) bool {
	t.Helper()
	source := strconv.FormatUint(uint64(localsim.LocalASelector), 10)
	if resumed["lane"] == "1" {
		source = strconv.FormatUint(uint64(localsim.LocalBSelector), 10)
	}
	for i, execution := range executions {
		if usedExecutions[i] {
			continue
		}
		if execution["source"] != source || execution["tick"] != resumed["tick"] {
			continue
		}
		switch resumed["kind"] {
		case "retry":
			if execution["messageID"] == resumed["messageID"] && execution["state"] == "2" && execution.uint64(t, "executionBlock") > liftBlock {
				usedExecutions[i] = true
				return true
			}
		case "send_20_a_to_b", "send_20_b_to_a":
			if execution["version"] == string(core.Version20) && execution["state"] == "2" && execution.uint64(t, "sendBlock") > liftBlock {
				usedExecutions[i] = true
				return true
			}
		case "send_16_a_to_b", "send_16_b_to_a":
			if execution["version"] == string(core.Version16) && execution["state"] == "2" && execution.uint64(t, "sendBlock") > liftBlock {
				usedExecutions[i] = true
				return true
			}
		case "failure_retry":
			if execution["state"] == "3" && execution.uint64(t, "sendBlock") > liftBlock {
				usedExecutions[i] = true
				return true
			}
		}
	}
	for i, abandon := range abandons {
		if usedAbandons[i] {
			continue
		}
		if resumed["kind"] == "leave_unexecuted" && abandon["source"] == source && abandon["tick"] == resumed["tick"] && abandon.uint64(t, "sendBlock") > liftBlock {
			usedAbandons[i] = true
			return true
		}
	}
	for i, reorganization := range reorganizations {
		if usedReorganizations[i] {
			continue
		}
		if resumed["kind"] == "source_reorg" && reorganization["source"] == source && reorganization["tick"] == resumed["tick"] && reorganization.uint64(t, "blockNumber") > liftBlock {
			usedReorganizations[i] = true
			return true
		}
	}
	return false
}

func heldRecords(output string) []logRecord {
	var result []logRecord
	for _, line := range strings.Split(output, "\n") {
		var marker, kind string
		switch {
		case strings.Contains(line, "simulator action held by lane curse"):
			marker = "simulator action held by lane curse"
		case strings.Contains(line, "simulator retry held by lane curse"):
			marker, kind = "simulator retry held by lane curse", "retry"
		default:
			continue
		}
		record := parseRecord(line, marker)
		if kind != "" {
			record["kind"] = kind
		}
		record["originalTick"] = record["tick"]
		result = append(result, record)
	}
	return result
}

func executionIDs(t *testing.T, nodes map[core.ChainSelector]*localsim.Client, deployments map[core.ChainSelector]localsim.Deployment) map[string]bool {
	t.Helper()
	result := map[string]bool{}
	for selector, client := range nodes {
		head, err := client.Block(t.Context(), "latest")
		requireNoError(t, err)
		deployment := deployments[selector]
		logs, err := client.Logs(t.Context(), 0, head.Number, []core.Address{deployment.OffRamp20, deployment.OffRamp16})
		requireNoError(t, err)
		for _, log := range logs {
			event, decodeErr := ccip.Decode(log)
			if execution, ok := event.(ccip.Execution); decodeErr == nil && ok {
				result[execution.MessageID.Hex()] = true
			}
		}
	}
	return result
}

func dynamicEventBytes(data []byte, word int) ([]byte, error) {
	position := word * 32
	if position+32 > len(data) {
		return nil, strconv.ErrSyntax
	}
	offset := new(big.Int).SetBytes(data[position : position+32])
	// #nosec G115 -- a slice length is non-negative and fits uint64.
	if !offset.IsUint64() || offset.Uint64() > uint64(len(data)-32) {
		return nil, strconv.ErrRange
	}
	// #nosec G115 -- the comparison above bounds the offset by the slice length.
	start := int(offset.Uint64())
	length := new(big.Int).SetBytes(data[start : start+32])
	// #nosec G115 -- a slice length is non-negative and fits uint64.
	if !length.IsUint64() || length.Uint64() > uint64(len(data)-start-32) {
		return nil, strconv.ErrRange
	}
	// #nosec G115 -- the comparison above bounds the length by the slice length.
	return bytes.Clone(data[start+32 : start+32+int(length.Uint64())]), nil
}

type logRecord map[string]string

func records(output, marker string) []logRecord {
	var result []logRecord
	for _, line := range strings.Split(output, "\n") {
		if strings.Contains(line, marker) {
			result = append(result, parseRecord(line, marker))
		}
	}
	return result
}

func recordsWhere(output, marker, key, value string) []logRecord {
	var result []logRecord
	for _, record := range records(output, marker) {
		if record[key] == value {
			result = append(result, record)
		}
	}
	return result
}

func parseRecord(line, marker string) logRecord {
	record := logRecord{}
	remainder := line[strings.Index(line, marker)+len(marker):]
	for _, field := range strings.Fields(remainder) {
		key, value, ok := strings.Cut(field, "=")
		if ok {
			record[key] = strings.Trim(value, `"`)
		}
	}
	return record
}

func (r logRecord) uint64(t *testing.T, key string) uint64 {
	t.Helper()
	value, err := strconv.ParseUint(r[key], 10, 64)
	if err != nil {
		t.Fatalf("parse %s=%q in %v: %v", key, r[key], r, err)
	}
	return value
}

func (r logRecord) selector(t *testing.T, key string) core.ChainSelector {
	t.Helper()
	return core.ChainSelector(r.uint64(t, key))
}

func quantity(value uint64) string { return "0x" + strconv.FormatUint(value, 16) }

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

func (c trafficCounts) executionTotal() int {
	total := 0
	for _, states := range c.executions {
		for _, count := range states {
			total += count
		}
	}
	return total
}

func assertTrafficCoverage(t *testing.T, client *localsim.Client, deployment localsim.Deployment) trafficCounts {
	t.Helper()
	head, err := client.Block(t.Context(), "latest")
	requireNoError(t, err)
	logs, err := client.Logs(t.Context(), 0, head.Number, []core.Address{deployment.OnRamp20, deployment.OnRamp16, deployment.OffRamp20, deployment.OffRamp16, deployment.RouterRMN})
	requireNoError(t, err)
	counts := trafficCounts{executions: map[core.MessageVersion]map[uint8]int{core.Version20: {}, core.Version16: {}}}
	cursedTopic := topicHash("Cursed(bytes16[])")
	uncursedTopic := topicHash("Uncursed(bytes16[])")
	for _, log := range logs {
		if log.Address == deployment.RouterRMN {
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
