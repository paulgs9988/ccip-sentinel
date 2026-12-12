//go:build integration

package boot_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/test/integration/harness"
)

const bootDeadline = 20 * time.Second

type processAPI interface {
	Poll(context.Context, string, func(int, []byte) bool) error
	Logs() string
	URL(string) string
}

func TestMessageLifecycleIsServed(t *testing.T) {
	h := harness.New(t)
	history, err := h.MineHistory(101, true)
	if err != nil {
		t.Fatalf("create synthetic history: %v", err)
	}
	h.Start("indexer,alerts,api")
	waitReady(t, h)
	detail := waitForState(t, h, messageID(history), "executed", "send", "verification", "execution")
	assertTimelineCounts(t, detail, map[string]int{"send": 1, "verification": 1, "execution": 1})
	stopHarness(t, h)
}

func TestKilledProcessContinuesWithoutDuplicate(t *testing.T) {
	h := harness.New(t)
	history, err := h.MineHistory(202, false)
	if err != nil {
		t.Fatalf("create synthetic history: %v", err)
	}
	h.Start("indexer,alerts,api")
	waitReady(t, h)
	waitForState(t, h, messageID(history), "source_finalized", "send", "verification")

	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	if err := h.Kill(ctx); err != nil {
		cancel()
		t.Fatalf("kill sentinel: %v\nlogs:\n%s", err, h.Logs())
	}
	cancel()
	h.MineExecution(history)
	h.Start("indexer,alerts,api")
	waitReady(t, h)
	detail := waitForState(t, h, messageID(history), "executed", "send", "verification", "execution")
	assertTimelineCounts(t, detail, map[string]int{"send": 1, "verification": 1, "execution": 1})
	stopHarness(t, h)
}

func TestUnfinalizedSendReorganisationBecomesOrphaned(t *testing.T) {
	h := harness.New(t)
	history, err := h.GenerateHistory(303)
	if err != nil {
		t.Fatalf("create synthetic history: %v", err)
	}
	h.MineSend(history, false)
	h.Start("indexer,alerts,api")
	waitReady(t, h)
	waitForState(t, h, messageID(history), "sent", "send")
	h.Source.Chain.Reorg(1, nil)
	detail := waitForState(t, h, messageID(history), "orphaned", "send")
	assertTimelineCounts(t, detail, map[string]int{"send": 1, "verification": 1})
	stopHarness(t, h)
}

func TestAPIRoleAloneWritesNoChainState(t *testing.T) {
	h := harness.New(t)
	h.Start("api")
	waitReady(t, h)
	var chains struct {
		Items []json.RawMessage `json:"items"`
	}
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	status, err := getJSON(ctx, h.URL("/api/v1/chains"), &chains)
	if err != nil || status != http.StatusOK {
		t.Fatalf("get chains: status=%d err=%v", status, err)
	}
	if len(chains.Items) != 0 {
		t.Fatalf("api-only process exposed %d stored chains, want none", len(chains.Items))
	}
	stopHarness(t, h)
}

func TestTwoProcessesIngestEachChainOnce(t *testing.T) {
	h := harness.New(t)
	history, err := h.MineHistory(404, true)
	if err != nil {
		t.Fatalf("create synthetic history: %v", err)
	}
	h.Start("indexer,alerts,api")
	waitReady(t, h)
	peer := h.StartPeer("indexer,alerts,api")
	waitPeerReady(t, peer)
	detail := waitForState(t, peer, messageID(history), "executed", "send", "verification", "execution")
	assertTimelineCounts(t, detail, map[string]int{"send": 1, "verification": 1, "execution": 1})
	assertOneLiveStreamPerChain(t, peer)
	stopPeer(t, peer)
	stopHarness(t, h)
}

func TestSIGTERMReleasesLeasesForImmediateTakeover(t *testing.T) {
	h := harness.New(t)
	h.Start("indexer,alerts,api")
	waitReady(t, h)
	waitForChainLeases(t, h, bootDeadline)
	peer := h.StartPeer("indexer,alerts,api")
	waitPeerReady(t, peer)

	stopHarness(t, h)
	waitForChainLeases(t, peer, 750*time.Millisecond)
	stopPeer(t, peer)
}

func waitReady(t *testing.T, h *harness.Harness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	if err := h.WaitReady(ctx); err != nil {
		t.Fatalf("wait for readiness: %v\nlogs:\n%s", err, h.Logs())
	}
}

func waitPeerReady(t *testing.T, peer *harness.Peer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	if err := peer.WaitReady(ctx); err != nil {
		t.Fatalf("wait for peer readiness: %v\nlogs:\n%s", err, peer.Logs())
	}
}

func waitForState(
	t *testing.T,
	process processAPI,
	id core.Hash,
	state string,
	wantTimeline ...string,
) map[string]any {
	t.Helper()
	var detail map[string]any
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	err := process.Poll(ctx, "/api/v1/messages/"+id.Hex(), func(status int, body []byte) bool {
		if status != http.StatusOK {
			return false
		}
		var candidate map[string]any
		if json.Unmarshal(body, &candidate) != nil || candidate["state"] != state ||
			!hasTimeline(candidate, wantTimeline) {
			return false
		}
		detail = candidate
		return true
	})
	if err != nil {
		t.Fatalf("wait for message %s in state %s: %v\nHTTP diagnostics:\n%s\nlogs:\n%s",
			id, state, err, diagnostics(t, process), process.Logs())
	}
	return detail
}

func hasTimeline(detail map[string]any, want []string) bool {
	raw, ok := detail["timeline"].([]any)
	if !ok {
		return false
	}
	kinds := make(map[string]bool)
	for _, value := range raw {
		entry, _ := value.(map[string]any)
		kind, _ := entry["kind"].(string)
		kinds[kind] = true
	}
	for _, kind := range want {
		if !kinds[kind] {
			return false
		}
	}
	return true
}

func diagnostics(t *testing.T, process processAPI) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result := make(map[string]any)
	for _, path := range []string{"/api/v1/chains", "/api/v1/providers", "/api/v1/sync", "/api/v1/incidents"} {
		var value any
		status, err := getJSON(ctx, process.URL(path), &value)
		result[path] = map[string]any{"status": status, "body": value, "error": fmt.Sprint(err)}
	}
	body, _ := json.MarshalIndent(result, "", "  ")
	return string(body)
}

func assertTimelineCounts(t *testing.T, detail map[string]any, want map[string]int) {
	t.Helper()
	raw, ok := detail["timeline"].([]any)
	if !ok {
		t.Fatalf("message timeline has type %T", detail["timeline"])
	}
	kinds := make(map[string]int)
	for _, value := range raw {
		entry, _ := value.(map[string]any)
		kind, _ := entry["kind"].(string)
		kinds[kind]++
	}
	for kind, count := range want {
		if kinds[kind] != count {
			t.Errorf("timeline %q entries = %d, want %d: %#v", kind, kinds[kind], count, raw)
		}
	}
}

func assertOneLiveStreamPerChain(t *testing.T, process processAPI) {
	t.Helper()
	var response struct {
		Items []struct {
			ChainID uint64 `json:"chainId"`
			Stream  string `json:"stream"`
		} `json:"items"`
	}
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	status, err := getJSON(ctx, process.URL("/api/v1/sync"), &response)
	if err != nil || status != http.StatusOK {
		t.Fatalf("get sync streams: status=%d err=%v", status, err)
	}
	counts := make(map[uint64]int)
	for _, item := range response.Items {
		if item.Stream == "live" {
			counts[item.ChainID]++
		}
	}
	for _, chainID := range []uint64{71001, 71002} {
		if counts[chainID] != 1 {
			t.Errorf("chain %d has %d live streams, want one", chainID, counts[chainID])
		}
	}
}

func waitForChainLeases(t *testing.T, process processAPI, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := process.Poll(ctx, "/metrics", func(status int, body []byte) bool {
		if status != http.StatusOK {
			return false
		}
		metrics := string(body)
		return strings.Contains(metrics, `sentinel_lease_held{name="ingest/71001"} 1`) &&
			strings.Contains(metrics, `sentinel_lease_held{name="ingest/71002"} 1`)
	})
	if err != nil {
		t.Fatalf("wait for chain leases: %v\nlogs:\n%s", err, process.Logs())
	}
}

func getJSON(ctx context.Context, url string, target any) (int, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		return 0, err
	}
	defer func() { _ = response.Body.Close() }()
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(target); err != nil {
		return response.StatusCode, err
	}
	return response.StatusCode, nil
}

func stopHarness(t *testing.T, h *harness.Harness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	if err := h.Stop(ctx, harness.TermSignal); err != nil {
		t.Fatalf("stop sentinel: %v\nlogs:\n%s", err, h.Logs())
	}
}

func stopPeer(t *testing.T, peer *harness.Peer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	if err := peer.Stop(ctx, harness.TermSignal); err != nil {
		t.Fatalf("stop peer sentinel: %v\nlogs:\n%s", err, peer.Logs())
	}
}

func messageID(history synth.History) core.Hash {
	send, ok := history.Send.Event.(ccip.Send)
	if !ok {
		panic(fmt.Sprintf("generated send has type %T", history.Send.Event))
	}
	return send.MessageID
}
