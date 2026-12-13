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
	before := waitForLease(t, h, "ingest/71002", func(lease leaseIdentity) bool {
		return lease.holder != "" && lease.token > 0
	})

	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	if err := h.Kill(ctx); err != nil {
		cancel()
		t.Fatalf("kill sentinel: %v\nlogs:\n%s", err, h.Logs())
	}
	cancel()
	h.MineExecution(history)
	h.Start("indexer,alerts,api")
	waitReady(t, h)
	after := waitForLease(t, h, "ingest/71002", func(lease leaseIdentity) bool {
		return lease.holder != before.holder && lease.token > before.token
	})
	if after.holder == before.holder || after.token <= before.token {
		t.Fatalf("destination lease after restart = %#v, before %#v", after, before)
	}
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

func TestAPIRoleExportsStoredChainMetrics(t *testing.T) {
	h := harness.New(t)
	h.Start("indexer")
	waitReady(t, h)
	waitForChainLeases(t, h, bootDeadline)
	stopHarness(t, h)

	h.Start("api")
	waitReady(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	if err := h.Poll(ctx, "/metrics", func(status int, body []byte) bool {
		metrics := string(body)
		return status == http.StatusOK &&
			strings.Contains(metrics, `sentinel_chain_info{chain="source",data_source="simulated"} 1`) &&
			strings.Contains(metrics, `sentinel_chain_info{chain="destination",data_source="simulated"} 1`)
	}); err != nil {
		t.Fatalf("wait for API-only chain metrics: %v\nlogs:\n%s", err, h.Logs())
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
	waitForReconciliationRun(t, h)
	assertLeaseHeldExactlyOnceAcrossProcesses(t, h, peer,
		"ingest/71001", "ingest/71002", "alerts/evaluator", "maintenance/retention")
	stopPeer(t, peer)
	stopHarness(t, h)
}

func TestEventStreamClosesDuringCleanSIGTERM(t *testing.T) {
	h := harness.New(t)
	h.Start("api")
	waitReady(t, h)
	requestCtx, requestCancel := context.WithCancel(context.Background())
	defer requestCancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, h.URL("/api/v1/stream"), nil)
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{Proxy: nil}
	defer transport.CloseIdleConnections()
	response, err := (&http.Client{Transport: transport}).Do(request)
	if err != nil {
		t.Fatalf("open event stream: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("event stream status = %d, want 200", response.StatusCode)
	}
	streamEnded := make(chan error, 1)
	go func() {
		_, copyErr := io.Copy(io.Discard, response.Body)
		streamEnded <- copyErr
	}()
	if err := h.Signal(harness.TermSignal); err != nil {
		t.Fatalf("signal sentinel: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if err := h.Wait(ctx); err != nil {
		t.Fatalf("clean stop with an open event stream: %v\nlogs:\n%s", err, h.Logs())
	}
	select {
	case streamErr := <-streamEnded:
		if streamErr != nil {
			t.Fatalf("event stream ended with an error: %v", streamErr)
		}
	case <-ctx.Done():
		t.Fatalf("event stream remained open after process stopped: %v", ctx.Err())
	}
}

func TestReadinessTurnsUnavailableWhenSchemaChanges(t *testing.T) {
	h := harness.New(t)
	h.Start("api")
	waitReady(t, h)
	if _, err := h.DB.Exec(context.Background(), `DELETE FROM schema_migrations
WHERE version = (SELECT max(version) FROM schema_migrations)`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.Poll(ctx, "/readyz", func(status int, _ []byte) bool {
		return status == http.StatusServiceUnavailable
	}); err != nil {
		t.Fatalf("wait for readiness refusal: %v\nlogs:\n%s", err, h.Logs())
	}
	stopHarness(t, h)
}

func TestEvaluatorAndDeliverySendAlert(t *testing.T) {
	h := harness.New(t)
	history, err := h.GenerateHistory(505)
	if err != nil {
		t.Fatalf("create synthetic history: %v", err)
	}
	h.Source.Chain.Mine(1)
	h.Source.Chain.SetFinalized(h.Source.Chain.Head().Number)
	h.Destination.Chain.Mine(1)
	h.Destination.Chain.SetFinalized(h.Destination.Chain.Head().Number)
	h.Start("indexer,alerts,api")
	waitReady(t, h)
	h.MineSend(history, false)
	waitForState(t, h, messageID(history), "sent", "send")
	h.Source.Chain.SetFinalized(h.Source.Chain.Head().Number)
	waitForState(t, h, messageID(history), "source_finalized", "send", "verification")
	if _, err := h.DB.Exec(context.Background(), `UPDATE messages
SET source_ready_observed_at = source_ready_observed_at - interval '2 minutes'
WHERE message_id = $1`, messageID(history).Bytes()); err != nil {
		t.Fatal(err)
	}
	waitForDatabaseCount(t, h, "SELECT count(*) FROM lanes", 1)
	h.Destination.Chain.Mine(75)
	destinationHead := h.Destination.Chain.Head()
	h.Destination.Chain.SetFinalized(destinationHead.Number)
	if _, err := h.DB.Exec(context.Background(), `UPDATE contracts
SET ramps_read_block_number = $2, ramps_read_block_time = $3, ramps_read_at = now()
WHERE chain_id = $1 AND role = 'router'`, h.Destination.ID, destinationHead.Number, destinationHead.Time); err != nil {
		t.Fatal(err)
	}
	waitForLeaseHeld(t, h, "alerts/evaluator", bootDeadline)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body, err := h.WaitAlert(ctx)
	if err != nil {
		var lanes, incidents, outbox int
		var messageFacts, contractFacts string
		_ = h.DB.QueryRow(context.Background(), `SELECT count(*) FROM lanes`).Scan(&lanes)
		_ = h.DB.QueryRow(context.Background(), `SELECT count(*) FROM incidents`).Scan(&incidents)
		_ = h.DB.QueryRow(context.Background(), `SELECT count(*) FROM outbox`).Scan(&outbox)
		_ = h.DB.QueryRow(context.Background(), `SELECT row_to_json(facts)::text FROM (
SELECT state, sent_at, source_ready, source_ready_head_time, source_ready_observed_at, source_ready_witnessed
FROM messages LIMIT 1) facts`).Scan(&messageFacts)
		_ = h.DB.QueryRow(context.Background(), `SELECT COALESCE(json_agg(facts)::text, '[]') FROM (
SELECT chain_id, role, ramps_read_block_number, ramps_read_block_time, ramps_read_at
FROM contracts WHERE role = 'router' ORDER BY chain_id) facts`).Scan(&contractFacts)
		metrics, _ := getBody(context.Background(), h.URL("/metrics"))
		t.Fatalf("wait for alert delivery: %v (lanes=%d incidents=%d outbox=%d message=%s routers=%s metrics=%s)\nHTTP diagnostics:\n%s\nlogs:\n%s",
			err, lanes, incidents, outbox, messageFacts, contractFacts, metricLines(metrics, "alert"), diagnostics(t, h), h.Logs())
	}
	if !strings.Contains(string(body), "messages_delayed") {
		t.Fatalf("delivered alert = %s, want delayed-message incident", body)
	}
	stopHarness(t, h)
}

func metricLines(body []byte, fragment string) string {
	var lines []string
	for _, line := range strings.Split(string(body), "\n") {
		if strings.Contains(line, fragment) {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, " | ")
}

func waitForDatabaseCount(t *testing.T, h *harness.Harness, query string, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	clock := core.SystemClock{}
	for {
		var count int
		err := h.DB.QueryRow(ctx, query).Scan(&count)
		if err == nil && count == want {
			return
		}
		if sleepErr := clock.Sleep(ctx, 10*time.Millisecond); sleepErr != nil {
			t.Fatalf("wait for database count %d: last count=%d query=%v wait=%v", want, count, err, sleepErr)
		}
	}
}

func TestFailingChainDoesNotStopOtherChain(t *testing.T) {
	h := harness.New(t)
	history, err := h.MineHistory(606, false)
	if err != nil {
		t.Fatalf("create synthetic history: %v", err)
	}
	h.Destination.FailEveryRequest()
	h.Start("indexer,alerts,api")
	waitReady(t, h)
	detail := waitForState(t, h, messageID(history), "source_finalized", "send", "verification")
	assertTimelineCounts(t, detail, map[string]int{"send": 1, "verification": 1})
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	if err := h.Poll(ctx, "/healthz", func(status int, _ []byte) bool { return status == http.StatusOK }); err != nil {
		t.Fatalf("process stopped while one chain failed: %v\nlogs:\n%s", err, h.Logs())
	}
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

func assertLeaseHeldExactlyOnceAcrossProcesses(
	t *testing.T,
	first, second processAPI,
	names ...string,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		firstMetrics, firstErr := getBody(ctx, first.URL("/metrics"))
		secondMetrics, secondErr := getBody(ctx, second.URL("/metrics"))
		if firstErr == nil && secondErr == nil {
			allHeldOnce := true
			for _, name := range names {
				if metricValue(firstMetrics, "sentinel_lease_held", name)+
					metricValue(secondMetrics, "sentinel_lease_held", name) != 1 {
					allHeldOnce = false
					break
				}
			}
			if allHeldOnce {
				return
			}
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("leases were not held exactly once across both processes: %v\nfirst:\n%s\nsecond:\n%s",
				err, first.Logs(), second.Logs())
		}
	}
}

func metricValue(body []byte, metric, lease string) int {
	prefix := metric + `{name="` + lease + `"} `
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, prefix) {
			if strings.TrimSpace(strings.TrimPrefix(line, prefix)) == "1" {
				return 1
			}
			return 0
		}
	}
	return 0
}

type leaseIdentity struct {
	holder string
	token  int64
}

func waitForLease(
	t *testing.T,
	h *harness.Harness,
	name string,
	accept func(leaseIdentity) bool,
) leaseIdentity {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	clock := core.SystemClock{}
	for {
		var lease leaseIdentity
		err := h.DB.QueryRow(ctx, `SELECT holder, fencing_token FROM leases WHERE name = $1`, name).
			Scan(&lease.holder, &lease.token)
		if err == nil && accept(lease) {
			return lease
		}
		if sleepErr := clock.Sleep(ctx, 10*time.Millisecond); sleepErr != nil {
			t.Fatalf("wait for lease %s: last lease=%#v query=%v wait=%v\nlogs:\n%s",
				name, lease, err, sleepErr, h.Logs())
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

func waitForReconciliationRun(t *testing.T, h *harness.Harness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bootDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		var count int
		err := h.DB.QueryRow(ctx, `SELECT count(*) FROM reconciliation_runs`).Scan(&count)
		if err == nil && count > 0 {
			return
		}
		if sleepErr := clock.Sleep(ctx, 10*time.Millisecond); sleepErr != nil {
			t.Fatalf("wait for finality reconciliation run: count=%d query=%v wait=%v\nlogs:\n%s",
				count, err, sleepErr, h.Logs())
		}
	}
}

func waitForLeaseHeld(t *testing.T, process processAPI, name string, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := process.Poll(ctx, "/metrics", func(status int, body []byte) bool {
		return status == http.StatusOK && metricValue(body, "sentinel_lease_held", name) == 1
	})
	if err != nil {
		t.Fatalf("wait for lease %s: %v\nlogs:\n%s", name, err, process.Logs())
	}
}

func getBody(ctx context.Context, url string) ([]byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: status %d", url, response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	return body, err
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
