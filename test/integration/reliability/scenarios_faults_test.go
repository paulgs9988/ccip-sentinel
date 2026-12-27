//go:build integration

package reliability_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit/faultproxy"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit/rpcserver"
	"github.com/paulgs9988/ccip-sentinel/test/integration/harness"
)

func TestScenarioDuplicateEventsRestartReReadsRange(t *testing.T) {
	const seed = uint64(32040102)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	startAndReady(t, h)

	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	blocker, blockerPID := blockRawLogWrites(t, h)
	model.mineBlock(h.Source, "send-before-kill", history.Send)
	waitForRawLogTableLock(t, h, blockerPID)
	rangeBefore := lastRequestedLogRange(t, h.Source.RPC)
	killProcess(t, h, "restart range write")
	blocker.release()

	startAndReady(t, h)
	waitForLogRequest(t, h.Source.RPC, func(item logRange) bool { return item == rangeBefore })
	model.mineBlock(h.Destination, "execution-after-restart", history.Executions[0])
	model.finalizeHead(h.Source)
	model.finalizeHead(h.Destination)
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioRPCTimeoutRateLimitsAndChangingRangeLimit(t *testing.T) {
	const seed = uint64(320404)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	model.declareProviderFaults()
	for i := range 18 {
		history, err := synth.GenerateHistory(seed+uint64(i), historyConfig(h, core.Version20, false, false))
		if err != nil {
			t.Fatalf("generate first-phase history %d: %v", i, err)
		}
		model.mineBlock(h.Source, fmt.Sprintf("limited-send-%d", i), history.Send)
		model.mineBlock(h.Destination, fmt.Sprintf("limited-execution-%d", i), history.Executions[0])
	}
	model.finalizeHead(h.Source)
	model.finalizeHead(h.Destination)
	h.Source.Upstream.MaxRange(3)
	h.Destination.Upstream.MaxRange(3)
	h.Source.RPC.OmitRangeLimitInErrors()
	h.Destination.RPC.OmitRangeLimitInErrors()
	hold := rpcserver.NewHold()
	h.Source.RPC.Fault("eth_getLogs", rpcserver.HeldResponse(hold), 1)
	h.Source.RPC.Fault("eth_getLogs", rpcserver.HTTPStatus(http.StatusTooManyRequests, "1", "limited"), 1)
	h.Source.RPC.Fault("eth_getLogs", rpcserver.HTTPStatus(http.StatusTooManyRequests, "", "limited"), 1)
	h.Start("indexer,api")
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	if err := hold.Await(ctx); err != nil {
		cancel()
		t.Fatalf("wait for stalled RPC response: %v", err)
	}
	if err := hold.AwaitCanceled(ctx); err != nil {
		cancel()
		t.Fatalf("wait for service to time out held RPC response: %v", err)
	}
	waitForMetric(t, h, `sentinel_rpc_requests_total{chain="source",method="eth_getLogs",outcome="transient",provider="scripted"}`)
	hold.Release()
	if err := h.WaitReady(ctx); err != nil {
		cancel()
		t.Fatalf("wait for readiness: %v", err)
	}
	cancel()
	waitForCursorPastHead(t, h, h.Source)
	waitForCursorPastHead(t, h, h.Destination)
	assertRangeWasReduced(t, h.Source.RPC, 3)
	assertBlocksCoveredAtLimit(t, h.Source.Upstream.Calls(), h.Source.Chain.Head().Number, 3)
	assertServedRateLimits(t, h.Source.RPC)

	h.Source.Upstream.MaxRange(0)
	h.Destination.Upstream.MaxRange(0)
	h.Source.RPC.Reset()
	h.Destination.RPC.Reset()
	for i := range 12 {
		history, err := synth.GenerateHistory(seed+100+uint64(i), historyConfig(h, core.Version20, false, false))
		if err != nil {
			t.Fatalf("generate grown-range history %d: %v", i, err)
		}
		model.mineBlock(h.Source, fmt.Sprintf("grown-send-%d", i), history.Send)
		model.mineBlock(h.Destination, fmt.Sprintf("grown-execution-%d", i), history.Executions[0])
	}
	waitForRangeGrowth(t, h, model, h.Source.RPC, 3)
	model.finalizeHead(h.Source)
	model.finalizeHead(h.Destination)
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioChainUnavailableWhileOtherChainAdvancesThenRecovers(t *testing.T) {
	const seed = uint64(320405)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	model.declareProviderFaults()
	initial, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate initial history: %v", err)
	}
	model.mineBlock(h.Source, "initial-send", initial.Send)
	model.mineBlock(h.Destination, "initial-execution", initial.Executions[0])
	model.finalizeHead(h.Source)
	model.finalizeHead(h.Destination)
	startAndReady(t, h)
	requireClosingAssertion(t, h, model)
	destinationNext := storedNextOrZero(t, h, h.Destination.ID)
	h.Destination.FailEveryRequest()
	waitForChainOutage(t, h, h.Destination.ID)
	assertServedStatusAtLeast(t, h.Destination.RPC, http.StatusServiceUnavailable, 1)

	var histories []synth.History
	for i := range 8 {
		history, generateErr := synth.GenerateHistory(seed+1+uint64(i), historyConfig(h, core.Version20, false, false))
		if generateErr != nil {
			t.Fatalf("generate history %d: %v", i, generateErr)
		}
		histories = append(histories, history)
		model.mineBlock(h.Source, fmt.Sprintf("available-send-%d", i), history.Send)
	}
	model.finalizeHead(h.Source)
	waitForCursorPastHead(t, h, h.Source)
	for _, history := range histories {
		waitForMessageState(t, h, history.Send.Event.(ccip.Send).MessageID, "source_finalized")
	}
	assertChainHasNotAdvanced(t, h, h.Destination, destinationNext)

	clearedAt := core.SystemClock{}.Now()
	h.Destination.RPC.ClearFaults()
	for i, history := range histories {
		model.mineBlock(h.Destination, fmt.Sprintf("recovered-execution-%d", i), history.Executions[0])
	}
	model.finalizeHead(h.Destination)
	waitForRPCRequestAfter(t, h.Destination.RPC, clearedAt)
	waitForCursorPastHead(t, h, h.Destination)
	requireClosingAssertion(t, h, model)
	waitForProviderIncidentResolved(t, h, h.Destination.ID)
	stopProcess(t, h)
}

func waitForRPCRequestAfter(t *testing.T, server *rpcserver.Server, after time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		for _, request := range server.Requests() {
			if request.Method == "eth_getLogs" && request.ArrivedAt.After(after) {
				return
			}
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for RPC request after provider recovery: %v", err)
		}
	}
}

func TestScenarioDatabaseInterruptionMidTransactionAndOutage(t *testing.T) {
	const seed = uint64(320407)
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	proxy := routeDatabaseThroughProxy(t, h)
	model := newScriptModel(h)
	startAndReady(t, h)

	first, err := synth.GenerateHistory(seed, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate first history: %v", err)
	}
	blocker, blockerPID := blockRawLogWrites(t, h)
	model.mineBlock(h.Source, "cut-send", first.Send)
	waitForRawLogTableLock(t, h, blockerPID)
	firstLog := model.events[len(model.events)-1].log
	proxy.Down(faultproxy.ResetConnections())
	blocker.release()
	proxy.Up()
	waitForCursorPastHead(t, h, h.Source)
	assertRawLogIdentity(t, h, firstLog, true)

	second, err := synth.GenerateHistory(seed+1, historyConfig(h, core.Version20, false, false))
	if err != nil {
		t.Fatalf("generate outage history: %v", err)
	}
	proxy.Down(faultproxy.ResetConnections())
	model.mineBlock(h.Source, "outage-send", second.Send)
	model.finalizeHead(h.Source)
	model.mineBlock(h.Destination, "outage-execution", second.Executions[0])
	model.mineBlock(h.Destination, "cut-execution", first.Executions[0])
	model.finalizeHead(h.Source)
	model.finalizeHead(h.Destination)
	waitForHTTPStatus(t, h, "/readyz", http.StatusServiceUnavailable)
	proxy.Up()
	waitForHTTPStatus(t, h, "/readyz", http.StatusOK)
	requireClosingAssertion(t, h, model)
	stopProcess(t, h)
}

func TestScenarioHighVolumeMixedFaults5000Events(t *testing.T) {
	runHighVolume(t, 2500, 320410)
}

func TestScenarioHighVolumeMixedFaults100000Events(t *testing.T) {
	if os.Getenv("SENTINEL_TEST_PLANS") != "1" {
		t.Skip("set SENTINEL_TEST_PLANS=1 to run the 100,000-event reliability scenario")
	}
	clock := core.SystemClock{}
	started := clock.Now()
	h, databaseBytes := runHighVolume(t, 50_000, 32041000)
	t.Logf("100,000-event duration=%s database_bytes=%d database=%s", clock.Now().Sub(started), databaseBytes, databaseName(h.DatabaseURL))
}

func runHighVolume(t *testing.T, messages int, seed uint64) (*harness.Harness, int64) {
	t.Helper()
	printSeedOnFailure(t, seed)
	h := harness.New(t)
	model := newScriptModel(h)
	model.declareProviderFaults()
	const messagesPerBlock = 100
	for first := 0; first < messages; first += messagesPerBlock {
		last := min(messages, first+messagesPerBlock)
		sends := make([]synth.Generated, 0, last-first)
		executions := make([]synth.Generated, 0, last-first)
		for i := first; i < last; i++ {
			history, err := synth.GenerateHistory(seed+uint64(i), historyConfig(h, core.Version20, false, false))
			if err != nil {
				t.Fatalf("generate history %d: %v", i, err)
			}
			sends = append(sends, history.Send)
			executions = append(executions, history.Executions[0])
		}
		model.mineBlock(h.Source, fmt.Sprintf("volume-send-%d", first), sends...)
		model.mineBlock(h.Destination, fmt.Sprintf("volume-execution-%d", first), executions...)
	}
	model.finalizeHead(h.Source)
	model.finalizeHead(h.Destination)
	h.Source.Upstream.MaxRange(8)
	h.Destination.Upstream.MaxRange(8)
	held := rpcserver.NewHold()
	h.Source.RPC.Fault("eth_getLogs", rpcserver.HeldResponse(held), 1)
	h.Source.RPC.RepeatLogs(1)
	h.Source.RPC.Fault("eth_getLogs", rpcserver.HTTPStatus(http.StatusServiceUnavailable, "", "temporary"), 1)
	h.Destination.RPC.Fault("eth_getLogs", rpcserver.HTTPStatus(http.StatusTooManyRequests, "", "limited"), 1)
	startAndReady(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	if err := held.Await(ctx); err != nil {
		cancel()
		t.Fatalf("wait for high-volume held range: %v", err)
	}
	next := waitForCursor(t, h, h.Source.ID, func(value uint64) bool { return value <= h.Source.Chain.Head().Number })
	if next > h.Source.Chain.Head().Number {
		cancel()
		t.Fatalf("high-volume kill cursor = %d, head = %d", next, h.Source.Chain.Head().Number)
	}
	if err := h.Kill(ctx); err != nil {
		cancel()
		t.Fatalf("kill while cursor was behind high-volume head: %v", err)
	}
	cancel()
	held.Release()
	startAndReady(t, h)
	before := requireOneLeaseRowPerChain(t, h)
	peer := h.StartPeer("indexer,api")
	waitPeerReady(t, peer)
	stopProcess(t, h)
	for _, name := range []string{"ingest/71001", "ingest/71002"} {
		previous := leaseRecord{holder: before[name]}
		waitForLeaseChange(t, h, name, previous, func(record leaseRecord) bool {
			return record.holder != "" && record.holder != previous.holder
		})
	}
	requireOneLeaseRowPerChain(t, h)
	waitForHighVolumeFaultEvidence(t, h)
	deadline := 2 * time.Minute
	if messages >= 50_000 {
		deadline = 15 * time.Minute
	}
	ctx, cancel = context.WithTimeout(context.Background(), deadline)
	if err := waitForClosingAssertion(ctx, peer, model); err != nil {
		cancel()
		t.Fatalf("high-volume closing assertion: %v\nlogs:\n%s", err, peer.Logs())
	}
	cancel()
	var databaseBytes int64
	if err := h.DB.QueryRow(context.Background(), `SELECT pg_database_size(current_database())`).Scan(&databaseBytes); err != nil {
		t.Fatalf("measure database: %v", err)
	}
	stopPeer(t, peer)
	return h, databaseBytes
}

func waitForHighVolumeFaultEvidence(t *testing.T, h *harness.Harness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		repeated := h.Source.RPC.RepeatedLogAnswers()
		unavailable := servedStatusCount(h.Source.RPC, http.StatusServiceUnavailable)
		rateLimited := servedStatusCount(h.Destination.RPC, http.StatusTooManyRequests)
		if repeated == 1 && unavailable >= 1 && rateLimited >= 1 {
			return
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for high-volume fault evidence: repeated=%d unavailable=%d rate_limited=%d: %v",
				repeated, unavailable, rateLimited, err)
		}
	}
}

func routeDatabaseThroughProxy(t *testing.T, h *harness.Harness) *faultproxy.Proxy {
	t.Helper()
	parsed, err := url.Parse(h.DatabaseURL)
	if err != nil {
		t.Fatalf("parse database URL: %v", err)
	}
	proxy := faultproxy.New(t, parsed.Host)
	parsed.Host = proxy.Addr()
	h.DatabaseURL = parsed.String()
	return proxy
}

type logRange struct {
	from uint64
	to   uint64
}

func requestedLogRanges(server *rpcserver.Server) []logRange {
	var result []logRange
	for _, request := range server.Requests() {
		if item, ok := requestLogRange(request); ok {
			result = append(result, item)
		}
	}
	return result
}

func requestLogRange(request rpcserver.Request) (logRange, bool) {
	if request.Method != "eth_getLogs" {
		return logRange{}, false
	}
	var params []struct {
		From string `json:"fromBlock"`
		To   string `json:"toBlock"`
	}
	if json.Unmarshal(request.Params, &params) != nil || len(params) != 1 ||
		len(params[0].From) < 3 || len(params[0].To) < 3 {
		return logRange{}, false
	}
	from, fromErr := strconv.ParseUint(params[0].From[2:], 16, 64)
	to, toErr := strconv.ParseUint(params[0].To[2:], 16, 64)
	if fromErr != nil || toErr != nil {
		return logRange{}, false
	}
	return logRange{from: from, to: to}, true
}

func lastRequestedLogRange(t *testing.T, server *rpcserver.Server) logRange {
	t.Helper()
	ranges := requestedLogRanges(server)
	if len(ranges) == 0 {
		t.Fatal("no eth_getLogs range was requested")
	}
	return ranges[len(ranges)-1]
}

func assertRangeWasReduced(t *testing.T, server *rpcserver.Server, limit uint64) {
	t.Helper()
	var above, atOrBelow bool
	for _, item := range requestedLogRanges(server) {
		span := item.to - item.from + 1
		above = above || span > limit
		atOrBelow = atOrBelow || span <= limit
	}
	if !above || !atOrBelow {
		t.Fatalf("log ranges did not shrink across limit %d: %+v", limit, requestedLogRanges(server))
	}
}

func assertRangeGrewAfterOldLimit(t *testing.T, server *rpcserver.Server, oldLimit uint64) {
	t.Helper()
	sawOldLimit := false
	for _, item := range requestedLogRanges(server) {
		span := item.to - item.from + 1
		if span <= oldLimit {
			sawOldLimit = true
		}
		if sawOldLimit && span > oldLimit {
			return
		}
	}
	ranges := requestedLogRanges(server)
	if len(ranges) > 20 {
		ranges = ranges[len(ranges)-20:]
	}
	t.Fatalf("log ranges did not grow from at most %d to above it; last ranges: %+v", oldLimit, ranges)
}

func waitForRangeGrowth(
	t *testing.T,
	h *harness.Harness,
	model *scriptModel,
	server *rpcserver.Server,
	oldLimit uint64,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		waitForCursorPastHead(t, h, h.Source)
		ranges := requestedLogRanges(server)
		sawOld := false
		for _, item := range ranges {
			span := item.to - item.from + 1
			sawOld = sawOld || span <= oldLimit
			if sawOld && span > oldLimit {
				return
			}
		}
		var lastRangeAt time.Time
		for _, request := range server.Requests() {
			if request.Method == "eth_getLogs" && request.ArrivedAt.After(lastRangeAt) {
				lastRangeAt = request.ArrivedAt
			}
		}
		if lastRangeAt.IsZero() {
			t.Fatal("range-growth phase made no eth_getLogs request")
		}
		for {
			observedMemoryExpiry := false
			for _, request := range server.Requests() {
				if request.Method == "eth_getBlockByNumber" && request.ArrivedAt.Sub(lastRangeAt) >= 150*time.Millisecond {
					observedMemoryExpiry = true
					break
				}
			}
			if observedMemoryExpiry {
				break
			}
			if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
				assertRangeGrewAfterOldLimit(t, server, oldLimit)
			}
		}
		model.mineEmpty(h.Source, 20)
	}
}

func assertBlocksCoveredAtLimit(t *testing.T, calls []testkit.Call, head, limit uint64) {
	t.Helper()
	covered := make([]bool, head+1)
	for _, call := range calls {
		if call.Method != testkit.MethodLogs || call.To < call.From || call.To-call.From+1 > limit {
			continue
		}
		for block := call.From; block <= min(call.To, head); block++ {
			covered[block] = true
		}
	}
	for block, ok := range covered {
		if !ok {
			t.Fatalf("block %d was not covered by a successful range at or below limit %d", block, limit)
		}
	}
}

func assertServedRateLimits(t *testing.T, server *rpcserver.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	for {
		var rateFaults []rpcserver.ServedFault
		for _, fault := range server.ServedFaults() {
			if fault.Method == "eth_getLogs" && fault.Status == http.StatusTooManyRequests {
				rateFaults = append(rateFaults, fault)
			}
		}
		if len(rateFaults) == 2 {
			var withRetry, withoutRetry *rpcserver.ServedFault
			for i := range rateFaults {
				switch rateFaults[i].RetryAfter {
				case "1":
					withRetry = &rateFaults[i]
				case "":
					withoutRetry = &rateFaults[i]
				}
			}
			if withRetry == nil || withoutRetry == nil {
				t.Fatalf("served 429 faults = %+v, want one with and one without Retry-After", rateFaults)
			}
			for _, request := range server.Requests() {
				if request.Method == "eth_getLogs" && request.ArrivedAt.After(withRetry.ArrivedAt) {
					if request.ArrivedAt.Sub(withRetry.ArrivedAt) < time.Second {
						t.Fatalf("request after Retry-After arrived after %s, want at least 1s", request.ArrivedAt.Sub(withRetry.ArrivedAt))
					}
					return
				}
			}
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for two served 429 answers and their next arrival: %v; faults=%+v", err, server.ServedFaults())
		}
	}
}

func assertChainHasNotAdvanced(t *testing.T, h *harness.Harness, chain harness.ScriptedChain, expected uint64) {
	t.Helper()
	var next uint64
	err := h.DB.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'live'`, chain.ID).Scan(&next)
	if err != nil {
		t.Fatalf("query unavailable chain cursor: %v", err)
	}
	if next != expected {
		t.Fatalf("unavailable chain cursor advanced from %d to %d", expected, next)
	}
}

func waitForChainOutage(t *testing.T, h *harness.Harness, chain core.ChainID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	var status string
	var incidents int
	var queryErr error
	for {
		queryErr = h.DB.QueryRow(ctx, `SELECT status FROM chain_state WHERE chain_id = $1`, chain).Scan(&status)
		incidentErr := h.DB.QueryRow(ctx, `SELECT count(*) FROM incidents
WHERE chain_id = $1 AND kind = 'all_providers_down' AND resolved_at IS NULL`, chain).Scan(&incidents)
		if queryErr == nil && incidentErr == nil && status == "degraded" && incidents == 1 {
			return
		}
		if err := clock.Sleep(ctx, 10*time.Millisecond); err != nil {
			t.Fatalf("wait for chain %d outage report: status=%s incidents=%d query=%v incident_query=%v wait=%v",
				chain, status, incidents, queryErr, incidentErr, err)
		}
	}
}

func waitForProviderIncidentResolved(t *testing.T, h *harness.Harness, chain core.ChainID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	clock := core.SystemClock{}
	var resolved int
	for {
		err := h.DB.QueryRow(ctx, `SELECT count(*) FROM incidents
WHERE chain_id = $1 AND kind = 'all_providers_down' AND resolved_at IS NOT NULL`, chain).Scan(&resolved)
		if err == nil && resolved >= 1 {
			return
		}
		if sleepErr := clock.Sleep(ctx, 10*time.Millisecond); sleepErr != nil {
			t.Fatalf("wait for provider incident resolution: resolved=%d query=%v wait=%v", resolved, err, sleepErr)
		}
	}
}

func assertServedStatusAtLeast(t *testing.T, server *rpcserver.Server, status, minimum int) {
	t.Helper()
	count := servedStatusCount(server, status)
	if count < minimum {
		t.Fatalf("scripted HTTP %d answers = %d, want at least %d", status, count, minimum)
	}
}

func servedStatusCount(server *rpcserver.Server, status int) int {
	count := 0
	for _, fault := range server.ServedFaults() {
		if fault.Status == status {
			count++
		}
	}
	return count
}

func databaseName(databaseURL string) string {
	parsed, err := url.Parse(databaseURL)
	if err != nil {
		return "unknown"
	}
	return parsed.Path
}
