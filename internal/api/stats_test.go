package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestLaneCountsAndLatencyNearestRank(t *testing.T) {
	pool, _, server, clock := newMessageTestServer(t)
	latencies := []int64{10, 20, 30, 40, 100}
	for index, latency := range latencies {
		executedAt := clock.Now().Add(-time.Duration(index+1) * time.Minute)
		seedExecutedSummary(t, pool, byte(40+index), executedAt.Add(-time.Duration(latency)*time.Second),
			executedAt, true)
	}
	// This row is an end-to-end sample, but its readiness-dependent sample is
	// excluded because the moment was not witnessed.
	executedAt := clock.Now().Add(-10 * time.Minute)
	seedExecutedSummary(t, pool, 60, executedAt.Add(-60*time.Second), executedAt, false)
	// Its send lies outside the window and its execution lies inside it. It is
	// therefore a latency sample but not a lane count.
	seedExecutedSummary(t, pool, 61, clock.Now().Add(-2*time.Hour), clock.Now().Add(-30*time.Minute), true)
	statusAddress := append(make([]byte, 19), byte(0x71))
	_, err := pool.Exec(context.Background(), `INSERT INTO contracts (
chain_id, address, role, family, supported, type_and_version, origin, first_seen_at, last_seen_at
) VALUES (1, $1, 'onramp', '2.0', true, 'OnRamp 2.0.0', 'configured', $2, $2)`,
		statusAddress, clock.Now())
	if err != nil {
		t.Fatalf("insert status ramp: %v", err)
	}
	_, err = pool.Exec(context.Background(), `INSERT INTO lane_contracts (
chain_id, role, remote_selector, address, active, confirmed, watched, status_error,
first_seen_at, last_seen_at
) VALUES (1, 'onramp', $1::numeric, $2, true, true, true, 'rpc unavailable', $3, $3)`,
		testDestSelector.String(), statusAddress, clock.Now())
	if err != nil {
		t.Fatalf("insert status lane: %v", err)
	}

	stats := getObject(t, server.Client(), server.URL+"/api/v1/stats/latency?windowSeconds=3600", http.StatusOK)
	if stats["count"] != float64(7) {
		t.Fatalf("end-to-end count = %v", stats["count"])
	}
	percentiles := stats["percentiles"].(map[string]any)
	if percentiles["p50"] != float64(40) || percentiles["p90"] != float64(5400) ||
		percentiles["p95"] != float64(5400) || percentiles["p99"] != float64(5400) {
		t.Fatalf("nearest-rank percentiles = %#v", percentiles)
	}
	histogram := stats["histogram"].([]any)
	if histogram[2].(map[string]any)["count"] != float64(3) { // <= 30 seconds
		t.Fatalf("30-second bucket = %#v", histogram[2])
	}

	readyStats := getObject(t, server.Client(), server.URL+
		"/api/v1/stats/latency?stage=execution_after_ready&windowSeconds=3600", http.StatusOK)
	if readyStats["count"] != float64(6) || readyStats["unwitnessedExcluded"] != float64(1) {
		t.Fatalf("readiness stats = %#v", readyStats)
	}

	lanes := getObject(t, server.Client(), server.URL+"/api/v1/lanes?windowSeconds=3600", http.StatusOK)
	items := lanes["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("lanes = %#v", lanes)
	}
	counts := items[0].(map[string]any)["counts"].(map[string]any)
	if counts["messages"] != float64(6) || counts["notExecuted"] != float64(0) || counts["failed"] != float64(0) {
		t.Fatalf("lane counts = %#v", counts)
	}
	endToEnd := counts["endToEnd"].(map[string]any)
	if endToEnd["p50"] != float64(40) || endToEnd["p95"] != float64(5400) {
		t.Fatalf("lane latency = %#v", endToEnd)
	}
	onRamps := items[0].(map[string]any)["onRamps"].([]any)
	status := onRamps[0].(map[string]any)["status"].(map[string]any)
	if status["enabled"] != "unknown" || status["cursed"] != "unknown" ||
		status["unknownReason"] != "rpc unavailable" {
		t.Fatalf("unknown lane gates = %#v", status)
	}
	overview := getObject(t, server.Client(), server.URL+"/api/v1/stats/overview", http.StatusOK)
	if overview["notExecuted"] != float64(0) ||
		overview["messagesByState"].(map[string]any)["executed"] != float64(7) {
		t.Fatalf("overview counts = %#v", overview)
	}
	if overview["delayed"].(map[string]any)["lowerBound"] != false ||
		overview["stalled"].(map[string]any)["lowerBound"] != false {
		t.Fatalf("overview bounds = %#v", overview)
	}
}

func TestFlagCountReportsLowerBoundAtScanLimit(t *testing.T) {
	pool, server, httpServer, clock := newMessageTestServer(t)
	server.config.FlagScanLimit = 1
	sender := append(make([]byte, 19), byte(0x72))
	receiver := append(make([]byte, 12), sender...)
	seedMessage(t, pool, 72, clock.Now().Add(-4*time.Hour), sender, receiver)
	seedMessage(t, pool, 73, clock.Now().Add(-3*time.Hour), sender, receiver)
	overview := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/stats/overview", http.StatusOK)
	delayed := overview["delayed"].(map[string]any)
	stalled := overview["stalled"].(map[string]any)
	if delayed["count"] != float64(1) || delayed["lowerBound"] != true ||
		stalled["count"] != float64(1) || stalled["lowerBound"] != true {
		t.Fatalf("flag count bounds = %#v", overview)
	}
}

func seedExecutedSummary(t *testing.T, pool *pgxpool.Pool, number byte, sentAt, executedAt time.Time, witnessed bool) {
	t.Helper()
	messageID := fixedBytes(number)
	blockHash := fixedBytes(number + 1)
	execHash := fixedBytes(number + 2)
	readyAt := sentAt.Add(5 * time.Second)
	_, err := pool.Exec(context.Background(), `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, sequence_number,
send_chain_id, send_block_number, send_block_hash, send_log_index, send_tx_hash, sent_at,
source_final, source_ready, source_ready_head_time, source_ready_observed_at, source_ready_witnessed,
exec_chain_id, exec_block_number, exec_block_hash, exec_log_index, exec_tx_hash, exec_time,
exec_success, exec_final, offramp, attempts, failed_attempts, first_attempt_at, last_attempt_at,
ordering_time, created_at, updated_at
) VALUES ($1, 'executed', '2.0', $2::numeric, $3::numeric, $4,
1, $4, $5, 0, $5, $6, true, true, $7, $7, $8,
42161, $4, $9, 0, $9, $10, true, true, $11, 1, 0, $10, $10, $6, $6, $10)`,
		messageID, testSourceSelector.String(), testDestSelector.String(), int64(number), blockHash,
		sentAt, readyAt, witnessed, execHash, executedAt, append(make([]byte, 19), number))
	if err != nil {
		t.Fatalf("insert executed summary %d: %v", number, err)
	}
}
