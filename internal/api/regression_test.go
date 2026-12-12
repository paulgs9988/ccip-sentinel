package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/paulgs9988/ccip-sentinel/db"
)

func TestStoredChainWithoutConfiguredPolicy(t *testing.T) {
	pool, server, httpServer, clock := newMessageTestServer(t)
	sender := append(make([]byte, 19), byte(0xa1))
	receiver := append(make([]byte, 12), sender...)
	seedMessage(t, pool, 161, clock.Now().Add(-4*time.Hour), sender, receiver)
	delete(server.config.Policies, 42161)
	if _, err := pool.Exec(context.Background(), `UPDATE chains SET enabled = false WHERE chain_id = 42161`); err != nil {
		t.Fatalf("disable stored chain: %v", err)
	}

	chains := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/chains", http.StatusOK)
	var stored map[string]any
	for _, raw := range chains["items"].([]any) {
		item := raw.(map[string]any)
		if item["selector"] == testDestSelector.String() {
			stored = item
		}
	}
	if stored == nil {
		t.Fatal("stored chain was not served")
	}
	finality := stored["finality"].(map[string]any)
	if _, present := finality["source"]; present {
		t.Fatalf("unconfigured policy has source: %#v", finality)
	}
	if _, present := finality["expectedFinalitySeconds"]; present {
		t.Fatalf("unconfigured policy has expected finality: %#v", finality)
	}

	list := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages", http.StatusOK)
	item := list["items"].([]any)[0].(map[string]any)
	if item["assessment"].(map[string]any)["reason"] != "destination_not_indexed" {
		t.Fatalf("message assessment = %#v", item["assessment"])
	}
	detail := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages/"+
		hexBytes(fixedBytes(161)), http.StatusOK)
	if detail["expectations"].(map[string]any)["reason"] != "destination_not_indexed" {
		t.Fatalf("message expectations = %#v", detail["expectations"])
	}
	lanes := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/lanes", http.StatusOK)
	lane := lanes["items"].([]any)[0].(map[string]any)
	if lane["dest"].(map[string]any)["indexed"] != false {
		t.Fatalf("lane destination = %#v", lane["dest"])
	}
	if len(lane["versions"].([]any)) != 0 {
		t.Fatalf("lane versions came from messages: %#v", lane["versions"])
	}
	overview := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/stats/overview", http.StatusOK)
	if overview["delayed"].(map[string]any)["lowerBound"] != true ||
		overview["stalled"].(map[string]any)["lowerBound"] != true {
		t.Fatalf("overview bounds = %#v", overview)
	}
}

func TestReadyTimesAreNotInterchanged(t *testing.T) {
	pool, _, httpServer, clock := newMessageTestServer(t)
	sender := append(make([]byte, 19), byte(0xa2))
	receiver := append(make([]byte, 12), sender...)
	sentAt := clock.Now().Add(-4 * time.Hour)
	seedMessage(t, pool, 162, sentAt, sender, receiver)
	headTime := sentAt.Add(30 * time.Minute)
	observedAt := headTime.Add(7 * time.Minute)
	if _, err := pool.Exec(context.Background(), `UPDATE messages
SET source_ready_head_time = $2, source_ready_observed_at = $3 WHERE message_id = $1`,
		fixedBytes(162), headTime, observedAt); err != nil {
		t.Fatalf("set distinct readiness times: %v", err)
	}
	detail := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages/"+
		hexBytes(fixedBytes(162)), http.StatusOK)
	ready := detail["sourceReady"].(map[string]any)
	if ready["readyHeadTime"] != timestamp(headTime) || ready["readyObservedAt"] != timestamp(observedAt) {
		t.Fatalf("readiness times = %#v", ready)
	}
}

func TestNullableLifecyclePointerColumnsAreServed(t *testing.T) {
	pool, _, httpServer, clock := newMessageTestServer(t)
	messageID := fixedBytes(250)
	_, err := pool.Exec(context.Background(), `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, sequence_number,
send_chain_id, send_block_hash, send_log_index, send_tx_hash, sent_at,
source_final, source_ready, attempts, failed_attempts, reorged, anomalies,
ordering_time, created_at, updated_at
) VALUES ($1, 'sent', '2.0', $2::numeric, $3::numeric, 250,
1, $4, 0, $5, $6, false, false, 0, 0, false, '{}', $6, $6, $6)`,
		messageID, testSourceSelector.String(), testDestSelector.String(), fixedBytes(251),
		fixedBytes(252), clock.Now().Add(-time.Hour))
	if err != nil {
		t.Fatalf("insert nullable pointer row: %v", err)
	}
	list := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages?q="+
		hexBytes(messageID), http.StatusOK)
	item := list["items"].([]any)[0].(map[string]any)
	if item["send"] != nil || item["sourceReady"] != nil {
		t.Fatalf("partial send pointer rendered as complete: %#v", item)
	}
	detail := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages/"+
		hexBytes(messageID), http.StatusOK)
	if detail["send"] != nil || detail["sourceReady"] != nil {
		t.Fatalf("partial detail pointer rendered as complete: %#v", detail)
	}
}

func TestStrictParametersAndAPIErrors(t *testing.T) {
	_, _, httpServer, _ := newMessageTestServer(t)
	for _, query := range []string{
		"limit=%2B5", "limit=007", "limit=201", "windowSeconds=%2B60", "windowSeconds=060",
	} {
		path := "/api/v1/lanes?" + query
		if strings.HasPrefix(query, "limit=") {
			path = "/api/v1/messages?" + query
		}
		getObject(t, httpServer.Client(), httpServer.URL+path, http.StatusBadRequest)
	}
	for _, query := range []string{
		"sentAfter=" + url.QueryEscape("2026-12-11T00:00:00,5Z"),
		"sentAfter=2026-12-11T00%3A00%3A00Z&sentBefore=2026-12-11T00%3A00%3A00Z",
		"sentAfter=2026-12-11T00%3A00%3A01Z&sentBefore=2026-12-11T00%3A00%3A00Z",
	} {
		getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages?"+query, http.StatusBadRequest)
	}

	for _, path := range []string{"/api/v1/nope", "/api/v1/messages/", "/api/v1"} {
		func() {
			response := getResponse(t, httpServer.Client(), httpServer.URL+path)
			defer func() { _ = response.Body.Close() }()
			assertProblemResponse(t, response, http.StatusNotFound)
		}()
	}
	for _, path := range []string{"/api/v1/messages", "/api/v1/stream"} {
		request, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
			httpServer.URL+path, nil)
		if err != nil {
			t.Fatalf("new POST request: %v", err)
		}
		response, err := httpServer.Client().Do(request)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		if response.Header.Get("Allow") != "GET, HEAD" {
			t.Fatalf("%s Allow = %q", path, response.Header.Get("Allow"))
		}
		assertProblemResponse(t, response, http.StatusMethodNotAllowed)
		_ = response.Body.Close()
	}
	for _, path := range []string{"/api/v1/messages", "/api/v1/stream"} {
		request, err := http.NewRequestWithContext(context.Background(), http.MethodHead,
			httpServer.URL+path, nil)
		if err != nil {
			t.Fatalf("new HEAD request: %v", err)
		}
		response, err := httpServer.Client().Do(request)
		if err != nil {
			t.Fatalf("HEAD %s: %v", path, err)
		}
		body, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if readErr != nil || response.StatusCode != http.StatusOK || len(body) != 0 {
			t.Fatalf("HEAD %s = %d body %q read error %v", path, response.StatusCode, body, readErr)
		}
	}
}

func TestMetaSchemaVersionComesFromMigrations(t *testing.T) {
	_, _, httpServer, _ := newMessageTestServer(t)
	meta := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/meta", http.StatusOK)
	embedded := expectedSchemaVersion(db.Migrations)
	if meta["schemaVersion"] != float64(embedded) || embedded == 0 {
		t.Fatalf("meta schema version = %#v, embedded = %d", meta["schemaVersion"], embedded)
	}
}

func TestExpectedSchemaVersionUsesGivenFilesystem(t *testing.T) {
	migrations := fstest.MapFS{
		"migrations/0003_first.sql": &fstest.MapFile{Data: []byte("SELECT 3")},
		"migrations/0017_last.sql":  &fstest.MapFile{Data: []byte("SELECT 17")},
		"migrations/0099_note.txt":  &fstest.MapFile{Data: []byte("not a migration")},
	}
	if got := expectedSchemaVersion(migrations); got != 17 {
		t.Fatalf("schema version = %d, want 17", got)
	}
}

func TestPagedListsUseStrictCursorComparisons(t *testing.T) {
	pool, _, httpServer, clock := newMessageTestServer(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO lanes (source_selector, dest_selector, created_at)
VALUES ($1::numeric, 124615329519749607, $2)`, testSourceSelector.String(), clock.Now()); err != nil {
		t.Fatalf("insert second lane: %v", err)
	}
	for index := 0; index < 2; index++ {
		if _, err := pool.Exec(ctx, `INSERT INTO reorgs (
chain_id, detected_at, ancestor_number, ancestor_hash, old_tip_number, old_tip_hash,
new_head_number, new_head_hash, depth, blocks_orphaned, logs_orphaned, beyond_finality
) VALUES (1, $1, 90, $2, 100, $2, 101, $2, 10, 10, 3, false)`,
			clock.Now(), fixedBytes(byte(170+index))); err != nil {
			t.Fatalf("insert reorg: %v", err)
		}
		insertIncident(t, pool, clock.Now().Add(time.Duration(index)*time.Nanosecond))
	}
	for _, path := range []string{"/api/v1/lanes", "/api/v1/reorgs", "/api/v1/incidents"} {
		seen := make(map[string]bool)
		cursor := ""
		ended := false
		for pageNumber := 0; pageNumber < 10; pageNumber++ {
			target := httpServer.URL + path + "?limit=1"
			if cursor != "" {
				target += "&cursor=" + url.QueryEscape(cursor)
			}
			page := getObject(t, httpServer.Client(), target, http.StatusOK)
			items := page["items"].([]any)
			if len(items) != 1 {
				t.Fatalf("%s page %d items = %#v", path, pageNumber, items)
			}
			item := items[0].(map[string]any)
			key := item["id"].(string)
			if seen[key] {
				t.Fatalf("%s returned %s twice", path, key)
			}
			seen[key] = true
			if page["nextCursor"] == nil {
				ended = true
				break
			}
			cursor = page["nextCursor"].(string)
		}
		if !ended || len(seen) != 2 {
			t.Fatalf("%s walk ended=%v rows=%d", path, ended, len(seen))
		}
	}
}

func assertProblemResponse(t *testing.T, response *http.Response, status int) {
	t.Helper()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read problem: %v", err)
	}
	if response.StatusCode != status || response.Header.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("problem response = %d %q %s", response.StatusCode,
			response.Header.Get("Content-Type"), body)
	}
	var problem map[string]any
	if err := json.Unmarshal(body, &problem); err != nil {
		t.Fatalf("decode problem: %v", err)
	}
	if problem["status"] != float64(status) || problem["requestId"] != response.Header.Get("X-Request-Id") {
		t.Fatalf("problem = %#v, headers %v", problem, response.Header)
	}
}
