package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

func TestMessagePagingFiltersAndAssessment(t *testing.T) {
	pool, server, httpServer, clock := newMessageTestServer(t)
	address := append(make([]byte, 19), byte(0xaa))
	receiver := append(make([]byte, 12), address...)
	for index := 1; index <= 3; index++ {
		seedMessage(t, pool, byte(index), clock.Now().Add(-time.Duration(4-index)*time.Hour), address, receiver)
	}

	for _, sortName := range []string{"sentAt_desc", "sentAt_asc", "updatedAt_desc"} {
		t.Run(sortName, func(t *testing.T) {
			seen := make(map[string]bool)
			cursor := ""
			ended := false
			for pageNumber := 0; pageNumber < 10; pageNumber++ {
				path := "/api/v1/messages?limit=1&sort=" + sortName
				if cursor != "" {
					path += "&cursor=" + url.QueryEscape(cursor)
				}
				page := getObject(t, httpServer.Client(), httpServer.URL+path, http.StatusOK)
				items := page["items"].([]any)
				if len(items) != 1 {
					t.Fatalf("page items = %d, want 1", len(items))
				}
				id := items[0].(map[string]any)["messageId"].(string)
				if seen[id] {
					t.Fatalf("message %s returned twice", id)
				}
				seen[id] = true
				next := page["nextCursor"]
				if next == nil {
					ended = true
					break
				}
				cursor = next.(string)
			}
			if !ended || len(seen) != 3 {
				t.Fatalf("walk ended=%v and returned %d messages, want 3", ended, len(seen))
			}
		})
	}

	flagPage := getObject(t, httpServer.Client(), httpServer.URL+
		"/api/v1/messages?limit=1&flag=delayed", http.StatusOK)
	if len(flagPage["items"].([]any)) != 1 || flagPage["nextCursor"] == nil {
		t.Fatalf("flag page = %#v", flagPage)
	}
	item := flagPage["items"].([]any)[0].(map[string]any)
	flags := item["flags"].([]any)
	if len(flags) != 1 || flags[0] != "delayed" {
		t.Fatalf("flags = %#v", flags)
	}
	input := core.AssessInput{Version: core.Version20, State: core.StateSourceFinalized,
		SendObserved: true, SentAt: clock.Now().Add(-3 * time.Hour), Ready: true,
		ReadyHeadTime: clock.Now().Add(-2 * time.Hour), ReadyObservedAt: clock.Now().Add(-2 * time.Hour),
		ReadyWitnessed: true, Thresholds: server.config.DefaultThresholds,
		Destination: core.DestinationView{Indexed: true, Status: core.ChainLive,
			SeenUntil: clock.Now(), SeenAt: clock.Now(), LiveFrom: clock.Now().Add(-24 * time.Hour),
			CoverageFrom: clock.Now().Add(-24 * time.Hour)}}
	if !core.AssessMessage(input).Has(core.FlagDelayed) {
		t.Fatal("core assessment is not delayed")
	}

	receiverHex := hexBytes(address)
	assertMessageCount(t, httpServer, "receiver="+receiverHex, 3)
	assertMessageCount(t, httpServer, "q="+receiverHex, 3)
	assertMessageCount(t, httpServer, "q="+testMessageHex(), 1)
	assertMessageCount(t, httpServer, "q="+testTxHex(), 1)
	assertMessageCount(t, httpServer, "txHash="+testTxHex(), 1)
	assertMessageCount(t, httpServer, "sender="+receiverHex, 3)
	assertMessageCount(t, httpServer, "destSelector="+testDestSelector.String(), 3)
	assertMessageCount(t, httpServer, "state=source_finalized", 3)
	assertMessageCount(t, httpServer, "flag=delayed&flag=stalled", 1)
	assertMessageCount(t, httpServer, "sentAfter="+url.QueryEscape(clock.Now().Add(-2*time.Hour).Format(time.RFC3339)), 2)
	assertMessageCount(t, httpServer, "sentBefore="+url.QueryEscape(clock.Now().Add(-2*time.Hour).Format(time.RFC3339)), 1)
	assertMessageCount(t, httpServer, "sourceSelector="+testSourceSelector.String()+
		"&destSelector="+testDestSelector.String()+"&version=2.0&state=source_finalized", 3)
	assertMessageCount(t, httpServer, "sourceSelector="+testSourceSelector.String()+
		"&destSelector="+testDestSelector.String()+"&version=2.0&state=source_finalized"+
		"&sender="+receiverHex+"&receiver="+receiverHex+
		"&sentAfter="+url.QueryEscape(clock.Now().Add(-3*time.Hour).Format(time.RFC3339))+
		"&sentBefore="+url.QueryEscape(clock.Now().Add(-time.Hour).Format(time.RFC3339)), 2)

	server.config.FlagScanLimit = 1
	shortPage := getObject(t, httpServer.Client(), httpServer.URL+
		"/api/v1/messages?limit=2&flag=delayed", http.StatusOK)
	if len(shortPage["items"].([]any)) != 1 || shortPage["nextCursor"] == nil {
		t.Fatalf("short computed-flag page = %#v", shortPage)
	}
	stalledCursor := ""
	stalledCount, stalledPages, emptyWithCursor := 0, 0, false
	stalledEnded := false
	for pageNumber := 0; pageNumber < 10; pageNumber++ {
		path := "/api/v1/messages?limit=2&flag=stalled"
		if stalledCursor != "" {
			path += "&cursor=" + url.QueryEscape(stalledCursor)
		}
		page := getObject(t, httpServer.Client(), httpServer.URL+path, http.StatusOK)
		stalledPages++
		stalledCount += len(page["items"].([]any))
		if len(page["items"].([]any)) == 0 && page["nextCursor"] != nil {
			emptyWithCursor = true
		}
		if page["nextCursor"] == nil {
			stalledEnded = true
			break
		}
		stalledCursor = page["nextCursor"].(string)
	}
	if !stalledEnded || stalledCount != 1 || stalledPages != 3 || !emptyWithCursor {
		t.Fatalf("flag scan walk: ended=%v count=%d pages=%d emptyWithCursor=%v",
			stalledEnded, stalledCount, stalledPages, emptyWithCursor)
	}
	server.config.FlagScanLimit = defaultFlagScanLimit

	detail := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages/"+testMessageHex(), http.StatusOK)
	if detail["sendDetails"] == nil || detail["expectations"].(map[string]any)["reason"] != "assessed" {
		t.Fatalf("detail = %#v", detail)
	}
	if detail["timeline"] == nil || detail["events"] == nil {
		t.Fatalf("detail lacks timeline or events: %#v", detail)
	}

	bad := []string{
		"unknown=x", "sourceSelector=0", "version=1.5", "sender=0x12", "receiver=0x1",
		"txHash=0x12", "sentAfter=2026-12-11T00:00:00%2B01:00", "q=hello", "sort=nope",
		"sort=updatedAt_desc&state=sent", "limit=0",
	}
	for _, query := range bad {
		response := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages?"+query, http.StatusBadRequest)
		if response["status"] != float64(http.StatusBadRequest) {
			t.Fatalf("bad query %q response = %#v", query, response)
		}
	}

	cursor := flagPage["nextCursor"].(string)
	getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages?limit=1&flag=stalled&cursor="+
		url.QueryEscape(cursor), http.StatusBadRequest)
}

func TestComputedFlagFetchesNoMoreThanPageNeeds(t *testing.T) {
	seedPool, databaseURL := testkit.NewDBURL(t)
	now := time.Date(2026, 12, 11, 10, 45, 0, 0, time.UTC)
	testkit.SeedChain(t, seedPool, testkit.ChainSeed{ChainID: 1, Selector: testSourceSelector,
		Name: "source", DisplayName: "Source", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	testkit.SeedChain(t, seedPool, testkit.ChainSeed{ChainID: 42161, Selector: testDestSelector,
		Name: "dest", DisplayName: "Dest", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	seedAPIState(t, seedPool, now)
	sender := append(make([]byte, 19), byte(0x83))
	receiver := append(make([]byte, 12), sender...)
	for number := byte(83); number < 88; number++ {
		seedMessage(t, seedPool, number, now.Add(-4*time.Hour), sender, receiver)
	}

	tracer := &queryPlanTracer{}
	poolConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatalf("parse traced pool config: %v", err)
	}
	poolConfig.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(context.Background(), poolConfig)
	if err != nil {
		t.Fatalf("open traced pool: %v", err)
	}
	t.Cleanup(pool.Close)
	config := DefaultConfig()
	config.Policies = map[core.ChainID]PolicyConfig{
		1:     {Source: "preset", ExpectedFinalitySeconds: 900},
		42161: {Source: "preset", ExpectedFinalitySeconds: 900},
	}
	server, err := New(pool, testkit.NewClock(now), config, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("new traced server: %v", err)
	}
	t.Cleanup(server.Close)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)

	page := getObject(t, httpServer.Client(), httpServer.URL+
		"/api/v1/messages?limit=1&flag=delayed", http.StatusOK)
	if len(page["items"].([]any)) != 1 {
		t.Fatalf("flag page = %#v", page)
	}
	fetches := 0
	for _, query := range tracer.snapshot() {
		if !strings.Contains(query.SQL, "ORDER BY m.ordering_time DESC, m.message_id DESC") {
			continue
		}
		fetches++
		if len(query.Args) == 0 {
			t.Fatalf("message fetch has no limit argument: %s", query.SQL)
		}
		limit, ok := query.Args[len(query.Args)-1].(int)
		if !ok || limit > 2 {
			t.Fatalf("message fetch limit = %#v, want at most 2", query.Args[len(query.Args)-1])
		}
	}
	if fetches == 0 {
		t.Fatal("no computed-flag message fetch was captured")
	}
}

func TestSeededAssessMessageAgreement(t *testing.T) {
	pool, server, httpServer, clock := newMessageTestServer(t)
	// #nosec G404 -- deterministic test data is intentional.
	random := rand.New(rand.NewPCG(0x5eed, 0xcc1f))
	sender := append(make([]byte, 19), byte(0xaa))
	receiver := append(make([]byte, 12), sender...)
	expected := make(map[string]bool, 100)
	for number := byte(1); number <= 100; number++ {
		age := 31*time.Minute + time.Duration(random.Int64N(int64(6*time.Hour-31*time.Minute)))
		sentAt := clock.Now().Add(-age)
		seedMessage(t, pool, number, sentAt, sender, receiver)
		assessment := core.AssessMessage(core.AssessInput{
			Version: core.Version20, State: core.StateSourceFinalized,
			SendObserved: true, SentAt: sentAt, Ready: true,
			ReadyHeadTime: sentAt.Add(30 * time.Minute), ReadyObservedAt: sentAt.Add(30 * time.Minute),
			ReadyWitnessed: true, Thresholds: server.config.DefaultThresholds,
			Destination: core.DestinationView{Indexed: true, Status: core.ChainLive,
				SeenUntil: clock.Now(), SeenAt: clock.Now(), LiveFrom: clock.Now().Add(-24 * time.Hour),
				CoverageFrom: clock.Now().Add(-24 * time.Hour)},
		})
		expected[hexBytes(fixedBytes(number))] = assessment.Has(core.FlagDelayed)
	}
	page := getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/messages?limit=200", http.StatusOK)
	items := page["items"].([]any)
	if len(items) != len(expected) || page["nextCursor"] != nil {
		t.Fatalf("assessment comparison page = %#v", page)
	}
	for _, raw := range items {
		item := raw.(map[string]any)
		actual := false
		for _, flag := range item["flags"].([]any) {
			actual = actual || flag == string(core.FlagDelayed)
		}
		id := item["messageId"].(string)
		if actual != expected[id] {
			t.Fatalf("message %s delayed=%v, core delayed=%v", id, actual, expected[id])
		}
	}
}

func TestMessageSummaryEveryAssessmentReason(t *testing.T) {
	_, server, _, clock := newMessageTestServer(t)
	now := clock.Now()
	blockNumber, logIndex := int64(10), int64(0)
	finalityMode := "finalized"
	sentAt := now.Add(-4 * time.Hour)
	readyAt := now.Add(-3 * time.Hour)
	baseRecord := messageRecord{
		MessageID: fixedBytes(201), State: core.StateSourceFinalized, Version: core.Version20,
		SourceSelector: testSourceSelector.String(), DestSelector: testDestSelector.String(),
		SendChainID: new(int64), SendBlockNumber: &blockNumber, SendBlockHash: fixedBytes(202),
		SendLogIndex: &logIndex, SendTxHash: fixedBytes(203), SentAt: &sentAt,
		FinalityMode: &finalityMode, SourceReady: true, ReadyHeadTime: &readyAt,
		ReadyObservedAt: &readyAt, ReadyWitnessed: true, OrderingTime: sentAt, UpdatedAt: now,
	}
	chains := map[string]chainRecord{
		testSourceSelector.String(): {Selector: testSourceSelector.String(), Policy: object{}},
		testDestSelector.String():   {Selector: testDestSelector.String()},
	}
	baseView := core.DestinationView{Indexed: true, Status: core.ChainLive,
		SeenUntil: now, SeenAt: now, LiveFrom: now.Add(-24 * time.Hour), CoverageFrom: now.Add(-24 * time.Hour)}
	tests := []struct {
		reason core.AssessmentReason
		alter  func(*messageRecord, *core.DestinationView)
	}{
		{core.AssessExecuted, func(record *messageRecord, _ *core.DestinationView) { record.State = core.StateExecuted }},
		{core.AssessOrphaned, func(record *messageRecord, _ *core.DestinationView) { record.State = core.StateOrphaned }},
		{core.AssessSendNotObserved, func(record *messageRecord, _ *core.DestinationView) { record.SendChainID = nil }},
		{core.AssessNotReady, func(record *messageRecord, _ *core.DestinationView) {
			record.State, record.SourceReady = core.StateSent, false
		}},
		{core.AssessDestinationNotIndexed, func(_ *messageRecord, view *core.DestinationView) { view.Indexed = false }},
		{core.AssessDestinationNotLive, func(_ *messageRecord, view *core.DestinationView) { view.Status = core.ChainDegraded }},
		{core.AssessDestinationIncomplete, func(_ *messageRecord, view *core.DestinationView) { view.Incomplete = true }},
		{core.AssessBeforeCoverage, func(record *messageRecord, view *core.DestinationView) {
			view.LiveFrom = record.SentAt.Add(time.Minute)
		}},
		{core.AssessDestinationCatchingUp, func(record *messageRecord, view *core.DestinationView) {
			view.CoverageFrom = record.SentAt.Add(time.Minute)
		}},
		{core.AssessAssessed, func(_ *messageRecord, _ *core.DestinationView) {}},
	}
	for _, test := range tests {
		t.Run(string(test.reason), func(t *testing.T) {
			record, view := baseRecord, baseView
			test.alter(&record, &view)
			_, assessment, err := server.messageSummary(record, chains, map[string]destinationInfo{
				record.SourceSelector + "-" + record.DestSelector: {View: view},
			})
			if err != nil {
				t.Fatalf("message summary: %v", err)
			}
			if assessment.Reason != test.reason {
				t.Fatalf("reason = %s, want %s", assessment.Reason, test.reason)
			}
		})
	}
}

func newMessageTestServer(t *testing.T) (*pgxpool.Pool, *Server, *httptest.Server, *testkit.Clock) {
	return newMessageTestServerWithConfig(t, nil)
}

func newMessageTestServerWithConfig(t *testing.T, configure func(*Config)) (
	*pgxpool.Pool, *Server, *httptest.Server, *testkit.Clock,
) {
	t.Helper()
	pool := testkit.NewDB(t)
	now := time.Date(2026, 12, 11, 10, 45, 0, 0, time.UTC)
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 1, Selector: testSourceSelector,
		Name: "source", DisplayName: "Source", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 42161, Selector: testDestSelector,
		Name: "dest", DisplayName: "Dest", DataSource: "live", FinalityMode: core.FinalityByTag,
		SafeTag: true, UpdatedAt: now})
	seedAPIState(t, pool, now)
	clock := testkit.NewClock(now)
	config := DefaultConfig()
	config.Meta = MetaConfig{Version: "test", Commit: "abc", BuiltAt: now.Add(-time.Hour), StartedAt: now}
	config.Policies = map[core.ChainID]PolicyConfig{
		1:     {Source: "preset", ExpectedFinalitySeconds: 900},
		42161: {Source: "preset", ExpectedFinalitySeconds: 900},
	}
	if configure != nil {
		configure(&config)
	}
	server, err := New(pool, clock, config, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	t.Cleanup(server.Close)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	return pool, server, httpServer, clock
}

func seedMessage(t *testing.T, pool *pgxpool.Pool, number byte, sentAt time.Time, sender, receiver []byte) {
	t.Helper()
	ctx := context.Background()
	messageID := fixedBytes(number)
	blockHash := fixedBytes(number + 10)
	txHash := fixedBytes(number + 20)
	onRamp := append(make([]byte, 19), number)
	feeToken := append(make([]byte, 19), 0xf0+number)
	readyAt := sentAt.Add(30 * time.Minute)
	_, err := pool.Exec(ctx, `INSERT INTO message_sends (
chain_id, block_hash, log_index, block_number, block_time, tx_hash, onramp, version,
message_id, source_selector, dest_selector, body_decoded, sequence_number, sender,
receiver, fee_token, fee_amount, finality_mode, finality_depth, finality_raw,
token_transfers, payload_length, canonical, final, ready, ready_by,
ready_block_number, ready_head_time, ready_observed_at, ready_witnessed,
observed_at, observed_source
) VALUES (1, $1, 0, $2, $3, $4, $5, '2.0', $6, $7::numeric, $8::numeric,
true, $9, $10, $11, $12, 100, 'finalized', 0, decode('00000000','hex'),
'[]', 0, true, true, true, 'finalized', $2, $13, $13, true, $13, 'live')`,
		blockHash, int64(number), sentAt, txHash, onRamp, messageID, testSourceSelector.String(),
		testDestSelector.String(), int64(number), sender, receiver, feeToken, readyAt)
	if err != nil {
		t.Fatalf("insert send: %v", err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, sequence_number, sender, receiver,
send_chain_id, send_block_number, send_block_hash, send_log_index, send_tx_hash, sent_at,
onramp, finality_mode, finality_depth, source_final, source_ready, source_ready_head_time,
source_ready_observed_at, source_ready_witnessed, attempts, failed_attempts, reorged,
anomalies, ordering_time, created_at, updated_at
) VALUES ($1, 'source_finalized', '2.0', $2::numeric, $3::numeric, $4, $5, $6,
1, $4, $7, 0, $8, $9, $10, 'finalized', 0, true, true, $11, $11, true,
0, 0, false, '{}', $9, $9, $11)`, messageID, testSourceSelector.String(),
		testDestSelector.String(), int64(number), sender, receiver, blockHash, txHash, sentAt,
		onRamp, readyAt)
	if err != nil {
		t.Fatalf("insert message: %v", err)
	}
}

func assertMessageCount(t *testing.T, server *httptest.Server, query string, want int) {
	t.Helper()
	page := getObject(t, server.Client(), server.URL+"/api/v1/messages?"+query, http.StatusOK)
	if len(page["items"].([]any)) != want {
		t.Fatalf("query %q returned %#v", query, page)
	}
}

func getObject(t *testing.T, client *http.Client, target string, status int) map[string]any {
	t.Helper()
	response := getResponse(t, client, target)
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read %s: %v", target, err)
	}
	if response.StatusCode != status {
		t.Fatalf("GET %s = %d, want %d, body %s", target, response.StatusCode, status, body)
	}
	var value map[string]any
	if err := json.Unmarshal(body, &value); err != nil {
		t.Fatalf("decode %s: %v (body %s)", target, err, body)
	}
	return value
}

func fixedBytes(last byte) []byte {
	value := make([]byte, 32)
	value[31] = last
	return value
}

func testMessageHex() string { return fmt.Sprintf("0x%064x", 1) }

func testTxHex() string { return fmt.Sprintf("0x%064x", 21) }

func getResponse(t *testing.T, client *http.Client, target string) *http.Response {
	t.Helper()
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, target, nil)
	if err != nil {
		t.Fatalf("new GET request for %s: %v", target, err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	return response
}

func responseText(t *testing.T, response *http.Response) string {
	t.Helper()
	body, _ := io.ReadAll(response.Body)
	return strings.TrimSpace(string(body))
}
