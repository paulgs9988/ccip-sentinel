package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestStreamRealListenCommitRollbackHeartbeatAndRelease(t *testing.T) {
	pool, server, httpServer, clock := newMessageTestServer(t)
	waitForListener(t, server)
	ctx, cancel := context.WithCancel(context.Background())
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		httpServer.URL+"/api/v1/stream?topics=incident", nil)
	if err != nil {
		t.Fatalf("new stream request: %v", err)
	}
	response, err := httpServer.Client().Do(request)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	reader := bufio.NewReader(response.Body)
	name, data := readSSE(t, reader)
	if name != "resync" || len(data) != 0 {
		t.Fatalf("first event = %s %#v", name, data)
	}

	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("begin rollback transaction: %v", err)
	}
	rolledBackID := insertIncident(t, tx, clock.Now())
	if err := tx.Rollback(context.Background()); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	committedID := insertIncident(t, pool, clock.Now())
	if committedID == rolledBackID {
		t.Fatalf("committed id %d reused rolled-back id", committedID)
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	if err := clock.AwaitWaiters(waitCtx, 2); err != nil {
		t.Fatalf("wait for coalescer and heartbeat: %v", err)
	}
	clock.Advance(server.config.StreamCoalesce)
	name, data = readSSE(t, reader)
	if name != "incident.updated" || data["incidentId"] != fmt.Sprint(committedID) {
		t.Fatalf("committed event = %s %#v", name, data)
	}
	if data["incidentId"] == fmt.Sprint(rolledBackID) {
		t.Fatalf("rolled-back incident was delivered: %#v", data)
	}

	clock.Advance(streamHeartbeat - server.config.StreamCoalesce)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read heartbeat: %v", err)
	}
	if line != ": heartbeat\n" {
		t.Fatalf("heartbeat line = %q", line)
	}
	if _, err := reader.ReadString('\n'); err != nil {
		t.Fatalf("read heartbeat terminator: %v", err)
	}
	cancel()
	_ = response.Body.Close()
	for attempts := 0; attempts < 10_000; attempts++ {
		server.stream.mu.Lock()
		clients := len(server.stream.clients)
		server.stream.mu.Unlock()
		if clients == 0 {
			return
		}
		runtime.Gosched()
	}
	t.Fatal("closed stream was not released")
}

func TestStreamTopicsOverflowAndLimit(t *testing.T) {
	_, server, httpServer, clock := newMessageTestServer(t)
	server.stream.config.StreamMaxClients = 2
	messagesOnly, ok := server.stream.subscribe(map[string]struct{}{"messages": {}})
	if !ok {
		t.Fatal("subscribe messages client")
	}
	defer server.stream.unsubscribe(messagesOnly)
	server.stream.broadcast(streamEvent{Name: "incident.updated", Topic: "incident", Data: object{"incidentId": "1"}})
	server.stream.broadcast(streamEvent{Name: "message.updated", Topic: "messages", Data: object{"messageId": testMessageHex()}})
	select {
	case event := <-messagesOnly.events:
		if event.Name != "message.updated" {
			t.Fatalf("topic event = %s", event.Name)
		}
	default:
		t.Fatal("messages topic received no message event")
	}
	coalesced := streamEvent{Name: "message.updated", Topic: "messages", Key: testMessageHex(),
		Data: object{"messageId": testMessageHex()}}
	server.stream.incoming <- coalesced
	server.stream.incoming <- coalesced
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := clock.AwaitWaiters(waitCtx, 1); err != nil {
		t.Fatalf("wait for coalescer: %v", err)
	}
	clock.Advance(server.config.StreamCoalesce)
	if event := <-messagesOnly.events; event.Name != "message.updated" {
		t.Fatalf("coalesced event = %#v", event)
	}
	if len(messagesOnly.events) != 0 {
		t.Fatalf("duplicate events were not coalesced: %d remain", len(messagesOnly.events))
	}

	overflow, ok := server.stream.subscribe(nil)
	if !ok {
		t.Fatal("subscribe overflow client")
	}
	defer server.stream.unsubscribe(overflow)
	if _, ok := server.stream.subscribe(nil); ok {
		t.Fatal("client above limit was accepted")
	}
	response := getResponse(t, httpServer.Client(), httpServer.URL+"/api/v1/stream")
	body := responseText(t, response)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable || response.Header.Get("Retry-After") == "" {
		t.Fatalf("stream above limit = %d headers %v body %s", response.StatusCode, response.Header, body)
	}
	for index := 0; index <= streamClientBuffer; index++ {
		server.stream.broadcast(streamEvent{Name: "chain.updated", Topic: "chain",
			Key: fmt.Sprint(index), Data: object{"chainSelector": testSourceSelector.String()}})
	}
	if len(overflow.events) != 1 {
		t.Fatalf("overflow buffer length = %d, want 1", len(overflow.events))
	}
	event := <-overflow.events
	if event.Name != "resync" || event.Reason != "overflow" {
		t.Fatalf("overflow event = %#v", event)
	}
	server.stream.unsubscribe(overflow)
	response = getResponse(t, httpServer.Client(), httpServer.URL+"/api/v1/stream")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("replacement stream = %d", response.StatusCode)
	}
	_ = response.Body.Close()
}

type queryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func insertIncident(t *testing.T, db queryRower, at time.Time) int64 {
	t.Helper()
	var id int64
	err := db.QueryRow(context.Background(), `INSERT INTO incidents (
kind, dedup_key, severity, status, title, summary, provenance, data_source,
evidence, opened_at, updated_at
) VALUES ('head_stalled', $1, 'warning', 'open', 'title', 'summary',
'inferred', 'live', '[]', $2, $2) RETURNING id`, fmt.Sprintf("key-%d", at.UnixNano()), at).Scan(&id)
	if err != nil {
		t.Fatalf("insert incident: %v", err)
	}
	return id
}

func waitForListener(t *testing.T, server *Server) {
	t.Helper()
	for attempts := 0; attempts < 100_000; attempts++ {
		server.stream.mu.Lock()
		ready := len(server.stream.selectors) > 0
		server.stream.mu.Unlock()
		if ready {
			return
		}
		runtime.Gosched()
	}
	t.Fatal("notification listener did not become ready")
}

func readSSE(t *testing.T, reader *bufio.Reader) (string, map[string]any) {
	t.Helper()
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read event name: %v", err)
	}
	if !strings.HasPrefix(line, "event: ") {
		t.Fatalf("event line = %q", line)
	}
	name := strings.TrimSpace(strings.TrimPrefix(line, "event: "))
	line, err = reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read event data: %v", err)
	}
	if !strings.HasPrefix(line, "data: ") {
		t.Fatalf("data line = %q", line)
	}
	var data map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(line, "data: "))), &data); err != nil {
		t.Fatalf("decode SSE data: %v", err)
	}
	if _, err := reader.ReadString('\n'); err != nil {
		t.Fatalf("read event terminator: %v", err)
	}
	return name, data
}
