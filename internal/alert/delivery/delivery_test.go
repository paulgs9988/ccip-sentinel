package delivery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	rand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	incidentstore "github.com/paulgs9988/ccip-sentinel/internal/incident"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

var deliveryTestStart = time.Date(2026, 12, 11, 12, 30, 0, 123000000, time.UTC)

type fixture struct {
	pool      *pgxpool.Pool
	clock     *testkit.Clock
	outbox    *coord.Outbox
	incidents *incidentstore.Store
	service   *Service
}

func newFixture(t *testing.T, channels []Channel, logger *slog.Logger) *fixture {
	t.Helper()
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(deliveryTestStart)
	outbox := coord.NewOutbox(pool, clock, nil)
	service, err := New(pool, outbox, channels, testConfig(), clock,
		newTestRandom(), logger, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &fixture{
		pool:      pool,
		clock:     clock,
		outbox:    outbox,
		incidents: incidentstore.NewStore(pool, outbox, nil),
		service:   service,
	}
}

func testConfig() Config {
	return Config{
		ConsumerPrefix:    "delivery-test",
		PollInterval:      time.Second,
		OutboxVisibility:  time.Minute,
		DeliveryTimeout:   10 * time.Second,
		OutboxMaxAttempts: 3,
		BaseBackoff:       2 * time.Second,
		MaxBackoff:        30 * time.Second,
		MaxResponseBytes:  1024,
	}
}

func newTestRandom() *rand.Rand {
	// #nosec G404 -- retry jitter must be deterministic in tests.
	return rand.New(rand.NewPCG(11, 29))
}

func incidentValue(key string, severity core.Severity, source core.DataSource, at time.Time) core.Incident {
	return core.Incident{
		Kind:       core.IncidentMessagesDelayed,
		Key:        key,
		Severity:   severity,
		Title:      "Messages delayed",
		Summary:    "Messages have exceeded the configured threshold.",
		Provenance: core.Inferred,
		DataSource: source,
		LaneID:     "1-2",
		Evidence:   []core.Evidence{{Label: "count", Value: "2", Href: "/api/v1/messages"}},
		At:         at,
	}
}

func openIncident(t *testing.T, f *fixture, value core.Incident) int64 {
	t.Helper()
	var id int64
	err := store.InTx(context.Background(), f.pool, func(tx pgx.Tx) error {
		var err error
		id, _, err = f.incidents.Open(context.Background(), tx, value)
		return err
	})
	if err != nil {
		t.Fatalf("open incident: %v", err)
	}
	return id
}

func resolveIncident(t *testing.T, f *fixture, kind core.IncidentKind, key string, resolution core.IncidentResolution, at time.Time) {
	t.Helper()
	if err := store.InTx(context.Background(), f.pool, func(tx pgx.Tx) error {
		_, err := f.incidents.Resolve(context.Background(), tx, kind, key, resolution, at)
		return err
	}); err != nil {
		t.Fatalf("resolve incident: %v", err)
	}
}

func claimOne(t *testing.T, outbox core.Outbox, consumer, topic string) core.OutboxMessage {
	t.Helper()
	messages, err := outbox.Claim(context.Background(), consumer, topic, 1, time.Minute)
	if err != nil {
		t.Fatalf("claim %s: %v", topic, err)
	}
	if len(messages) != 1 {
		t.Fatalf("claim %s returned %d messages", topic, len(messages))
	}
	return messages[0]
}

type skippedAckOutbox struct {
	core.Outbox
	skip atomic.Bool
}

func (o *skippedAckOutbox) Ack(ctx context.Context, consumer string, ids ...int64) (int, error) {
	if o.skip.CompareAndSwap(true, false) {
		return 0, nil
	}
	return o.Outbox.Ack(ctx, consumer, ids...)
}

func TestRoutingIsAtomicIdempotentAndFiltered(t *testing.T) {
	channels := []Channel{
		{Name: "severity", Type: ChannelLog, Filter: Filter{MinSeverity: core.SeverityWarning}},
		{Name: "kind", Type: ChannelLog, Filter: Filter{Kinds: []core.IncidentKind{core.IncidentMessagesDelayed}}},
		{Name: "source", Type: ChannelLog, Filter: Filter{DataSources: []core.DataSource{core.DataLive}}},
	}
	f := newFixture(t, channels, nil)
	openIncident(t, f, incidentValue("route", core.SeverityWarning, core.DataSimulated, f.clock.Now()))

	crashOutbox := &skippedAckOutbox{Outbox: f.outbox}
	crashOutbox.skip.Store(true)
	f.service.outbox = crashOutbox
	first := claimOne(t, f.outbox, "router-first", incidentTopic)
	if err := f.service.route(context.Background(), "router-first", first); err != nil {
		t.Fatalf("first route: %v", err)
	}
	assertAlertTopics(t, f.pool, []string{"alert/kind", "alert/severity"})

	f.clock.Advance(time.Minute)
	second := claimOne(t, f.outbox, "router-second", incidentTopic)
	if err := f.service.route(context.Background(), "router-second", second); err != nil {
		t.Fatalf("second route: %v", err)
	}
	assertAlertTopics(t, f.pool, []string{"alert/kind", "alert/severity"})
}

func TestEachRoutingFilterAcceptsItsBoundary(t *testing.T) {
	tests := []struct {
		name   string
		filter Filter
		kind   core.IncidentKind
		level  core.Severity
		source core.DataSource
		want   bool
	}{
		{name: "minimum severity boundary", filter: Filter{MinSeverity: core.SeverityWarning}, kind: core.IncidentHeadStalled, level: core.SeverityWarning, source: core.DataLive, want: true},
		{name: "below minimum", filter: Filter{MinSeverity: core.SeverityCritical}, kind: core.IncidentHeadStalled, level: core.SeverityWarning, source: core.DataLive},
		{name: "listed kind", filter: Filter{Kinds: []core.IncidentKind{core.IncidentHeadStalled}}, kind: core.IncidentHeadStalled, level: core.SeverityInfo, source: core.DataLive, want: true},
		{name: "unlisted kind", filter: Filter{Kinds: []core.IncidentKind{core.IncidentLaneCursed}}, kind: core.IncidentHeadStalled, level: core.SeverityCritical, source: core.DataLive},
		{name: "listed source", filter: Filter{DataSources: []core.DataSource{core.DataSimulated}}, kind: core.IncidentHeadStalled, level: core.SeverityInfo, source: core.DataSimulated, want: true},
		{name: "unlisted source", filter: Filter{DataSources: []core.DataSource{core.DataLive}}, kind: core.IncidentHeadStalled, level: core.SeverityCritical, source: core.DataSimulated},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := test.filter.accepts(test.kind, test.level, test.source); got != test.want {
				t.Fatalf("accepts = %v, want %v", got, test.want)
			}
		})
	}
}

func assertAlertTopics(t *testing.T, pool *pgxpool.Pool, want []string) {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT topic FROM outbox WHERE topic LIKE 'alert/%' ORDER BY topic`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var topic string
		if err := rows.Scan(&topic); err != nil {
			t.Fatal(err)
		}
		got = append(got, topic)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("alert topics = %v, want %v", got, want)
	}
}

type capturedWebhook struct {
	body       []byte
	headers    http.Header
	requestURI string
}

func newLocalServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	return server
}

func TestWebhookNotificationsMatchPublishedShapeAndHeaders(t *testing.T) {
	captures := make(chan capturedWebhook, 8)
	secret := "signing-value"
	server := newLocalServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		captures <- capturedWebhook{body: body, headers: request.Header.Clone(), requestURI: request.RequestURI}
		writer.WriteHeader(http.StatusNoContent)
	}))
	channel := Channel{Name: "ops", Type: ChannelWebhook, URL: Secret(server.URL + "/notify"), SigningSecret: Secret(secret)}
	f := newFixture(t, []Channel{channel}, nil)

	types := []core.IncidentTransition{core.IncidentOpened, core.IncidentEscalated, core.IncidentResolved, core.IncidentResolved}
	resolutions := []*core.IncidentResolution{nil, nil, resolutionPointer(core.ResolutionCleared), resolutionPointer(core.ResolutionExpired)}
	for _, source := range []core.DataSource{core.DataLive, core.DataSimulated} {
		for index, transition := range types {
			key := string(source) + "-" + string(transition) + "-" + strconvForTest(index)
			at := f.clock.Now().Add(time.Duration(index+1) * time.Minute)
			id := openIncident(t, f, incidentValue(key, core.SeverityInfo, source, f.clock.Now()))
			severity := core.SeverityInfo
			if transition == core.IncidentEscalated {
				value := incidentValue(key, core.SeverityWarning, source, at)
				openIncident(t, f, value)
				severity = core.SeverityWarning
			}
			if resolutions[index] != nil {
				resolveIncident(t, f, core.IncidentMessagesDelayed, key, *resolutions[index], at)
			}
			event := alertEvent{IncidentID: id, Transition: transition, Severity: severity, TransitionAt: at}
			messageKey := key + "/transition"
			enqueueAlert(t, f, messageKey, event)
			message := claimOne(t, f.outbox, "sender-"+key, alertTopic(channel.Name))
			if err := f.service.send(context.Background(), "sender-"+key, channel, message); err != nil {
				t.Fatalf("send: %v", err)
			}
			capture := <-captures
			assertPublishedNotification(t, capture.body, transition, resolutions[index], source)
			if capture.headers.Get("Content-Type") != "application/json" {
				t.Fatalf("Content-Type = %q", capture.headers.Get("Content-Type"))
			}
			if capture.headers.Get("Idempotency-Key") != alertTopic(channel.Name)+"/"+messageKey {
				t.Fatalf("unexpected idempotency key")
			}
			mac := hmac.New(sha256.New, []byte(secret))
			_, _ = mac.Write(capture.body)
			wantSignature := "sha256=" + hex.EncodeToString(mac.Sum(nil))
			if !hmac.Equal([]byte(capture.headers.Get("X-Sentinel-Signature")), []byte(wantSignature)) {
				t.Fatalf("signature did not verify")
			}
			if capture.requestURI != "/notify" {
				t.Fatalf("request URI = %q", capture.requestURI)
			}
		}
	}
}

func resolutionPointer(value core.IncidentResolution) *core.IncidentResolution { return &value }

func strconvForTest(value int) string { return strconv.Itoa(value) }

func enqueueAlert(t *testing.T, f *fixture, key string, event alertEvent) {
	t.Helper()
	if err := store.InTx(context.Background(), f.pool, func(tx pgx.Tx) error {
		return f.outbox.Enqueue(context.Background(), tx, alertTopic("ops"), key, event)
	}); err != nil {
		t.Fatalf("enqueue alert: %v", err)
	}
}

func assertPublishedNotification(
	t *testing.T,
	body []byte,
	transition core.IncidentTransition,
	resolution *core.IncidentResolution,
	source core.DataSource,
) {
	t.Helper()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("notification is not JSON: %v", err)
	}
	for _, key := range []string{"version", "transition", "transitionAt", "resolution", "incident", "dataSource"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("notification lacks required field %q", key)
		}
	}
	if len(raw) != 6 {
		t.Fatalf("notification has additional properties: %s", body)
	}
	var notification Notification
	if err := decodeStrict(body, &notification); err != nil {
		t.Fatalf("decode notification: %v", err)
	}
	if notification.Version != 1 || notification.Transition != transition || notification.DataSource != source {
		t.Fatalf("notification identity fields do not match")
	}
	if !strings.HasSuffix(notification.TransitionAt, "Z") {
		t.Fatalf("transition time is not UTC")
	}
	if (notification.Resolution == nil) != (resolution == nil) {
		t.Fatalf("notification resolution presence is wrong")
	}
	if resolution != nil && *notification.Resolution != *resolution {
		t.Fatalf("notification resolution = %q", *notification.Resolution)
	}
	incidentJSON := raw["incident"]
	var incidentRaw map[string]json.RawMessage
	if err := json.Unmarshal(incidentJSON, &incidentRaw); err != nil {
		t.Fatalf("incident is not an object: %v", err)
	}
	for _, key := range []string{"id", "kind", "severity", "status", "resolution", "title", "summary", "provenance", "dataSource", "openedAt", "updatedAt", "evidence"} {
		if _, ok := incidentRaw[key]; !ok {
			t.Fatalf("incident lacks required field %q", key)
		}
	}
	allowed := map[string]bool{"id": true, "kind": true, "severity": true, "status": true, "resolution": true, "title": true, "summary": true, "provenance": true, "dataSource": true, "chainSelector": true, "laneId": true, "messageId": true, "openedAt": true, "updatedAt": true, "resolvedAt": true, "evidence": true}
	for key := range incidentRaw {
		if !allowed[key] {
			t.Fatalf("incident has additional property %q", key)
		}
	}
}

func TestWebhookOutcomeRulesAndRedirects(t *testing.T) {
	var requests atomic.Int32
	server := newLocalServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		status, _ := strconvParseTest(strings.TrimPrefix(request.URL.Path, "/"))
		if status == http.StatusMovedPermanently {
			writer.Header().Set("Location", "/200")
		}
		writer.WriteHeader(status)
	}))
	channel := Channel{Name: "ops", Type: ChannelWebhook, URL: Secret(server.URL + "/200")}
	f := newFixture(t, []Channel{channel}, nil)
	notification := sampleNotification()
	message := core.OutboxMessage{Topic: alertTopic("ops"), Key: "1/opened"}

	tests := []struct {
		status int
		want   deliveryResult
	}{
		{status: 200, want: resultOK}, {status: 201, want: resultOK}, {status: 204, want: resultOK}, {status: 299, want: resultOK},
		{status: 408, want: resultRetry}, {status: 429, want: resultRetry}, {status: 500, want: resultRetry}, {status: 503, want: resultRetry},
		{status: 301, want: resultPermanent}, {status: 400, want: resultPermanent}, {status: 404, want: resultPermanent},
	}
	for _, test := range tests {
		channel.URL = Secret(server.URL + "/" + strconvItoaTest(test.status))
		before := requests.Load()
		got := f.service.deliver(context.Background(), channel, message, notification)
		if got.result != test.want {
			t.Fatalf("status %d result = %v, want %v", test.status, got.result, test.want)
		}
		if requests.Load() != before+1 {
			t.Fatalf("status %d caused a redirect follow", test.status)
		}
	}

	closedListener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedURL := "http://" + closedListener.Addr().String()
	if err := closedListener.Close(); err != nil {
		t.Fatal(err)
	}
	channel.URL = Secret(closedURL)
	if got := f.service.deliver(context.Background(), channel, message, notification); got.result != resultRetry || got.reason != "webhook connection failed" {
		t.Fatalf("refused connection result = %#v", got)
	}

	f.service.client.Transport = roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})
	if got := f.service.deliver(context.Background(), channel, message, notification); got.result != resultRetry || got.reason != "webhook request timed out" {
		t.Fatalf("timeout result = %#v", got)
	}
}

func strconvParseTest(value string) (int, error) {
	var result int
	_, err := fmtSscanTest(value, &result)
	return result, err
}

func fmtSscanTest(value string, result *int) (int, error) {
	return fmt.Sscan(value, result)
}

func strconvItoaTest(value int) string { return strconv.Itoa(value) }

func sampleNotification() Notification {
	return Notification{
		Version:      1,
		Transition:   core.IncidentOpened,
		TransitionAt: formatTime(deliveryTestStart),
		Incident: Incident{
			ID: "1", Kind: core.IncidentMessagesDelayed, Severity: core.SeverityWarning,
			Status: "open", Title: "title", Summary: "summary", Provenance: core.Inferred,
			DataSource: core.DataLive, OpenedAt: formatTime(deliveryTestStart),
			UpdatedAt: formatTime(deliveryTestStart), Evidence: []core.Evidence{},
		},
		DataSource: core.DataLive,
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (function roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return function(request)
}

func TestRetrySchedulingRetryAfterAndBurial(t *testing.T) {
	status := atomic.Int32{}
	status.Store(http.StatusInternalServerError)
	retryAfter := atomic.Pointer[string]{}
	server := newLocalServer(t, http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if value := retryAfter.Load(); value != nil {
			writer.Header().Set("Retry-After", *value)
		}
		writer.WriteHeader(int(status.Load()))
	}))
	channel := Channel{Name: "ops", Type: ChannelWebhook, URL: Secret(server.URL)}
	f := newFixture(t, []Channel{channel}, nil)
	f.service.config.OutboxMaxAttempts = 4
	id := openIncident(t, f, incidentValue("retry", core.SeverityWarning, core.DataLive, f.clock.Now()))
	event := alertEvent{IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityWarning, TransitionAt: f.clock.Now()}
	enqueueAlert(t, f, "retry", event)
	message := claimOne(t, f.outbox, "retry-sender", alertTopic("ops"))
	expectedRandom := newTestRandom().Int64N(int64(testConfig().BaseBackoff))
	if err := f.service.send(context.Background(), "retry-sender", channel, message); err != nil {
		t.Fatal(err)
	}
	assertOutboxState(t, f.pool, "retry", false, f.clock.Now().Add(time.Duration(expectedRandom)), "HTTP 500")

	f.clock.Advance(testConfig().BaseBackoff)
	seconds := "12"
	retryAfter.Store(&seconds)
	message = claimOne(t, f.outbox, "retry-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "retry-sender", channel, message); err != nil {
		t.Fatal(err)
	}
	assertOutboxState(t, f.pool, "retry", false, f.clock.Now().Add(12*time.Second), "HTTP 500")

	f.clock.Advance(12 * time.Second)
	httpDateDelay := 20 * time.Second
	httpDate := f.clock.Now().Add(httpDateDelay).Format(http.TimeFormat)
	retryAfter.Store(&httpDate)
	message = claimOne(t, f.outbox, "retry-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "retry-sender", channel, message); err != nil {
		t.Fatal(err)
	}
	parsedHTTPDate, err := http.ParseTime(httpDate)
	if err != nil {
		t.Fatal(err)
	}
	assertOutboxState(t, f.pool, "retry", false, parsedHTTPDate, "HTTP 500")

	f.clock.Advance(httpDateDelay)
	message = claimOne(t, f.outbox, "retry-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "retry-sender", channel, message); err != nil {
		t.Fatal(err)
	}
	assertOutboxState(t, f.pool, "retry", true, time.Time{}, "HTTP 500")

	retryAfter.Store(nil)
	status.Store(http.StatusBadRequest)
	id = openIncident(t, f, incidentValue("bad", core.SeverityInfo, core.DataLive, f.clock.Now()))
	enqueueAlert(t, f, "bad", alertEvent{IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityInfo, TransitionAt: f.clock.Now()})
	message = claimOne(t, f.outbox, "bad-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "bad-sender", channel, message); err != nil {
		t.Fatal(err)
	}
	assertOutboxState(t, f.pool, "bad", true, time.Time{}, "HTTP 400")
}

func assertOutboxState(t *testing.T, pool *pgxpool.Pool, key string, buried bool, available time.Time, reason string) {
	t.Helper()
	var buriedAt *time.Time
	var availableAt time.Time
	var lastError string
	if err := pool.QueryRow(context.Background(), `SELECT buried_at, available_at, last_error FROM outbox WHERE topic = 'alert/ops' AND dedup_key = $1`, key).Scan(&buriedAt, &availableAt, &lastError); err != nil {
		t.Fatal(err)
	}
	if (buriedAt != nil) != buried {
		t.Fatalf("buried = %v, want %v", buriedAt != nil, buried)
	}
	if !available.IsZero() && !availableAt.Equal(available.Truncate(time.Microsecond)) {
		t.Fatalf("available_at = %s, want %s", availableAt, available)
	}
	if lastError != reason {
		t.Fatalf("last_error = %q, want %q", lastError, reason)
	}
}

func TestRetryReadsCurrentIncidentWithOriginalTransition(t *testing.T) {
	bodies := make(chan []byte, 2)
	requests := atomic.Int32{}
	server := newLocalServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		bodies <- body
		if requests.Add(1) == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writer.WriteHeader(http.StatusNoContent)
	}))
	channel := Channel{Name: "ops", Type: ChannelWebhook, URL: Secret(server.URL)}
	f := newFixture(t, []Channel{channel}, nil)
	id := openIncident(t, f, incidentValue("current", core.SeverityWarning, core.DataLive, f.clock.Now()))
	transitionAt := f.clock.Now().Add(-time.Minute)
	enqueueAlert(t, f, "current", alertEvent{IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityWarning, TransitionAt: transitionAt})
	message := claimOne(t, f.outbox, "current-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "current-sender", channel, message); err != nil {
		t.Fatal(err)
	}
	<-bodies
	updated := incidentValue("current", core.SeverityWarning, core.DataLive, f.clock.Now())
	updated.Title = "Current title"
	openIncident(t, f, updated)
	f.clock.Advance(testConfig().MaxBackoff)
	message = claimOne(t, f.outbox, "current-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "current-sender", channel, message); err != nil {
		t.Fatal(err)
	}
	var notification Notification
	if err := json.Unmarshal(<-bodies, &notification); err != nil {
		t.Fatal(err)
	}
	if notification.Incident.Title != "Current title" || notification.Transition != core.IncidentOpened || notification.TransitionAt != formatTime(transitionAt) {
		t.Fatalf("retry did not combine current incident with original transition")
	}
}

func TestSecretsAreRedactedEverywhere(t *testing.T) {
	const marker = "DO-NOT-LEAK-MARKER"
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	server := newLocalServer(t, http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusInternalServerError)
	}))
	channel := Channel{
		Name: "ops", Type: ChannelWebhook,
		URL: Secret(server.URL + "/" + marker), SigningSecret: Secret(marker + "-secret"),
	}
	f := newFixture(t, []Channel{channel}, logger)
	id := openIncident(t, f, incidentValue("secret", core.SeverityInfo, core.DataLive, f.clock.Now()))
	enqueueAlert(t, f, "secret", alertEvent{IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityInfo, TransitionAt: f.clock.Now()})
	message := claimOne(t, f.outbox, "secret-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "secret-sender", channel, message); err != nil && strings.Contains(err.Error(), marker) {
		t.Fatalf("delivery error exposed a secret marker")
	}
	var lastError string
	if err := f.pool.QueryRow(context.Background(), `SELECT last_error FROM outbox WHERE topic = 'alert/ops' AND dedup_key = 'secret'`).Scan(&lastError); err != nil {
		t.Fatal(err)
	}
	gathered, err := f.service.deliveries.MetricVec.GetMetricWithLabelValues(channel.Name, "retry")
	if err != nil {
		t.Fatal(err)
	}
	combined := logs.String() + lastError + channel.URL.String() + channel.SigningSecret.GoString() + gathered.Desc().String()
	if strings.Contains(combined, marker) {
		t.Fatalf("secret marker appeared in observable output")
	}
	invalid := channel
	invalid.URL = Secret("http://[" + marker)
	if err := validateChannels([]Channel{invalid}); err == nil || strings.Contains(err.Error(), marker) {
		t.Fatalf("URL validation did not produce a redacted error")
	}
}

func TestSecretRedactsEverySupportedRepresentation(t *testing.T) {
	const marker = "DO-NOT-PRINT"
	secret := Secret(marker)
	encoded, err := json.Marshal(secret)
	if err != nil {
		t.Fatal(err)
	}
	var logged bytes.Buffer
	slog.New(slog.NewJSONHandler(&logged, nil)).Info("secret", "value", secret)
	representations := strings.Join([]string{
		fmt.Sprint(secret),
		fmt.Sprintf("%q", secret),
		fmt.Sprintf("%v", secret),
		fmt.Sprintf("%#v", secret),
		string(encoded),
		logged.String(),
	}, "\n")
	if strings.Contains(representations, marker) {
		t.Fatalf("a secret formatting method exposed its value")
	}
}

func TestLogChannelWritesOneStructuredLineAtSeverity(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	f := newFixture(t, []Channel{{Name: "log", Type: ChannelLog}}, logger)
	notification := sampleNotification()
	notification.Incident.Severity = core.SeverityCritical
	result := f.service.deliver(context.Background(), Channel{Name: "log", Type: ChannelLog}, core.OutboxMessage{}, notification)
	if result.result != resultOK {
		t.Fatalf("log result = %v", result.result)
	}
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("log wrote %d lines", len(lines))
	}
	var line map[string]json.RawMessage
	if err := json.Unmarshal([]byte(lines[0]), &line); err != nil {
		t.Fatal(err)
	}
	if string(line["level"]) != `"ERROR"` {
		t.Fatalf("log level = %s", line["level"])
	}
	for _, field := range []string{"version", "transition", "transitionAt", "resolution", "incident", "dataSource"} {
		if _, ok := line[field]; !ok {
			t.Fatalf("log line lacks field %q", field)
		}
	}
}

func TestClaimsDoNotOverlapAndCanceledDeliveryRemainsVisibleLater(t *testing.T) {
	started := make(chan struct{})
	f := newFixture(t, []Channel{{Name: "ops", Type: ChannelWebhook, URL: Secret("http://127.0.0.1:1")}}, nil)
	f.service.client.Transport = roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		close(started)
		<-request.Context().Done()
		return nil, request.Context().Err()
	})
	id := openIncident(t, f, incidentValue("claim", core.SeverityInfo, core.DataLive, f.clock.Now()))
	enqueueAlert(t, f, "claim", alertEvent{IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityInfo, TransitionAt: f.clock.Now()})
	message := claimOne(t, f.outbox, "sender-one", alertTopic("ops"))
	other, err := f.outbox.Claim(context.Background(), "sender-two", alertTopic("ops"), 1, time.Minute)
	if err != nil || len(other) != 0 {
		t.Fatalf("concurrent claim = (%d, %v)", len(other), err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.service.send(ctx, "sender-one", f.service.channels[0], message) }()
	<-started
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("canceled send: %v", err)
	}
	other, err = f.outbox.Claim(context.Background(), "sender-two", alertTopic("ops"), 1, time.Minute)
	if err != nil || len(other) != 0 {
		t.Fatalf("claim before visibility = (%d, %v)", len(other), err)
	}
	f.clock.Advance(time.Minute)
	other = []core.OutboxMessage{claimOne(t, f.outbox, "sender-two", alertTopic("ops"))}
	if other[0].Key != "claim" {
		t.Fatalf("reclaimed key = %q", other[0].Key)
	}
}

func TestRunReturnsWhenContextEnds(t *testing.T) {
	f := newFixture(t, []Channel{{Name: "log", Type: ChannelLog}}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.service.Run(ctx) }()
	guard, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if err := f.clock.AwaitWaiters(guard, 2); err != nil {
		t.Fatalf("workers did not start: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v", err)
		}
	case <-guard.Done():
		t.Fatalf("Run did not return after cancellation")
	}
}
