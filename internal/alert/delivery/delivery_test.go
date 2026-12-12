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
	"sync"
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
		ConsumerToken:     "0011223344556677",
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

type outcomeContextOutbox struct {
	core.Outbox
	active   bool
	deadline bool
}

func (o *outcomeContextOutbox) Ack(ctx context.Context, consumer string, ids ...int64) (int, error) {
	o.active = ctx.Err() == nil
	_, o.deadline = ctx.Deadline()
	return o.Outbox.Ack(ctx, consumer, ids...)
}

type claimLostOutbox struct {
	core.Outbox
}

func (o *claimLostOutbox) Bury(context.Context, string, int64, string) error {
	return core.ErrClaimLost
}

type recordedRetry struct {
	retryAt time.Time
	reason  string
}

type outcomeRecordingOutbox struct {
	core.Outbox
	retries []recordedRetry
	buried  []string
}

func (o *outcomeRecordingOutbox) Retry(_ context.Context, _ string, _ int64, retryAt time.Time, reason string) error {
	o.retries = append(o.retries, recordedRetry{retryAt: retryAt, reason: reason})
	return nil
}

func (o *outcomeRecordingOutbox) Bury(_ context.Context, _ string, _ int64, reason string) error {
	o.buried = append(o.buried, reason)
	return nil
}

type singleClaimOutbox struct {
	core.Outbox
	message core.OutboxMessage
	claimed atomic.Bool
	acked   chan struct{}
	ackOnce sync.Once
}

func (o *singleClaimOutbox) Claim(ctx context.Context, _, _ string, _ int, _ time.Duration) ([]core.OutboxMessage, error) {
	if o.claimed.CompareAndSwap(false, true) {
		return []core.OutboxMessage{o.message}, nil
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (o *singleClaimOutbox) Ack(context.Context, string, ...int64) (int, error) {
	o.ackOnce.Do(func() { close(o.acked) })
	return 1, nil
}

type incidentLookupTracer struct {
	started chan time.Time
	release chan struct{}
}

func (t *incidentLookupTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "FROM incidents") {
		deadline, _ := ctx.Deadline()
		t.started <- deadline
		<-t.release
	}
	return ctx
}

func (*incidentLookupTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type routingObserver struct {
	core.Outbox
	pool         *pgxpool.Pool
	firstTx      pgx.Tx
	sharedTx     bool
	visibleAtAck int
}

func (o *routingObserver) Enqueue(ctx context.Context, tx pgx.Tx, topic, key string, payload any) error {
	if strings.HasPrefix(topic, "alert/") {
		if o.firstTx == nil {
			o.firstTx = tx
			o.sharedTx = true
		} else if tx != o.firstTx {
			o.sharedTx = false
		}
	}
	return o.Outbox.Enqueue(ctx, tx, topic, key, payload)
}

func (o *routingObserver) Ack(ctx context.Context, consumer string, ids ...int64) (int, error) {
	if err := o.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE topic LIKE 'alert/%'`).Scan(&o.visibleAtAck); err != nil {
		return 0, err
	}
	return o.Outbox.Ack(ctx, consumer, ids...)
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

func TestRoutingCommitsAllChannelsBeforeAcknowledging(t *testing.T) {
	channels := []Channel{{Name: "one", Type: ChannelLog}, {Name: "two", Type: ChannelLog}}
	f := newFixture(t, channels, nil)
	openIncident(t, f, incidentValue("atomic-route", core.SeverityWarning, core.DataLive, f.clock.Now()))
	observer := &routingObserver{Outbox: f.outbox, pool: f.pool}
	f.service.outbox = observer
	message := claimOne(t, f.outbox, "atomic-router", incidentTopic)
	if err := f.service.route(context.Background(), "atomic-router", message); err != nil {
		t.Fatal(err)
	}
	if !observer.sharedTx {
		t.Fatalf("channel messages did not share one transaction")
	}
	if observer.visibleAtAck != len(channels) {
		t.Fatalf("Ack saw %d committed channel messages, want %d", observer.visibleAtAck, len(channels))
	}
}

func TestRoutingUsesTransitionSeverityAndMessageTime(t *testing.T) {
	channel := Channel{Name: "critical", Type: ChannelLog, Filter: Filter{MinSeverity: core.SeverityCritical}}
	f := newFixture(t, []Channel{channel}, nil)
	id := openIncident(t, f, incidentValue("transition-filter", core.SeverityCritical, core.DataLive, f.clock.Now()))
	discardClaim(t, f.outbox, "transition-setup", incidentTopic)
	messageTime := f.clock.Now().Add(-time.Hour)
	event := core.IncidentEvent{IncidentID: id, Transition: core.IncidentEscalated, Severity: core.SeverityWarning}
	enqueueRaw(t, f, incidentTopic, "transition-filter", event)
	if _, err := f.pool.Exec(context.Background(), `UPDATE outbox SET created_at = $1 WHERE topic = $2 AND dedup_key = $3`, messageTime, incidentTopic, "transition-filter"); err != nil {
		t.Fatal(err)
	}
	message := claimOne(t, f.outbox, "transition-router", incidentTopic)
	if err := f.service.route(context.Background(), "transition-router", message); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE topic = 'alert/critical'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("current incident severity routed a lower-severity transition")
	}

	channel.Filter.MinSeverity = core.SeverityWarning
	f.service.channels[0] = channel
	enqueueRaw(t, f, incidentTopic, "transition-time", core.IncidentEvent{
		IncidentID: id, Transition: core.IncidentEscalated, Severity: core.SeverityWarning,
	})
	if _, err := f.pool.Exec(context.Background(), `UPDATE outbox SET created_at = $1 WHERE topic = $2 AND dedup_key = $3`, messageTime, incidentTopic, "transition-time"); err != nil {
		t.Fatal(err)
	}
	message = claimOne(t, f.outbox, "transition-router", incidentTopic)
	if err := f.service.route(context.Background(), "transition-router", message); err != nil {
		t.Fatal(err)
	}
	var payload []byte
	if err := f.pool.QueryRow(context.Background(), `SELECT payload FROM outbox WHERE topic = 'alert/critical' AND dedup_key = 'transition-time'`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var routed alertEvent
	if err := json.Unmarshal(payload, &routed); err != nil {
		t.Fatal(err)
	}
	if !routed.TransitionAt.Equal(messageTime) {
		t.Fatalf("transitionAt = %s, want source message time %s", routed.TransitionAt, messageTime)
	}
}

func TestResolvedRoutesByPeakSeverity(t *testing.T) {
	channels := []Channel{
		{Name: "critical", Type: ChannelLog, Filter: Filter{MinSeverity: core.SeverityCritical}},
		{Name: "different-kind", Type: ChannelLog, Filter: Filter{MinSeverity: core.SeverityCritical, Kinds: []core.IncidentKind{core.IncidentHeadStalled}}},
	}
	f := newFixture(t, channels, nil)
	value := incidentValue("peak-route", core.SeverityCritical, core.DataLive, f.clock.Now())
	openIncident(t, f, value)
	f.clock.Advance(time.Minute)
	value.Severity = core.SeverityWarning
	value.At = f.clock.Now()
	openIncident(t, f, value)
	f.clock.Advance(time.Minute)
	resolveIncident(t, f, value.Kind, value.Key, core.ResolutionCleared, f.clock.Now())

	for range 2 {
		message := claimOne(t, f.outbox, "peak-router", incidentTopic)
		if err := f.service.route(context.Background(), "peak-router", message); err != nil {
			t.Fatal(err)
		}
	}
	var keys []string
	rows, err := f.pool.Query(context.Background(), `SELECT dedup_key FROM outbox WHERE topic = 'alert/critical' ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	if len(keys) != 2 || !strings.HasSuffix(keys[0], "/opened") || !strings.HasSuffix(keys[1], "/resolved") {
		t.Fatalf("critical channel keys = %v", keys)
	}
	var excluded int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE topic = 'alert/different-kind'`).Scan(&excluded); err != nil {
		t.Fatal(err)
	}
	if excluded != 0 {
		t.Fatalf("channel which never accepted the incident received %d messages", excluded)
	}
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

func TestPoisonedMessagesAreBuriedAndUnknownFieldsAreIgnored(t *testing.T) {
	f := newFixture(t, []Channel{{Name: "ops", Type: ChannelLog}}, nil)
	id := openIncident(t, f, incidentValue("payloads", core.SeverityInfo, core.DataLive, f.clock.Now()))
	discardClaim(t, f.outbox, "poison-setup", incidentTopic)

	enqueueRaw(t, f, incidentTopic, "invalid-route", json.RawMessage(`{"incidentId":"nope"}`))
	message := claimOne(t, f.outbox, "poison-router", incidentTopic)
	if err := f.service.route(context.Background(), "poison-router", message); err != nil {
		t.Fatal(err)
	}
	assertBuried(t, f.pool, incidentTopic, "invalid-route", "invalid incident event")

	enqueueRaw(t, f, incidentTopic, "missing-route", core.IncidentEvent{
		IncidentID: 999999, Transition: core.IncidentOpened, Severity: core.SeverityInfo,
	})
	message = claimOne(t, f.outbox, "poison-router", incidentTopic)
	if err := f.service.route(context.Background(), "poison-router", message); err != nil {
		t.Fatal(err)
	}
	assertBuried(t, f.pool, incidentTopic, "missing-route", "incident cannot be read")

	unknown := json.RawMessage(fmt.Sprintf(`{"incidentId":%d,"transition":"opened","severity":"info","future":true}`, id))
	enqueueRaw(t, f, incidentTopic, "unknown-route", unknown)
	message = claimOne(t, f.outbox, "poison-router", incidentTopic)
	if err := f.service.route(context.Background(), "poison-router", message); err != nil {
		t.Fatal(err)
	}
	var routed int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE topic = 'alert/ops' AND dedup_key = 'unknown-route'`).Scan(&routed); err != nil {
		t.Fatal(err)
	}
	if routed != 1 {
		t.Fatalf("message with an unknown field routed %d channel messages", routed)
	}
	discardClaim(t, f.outbox, "poison-routed-setup", alertTopic("ops"))

	enqueueRaw(t, f, alertTopic("ops"), "invalid-send", json.RawMessage(`{"incidentId":"nope"}`))
	message = claimOne(t, f.outbox, "poison-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "poison-sender", f.service.channels[0], message); err != nil {
		t.Fatal(err)
	}
	assertBuried(t, f.pool, alertTopic("ops"), "invalid-send", "invalid alert event")

	enqueueRaw(t, f, alertTopic("ops"), "missing-send", alertEvent{
		IncidentID: 999999, Transition: core.IncidentOpened, Severity: core.SeverityInfo, TransitionAt: f.clock.Now(),
	})
	message = claimOne(t, f.outbox, "poison-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "poison-sender", f.service.channels[0], message); err != nil {
		t.Fatal(err)
	}
	assertBuried(t, f.pool, alertTopic("ops"), "missing-send", "incident cannot be read")

	unknownAlert := json.RawMessage(fmt.Sprintf(
		`{"incidentId":%d,"transition":"opened","severity":"info","transitionAt":%q,"future":true}`,
		id, formatTime(f.clock.Now()),
	))
	enqueueRaw(t, f, alertTopic("ops"), "unknown-send", unknownAlert)
	message = claimOne(t, f.outbox, "poison-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "poison-sender", f.service.channels[0], message); err != nil {
		t.Fatal(err)
	}
	var delivered bool
	if err := f.pool.QueryRow(context.Background(), `SELECT delivered_at IS NOT NULL FROM outbox WHERE topic = 'alert/ops' AND dedup_key = 'unknown-send'`).Scan(&delivered); err != nil {
		t.Fatal(err)
	}
	if !delivered {
		t.Fatalf("sender did not ignore an unknown payload field")
	}

	if _, err := f.pool.Exec(context.Background(), `UPDATE incidents SET evidence = '{}'::jsonb WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	enqueueRaw(t, f, alertTopic("ops"), "invalid-incident", alertEvent{
		IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityInfo, TransitionAt: f.clock.Now(),
	})
	message = claimOne(t, f.outbox, "poison-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "poison-sender", f.service.channels[0], message); err != nil {
		t.Fatal(err)
	}
	assertBuried(t, f.pool, alertTopic("ops"), "invalid-incident", "incident cannot be read")
}

func TestDatabaseFailuresBeforeRoutingAndSendingRetryUntilMaximumAttempts(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), "postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()
	clock := testkit.NewClock(deliveryTestStart)
	channel := Channel{Name: "ops", Type: ChannelLog}
	for _, test := range []struct {
		name    string
		payload any
		reason  string
		invoke  func(*Service, *outcomeRecordingOutbox, core.OutboxMessage) error
	}{
		{
			name: "routing", payload: core.IncidentEvent{IncidentID: 1, Transition: core.IncidentOpened, Severity: core.SeverityInfo},
			reason: "routing database operation failed",
			invoke: func(service *Service, outbox *outcomeRecordingOutbox, message core.OutboxMessage) error {
				return service.route(context.Background(), "router", message)
			},
		},
		{
			name: "sending", payload: alertEvent{IncidentID: 1, Transition: core.IncidentOpened,
				Severity: core.SeverityInfo, TransitionAt: deliveryTestStart},
			reason: "delivery database operation failed",
			invoke: func(service *Service, outbox *outcomeRecordingOutbox, message core.OutboxMessage) error {
				return service.send(context.Background(), "sender", channel, message)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			outbox := &outcomeRecordingOutbox{}
			service, err := New(pool, outbox, []Channel{channel}, testConfig(), clock,
				newTestRandom(), nil, prometheus.NewRegistry())
			if err != nil {
				t.Fatal(err)
			}
			payload, err := json.Marshal(test.payload)
			if err != nil {
				t.Fatal(err)
			}
			message := core.OutboxMessage{ID: 1, Attempts: 1, Payload: payload}
			if err := test.invoke(service, outbox, message); err != nil {
				t.Fatal(err)
			}
			if len(outbox.retries) != 1 || len(outbox.buried) != 0 {
				t.Fatalf("first failure recorded retries %d burials %d", len(outbox.retries), len(outbox.buried))
			}
			retry := outbox.retries[0]
			maximum := clock.Now().Add(2 * testConfig().BaseBackoff)
			if retry.retryAt.Before(clock.Now()) || retry.retryAt.After(maximum) || retry.reason != test.reason {
				t.Fatalf("retry = (%s, %q), want within [%s, %s] with %q",
					retry.retryAt, retry.reason, clock.Now(), maximum, test.reason)
			}
			message.Attempts = testConfig().OutboxMaxAttempts
			if err := test.invoke(service, outbox, message); err != nil {
				t.Fatal(err)
			}
			if len(outbox.retries) != 1 || len(outbox.buried) != 1 || outbox.buried[0] != test.reason {
				t.Fatalf("maximum failure recorded retries %d burials %v", len(outbox.retries), outbox.buried)
			}
		})
	}
}

func TestClaimBeyondMaximumAttemptsIsBuriedWithoutWork(t *testing.T) {
	var logOutput bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logOutput, nil))
	f := newFixture(t, []Channel{{Name: "ops", Type: ChannelLog}}, logger)
	id := openIncident(t, f, incidentValue("over-attempts", core.SeverityInfo, core.DataLive, f.clock.Now()))
	discardClaim(t, f.outbox, "over-setup", incidentTopic)
	enqueueRaw(t, f, incidentTopic, "over-route", core.IncidentEvent{
		IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityInfo,
	})
	enqueueRaw(t, f, alertTopic("ops"), "over-send", alertEvent{
		IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityInfo, TransitionAt: f.clock.Now(),
	})
	if _, err := f.pool.Exec(context.Background(), `UPDATE outbox SET attempts = $1 WHERE dedup_key IN ('over-route', 'over-send')`, f.service.config.OutboxMaxAttempts); err != nil {
		t.Fatal(err)
	}
	routeMessage := claimOne(t, f.outbox, "over-router", incidentTopic)
	if err := f.service.route(context.Background(), "over-router", routeMessage); err != nil {
		t.Fatal(err)
	}
	sendMessage := claimOne(t, f.outbox, "over-sender", alertTopic("ops"))
	if err := f.service.send(context.Background(), "over-sender", f.service.channels[0], sendMessage); err != nil {
		t.Fatal(err)
	}
	assertBuried(t, f.pool, incidentTopic, "over-route", "outbox maximum attempts exceeded")
	assertBuried(t, f.pool, alertTopic("ops"), "over-send", "outbox maximum attempts exceeded")
	if strings.TrimSpace(logOutput.String()) != "" {
		t.Fatalf("over-attempt message performed channel work")
	}
}

func assertBuried(t *testing.T, pool *pgxpool.Pool, topic, key, reason string) {
	t.Helper()
	var buried bool
	var lastError string
	if err := pool.QueryRow(context.Background(), `
SELECT buried_at IS NOT NULL, last_error FROM outbox WHERE topic = $1 AND dedup_key = $2`, topic, key).Scan(&buried, &lastError); err != nil {
		t.Fatal(err)
	}
	if !buried || lastError != reason {
		t.Fatalf("%s/%s buried=%v error=%q, want buried with %q", topic, key, buried, lastError, reason)
	}
}

func discardClaim(t *testing.T, outbox core.Outbox, consumer, topic string) {
	t.Helper()
	message := claimOne(t, outbox, consumer, topic)
	if _, err := outbox.Ack(context.Background(), consumer, message.ID); err != nil {
		t.Fatal(err)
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
	enqueueRaw(t, f, alertTopic("ops"), key, event)
}

func enqueueRaw(t *testing.T, f *fixture, topic, key string, payload any) {
	t.Helper()
	if err := store.InTx(context.Background(), f.pool, func(tx pgx.Tx) error {
		return f.outbox.Enqueue(context.Background(), tx, topic, key, payload)
	}); err != nil {
		t.Fatalf("enqueue %s: %v", topic, err)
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
	if err := decodePayload(body, &notification); err != nil {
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

type brokenResponseBody struct {
	sent bool
}

func (body *brokenResponseBody) Read(buffer []byte) (int, error) {
	if body.sent {
		return 0, io.ErrUnexpectedEOF
	}
	body.sent = true
	return copy(buffer, "short"), nil
}

func (*brokenResponseBody) Close() error { return nil }

type countingResponseBody struct {
	read int64
}

func (body *countingResponseBody) Read(buffer []byte) (int, error) {
	for index := range buffer {
		buffer[index] = 'x'
	}
	body.read += int64(len(buffer))
	return len(buffer), nil
}

func (*countingResponseBody) Close() error { return nil }

func TestWebhookStatusAloneDecidesOutcomeAndBodyReadIsBounded(t *testing.T) {
	f := newFixture(t, []Channel{{Name: "ops", Type: ChannelWebhook, URL: Secret("http://127.0.0.1:1")}}, nil)
	channel := f.service.channels[0]
	message := core.OutboxMessage{Topic: alertTopic("ops"), Key: "status"}
	notification := sampleNotification()
	for _, test := range []struct {
		status int
		want   deliveryResult
	}{
		{status: http.StatusOK, want: resultOK},
		{status: http.StatusBadRequest, want: resultPermanent},
	} {
		f.service.client.Transport = roundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: test.status,
				Header:     make(http.Header),
				Body:       &brokenResponseBody{},
			}, nil
		})
		if got := f.service.deliver(context.Background(), channel, message, notification); got.result != test.want {
			t.Fatalf("status %d with broken body result = %v, want %v", test.status, got.result, test.want)
		}
	}

	body := &countingResponseBody{}
	f.service.client.Transport = roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: body}, nil
	})
	if got := f.service.deliver(context.Background(), channel, message, notification); got.result != resultOK {
		t.Fatalf("bounded response result = %v", got.result)
	}
	if body.read != f.service.config.MaxResponseBytes {
		t.Fatalf("response body bytes read = %d, want bound %d", body.read, f.service.config.MaxResponseBytes)
	}
}

func TestNonResolvedNotificationAlwaysHasNullResolution(t *testing.T) {
	resolution := core.ResolutionCleared
	incident := sampleNotification().Incident
	incident.Resolution = &resolution
	for _, transition := range []core.IncidentTransition{core.IncidentOpened, core.IncidentEscalated} {
		notification := newNotification(alertEvent{
			IncidentID: 1, Transition: transition, Severity: core.SeverityWarning, TransitionAt: deliveryTestStart,
		}, incident)
		if notification.Resolution != nil {
			t.Fatalf("%s notification resolution = %q", transition, *notification.Resolution)
		}
	}
}

func TestRetryAfterIsCappedInBothForms(t *testing.T) {
	maximum := 30 * time.Second
	for _, value := range []string{"999999999", "9223372036854775807"} {
		if got := parseRetryAfter(value, deliveryTestStart, maximum); got != maximum {
			t.Fatalf("large seconds Retry-After %q = %s, want %s", value, got, maximum)
		}
	}
	farFuture := deliveryTestStart.Add(365 * 24 * time.Hour).Format(http.TimeFormat)
	if got := parseRetryAfter(farFuture, deliveryTestStart, maximum); got != maximum {
		t.Fatalf("far-future date Retry-After = %s, want %s", got, maximum)
	}
}

func TestBackoffUsesInclusiveSpecifiedBound(t *testing.T) {
	f := newFixture(t, nil, nil)
	f.service.config.BaseBackoff = time.Nanosecond
	f.service.config.MaxBackoff = 10 * time.Nanosecond
	seenMaximum := false
	for range 100 {
		delay := f.service.backoff(1)
		if delay < 0 || delay > 2*time.Nanosecond {
			t.Fatalf("attempt-one backoff = %s", delay)
		}
		seenMaximum = seenMaximum || delay == 2*time.Nanosecond
	}
	if !seenMaximum {
		t.Fatalf("inclusive backoff never produced its upper bound")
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
	expectedRandom := newTestRandom().Int64N(int64(2*testConfig().BaseBackoff) + 1)
	if err := f.service.send(context.Background(), "retry-sender", channel, message); err != nil {
		t.Fatal(err)
	}
	assertOutboxState(t, f.pool, "retry", false, f.clock.Now().Add(time.Duration(expectedRandom)), "HTTP 500")

	f.clock.Advance(time.Duration(expectedRandom))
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

func TestDefaultConstantsAndPerRunConsumerTokens(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), "postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	clock := testkit.NewClock(deliveryTestStart)
	outbox := &outcomeRecordingOutbox{}
	config := Config{
		ConsumerPrefix:    "default-test",
		OutboxVisibility:  time.Minute,
		DeliveryTimeout:   10 * time.Second,
		OutboxMaxAttempts: 3,
		consumerTokenReader: bytes.NewReader(append(
			bytes.Repeat([]byte{0x01}, 8), bytes.Repeat([]byte{0x02}, 8)...,
		)),
	}
	if err := config.Validate(); err != nil {
		t.Fatalf("zero constant overrides should validate: %v", err)
	}
	first, err := New(pool, outbox, nil, config, clock, newTestRandom(), nil, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(pool, outbox, nil, config, clock, newTestRandom(), nil, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	if first.config.PollInterval != PollInterval || first.config.BaseBackoff != BaseBackoff ||
		first.config.MaxBackoff != MaxBackoff || first.config.MaxResponseBytes != MaxResponseBytes {
		t.Fatalf("constant defaults were not applied: %+v", first.config)
	}
	if first.consumerName("router") != "default-test/0101010101010101/router" ||
		second.consumerName("router") != "default-test/0202020202020202/router" {
		t.Fatalf("consumer names = %q and %q", first.consumerName("router"), second.consumerName("router"))
	}
}

func TestClaimDeadlineCoversIncidentLookupAndRequest(t *testing.T) {
	setupPool, databaseURL := testkit.NewDBURL(t)
	clock := testkit.NewClock(deliveryTestStart)
	setupOutbox := coord.NewOutbox(setupPool, clock, nil)
	setup := &fixture{
		pool: setupPool, clock: clock, outbox: setupOutbox,
		incidents: incidentstore.NewStore(setupPool, setupOutbox, nil),
	}
	id := openIncident(t, setup, incidentValue("claim-deadline", core.SeverityInfo, core.DataLive, clock.Now()))

	tracer := &incidentLookupTracer{started: make(chan time.Time), release: make(chan struct{})}
	poolConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	poolConfig.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(context.Background(), poolConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	payload, err := json.Marshal(alertEvent{
		IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityInfo, TransitionAt: clock.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	outbox := &singleClaimOutbox{
		message: core.OutboxMessage{ID: 1, Topic: alertTopic("ops"), Key: "claim-deadline", Attempts: 1, Payload: payload},
		acked:   make(chan struct{}),
	}
	config := testConfig()
	config.DeliveryTimeout = 2 * time.Second
	config.OutboxVisibility = 10 * time.Second
	service, err := New(pool, outbox, []Channel{{Name: "ops", Type: ChannelWebhook, URL: Secret("http://127.0.0.1:1")}},
		config, clock, newTestRandom(), nil, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	requestDeadline := make(chan time.Time, 1)
	service.client.Transport = roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		deadline, _ := request.Context().Deadline()
		requestDeadline <- deadline
		return &http.Response{StatusCode: http.StatusNoContent, Header: make(http.Header), Body: http.NoBody}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- service.runSender(ctx, service.channels[0]) }()
	lookupDeadline := <-tracer.started
	if lookupDeadline.IsZero() {
		cancel()
		close(tracer.release)
		t.Fatal("incident lookup did not inherit the claim deadline")
	}
	close(tracer.release)
	if got := <-requestDeadline; !got.Equal(lookupDeadline) {
		cancel()
		t.Fatalf("request deadline = %s, want lookup deadline %s", got, lookupDeadline)
	}
	<-outbox.acked
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("sender returned %v, want cancellation", err)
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

type cancelOnCloseBody struct {
	cancel context.CancelFunc
}

func (*cancelOnCloseBody) Read([]byte) (int, error) { return 0, io.EOF }

func (body *cancelOnCloseBody) Close() error {
	body.cancel()
	return nil
}

func TestCompletedDeliveryRecordsOutcomeAfterShutdown(t *testing.T) {
	f := newFixture(t, []Channel{{Name: "ops", Type: ChannelWebhook, URL: Secret("http://127.0.0.1:1")}}, nil)
	id := openIncident(t, f, incidentValue("outcome-context", core.SeverityInfo, core.DataLive, f.clock.Now()))
	enqueueAlert(t, f, "outcome-context", alertEvent{
		IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityInfo, TransitionAt: f.clock.Now(),
	})
	message := claimOne(t, f.outbox, "outcome-sender", alertTopic("ops"))
	ctx, cancel := context.WithCancel(context.Background())
	observer := &outcomeContextOutbox{Outbox: f.outbox}
	f.service.outbox = observer
	f.service.client.Transport = roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusNoContent,
			Header:     make(http.Header),
			Body:       &cancelOnCloseBody{cancel: cancel},
		}, nil
	})
	if err := f.service.send(ctx, "outcome-sender", f.service.channels[0], message); err != nil {
		t.Fatal(err)
	}
	if !observer.active || !observer.deadline {
		t.Fatalf("outcome context active=%v deadline=%v", observer.active, observer.deadline)
	}
	var delivered bool
	if err := f.pool.QueryRow(context.Background(), `SELECT delivered_at IS NOT NULL FROM outbox WHERE topic = 'alert/ops' AND dedup_key = 'outcome-context'`).Scan(&delivered); err != nil {
		t.Fatal(err)
	}
	if !delivered {
		t.Fatalf("completed delivery was not acknowledged after shutdown")
	}
}

func TestAttemptDeadlineRetriesAndClaimLossIsNotAnError(t *testing.T) {
	f := newFixture(t, []Channel{{Name: "ops", Type: ChannelWebhook, URL: Secret("http://127.0.0.1:1")}}, nil)
	id := openIncident(t, f, incidentValue("attempt-timeout", core.SeverityInfo, core.DataLive, f.clock.Now()))
	enqueueAlert(t, f, "attempt-timeout", alertEvent{
		IncidentID: id, Transition: core.IncidentOpened, Severity: core.SeverityInfo, TransitionAt: f.clock.Now(),
	})
	message := claimOne(t, f.outbox, "timeout-sender", alertTopic("ops"))
	attempt := newExpiringContext(f.clock.Now().Add(f.service.config.DeliveryTimeout))
	deadlineSeen := false
	f.service.client.Transport = roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		_, deadlineSeen = request.Context().Deadline()
		attempt.expire()
		<-request.Context().Done()
		return nil, request.Context().Err()
	})
	if err := f.service.sendClaimed(context.Background(), attempt, "timeout-sender", f.service.channels[0], message); err != nil {
		t.Fatal(err)
	}
	if !deadlineSeen {
		t.Fatalf("request did not inherit the claim-scoped attempt deadline")
	}
	assertOutboxState(t, f.pool, "attempt-timeout", false, time.Time{}, "delivery timed out")

	var logs bytes.Buffer
	f.service.logger = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f.service.outbox = &claimLostOutbox{Outbox: f.outbox}
	if err := f.service.recordOutcome(context.Background(), "lost", "ops", core.OutboxMessage{ID: 999}, attemptResult{
		result: resultPermanent, reason: "permanent",
	}); err != nil {
		t.Fatalf("claim loss returned an error: %v", err)
	}
	if !strings.Contains(logs.String(), "claim lost") || strings.Contains(logs.String(), "database operation failed") {
		t.Fatalf("claim loss log = %s", logs.String())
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

// expiringContext is an attempt's context whose deadline passes when the test
// says so. A timed-out attempt then does not depend on how long the machine
// takes to reach the request.
type expiringContext struct {
	context.Context
	deadline time.Time
	done     chan struct{}
	once     sync.Once
}

func newExpiringContext(deadline time.Time) *expiringContext {
	return &expiringContext{Context: context.Background(), deadline: deadline, done: make(chan struct{})}
}

func (c *expiringContext) Deadline() (time.Time, bool) { return c.deadline, true }

func (c *expiringContext) Done() <-chan struct{} { return c.done }

func (c *expiringContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func (c *expiringContext) expire() { c.once.Do(func() { close(c.done) }) }
