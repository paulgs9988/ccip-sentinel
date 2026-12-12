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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const incidentTopic = core.OutboxTopicIncident

type alertEvent struct {
	IncidentID   int64                   `json:"incidentId"`
	Transition   core.IncidentTransition `json:"transition"`
	Severity     core.Severity           `json:"severity"`
	TransitionAt time.Time               `json:"transitionAt"`
}

type deliveryResult uint8

const (
	resultOK deliveryResult = iota
	resultRetry
	resultPermanent
	resultAbandoned
)

type attemptResult struct {
	result      deliveryResult
	reason      string
	retryAfter  time.Duration
	interrupted bool
}

// Service runs the incident router and one sender for each channel.
type Service struct {
	pool     *pgxpool.Pool
	outbox   core.Outbox
	channels []Channel
	config   Config
	clock    core.Clock
	random   *rand.Rand
	randMu   sync.Mutex
	logger   *slog.Logger
	client   *http.Client

	deliveries *prometheus.CounterVec
	duration   *prometheus.HistogramVec
}

// New constructs alert delivery workers. The random source is used only for
// full-jitter retry delays and must not be used by the caller after New.
func New(
	pool *pgxpool.Pool,
	outbox core.Outbox,
	channels []Channel,
	config Config,
	clock core.Clock,
	random *rand.Rand,
	logger *slog.Logger,
	registerer prometheus.Registerer,
) (*Service, error) {
	if pool == nil || outbox == nil || clock == nil || random == nil {
		return nil, fmt.Errorf("alert delivery: pool, outbox, clock and random source are required")
	}
	config = config.withDefaults()
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if err := config.ensureConsumerToken(); err != nil {
		return nil, err
	}
	if err := validateChannels(channels); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	deliveries := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_alert_deliveries_total",
		Help: "Alert delivery attempts by configured channel and outcome.",
	}, []string{"channel", "outcome"})
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "sentinel_alert_delivery_duration_seconds",
		Help: "Duration of one alert delivery attempt.",
	}, []string{"channel"})
	if registerer != nil {
		if err := registerer.Register(deliveries); err != nil {
			return nil, fmt.Errorf("alert delivery: register deliveries metric: %w", err)
		}
		if err := registerer.Register(duration); err != nil {
			return nil, fmt.Errorf("alert delivery: register duration metric: %w", err)
		}
	}
	return &Service{
		pool:       pool,
		outbox:     outbox,
		channels:   append([]Channel(nil), channels...),
		config:     config,
		clock:      clock,
		random:     random,
		logger:     logger,
		client:     newHTTPClient(config.DeliveryTimeout),
		deliveries: deliveries,
		duration:   duration,
	}, nil
}

func newHTTPClient(timeout time.Duration) *http.Client {
	dialer := &net.Dialer{Timeout: timeout, KeepAlive: timeout}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       timeout,
		TLSHandshakeTimeout:   timeout,
		ResponseHeaderTimeout: timeout,
		ExpectContinueTimeout: timeout,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// Run starts routing and sending workers and waits for cancellation or an
// unrecoverable worker error.
func (s *Service) Run(ctx context.Context) error {
	defer s.client.CloseIdleConnections()
	group, groupContext := errgroup.WithContext(ctx)
	group.Go(func() error { return s.runRouter(groupContext) })
	for i := range s.channels {
		channel := s.channels[i]
		group.Go(func() error { return s.runSender(groupContext, channel) })
	}
	err := group.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func (s *Service) runRouter(ctx context.Context) error {
	consumer := s.consumerName("router")
	for {
		messages, err := s.outbox.Claim(ctx, consumer, incidentTopic, 1, s.config.OutboxVisibility)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.logger.ErrorContext(ctx, "claim incident alert", "error", "database operation failed")
			if err := s.clock.Sleep(ctx, s.config.PollInterval); err != nil {
				return err
			}
			continue
		}
		if len(messages) == 0 {
			if err := s.clock.Sleep(ctx, s.config.PollInterval); err != nil {
				return err
			}
			continue
		}
		attemptContext, cancel := context.WithTimeout(ctx, s.config.DeliveryTimeout)
		err = s.routeClaimed(ctx, attemptContext, consumer, messages[0])
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.logger.ErrorContext(ctx, "route incident alert", "error", "routing failed")
			if err := s.clock.Sleep(ctx, s.config.PollInterval); err != nil {
				return err
			}
		}
	}
}

func (s *Service) route(ctx context.Context, consumer string, message core.OutboxMessage) error {
	attemptContext, cancel := context.WithTimeout(ctx, s.config.DeliveryTimeout)
	defer cancel()
	return s.routeClaimed(ctx, attemptContext, consumer, message)
}

func (s *Service) routeClaimed(
	ctx context.Context,
	attemptContext context.Context,
	consumer string,
	message core.OutboxMessage,
) error {
	if message.Attempts > s.config.OutboxMaxAttempts {
		return s.recordOutcome(ctx, consumer, "", message, attemptResult{
			result: resultPermanent, reason: "outbox maximum attempts exceeded",
		})
	}
	result := s.routeAttempt(attemptContext, message)
	attemptEnded := attemptContext.Err()
	if result.interrupted && ctx.Err() != nil {
		return abandonClaim()
	}
	if result.interrupted && errors.Is(attemptEnded, context.DeadlineExceeded) {
		result = attemptResult{result: resultRetry, reason: "routing timed out"}
	}
	return s.recordOutcome(ctx, consumer, "", message, result)
}

func (s *Service) routeAttempt(ctx context.Context, message core.OutboxMessage) attemptResult {
	var event core.IncidentEvent
	if err := decodePayload(message.Payload, &event); err != nil || !validIncidentEvent(event) {
		return attemptResult{result: resultPermanent, reason: "invalid incident event"}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return attemptResult{result: resultRetry, reason: "routing database operation failed", interrupted: ctx.Err() != nil}
	}
	defer func() { _ = tx.Rollback(ctx) }()
	incident, err := readIncident(ctx, tx, event.IncidentID)
	if err != nil {
		if errors.Is(err, errIncidentNotFound) || errors.Is(err, errIncidentInvalid) {
			return attemptResult{result: resultPermanent, reason: "incident cannot be read"}
		}
		return attemptResult{result: resultRetry, reason: "routing database operation failed", interrupted: ctx.Err() != nil}
	}
	routed := alertEvent{
		IncidentID:   event.IncidentID,
		Transition:   event.Transition,
		Severity:     event.Severity,
		TransitionAt: message.CreatedAt,
	}
	filterSeverity := event.Severity
	if event.Transition == core.IncidentResolved {
		filterSeverity = incident.Severity
		if incident.peakSeverity != "" {
			filterSeverity = incident.peakSeverity
		}
	}
	for _, channel := range s.channels {
		if !channel.Filter.accepts(incident.Kind, filterSeverity, incident.DataSource) {
			continue
		}
		if err := s.outbox.Enqueue(ctx, tx, alertTopic(channel.Name), message.Key, routed); err != nil {
			return attemptResult{result: resultRetry, reason: "routing database operation failed", interrupted: ctx.Err() != nil}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return attemptResult{result: resultRetry, reason: "routing database operation failed", interrupted: ctx.Err() != nil}
	}
	return attemptResult{result: resultOK}
}

func (s *Service) runSender(ctx context.Context, channel Channel) error {
	consumer := s.consumerName("sender/" + channel.Name)
	for {
		messages, err := s.outbox.Claim(ctx, consumer, alertTopic(channel.Name), 1, s.config.OutboxVisibility)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.logger.ErrorContext(ctx, "claim alert delivery", "channel", channel.Name, "error", "database operation failed")
			if err := s.clock.Sleep(ctx, s.config.PollInterval); err != nil {
				return err
			}
			continue
		}
		if len(messages) == 0 {
			if err := s.clock.Sleep(ctx, s.config.PollInterval); err != nil {
				return err
			}
			continue
		}
		attemptContext, cancel := context.WithTimeout(ctx, s.config.DeliveryTimeout)
		err = s.sendClaimed(ctx, attemptContext, consumer, channel, messages[0])
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.logger.ErrorContext(ctx, "record alert delivery", "channel", channel.Name, "error", "database operation failed")
			if err := s.clock.Sleep(ctx, s.config.PollInterval); err != nil {
				return err
			}
		}
	}
}

func (s *Service) send(ctx context.Context, consumer string, channel Channel, message core.OutboxMessage) error {
	attemptContext, cancel := context.WithTimeout(ctx, s.config.DeliveryTimeout)
	defer cancel()
	return s.sendClaimed(ctx, attemptContext, consumer, channel, message)
}

func (s *Service) sendClaimed(
	ctx context.Context,
	attemptContext context.Context,
	consumer string,
	channel Channel,
	message core.OutboxMessage,
) error {
	if message.Attempts > s.config.OutboxMaxAttempts {
		return s.recordOutcome(ctx, consumer, channel.Name, message, attemptResult{
			result: resultPermanent, reason: "outbox maximum attempts exceeded",
		})
	}
	started := s.clock.Now()
	result := s.sendAttempt(attemptContext, channel, message)
	attemptEnded := attemptContext.Err()
	if result.interrupted && ctx.Err() != nil {
		return abandonClaim()
	}
	if result.interrupted && errors.Is(attemptEnded, context.DeadlineExceeded) {
		result = attemptResult{result: resultRetry, reason: "delivery timed out"}
	}
	s.duration.WithLabelValues(channel.Name).Observe(s.clock.Now().Sub(started).Seconds())
	return s.recordOutcome(ctx, consumer, channel.Name, message, result)
}

func (s *Service) sendAttempt(ctx context.Context, channel Channel, message core.OutboxMessage) attemptResult {
	var event alertEvent
	if err := decodePayload(message.Payload, &event); err != nil || !validAlertEvent(event) {
		return attemptResult{result: resultPermanent, reason: "invalid alert event"}
	}
	incident, err := readIncident(ctx, s.pool, event.IncidentID)
	if err != nil {
		if errors.Is(err, errIncidentNotFound) || errors.Is(err, errIncidentInvalid) {
			return attemptResult{result: resultPermanent, reason: "incident cannot be read"}
		}
		return attemptResult{result: resultRetry, reason: "delivery database operation failed", interrupted: ctx.Err() != nil}
	}
	notification := newNotification(event, incident)
	return s.deliver(ctx, channel, message, notification)
}

func (s *Service) recordOutcome(
	ctx context.Context,
	consumer string,
	channel string,
	message core.OutboxMessage,
	result attemptResult,
) error {
	recordContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.config.DeliveryTimeout)
	defer cancel()
	var err error
	outcome := ""
	switch result.result {
	case resultOK:
		_, err = s.outbox.Ack(recordContext, consumer, message.ID)
		outcome = "ok"
	case resultPermanent:
		err = s.outbox.Bury(recordContext, consumer, message.ID, result.reason)
		outcome = "buried"
	case resultRetry:
		if message.Attempts >= s.config.OutboxMaxAttempts {
			err = s.outbox.Bury(recordContext, consumer, message.ID, result.reason)
			outcome = "buried"
			break
		}
		delay := s.backoff(message.Attempts)
		if result.retryAfter > delay {
			delay = result.retryAfter
		}
		err = s.outbox.Retry(recordContext, consumer, message.ID, s.clock.Now().Add(delay), result.reason)
		outcome = "retry"
	case resultAbandoned:
		return nil
	default:
		return fmt.Errorf("alert delivery: unknown result")
	}
	if errors.Is(err, core.ErrClaimLost) {
		s.logger.DebugContext(ctx, "alert delivery claim lost", "channel", channel)
		return nil
	}
	if err != nil && recordContext.Err() != nil {
		return nil
	}
	if err != nil {
		return err
	}
	if channel != "" {
		s.deliveries.WithLabelValues(channel, outcome).Inc()
	}
	return nil
}

func (s *Service) deliver(ctx context.Context, channel Channel, message core.OutboxMessage, notification Notification) attemptResult {
	if channel.Type == ChannelLog {
		s.logNotification(ctx, notification)
		return attemptResult{result: resultOK}
	}
	body, err := json.Marshal(notification)
	if err != nil {
		return attemptResult{result: resultPermanent, reason: "notification encoding failed"}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, channel.URL.value(), bytes.NewReader(body))
	if err != nil {
		return attemptResult{result: resultPermanent, reason: "webhook request is invalid"}
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", message.Topic+"/"+message.Key)
	if channel.SigningSecret.value() != "" {
		mac := hmac.New(sha256.New, []byte(channel.SigningSecret.value()))
		_, _ = mac.Write(body)
		request.Header.Set("X-Sentinel-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}
	response, err := s.client.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return attemptResult{result: resultRetry, reason: "webhook request timed out", interrupted: true}
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return attemptResult{result: resultRetry, reason: "webhook request timed out"}
		}
		return attemptResult{result: resultRetry, reason: "webhook connection failed"}
	}
	defer func() { _ = response.Body.Close() }()
	var result attemptResult
	switch {
	case response.StatusCode >= 200 && response.StatusCode < 300:
		result = attemptResult{result: resultOK}
	case response.StatusCode == http.StatusRequestTimeout || response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500:
		result = attemptResult{
			result:     resultRetry,
			reason:     "HTTP " + strconv.Itoa(response.StatusCode),
			retryAfter: parseRetryAfter(response.Header.Get("Retry-After"), s.clock.Now(), s.config.MaxBackoff),
		}
	default:
		result = attemptResult{result: resultPermanent, reason: "HTTP " + strconv.Itoa(response.StatusCode)}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, s.config.MaxResponseBytes))
	return result
}

func (s *Service) logNotification(ctx context.Context, notification Notification) {
	level := slog.LevelInfo
	switch notification.Incident.Severity {
	case core.SeverityInfo:
	case core.SeverityWarning:
		level = slog.LevelWarn
	case core.SeverityCritical:
		level = slog.LevelError
	}
	s.logger.LogAttrs(ctx, level, "incident alert",
		slog.Int("version", notification.Version),
		slog.String("transition", string(notification.Transition)),
		slog.String("transitionAt", notification.TransitionAt),
		slog.Any("resolution", notification.Resolution),
		slog.Any("incident", notification.Incident),
		slog.String("dataSource", string(notification.DataSource)),
	)
}

func (s *Service) backoff(attempt int) time.Duration {
	maximum := s.config.BaseBackoff
	for current := 0; current < attempt && maximum < s.config.MaxBackoff; current++ {
		if maximum > s.config.MaxBackoff/2 {
			maximum = s.config.MaxBackoff
		} else {
			maximum *= 2
		}
	}
	if maximum > s.config.MaxBackoff {
		maximum = s.config.MaxBackoff
	}
	s.randMu.Lock()
	var delay time.Duration
	if maximum == time.Duration(1<<63-1) {
		delay = time.Duration(s.random.Uint64() >> 1)
	} else {
		delay = time.Duration(s.random.Int64N(int64(maximum) + 1))
	}
	s.randMu.Unlock()
	return delay
}

func parseRetryAfter(value string, now time.Time, maximum time.Duration) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds <= 0 {
			return 0
		}
		if seconds > int64(maximum/time.Second) {
			return maximum
		}
		return time.Duration(seconds) * time.Second
	}
	when, err := http.ParseTime(value)
	if err != nil || !when.After(now) {
		return 0
	}
	return min(when.Sub(now), maximum)
}

func decodePayload(data []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return fmt.Errorf("multiple JSON values")
	}
	return nil
}

func validIncidentEvent(event core.IncidentEvent) bool {
	return event.IncidentID > 0 && validTransition(event.Transition) && severityRank(event.Severity) > 0
}

func validAlertEvent(event alertEvent) bool {
	return event.IncidentID > 0 && validTransition(event.Transition) && severityRank(event.Severity) > 0 && !event.TransitionAt.IsZero()
}

func validTransition(transition core.IncidentTransition) bool {
	return transition == core.IncidentOpened || transition == core.IncidentEscalated || transition == core.IncidentResolved
}

func alertTopic(channel string) string { return "alert/" + channel }

func (s *Service) consumerName(worker string) string {
	return s.config.ConsumerPrefix + "/" + s.config.ConsumerToken + "/" + worker
}

func abandonClaim() error { return nil }
