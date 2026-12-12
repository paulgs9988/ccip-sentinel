// Package delivery routes incident transitions to configured alert channels
// and delivers each channel's outbox messages.
package delivery

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const (
	// PollInterval is how long an idle worker waits before claiming again.
	PollInterval = 2 * time.Second
	// BaseBackoff is the first factor in full-jitter delivery retry delays.
	BaseBackoff = 2 * time.Second
	// MaxBackoff caps full-jitter delays and Retry-After values.
	MaxBackoff = 10 * time.Minute
	// MaxResponseBytes bounds how much of a webhook response body is read.
	MaxResponseBytes int64 = 64 << 10
)

// Secret is a resolved secret value. Its formatting and logging methods never
// reveal the value.
type Secret string

func (Secret) String() string               { return "<redacted>" }
func (Secret) GoString() string             { return "<redacted>" }
func (Secret) LogValue() slog.Value         { return slog.StringValue("<redacted>") }
func (Secret) MarshalText() ([]byte, error) { return []byte("<redacted>"), nil }
func (Secret) MarshalJSON() ([]byte, error) { return json.Marshal("<redacted>") }

func (s Secret) value() string { return string(s) }

// ChannelType selects a delivery mechanism.
type ChannelType string

const (
	ChannelLog     ChannelType = "log"
	ChannelWebhook ChannelType = "webhook"
)

// Filter selects incident transitions accepted by a channel. Empty Kinds and
// DataSources mean all values, and an empty MinSeverity means info.
type Filter struct {
	MinSeverity core.Severity
	Kinds       []core.IncidentKind
	DataSources []core.DataSource
}

// Channel is one configured delivery destination.
type Channel struct {
	Name          string
	Type          ChannelType
	Filter        Filter
	URL           Secret
	SigningSecret Secret
}

// Config controls delivery worker timing and resource bounds. Values are
// explicit because every wait and I/O bound is part of process wiring.
type Config struct {
	ConsumerPrefix string
	// ConsumerToken distinguishes this process run. When empty, New draws a
	// fresh 16-hex-digit token from crypto/rand.
	ConsumerToken       string
	PollInterval        time.Duration
	OutboxVisibility    time.Duration
	DeliveryTimeout     time.Duration
	OutboxMaxAttempts   int
	BaseBackoff         time.Duration
	MaxBackoff          time.Duration
	MaxResponseBytes    int64
	consumerTokenReader io.Reader
}

// Validate checks worker timing and resource bounds.
func (c Config) Validate() error {
	c = c.withDefaults()
	if strings.TrimSpace(c.ConsumerPrefix) == "" {
		return fmt.Errorf("alert delivery: consumer prefix is required")
	}
	if c.PollInterval <= 0 {
		return fmt.Errorf("alert delivery: poll interval must be positive")
	}
	if c.OutboxVisibility <= 0 {
		return fmt.Errorf("alert delivery: outbox visibility must be positive")
	}
	if c.DeliveryTimeout <= 0 {
		return fmt.Errorf("alert delivery: delivery timeout must be positive")
	}
	if c.DeliveryTimeout > c.OutboxVisibility/2 {
		return fmt.Errorf("alert delivery: delivery timeout must not exceed half the outbox visibility")
	}
	if c.OutboxMaxAttempts <= 0 {
		return fmt.Errorf("alert delivery: outbox max attempts must be positive")
	}
	if c.BaseBackoff <= 0 || c.MaxBackoff <= 0 || c.BaseBackoff > c.MaxBackoff {
		return fmt.Errorf("alert delivery: backoff bounds must be positive and ordered")
	}
	if c.MaxResponseBytes <= 0 {
		return fmt.Errorf("alert delivery: maximum response bytes must be positive")
	}
	return nil
}

func (c Config) withDefaults() Config {
	if c.PollInterval == 0 {
		c.PollInterval = PollInterval
	}
	if c.BaseBackoff == 0 {
		c.BaseBackoff = BaseBackoff
	}
	if c.MaxBackoff == 0 {
		c.MaxBackoff = MaxBackoff
	}
	if c.MaxResponseBytes == 0 {
		c.MaxResponseBytes = MaxResponseBytes
	}
	return c
}

func (c *Config) ensureConsumerToken() error {
	if c.ConsumerToken != "" {
		return nil
	}
	var token [8]byte
	reader := c.consumerTokenReader
	if reader == nil {
		reader = rand.Reader
	}
	if _, err := io.ReadFull(reader, token[:]); err != nil {
		return fmt.Errorf("alert delivery: create consumer token: %w", err)
	}
	c.ConsumerToken = hex.EncodeToString(token[:])
	return nil
}

func validateChannels(channels []Channel) error {
	seen := make(map[string]struct{}, len(channels))
	for i := range channels {
		channel := channels[i]
		if strings.TrimSpace(channel.Name) == "" {
			return fmt.Errorf("alert delivery: channel name is required")
		}
		if _, exists := seen[channel.Name]; exists {
			return fmt.Errorf("alert delivery: duplicate channel name %q", channel.Name)
		}
		seen[channel.Name] = struct{}{}
		switch channel.Type {
		case ChannelLog:
		case ChannelWebhook:
			parsed, err := url.ParseRequestURI(channel.URL.value())
			if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
				return fmt.Errorf("alert delivery: webhook URL for channel %q is invalid", channel.Name)
			}
		default:
			return fmt.Errorf("alert delivery: channel %q has unknown type %q", channel.Name, channel.Type)
		}
		if err := validateFilter(channel.Name, channel.Filter); err != nil {
			return err
		}
	}
	return nil
}

func validateFilter(channel string, filter Filter) error {
	if filter.MinSeverity != "" && severityRank(filter.MinSeverity) == 0 {
		return fmt.Errorf("alert delivery: channel %q has unknown minimum severity", channel)
	}
	validKinds := make(map[core.IncidentKind]struct{}, len(core.IncidentKinds()))
	for _, kind := range core.IncidentKinds() {
		validKinds[kind] = struct{}{}
	}
	for _, kind := range filter.Kinds {
		if _, ok := validKinds[kind]; !ok {
			return fmt.Errorf("alert delivery: channel %q has unknown incident kind", channel)
		}
	}
	for _, source := range filter.DataSources {
		if source != core.DataLive && source != core.DataSimulated {
			return fmt.Errorf("alert delivery: channel %q has unknown data source", channel)
		}
	}
	return nil
}

func (f Filter) accepts(kind core.IncidentKind, severity core.Severity, source core.DataSource) bool {
	minimum := f.MinSeverity
	if minimum == "" {
		minimum = core.SeverityInfo
	}
	if severityRank(severity) < severityRank(minimum) {
		return false
	}
	if len(f.Kinds) > 0 && !contains(f.Kinds, kind) {
		return false
	}
	return len(f.DataSources) == 0 || contains(f.DataSources, source)
}

func contains[T comparable](values []T, value T) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func severityRank(severity core.Severity) int {
	switch severity {
	case core.SeverityInfo:
		return 1
	case core.SeverityWarning:
		return 2
	case core.SeverityCritical:
		return 3
	default:
		return 0
	}
}
