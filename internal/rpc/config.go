package rpc

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	defaultTimeout          = 10 * time.Second
	defaultMaxAttempts      = 4
	defaultBaseBackoff      = 200 * time.Millisecond
	defaultMaxBackoff       = 10 * time.Second
	defaultMaxRetryAfter    = 30 * time.Second
	defaultRatePerSecond    = 10.0
	defaultBurst            = 20
	defaultMaxConcurrency   = 4
	defaultFailureThreshold = 5
	defaultOpenFor          = 30 * time.Second
	defaultMaxOpenFor       = 5 * time.Minute
	defaultMaxHeadLag       = 30 * time.Second
	defaultProbeInterval    = 30 * time.Second
	defaultMaxBatch         = 10
	defaultMethodFailures   = 5
	defaultMethodCooldown   = 10 * time.Minute
	defaultMaxMethodCool    = 6 * time.Hour
	defaultHistorySlack     = uint64(1000)
	defaultMaxResponseBytes = int64(64 << 20)
	defaultStatusWindow     = 5 * time.Minute
)

// PoolConfig controls routing and provider health for one chain. Zero values
// select the defaults in docs/spec/ARCHITECTURE.md section 17.
type PoolConfig struct {
	Timeout                time.Duration
	MaxAttempts            int
	BaseBackoff            time.Duration
	MaxBackoff             time.Duration
	MaxRetryAfter          time.Duration
	RatePerSecond          float64
	Burst                  int
	MaxConcurrency         int
	FailureThreshold       int
	OpenFor                time.Duration
	MaxOpenFor             time.Duration
	MaxHeadLag             time.Duration
	ProbeInterval          time.Duration
	MaxBatch               int
	MaxRange               uint64
	MethodFailureThreshold int
	MethodCooldown         time.Duration
	MaxMethodCooldown      time.Duration
	HistoryFloorSlack      uint64
	MaxResponseBytes       int64
	StatusWindow           time.Duration
	RequireFinalizedTag    bool
}

// DefaultPoolConfig returns the documented RPC defaults.
func DefaultPoolConfig() PoolConfig { return PoolConfig{}.withDefaults() }

func (c PoolConfig) withDefaults() PoolConfig {
	if c.Timeout == 0 {
		c.Timeout = defaultTimeout
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = defaultMaxAttempts
	}
	if c.BaseBackoff == 0 {
		c.BaseBackoff = defaultBaseBackoff
	}
	if c.MaxBackoff == 0 {
		c.MaxBackoff = defaultMaxBackoff
	}
	if c.MaxRetryAfter == 0 {
		c.MaxRetryAfter = defaultMaxRetryAfter
	}
	if c.RatePerSecond == 0 {
		c.RatePerSecond = defaultRatePerSecond
	}
	if c.Burst == 0 {
		c.Burst = defaultBurst
	}
	if c.MaxConcurrency == 0 {
		c.MaxConcurrency = defaultMaxConcurrency
	}
	if c.FailureThreshold == 0 {
		c.FailureThreshold = defaultFailureThreshold
	}
	if c.OpenFor == 0 {
		c.OpenFor = defaultOpenFor
	}
	if c.MaxOpenFor == 0 {
		c.MaxOpenFor = defaultMaxOpenFor
	}
	if c.MaxHeadLag == 0 {
		c.MaxHeadLag = defaultMaxHeadLag
	}
	if c.ProbeInterval == 0 {
		c.ProbeInterval = defaultProbeInterval
	}
	if c.MaxBatch == 0 {
		c.MaxBatch = defaultMaxBatch
	}
	if c.MethodFailureThreshold == 0 {
		c.MethodFailureThreshold = defaultMethodFailures
	}
	if c.MethodCooldown == 0 {
		c.MethodCooldown = defaultMethodCooldown
	}
	if c.MaxMethodCooldown == 0 {
		c.MaxMethodCooldown = defaultMaxMethodCool
	}
	if c.HistoryFloorSlack == 0 {
		c.HistoryFloorSlack = defaultHistorySlack
	}
	if c.MaxResponseBytes == 0 {
		c.MaxResponseBytes = defaultMaxResponseBytes
	}
	if c.StatusWindow == 0 {
		c.StatusWindow = defaultStatusWindow
	}
	return c
}

// Validate checks pool limits after applying documented defaults.
func (c PoolConfig) Validate() error {
	c = c.withDefaults()
	switch {
	case c.Timeout <= 0:
		return fmt.Errorf("rpc pool: timeout must be positive")
	case c.MaxAttempts < 1:
		return fmt.Errorf("rpc pool: max attempts must be positive")
	case c.BaseBackoff < 0 || c.MaxBackoff <= 0 || c.BaseBackoff > c.MaxBackoff:
		return fmt.Errorf("rpc pool: backoff bounds are invalid")
	case c.MaxRetryAfter <= 0:
		return fmt.Errorf("rpc pool: max retry-after must be positive")
	case c.RatePerSecond <= 0:
		return fmt.Errorf("rpc pool: rate must be positive")
	case c.Burst < 1:
		return fmt.Errorf("rpc pool: burst must be positive")
	case c.MaxConcurrency < 1:
		return fmt.Errorf("rpc pool: max concurrency must be positive")
	case c.FailureThreshold < 1:
		return fmt.Errorf("rpc pool: failure threshold must be positive")
	case c.OpenFor <= 0 || c.MaxOpenFor < c.OpenFor:
		return fmt.Errorf("rpc pool: circuit open bounds are invalid")
	case c.MaxHeadLag < 0:
		return fmt.Errorf("rpc pool: max head lag must not be negative")
	case c.ProbeInterval <= 0:
		return fmt.Errorf("rpc pool: probe interval must be positive")
	case c.MaxBatch < 1:
		return fmt.Errorf("rpc pool: max batch must be positive")
	case c.MethodFailureThreshold < 1:
		return fmt.Errorf("rpc pool: method failure threshold must be positive")
	case c.MethodCooldown <= 0 || c.MaxMethodCooldown < c.MethodCooldown:
		return fmt.Errorf("rpc pool: method cooldown bounds are invalid")
	case c.MaxResponseBytes < 1:
		return fmt.Errorf("rpc pool: max response bytes must be positive")
	case c.StatusWindow < time.Second:
		return fmt.Errorf("rpc pool: status window must be at least one second")
	}
	return nil
}

// RequestGate is called once per HTTP request, immediately before it is sent,
// with the number of JSON-RPC calls carried by that request. Returning an
// error refuses the request.
type RequestGate func(ctx context.Context, calls int) error

// CallObserver receives each decoded JSON-RPC outcome. A whole-batch failure
// is one observation per distinct method, and an anchored read attributes it
// only to the primary method. A refused batch is not observed separately:
// each attempted single resend is observed, and resends stop at first failure.
type CallObserver func(method string, duration time.Duration, err error)

// ProviderConfig configures one JSON-RPC provider.
type ProviderConfig struct {
	Name             string
	URL              string
	Headers          http.Header
	Timeout          time.Duration
	MaxBatch         int
	MaxRange         uint64
	MaxResponseBytes int64
	RatePerSecond    float64
	Burst            int
	MaxConcurrency   int
	HideHost         bool

	Gate     RequestGate
	Observer CallObserver
}

// Host returns only the provider URL's scheme and authority.
func (c ProviderConfig) Host() string {
	if c.HideHost {
		return c.Name
	}
	u, err := url.Parse(c.URL)
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// Format prevents provider credentials from being exposed through fmt.
func (c ProviderConfig) Format(state fmt.State, _ rune) {
	_, _ = io.WriteString(state, "{Name:"+c.Name+" Host:"+c.Host()+"}")
}

// LogValue prevents provider credentials from being exposed through slog.
func (c ProviderConfig) LogValue() slog.Value {
	return slog.GroupValue(slog.String("name", c.Name), slog.String("host", c.Host()))
}

func (c ProviderConfig) withDefaults() ProviderConfig {
	if c.Timeout == 0 {
		c.Timeout = defaultTimeout
	}
	if c.MaxBatch == 0 {
		c.MaxBatch = defaultMaxBatch
	}
	if c.MaxResponseBytes == 0 {
		c.MaxResponseBytes = defaultMaxResponseBytes
	}
	if c.RatePerSecond == 0 {
		c.RatePerSecond = defaultRatePerSecond
	}
	if c.Burst == 0 {
		c.Burst = defaultBurst
	}
	if c.MaxConcurrency == 0 {
		c.MaxConcurrency = defaultMaxConcurrency
	}
	return c
}

// Validate checks the configuration. Zero values for documented parameters
// select the defaults from docs/spec/ARCHITECTURE.md section 17.
func (c ProviderConfig) Validate() error {
	c = c.withDefaults()
	if strings.TrimSpace(c.Name) == "" {
		return fmt.Errorf("rpc provider: name is required")
	}
	if strings.TrimSpace(c.URL) == "" {
		return fmt.Errorf("rpc provider %q: URL is required", c.Name)
	}
	u, err := url.Parse(c.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return fmt.Errorf("rpc provider %q: URL must be an absolute HTTP URL without user information", c.Name)
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("rpc provider %q: timeout must be positive", c.Name)
	}
	if c.MaxBatch < 1 {
		return fmt.Errorf("rpc provider %q: max batch must be positive", c.Name)
	}
	if c.MaxResponseBytes < 1 {
		return fmt.Errorf("rpc provider %q: max response bytes must be positive", c.Name)
	}
	if c.RatePerSecond <= 0 {
		return fmt.Errorf("rpc provider %q: rate must be positive", c.Name)
	}
	if c.Burst < 1 {
		return fmt.Errorf("rpc provider %q: burst must be positive", c.Name)
	}
	if c.MaxConcurrency < 1 {
		return fmt.Errorf("rpc provider %q: max concurrency must be positive", c.Name)
	}
	for name := range c.Headers {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("rpc provider %q: request header name is empty", c.Name)
		}
	}
	return nil
}
