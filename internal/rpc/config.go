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
	defaultMaxBatch         = 10
	defaultMaxResponseBytes = int64(64 << 20)
)

// RequestGate is called once per HTTP request, immediately before it is sent,
// with the number of JSON-RPC calls carried by that request. Returning an
// error refuses the request.
type RequestGate func(ctx context.Context, calls int) error

// CallObserver is called exactly once for every JSON-RPC call that was sent,
// after its result has been decoded and validated, with the final error for
// that call. Calls in one batch have the HTTP request's same elapsed time. A
// refused batch is not observed separately: each retried single call is
// observed once, and the refusal is exposed by BatchSupported.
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

	Gate     RequestGate
	Observer CallObserver
}

// Host returns only the provider URL's scheme and authority.
func (c ProviderConfig) Host() string {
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
	for name := range c.Headers {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("rpc provider %q: request header name is empty", c.Name)
		}
	}
	return nil
}
