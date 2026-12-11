package rpc

import (
	"context"
	"fmt"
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

// RequestGate is called immediately before an HTTP request is sent. Calls is
// the number of JSON-RPC calls carried by the request. Returning an error
// refuses the request.
type RequestGate func(ctx context.Context, calls int) error

// CallObserver receives the result and elapsed time of every JSON-RPC call.
// Calls in one batch have the same elapsed time.
type CallObserver func(method string, duration time.Duration, err error)

// ProviderConfig configures one JSON-RPC provider.
type ProviderConfig struct {
	Name             string
	URL              string
	Headers          http.Header
	ExtraHeaders     http.Header
	Timeout          time.Duration
	MaxBatch         int
	MaxRange         uint64
	MaxResponseBytes int64

	Gate     RequestGate
	Observer CallObserver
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
	for _, headers := range []http.Header{c.Headers, c.ExtraHeaders} {
		for name := range headers {
			if strings.TrimSpace(name) == "" {
				return fmt.Errorf("rpc provider %q: request header name is empty", c.Name)
			}
		}
	}
	return nil
}
