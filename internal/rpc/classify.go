package rpc

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type requestShape struct {
	rangeLen uint64
	blockTag bool
}

type failure struct {
	status     int
	rpcCode    int
	message    string
	method     string
	shape      requestShape
	cause      error
	retryAfter string
}

type classificationRule struct {
	kind  core.ErrorKind
	match func(f failure, message string) bool
}

func containsAny(s string, values ...string) bool {
	for _, value := range values {
		if strings.Contains(s, value) {
			return true
		}
	}
	return false
}

var classificationRules = []classificationRule{
	{core.KindRangeTooLarge, func(f failure, m string) bool {
		return f.method == "eth_getLogs" && (containsAny(m,
			"range limit", "range is too large", "block range is too wide", "block range too large", "too many blocks", "maximum block range",
			"exceeds the maximum of", "ranges over", "limited to a") ||
			m == "limit exceeded" || m == "query limit exceeded" ||
			limitedBlocksPattern.MatchString(m))
	}},
	{core.KindResponseTooLarge, func(f failure, m string) bool {
		return f.status == http.StatusRequestEntityTooLarge || containsAny(m,
			"too many results", "response size", "response too large", "query returned", "result window", "log response size exceeded")
	}},
	{core.KindRateLimited, func(f failure, m string) bool {
		return f.status == http.StatusTooManyRequests || containsAny(m,
			"request limit reached", "too many requests", "rate limit", "rate-limit", "requests per second", "compute units per second")
	}},
	{core.KindUnsupported, func(f failure, m string) bool {
		return f.status == http.StatusUnauthorized || f.status == http.StatusForbidden || f.rpcCode == -32601 ||
			(f.shape.blockTag && (f.rpcCode == -32602 || containsAny(m, "invalid argument", "invalid params"))) ||
			containsAny(m, "api key", "personal token", "access token", "paid plan", "free plan", "method not found",
				"method is not available", "method not supported", "unsupported method", "safe block not found", "finalized block not found",
				"archive requests", "historical state", "missing trie node", "state is not available", "pruned", "cannot fulfill request", "chain is not available")
	}},
	{core.KindNotFound, func(f failure, m string) bool {
		return containsAny(m, "unknown block", "header not found", "block not found", "unknown transaction", "transaction not found")
	}},
	{core.KindInvalidRequest, func(f failure, m string) bool {
		return f.rpcCode == -32602 || (f.method == "eth_call" && containsAny(m, "execution reverted", "revert")) ||
			containsAny(m, "invalid params", "invalid parameter", "invalid argument")
	}},
	{core.KindTransient, func(f failure, _ string) bool {
		return f.status >= 500 || f.cause != nil
	}},
}

var limitedBlocksPattern = regexp.MustCompile(`limited to\s+(?:[0-9][0-9,]*\s*-\s*)?[0-9][0-9,]*\s+blocks`)

var rangeLimitPatterns = []*regexp.Regexp{
	regexp.MustCompile(`ranges? over\s+([0-9][0-9,]*)\s+blocks?`),
	regexp.MustCompile(`maximum of\s+([0-9][0-9,]*)\s+blocks?`),
	regexp.MustCompile(`limited to(?: a)?\s+([0-9][0-9,]*)\s+(?:blocks?\s+)?range`),
	regexp.MustCompile(`limited to\s+[0-9][0-9,]*\s*-\s*([0-9][0-9,]*)\s+blocks?`),
	regexp.MustCompile(`maximum block range(?: is|:)\s*([0-9][0-9,]*)`),
	regexp.MustCompile(`block range limit(?: is|:)\s*([0-9][0-9,]*)`),
	regexp.MustCompile(`maximum allowed range(?: is|:)\s*([0-9][0-9,]*)`),
	regexp.MustCompile(`limited to\s+([0-9][0-9,]*)\s+blocks?`),
	regexp.MustCompile(`up to\s+([0-9][0-9,]*)\s+blocks?`),
	regexp.MustCompile(`([0-9][0-9,]*)[- ]block cap`),
}

func statedRangeLimit(message string) uint64 {
	m := strings.ToLower(message)
	for _, pattern := range rangeLimitPatterns {
		parts := pattern.FindStringSubmatch(m)
		if len(parts) != 2 {
			continue
		}
		n, err := strconv.ParseUint(strings.ReplaceAll(parts[1], ",", ""), 10, 64)
		if err == nil && n > 0 {
			return n
		}
	}
	return 0
}

func classifyFailure(chain core.ChainID, provider string, now time.Time, f failure) *core.Error {
	m := strings.ToLower(strings.TrimSpace(f.message))
	kind := core.KindUnknown
	switch {
	case errors.Is(f.cause, context.Canceled):
		kind = core.KindCanceled
	case errors.Is(f.cause, context.DeadlineExceeded):
		kind = core.KindTransient
	default:
		for _, rule := range classificationRules {
			if rule.match(f, m) {
				kind = rule.kind
				break
			}
		}
	}
	if kind == core.KindRangeTooLarge && f.shape.rangeLen == 1 {
		kind = core.KindUnsupported
	}
	ce := &core.Error{Kind: kind, Op: f.method, ChainID: chain, Provider: provider}
	if kind == core.KindRateLimited {
		ce.RetryAfter = parseRetryAfter(now, f.retryAfter)
	}
	if f.cause != nil {
		switch kind {
		case core.KindCanceled:
			ce.Err = context.Canceled
		case core.KindTransient:
			if errors.Is(f.cause, context.DeadlineExceeded) {
				ce.Err = context.DeadlineExceeded
			} else {
				ce.Err = errors.New("provider transport failed")
			}
		case core.KindUnknown, core.KindRateLimited, core.KindRangeTooLarge, core.KindResponseTooLarge,
			core.KindNotFound, core.KindUnsupported, core.KindInconsistent, core.KindInvalidRequest, core.KindFatal:
			ce.Err = errors.New("provider request failed")
		}
	} else if f.status != 0 || f.rpcCode != 0 || f.message != "" {
		ce.Err = errors.New("provider rejected request")
	}
	return ce
}

func parseRetryAfter(now time.Time, value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseUint(value, 10, 31); err == nil {
		return time.Duration(seconds) * time.Second
	}
	when, err := http.ParseTime(value)
	if err != nil || !when.After(now) {
		return 0
	}
	return when.Sub(now)
}
