package rpc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type requestShape struct {
	rangeLen      uint64
	rangeOverflow bool
	blockTag      bool
}

type failure struct {
	status     int
	rpcCode    int
	message    string
	method     string
	shape      requestShape
	cause      error
	callerErr  error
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
	{core.KindRateLimited, func(f failure, m string) bool {
		return f.status == http.StatusTooManyRequests || containsAny(m,
			"request limit reached", "too many requests", "rate limit", "rate-limit", "rate exceeded", "request rate",
			"requests per second", "compute units per second")
	}},
	{core.KindResponseTooLarge, func(f failure, m string) bool {
		return containsAny(m,
			"too many results", "response size", "response too large", "query returned", "result window", "log response size exceeded")
	}},
	{core.KindRangeTooLarge, func(f failure, m string) bool {
		return f.method == "eth_getLogs" && isRangeLimitMessage(m)
	}},
	{core.KindUnsupported, func(f failure, m string) bool {
		return (f.status >= 300 && f.status < 400) || f.status == http.StatusUnauthorized || f.status == http.StatusForbidden ||
			f.status == http.StatusNotFound || f.status == http.StatusMethodNotAllowed || f.status == http.StatusGone ||
			(f.status == http.StatusRequestEntityTooLarge && f.method != "eth_getLogs") || f.rpcCode == -32601 ||
			(f.shape.blockTag && (f.rpcCode == -32602 || containsAny(m, "invalid argument", "invalid params"))) ||
			containsAny(m, "api key", "personal token", "access token", "paid plan", "free plan", "method not found",
				"method is not available", "method not supported", "unsupported method", "safe block not found", "finalized block not found",
				"archive requests", "historical state", "missing trie node", "state is not available", "pruned", "cannot fulfill request", "chain is not available")
	}},
	{core.KindNotFound, func(f failure, m string) bool {
		return containsAny(m, "unknown block", "header not found", "block not found", "unknown transaction", "transaction not found",
			"for hash not found", "not currently canonical", "beyond current head")
	}},
	{core.KindInvalidRequest, func(f failure, m string) bool {
		return (f.method == "eth_call" && (f.rpcCode == 3 || containsAny(m, "execution reverted"))) ||
			(f.rpcCode == -32602 && f.method != "eth_getLogs") ||
			(f.method != "eth_getLogs" && containsAny(m, "invalid params", "invalid parameter", "invalid argument"))
	}},
	{core.KindTransient, func(f failure, _ string) bool {
		return f.status >= 500 || f.cause != nil
	}},
}

var limitedBlocksPattern = regexp.MustCompile(`limited to\s+(?:a\s+)?(?:[0-9][0-9,]*\s*-\s*)?[0-9][0-9,]*\s+blocks`)

func isRangeLimitMessage(message string) bool {
	return containsAny(message, "range limit", "range is too large", "block range is too wide", "block range too large",
		"too many blocks", "maximum block range", "exceeds the maximum of", "ranges over") ||
		message == "limit exceeded" || message == "query limit exceeded" || limitedBlocksPattern.MatchString(message) ||
		statedRangeLimit(message) > 0
}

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
	regexp.MustCompile(`up to\s+a\s+([0-9][0-9,]*)\s+blocks?\s+range`),
	regexp.MustCompile(`block range too large,?\s*max(?:imum)?\s+([0-9][0-9,]*)`),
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
	singleBlockRange := false
	switch {
	case f.callerErr != nil:
		kind = core.KindCanceled
	default:
		for _, rule := range classificationRules {
			if rule.match(f, m) {
				kind = rule.kind
				break
			}
		}
		if kind == core.KindUnknown && f.status == http.StatusRequestEntityTooLarge && f.method == "eth_getLogs" {
			kind = core.KindResponseTooLarge
		}
	}
	if kind == core.KindRangeTooLarge && f.shape.rangeLen == 1 {
		kind = core.KindUnsupported
		singleBlockRange = true
	}
	ce := &core.Error{Kind: kind, Op: f.method, ChainID: chain, Provider: provider}
	if kind == core.KindRateLimited {
		ce.RetryAfter = parseRetryAfter(now, f.retryAfter)
	}
	switch {
	case f.callerErr != nil:
		ce.Err = f.callerErr
	case kind == core.KindInvalidRequest && f.method == "eth_call" &&
		(f.rpcCode == 3 || containsAny(m, "execution reverted")):
		ce.Err = fmt.Errorf("JSON-RPC error %d: %w", f.rpcCode, core.ErrCallReverted)
	case f.cause != nil:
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
	case singleBlockRange:
		ce.Err = fmt.Errorf("provider rejected single-block range: %w", errSingleBlockRange)
	case kind == core.KindUnsupported && isAccessRefusal(f, m):
		ce.Err = fmt.Errorf("provider access refused: %w", errAccessRefusal)
	case kind == core.KindUnsupported && f.shape.blockTag:
		ce.Err = fmt.Errorf("provider refused block tag: %w", errBlockTagRefusal)
	case f.status != 0 || f.rpcCode != 0 || f.message != "":
		ce.Err = providerRejection(f.status, f.rpcCode)
	}
	return ce
}

func isAccessRefusal(f failure, message string) bool {
	return (f.status >= 300 && f.status < 400) || f.status == http.StatusUnauthorized ||
		f.status == http.StatusForbidden || f.status == http.StatusNotFound ||
		f.status == http.StatusMethodNotAllowed || f.status == http.StatusGone ||
		containsAny(message, "api key", "personal token", "access token", "paid plan", "free plan",
			"archive requests", "historical state", "missing trie node", "state is not available", "pruned")
}

func providerRejection(status, code int) error {
	switch {
	case status != 0 && code != 0:
		return fmt.Errorf("provider rejected request (HTTP %d, JSON-RPC %d)", status, code)
	case status != 0:
		return fmt.Errorf("provider rejected request (HTTP %d)", status)
	case code != 0:
		return fmt.Errorf("provider rejected request (JSON-RPC %d)", code)
	default:
		return errors.New("provider rejected request")
	}
}

func matchesClassificationMessage(method string, shape requestShape, message string) bool {
	f := failure{method: method, shape: shape}
	m := strings.ToLower(strings.TrimSpace(message))
	for _, rule := range classificationRules {
		if rule.match(f, m) {
			return true
		}
	}
	return false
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
