package core

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrorKind classifies a failure by what the caller should do about it. The
// distinction that matters most in practice is between "slow down"
// (KindRateLimited) and "ask for less" (KindRangeTooLarge,
// KindResponseTooLarge): public RPC endpoints report both with similar
// wording, and shrinking the block span in response to a rate limit only
// multiplies the number of requests.
type ErrorKind uint8

const (
	// KindUnknown is an error nobody classified. It is retried like a
	// transient error and counted separately so that it gets classified.
	KindUnknown ErrorKind = iota
	// KindTransient covers timeouts, connection resets and HTTP 5xx. Retry
	// with backoff, on another provider when one is available.
	KindTransient
	// KindRateLimited means the provider asked the caller to slow down. Back
	// off, honour Error.RetryAfter, and do not shrink the block span.
	KindRateLimited
	// KindRangeTooLarge means the provider refuses the block span. Retry at
	// once with a smaller span; backing off does not help.
	KindRangeTooLarge
	// KindResponseTooLarge means the request matched more results than the
	// provider returns in one response. Retry with a smaller span.
	KindResponseTooLarge
	// KindNotFound means the provider does not know the block or transaction.
	// It may simply be behind: retry on another provider.
	KindNotFound
	// KindUnsupported means the provider works but will not serve this
	// request however often it is repeated: it does not implement the method
	// or block tag, it refuses history older than some depth, or it rejects
	// the method outright. Do not retry it on that provider; another provider
	// may serve it.
	KindUnsupported
	// KindInconsistent means the answer contradicts the canonical chain the
	// indexer tracks (for example a log whose block hash is not canonical).
	// Observe the chain again, then retry.
	KindInconsistent
	// KindInvalidRequest means the request itself is wrong: a bug or a bad
	// configuration value. Never retry.
	KindInvalidRequest
	// KindFatal means the provider cannot be used at all: it serves a chain
	// other than the configured one. Rejected credentials are
	// KindUnsupported, because the chain's other providers can still serve.
	KindFatal
	// KindCanceled means the caller's context ended.
	KindCanceled
)

func (k ErrorKind) String() string {
	switch k {
	case KindTransient:
		return "transient"
	case KindRateLimited:
		return "rate_limited"
	case KindRangeTooLarge:
		return "range_too_large"
	case KindResponseTooLarge:
		return "response_too_large"
	case KindNotFound:
		return "not_found"
	case KindUnsupported:
		return "unsupported"
	case KindInconsistent:
		return "inconsistent"
	case KindInvalidRequest:
		return "invalid_request"
	case KindFatal:
		return "fatal"
	case KindCanceled:
		return "canceled"
	default:
		return "unknown"
	}
}

// Retryable reports whether repeating the same request, after a delay or on
// another provider, can succeed.
func (k ErrorKind) Retryable() bool {
	switch k {
	case KindUnknown, KindTransient, KindRateLimited, KindNotFound, KindInconsistent:
		return true
	default:
		return false
	}
}

// ShrinkRange reports whether the request should be repeated with a smaller
// block span.
func (k ErrorKind) ShrinkRange() bool {
	return k == KindRangeTooLarge || k == KindResponseTooLarge
}

// Error is a classified failure. Every error that crosses a package boundary
// on the chain-access path is, or wraps, an *Error.
type Error struct {
	Kind    ErrorKind
	Op      string  // operation, for example "eth_getLogs" or "lease.renew"
	ChainID ChainID // zero when not chain-specific
	// Provider is the configured provider name. It is never a URL: URLs can
	// carry API keys and errors end up in logs, metrics and API responses.
	Provider string
	// RetryAfter is set for KindRateLimited when the provider said how long
	// to wait.
	RetryAfter time.Duration
	Err        error
}

func (e *Error) Error() string {
	msg := e.Kind.String()
	if e.Op != "" {
		msg = e.Op + ": " + msg
	}
	if e.Provider != "" {
		msg += " (provider " + e.Provider + ")"
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *Error) Unwrap() error { return e.Err }

// E builds a classified error.
func E(kind ErrorKind, op string, err error) *Error {
	return &Error{Kind: kind, Op: op, Err: err}
}

// Errorf builds a classified error from a format string.
func Errorf(kind ErrorKind, op, format string, args ...any) *Error {
	return &Error{Kind: kind, Op: op, Err: fmt.Errorf(format, args...)}
}

// KindOf returns the classification of err. Context cancellation is
// KindCanceled; an expired deadline is KindTransient, because per-request
// timeouts are the common source of deadline errors and are worth retrying. A
// nil error and an unclassified error are both KindUnknown.
func KindOf(err error) ErrorKind {
	if err == nil {
		return KindUnknown
	}
	var ce *Error
	if errors.As(err, &ce) {
		return ce.Kind
	}
	if errors.Is(err, context.Canceled) {
		return KindCanceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return KindTransient
	}
	return KindUnknown
}

// IsRetryable reports whether repeating the request can succeed.
func IsRetryable(err error) bool { return err != nil && KindOf(err).Retryable() }

// ShouldShrinkRange reports whether the request should be repeated with a
// smaller block span.
func ShouldShrinkRange(err error) bool { return err != nil && KindOf(err).ShrinkRange() }

// RetryAfter returns the provider-requested delay carried by err, if any.
func RetryAfter(err error) (time.Duration, bool) {
	var ce *Error
	if errors.As(err, &ce) && ce.RetryAfter > 0 {
		return ce.RetryAfter, true
	}
	return 0, false
}

// Sentinel errors. Compare with errors.Is.
var (
	// ErrLeaseHeld is returned by LeaseManager.Acquire when another holder has
	// an unexpired lease.
	ErrLeaseHeld = errors.New("lease is held by another holder")
	// ErrLeaseLost is returned by LeaseManager.Renew and Release when the
	// lease is no longer held with the given fencing token.
	ErrLeaseLost = errors.New("lease lost")
	// ErrFenced is returned by LeaseManager.CheckFence when the lease is no
	// longer held with the given token and holder. The surrounding
	// transaction must be rolled back.
	ErrFenced = errors.New("write rejected: stale fencing token")
	// ErrClaimLost is returned by Outbox.Retry and Outbox.Bury when the
	// message is no longer claimed by the caller: its visibility period ended
	// and another consumer may have it now.
	ErrClaimLost = errors.New("outbox claim lost")
	// ErrNoProvider is returned by Pinner when no provider of the chain can
	// be used right now (or, for PinOther, no other provider).
	ErrNoProvider = errors.New("no usable provider")
	// ErrReorgBeyondFinality is returned when the canonical chain diverges at
	// or below a block the indexer already treated as final. Ingestion for
	// that chain halts; it is never repaired silently.
	ErrReorgBeyondFinality = errors.New("chain reorganised below the finalized block")
	// ErrChainMismatch is returned when a provider reports a chain id other
	// than the configured one.
	ErrChainMismatch = errors.New("provider serves a different chain")
	// ErrCallReverted is returned by ChainClient.Call when the contract call
	// reverted. The error has KindInvalidRequest: the same call at the same
	// block reverts on every provider, so it is never retried.
	ErrCallReverted = errors.New("contract call reverted")
)
