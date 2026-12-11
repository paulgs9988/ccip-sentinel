# 0008. RPC provider pool
Status: Accepted · Date: 2026-12-10

## Context

All chain data comes through JSON-RPC endpoints (`docs/spec/ARCHITECTURE.md` §1, §5; bare section numbers below refer
to that file), mostly keyless public ones. A probe of those endpoints for the chains in scope
(`docs/research/official-docs.md` §7) found range caps on `eth_getLogs` of 50, 100 and 200 blocks; a persistent HTTP
429 on `eth_getLogs` only, even at 100 blocks, on Base's official endpoint while other methods worked; `-32005 "limit
exceeded"` on BSC's official endpoint even for 10 blocks; HTTP 403 "Archive requests require a personal token" at
history depths that differ per chain; endpoints that were down, needed a key or served a stale `finalized` block; and
load-balancer skew between successive calls. Block times differ by about 60× between chains (same section, notes).

Providers report "too many requests" and "this request asks for too much" with overlapping codes (`-32005`, `-32602`,
HTTP 429, 413 or 400). Reacting to a range limit by backing off, or to a rate limit by shrinking the range, stalls
ingestion (`core.ErrorKind` comment). Some of the failures above are neither: the provider works, but will never serve
this one request (§5.2 "Providers that cannot serve a request").

## Decision

`internal/rpc` implements `core.ChainClient` and `core.Pinner` over one or more providers per chain (§5.2). Each
element, and what happens without it:

- **Token bucket and concurrency limit per provider** (10 calls/s, burst 20, 4 in flight). A batch takes one token per
  call and one concurrency slot. Callers wait, bounded by their context. Without it, loops exceed the provider's limit
  and spend their budget on 429s; this is also where back-pressure reaches ingestion (ADR 0012).
- **Batches** of at most `rpc.MaxBatch` (10) calls; a provider that rejects batches is switched to single calls until
  restart. Batching keeps the anchor and its logs on one backend (ADR 0003); it saves round trips, not budget.
- **Classification table** from (HTTP status, JSON-RPC code, message pattern) to `core.ErrorKind`, seeded from observed
  messages, one test per entry. `KindRateLimited` pauses the provider and honours `Retry-After` (capped at 30 s);
  `KindRangeTooLarge` and `KindResponseTooLarge` go back to the caller, which halves its span (§7.6). Where the message
  states the limit ("maximum of 100 blocks"), the pool remembers it and refuses larger ranges itself, so the span search
  costs no further requests. Unrecognised errors are `KindUnknown`.
- **Per-method availability.** After `rpc.MethodFailureThreshold` (5) consecutive failures of one method on one
  provider that are the provider's doing, including rate limits, the method is unavailable there for
  `rpc.MethodCooldown` (10 min, doubling to 6 h) and fails at once with `KindUnsupported`. A "range too large" for a
  single block is reclassified as `KindUnsupported`. HTTP 401 and 403 and messages asking for a key or a paid plan are
  `KindUnsupported`; when they named a block range, the highest refused block becomes the provider's history floor and
  older requests go elsewhere. A provider without `eth_getLogs` or `eth_getBlockByNumber` is not pinned. Without this,
  the BSC and Base behaviours above look like range limits or rate limits forever, and the circuit breaker never sees
  them because the provider's other answers keep resetting its count.
- **Retries with full jitter**: delay before attempt *n* uniform in `[0, min(10 s, 200 ms × 2^n)]`, at most 4 attempts
  across providers. `KindUnsupported` moves an unpinned call to the next provider at once. Without jitter, retries from
  several chains and processes synchronise into bursts (§18).
- **Circuit breaker per provider**: opens after 5 consecutive provider faults for 30 s, doubling to 5 min; half-open
  lets the next health probe through, preceded by the chain-id check. Without it every call to a dead endpoint pays
  the full 10 s timeout before failing over.
- **Selection, pinning and health probes.** Usable providers first, then by head, then latency. A provider whose head
  block is older, by block timestamp, than the newest head seen by more than `rpc.MaxHeadLag` (30 s) is skipped: a
  duration, because no block count suits chains whose block times differ 60-fold. `Pin` is sticky so the engine follows
  one view of the chain; `PinOther` gives a second opinion without moving the pin; `Distrust` opens a provider's circuit
  when another provider contradicted it on final data (ADR 0013); both return `ErrNoProvider` when nothing qualifies.
  Every `rpc.ProbeInterval` (30 s) the pool reads the head of providers not otherwise used, so a failover does not go to
  a provider last heard from hours ago.
- **Chain-id check** before first use and when a circuit closes; a mismatch disables the provider with `KindFatal`.
  Without it, a mistyped URL feeds one chain's logs into another chain's tables.
- **URL secrecy.** URLs never appear in errors, logs, metric labels, the database or the API; providers are named by
  name and by scheme and host, and transport errors are rewritten because the standard HTTP client embeds the URL.
- **Response size limit** (64 MiB) maps an oversized body to `KindResponseTooLarge` instead of exhausting memory.

## Alternatives considered

**A third-party or self-hosted RPC proxy.** Another service to deploy and monitor, and it hides which upstream
answered. The anchored read (ADR 0003), `Pin` and `PinOther` depend on knowing which upstream answered; a proxy that
load-balances per request reintroduces the skew the probe observed. Classification would still be needed for the
proxy's own errors.

**A single provider per chain.** The probe shows the official endpoint unusable for `eth_getLogs` on several chains
(Base 429, BSC disabled, Polygon now needs a key, Avalanche capped at 100 blocks), and endpoints go down. With one
provider every outage is a chain outage, reconciliation compares a provider with itself (§8 step 2), and a finality
contradiction cannot be checked against a second opinion (ADR 0013).

## Consequences

Better: engines see a small set of meaningful error kinds; a provider that cannot serve one method is set aside for that
method without being declared broken; operators see per-provider and per-method health (`provider_status`,
`sentinel_rpc_method_unavailable`) without secrets.

Worse: the table is empirical and will meet messages it has not seen; unknown errors are retried and counted so they get
classified. The pool now has many timers (cooldowns, open periods, probes, floors) whose interaction must be tested with
the fake clock (ADR 0010). Pinning narrows but does not close the window in which one URL fronts several backends.
Health probes cost one call per idle provider per probe interval.
