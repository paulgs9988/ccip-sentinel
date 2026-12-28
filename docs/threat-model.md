# Threat model of CCIP Sentinel

What can go wrong on purpose or by a hostile input, what stops it in the code, and what nothing stops

This document is for the person who deploys the service. A **control** is listed only where it is in the code or the
configuration of this repository; the path beside it is where to look. A test name means that a test exists, not that
it was run for this document. What has no control is written under residual risk and collected in
[Not addressed](#5-not-addressed). The [status table of the README](../README.md#status) says what is implemented; the
service has not been run as a whole against a public network. A read-only check has been
([live-check.md](live-check.md)).

The contract is [the specification](spec/ARCHITECTURE.md). Behaviour under faults is in
[failure scenarios](failure-scenarios.md) and is not repeated here. The API is described in [api.md](api.md).

## 1. Scope and assumptions

**What is deployed.** One binary, `sentinel`, with the roles `indexer`, `alerts` and `api`
([section 4](spec/ARCHITECTURE.md#4-process-model)), and PostgreSQL. Prometheus and Grafana are optional. The `api`
role can also serve the dashboard's files.

**Who operates it.** One operator, who controls the host, the configuration file, the environment and the database.
The operator is trusted. There are no user accounts and no roles inside the service.

**What is public.** Everything read from the chains. **What is not:** provider URLs that contain keys, webhook URLs,
webhook signing secrets, the database URL, and the operational detail the service collects about itself (provider
names and hosts, error texts, alert channel names, thresholds).

**The service cannot move funds.** It holds no private key and sends no transaction. How this was checked:

- The only JSON-RPC methods named in `internal/rpc` outside tests are `eth_chainId`, `eth_getBlockByNumber`,
  `eth_getLogs`, `eth_call` and `eth_getTransactionByHash`.
- A search of `cmd/` and `internal/` for `eth_send`, `eth_sign`, `personal_`, signing-key names and curve libraries,
  outside tests, matches one file: `internal/sim/rpc.go`, part of the traffic simulator.
- `go list -deps ./cmd/sentinel` lists no `internal/sim` package and no third-party signing library.

The simulator (`cmd/simulator`) does send transactions, with accounts held by a local development node. Before it
writes it checks three things (`internal/sim/rpc.go`): the node reports one of the chain ids the simulator was started
with; the node answers `anvil_nodeInfo`, a method of the Anvil development node that an ordinary node does not have;
and the chain id is not that of a network in the chain presets (`internal/config/presets.go`), so a development node
that reports a public network's chain id is refused as well. The simulator is a tool for local development chains
and must never be pointed at anything else. The linter forbids go-ethereum (`.golangci.yml`).

## 2. Assets

| Asset | What losing it means |
|---|---|
| Integrity of what the service reports | The main harm: a message shown `executed` that was not, a failure or a delay that is not shown, a lane shown healthy that is cursed. People act on these. |
| Availability of monitoring | Alerts that do not arrive. |
| Secrets | Use of the operator's paid RPC quota; forged or redirected alerts; access to the database. |
| The host | Whatever else runs on it. |

## 3. Trust boundaries

```mermaid
flowchart LR
  C["Chains and contracts<br/>(anyone can deploy and send)"]
  P["RPC providers<br/>(untrusted input)"]
  subgraph operator["Run and trusted by the operator"]
    K["Configuration file<br/>and environment"]
    S["sentinel<br/>(indexer, alerts, api)"]
    D[("PostgreSQL")]
    F["Dashboard files"]
    M["Prometheus<br/>(optional)"]
  end
  U["API callers and browsers<br/>(anonymous)"]
  W["Alert receivers"]
  C --> P
  P -->|"JSON-RPC answers"| S
  K --> S
  S <--> D
  F --> S
  U -->|"HTTP GET"| S
  M -->|"scrapes /metrics"| S
  S -->|"HTTP POST"| W
```

The chains can reorganise, and in an extreme case replace a block that was called final. A provider is a separate
party from the chain it claims to show.

## 4. Threats and controls

Paths are relative to the repository. "Test" names a test in the same package.

### 4.1 RPC providers and chains

What a provider can do and what a second one buys is specified in
[section 5](spec/ARCHITECTURE.md#5-chain-access) and [section 8](spec/ARCHITECTURE.md#8-finality-reconciliation).

| Threat | Control | Where | Residual risk |
|---|---|---|---|
| A provider **omits or alters** logs. An execution disappears, or a failure reads as something else. | Each read is validated. Once blocks are final they are read again through another provider, and a difference is confirmed by a second read before the store changes. | `rpc.Endpoint.Logs`; `ingest` reconciliation; test `TestReconciliationDistrustsProviderThatOmittedRecordedLog` | Until the block is final the omission is what is shown. With one provider, a consistent omission is not detected. |
| A provider **invents** a log, for example a successful execution of a real message. | A final-range read that lacks a stored log, confirmed by another read, repairs the store. A log that only one read holds changes nothing. | `ingest` reconciliation; tests `TestReconciliationDoesNotMatchOnOneProvidersInventedLog`, `TestReconciliationSingleProviderCannotReplaceStoredLog` | **The invented log is shown until the block is final. With one provider it then passes reconciliation. With exactly two it can also pass: see below.** |
| A provider **serves another chain** (a mistyped URL). | `eth_chainId` is checked before first use and when a circuit closes; a mismatch disables the provider until restart. | `rpc.Endpoint.VerifyChainID`; tests `TestPoolChainIDMismatchDisablesProvider`, `TestHalfOpenProbeRechecksChainID` | A provider that reports the right id and serves other data passes this check. |
| A provider **stalls**. | A timeout per request (10 s by default), retries on another provider, a circuit breaker, and skipping a provider whose head lags. | `internal/rpc`; tests `TestRetrySwitchesProvider`, `TestPoolLaggingProviderSkippedByTimestampAndUsedWhenAlone` | With one provider the chain stops advancing. Detection is by incidents and metrics. |
| A provider **floods**: a huge or endless answer. | Response bodies are read to a limit (64 MiB by default). Redirects are not followed. | `rpc.readLimited`; test `TestResponseBodyThatNeverEndsIsLimited` | The limit is per response; several large responses can be in memory at once. |
| A provider sends **one enormous log, or one block with very many logs**. | The response limit above. A range of several blocks that returns more logs than the configured batch limit is read again with a smaller span. | `rpc.readLimited`; `internal/ingest/transaction.go`, `engine.go` | Below the response limit there is no limit on the size of one log's data, and none on the number of logs of a single block. The response limit counts bytes after decompression; decoding them takes further memory. |
| A provider reports **false block times**. | A range check on the value. | `internal/rpc/decode.go` | Block times are otherwise believed as given: they are not compared with the service's clock or with the block before. Lag, lateness and latency figures are computed from them. |
| A provider answers **calls** falsely: the Router's list of ramps, or the status of a lane. | Discovery keeps only contracts that report a supported type and a matching chain selector, and confirms a pair at a final block. | `registry.Registry.Discover`, `registry.Registry.Confirm`; test `TestDiscoveryConfirmationFilterAndFence` | Discovery, confirmation and status reads use the pool's current provider. **No second provider checks them.** A lying provider can have its own address followed, or report a cursed lane as not cursed. |
| A provider reports a **false final block**. | A final block that later differs gets a second opinion; if the record is contradicted and not supported, the chain halts and nothing is rewritten. | [7.4](spec/ARCHITECTURE.md#74-rollback); tests `TestIngestionModelDeepReorgHaltsAtFinality`, `TestSecondOpinion` | The finality position is taken from the provider in use. |
| **Providers share one upstream**, so they fail or lie together. | None. | | Reconciliation then compares a source with itself. Nothing checks that providers are independent. |
| **Only one provider** is configured. | None beyond the above. The configuration requires at least one, and `sentinel run` logs a warning for each chain that ends up with a single provider. | `internal/config/validate.go`; `warnSingleProviders` in `cmd/sentinel/run.go` | A second read is the same provider. It can only add logs that were missing. |
| A **reorganisation beyond finality**. | The chain halts with an incident. | [ADR 0013](adr/0013-halting-and-resuming-a-chain.md) | Resuming is the operator's decision, on evidence from the one provider asked (section 5, item 9). |
| **Look-alike events** from an attacker's contract. | Only addresses the configured Router names, plus the operator's `extraContracts`, and five event topics are read; an answer outside the filter is refused. | [21.2](spec/ARCHITECTURE.md#212-the-filter); `registry.Registry.Discover`; `rpc.Endpoint.Logs` | An `extraContracts` entry that fails validation is only warned about. The history of a newly followed address from before the Router named it is accepted ([21.1](spec/ARCHITECTURE.md#211-discovery)). |
| **Malformed or hostile log data** reaches the decoder. | Strict decoding with bounds; a 2.0 message id is recomputed; a log that does not decode is quarantined with an incident. | `internal/ccip`; tests `TestStrictness`, `TestDecodeAllocationBound`; `TestProjectQuarantinesBadLogAndContinuesThenRevertClearsIt` in `internal/lifecycle` | Fuzz targets run on their seed corpus only in `make verify`. While an execution log is quarantined the lane is not judged late. |

**Two providers and an inventing one.** This follows from reading `reconcilePassAttempt` in
`internal/ingest/reconciliation.go`; no test of this case was found. The store is written from the live provider A.
The final-range check reads provider B, which does not have A's invented log. The second read has no third provider and
goes to A, which shows the invented log again. That read equals the store, so the rule of
[section 8](spec/ARCHITECTURE.md#8-finality-reconciliation), step 5, keeps the record, distrusts **B**, the honest
provider, and marks the range as checked. A third independent provider gives the second read somewhere else to go. A
second provider therefore protects against one that leaves logs out, not against one that consistently adds them.

What the operator sees when this happens: no incident. The run is recorded as a `match`, B's circuit opens, the log
holds a warning that names the chain, the provider and the reason, the counter
`sentinel_rpc_provider_distrusted_total` moves for B (the providers dashboard has a panel for it), and
`/api/v1/providers` shows B with the error kind `inconsistent`; the circuit closes again later, so the distrust is not
permanent. A provider that is distrusted with nothing else wrong is the sign to look for. With a third, independent
provider C the second read goes to C: B and C agree, the invented log is taken out of the record, the run is recorded
as `repaired` and a `reconciliation_mismatch` incident opens.

### 4.2 Database

| Threat | Control | Where | Residual risk |
|---|---|---|---|
| A **second process**, or a stalled one, writes stale state. | Leases with fencing tokens, checked inside each write transaction. | [9.1](spec/ARCHITECTURE.md#91-leases-and-fencing); `coord` `CheckFence`; tests `TestStaleHolderEqualCursorIsFencedAndCommitsNothing`, `TestFencedEngineWritesNothing` | None found for processes of this service. |
| A **restored or failed-over database** is behind. | All state moves back together; the fence check compares holder and token. | [section 11](spec/ARCHITECTURE.md#11-failure-model) | Alerts already sent can be sent again. |
| A process starts with a **changed chain identity** or an unexpected schema. | Every role refuses to start without the expected schema version. A process with the `indexer` role also refuses a changed chain identity or finality policy without `--accept-chain-change`. | `cmd/sentinel`; test `TestRunRefusesAndAcceptsStoredFinalityChange` | A process without the `indexer` role does not compare its configured chains with the stored ones. |
| **SQL injection** through API parameters or chain data. | Values are passed as query parameters. The text added to queries is placeholders, fixed column and direction names chosen from validated values, and constants. | `internal/api` | Established by reading the code; no dedicated test was found. |
| Someone with **write access to the database** changes what is reported. | None. | | The database is trusted completely. |
| The traffic to the database is read or changed. | TLS follows `sslmode` in the database URL. | `store.Open` | The service does not require TLS. |
| The **database fills** or a table grows without bound. | A retention job prunes delivered outbox rows (7 days), matching reconciliation runs (7 days) and non-canonical logs and their event rows (30 days). | [9.4](spec/ARCHITECTURE.md#94-retention); `internal/maintenance` | Canonical logs, messages, incidents, reorganisations, buried deliveries and other reconciliation runs are kept for ever. No size limit, and no shipped alert rule watches disk space. Anyone who pays for messages on a followed lane adds rows. |

### 4.3 HTTP API callers

The API has **no authentication**
([28.1](spec/ARCHITECTURE.md#281-conventions)).

| Threat | Control | Where | Residual risk |
|---|---|---|---|
| Anyone who reaches the port **reads everything** the API serves. | The default listen address is `127.0.0.1:8080`. | `internal/config`; [section 29](spec/ARCHITECTURE.md#29-the-configuration-file) | Besides public chain data this includes provider names and hosts, alert channel names, thresholds, incident and status texts, and the version. |
| A caller **changes** data. | Only `GET` and `HEAD`; each query runs in a read-only transaction. | `api.Server.serveQuery`; test `TestQueriesAreReadOnlyAndTimedOut` | |
| **Expensive or many requests** slow the service. | Page limit 200, window at most 30 days, a limit on the rows a flag filter examines (`api.flagScanLimit`, 10,000 by default), a query and statement timeout (`api.queryTimeout`, 5 s by default), strict parameters. | `internal/api/params.go`, `config.go`; test `TestStrictParametersAndAPIErrors` | **No rate limit and no connection limit.** All roles of one process share one database pool, so API load can delay ingestion and alerts. |
| One answer is **very large**. | Lists are paged, 200 items at most; the commit roots in a message's detail are limited (20 by default). | `internal/api/config.go`, `message_detail.go` | A message's detail lists every stored send and execution row of that message. Whoever pays for many execution attempts of one message makes that answer grow. |
| **Slow clients** hold connections. | A header read timeout and an idle timeout; a write deadline on the event stream. | `cmd/sentinel/run.go` | No overall read or write timeout for other requests, and no limit on a request body (no handler reads one). Headers are limited only by Go's default of 1 MiB. |
| A caller takes **every event stream**. | A limit on open streams per process (`api.streamMaxClients`, 200 by default), then `503`. A slow stream's buffer is dropped. | `internal/api/stream.go`; test `TestStreamTopicsOverflowAndLimit` | The limit is not per caller. One caller can take every stream. |
| Traffic is **read or changed on the network**. | None in the service: it serves plain HTTP. | `cmd/sentinel/run.go` | TLS needs a proxy. |
| A web page reaches a **loopback instance by DNS rebinding**. | None: the `Host` header is not checked. | | The page could read what the API serves. |

### 4.4 Dashboard files and the browser

| Threat | Control | Where | Residual risk |
|---|---|---|---|
| **Path traversal**, hidden files, or a **symbolic link** that leaves the directory. | Files are opened below a root handle, paths are validated, names beginning with a dot and anything that is not a regular file are refused, no directory listing. `/api/` paths are never files. | `staticHandler` in `cmd/sentinel/run.go`; tests `TestStaticHandlerServesSPAWithoutListingsOrHiddenFiles`, `TestStaticHandlerConfinesSymbolicLinks`, `TestProcessHandlerReservesEveryAPISlashPath` | Everything else in the directory is public. Point `staticDir` only at the built dashboard. |
| **Markup injection** from chain data or error texts. | The API serves addresses, hashes and return data as hex. The dashboard's source uses no `dangerouslySetInnerHTML`, `innerHTML` or `eval`. An incident's evidence link is followed only for `/api/v1/` paths and `http` or `https` URLs. | `internal/api/json.go`; `web/src/pages/IncidentDetailPage.tsx` | **The `Content-Security-Policy` that is sent restricts framing only**; no policy restricts scripts or styles, so there is no second line of defence against injected markup. |
| Another **web site reads the API** from a visitor's browser. | No CORS header unless the origin is listed exactly. | `withCORS` in `cmd/sentinel/run.go` | CORS does not restrict clients that are not browsers. |
| A page **frames the dashboard**, or a browser **guesses the type** of a file. | Every response of the listener carries `X-Frame-Options: DENY`, `Content-Security-Policy: frame-ancestors 'none'`, `X-Content-Type-Options: nosniff` and `Referrer-Policy: no-referrer`. Dashboard files are served with a type named by their extension. | `withListenerHeaders` and `staticContentType` in `cmd/sentinel/run.go`; test `TestProcessHandlerResponseContract` | No policy restricts scripts or styles. |

### 4.5 Alert endpoints

See [section 26](spec/ARCHITECTURE.md#26-alert-delivery).

| Threat | Control | Where | Residual risk |
|---|---|---|---|
| Webhook delivery is used to **call internal addresses**. | URLs come only from the operator's environment; the API cannot set one. Redirects are not followed, the environment proxy is ignored, and at most 64 KiB of an answer is read. | `alert/delivery` `newHTTPClient`; test `TestWebhookOutcomeRulesAndRedirects` | **No restriction on the address**: loopback, link-local and private addresses are accepted. |
| A **forged alert** reaches the receiver. | An HMAC-SHA256 of the body in `X-Sentinel-Signature`, when a secret is configured. | `alert/delivery`; test `TestWebhookNotificationsMatchPublishedShapeAndHeaders` | Without a secret, deliveries are unsigned. The receiver must check the signature. |
| A captured alert is **replayed**, or read on the way. | The signed body holds `transitionAt` and the incident's id, so a receiver can refuse an old alert. The `Idempotency-Key` header lets it drop a repeat. | `alert/delivery` (`notification.go`, `delivery.go`) | The signature covers the body only: the `Idempotency-Key` header is not signed, and the body holds no delivery id or nonce. `http` webhook URLs are accepted. |
| A receiver is down and alerts are **lost**. | Retries with backoff, then the message is buried. | [9.2](spec/ARCHITECTURE.md#92-outbox) | A buried alert is not sent again by the service. |

### 4.6 Secrets, logs and configuration

| Threat | Control | Where | Residual risk |
|---|---|---|---|
| A **provider key** appears in a log, metric, error or API answer. | Errors are built from fixed texts, so a provider's own message text is not kept; a provider is shown by name and by scheme and host. | `rpc.ProviderConfig.Host`, `rpc` error classification; tests `TestSecretsNeverLeak`, `TestPoolSecretsNeverLeakFromStatusErrorsOrMetrics` | **A key that is part of the host name is published by `/api/v1/providers`, and stored in `provider_status.host`, unless `hideHost` is set.** It is off by default. A search of the code outside tests found no log line that prints a provider's host. |
| A secret is written into the **configuration file** or printed by `config check`. | Secrets come from variables (`urlEnv`, `secretEnv`) and print as `<set>`. A literal URL with user information, a query string or a fragment is rejected. | `internal/config`; tests `TestSecretRepresentationsAndRedaction`, `TestConfigCheckPrintsEffectiveConfigurationWithoutSecrets` | **A literal `url` is printed as it was written, path included, so a key in its path is accepted and printed.** A URL that carries a key belongs in `urlEnv`. |
| The database URL is seen in the **process list**. | Use `DATABASE_URL` for `migrate`, not `--database-url`. | `cmd/sentinel/commands.go` | The flag exists. Environment variables are readable by whoever controls the host. |
| A webhook URL or signing secret is **logged**. | A redacting type; delivery errors are fixed texts. | `alert/delivery`; test `TestSecretsAreRedactedEverywhere` | |
| **Internal error text** reaches anonymous callers. | API errors use a fixed detail for failures. | `internal/api/server.go` | **When a range keeps failing and the chain halts, the stored status and incident texts append the text of the error that caused it, unfiltered** (`haltRange` in `internal/ingest/transaction.go`). They are served by the API and sent in alerts. For a PostgreSQL error that text is the server's message and its SQLSTATE, which can quote stored values such as a message id; the driver's text for such an error holds no URL, password, host or statement. Nothing guarantees the same for every other error. |
| `/metrics` and the probes are open. | None beyond the listen address. | `processHandler` in `cmd/sentinel/run.go` | Metrics show chain, provider and channel names and activity. |
| The demonstration monitoring stack is exposed. | `deploy/compose.yaml` binds its ports to `127.0.0.1`. | `deploy/compose.yaml` | It uses the password `sentinel` and anonymous viewing in Grafana. It is not a production configuration. |

### 4.7 Build and supply chain

| Threat | Control | Where | Residual risk |
|---|---|---|---|
| A **vulnerable or replaced Go dependency**. | Module checksums; `make security` runs `govulncheck`, and CI runs it. | `go.sum`; `Makefile`; `.github/workflows/ci.yml` | No automated dependency updates are configured in the repository. |
| A **vulnerable npm dependency** of the dashboard. | A lock file and `npm ci`. | `web/package-lock.json`; `Makefile` | **npm packages are not scanned**: no `npm audit` in the make targets. |
| A **committed secret**. | `gitleaks` over the tree and the history. | `make security`; `.gitleaks.toml` | Detects known patterns only. |
| A **replaced build tool or CI action**. | Tool versions are pinned; CI actions are pinned by commit; the workflow token is read-only. | `Makefile`; `.github/workflows/ci.yml` | Container images are pinned by tag, not by digest. |
| A **replaced release artifact**. | The image is built from scratch and runs as a non-root user. | `Dockerfile` | No signing, software bill of materials or provenance. |

## 5. Not addressed

An operator must cover these, or accept them.

1. No authentication or authorisation on the API, the dashboard, `/metrics` or the probes.
2. No TLS on the listener.
3. No rate limit, connection limit or per-caller stream limit.
4. No content security policy for scripts and styles. The listener sets only the headers against framing, type
   guessing and referrer leakage (section 4.4).
5. No `Host` header check.
6. No check that providers are independent. A single provider is accepted, with a warning in the log.
7. No second provider for contract calls: discovery, confirmation and lane status.
8. With one or two providers, an invented log can survive the final-range check (section 4.1).
9. `chain inspect` and `chain resume` trust the one provider they ask and do not compare providers. A provider on a
   stale or wrong fork gives wrong evidence, and a rewind chosen on it discards a correct record.
10. No restriction on webhook addresses, and no requirement of HTTPS for webhooks or providers.
11. No delivery id or nonce in the signed webhook body, and the `Idempotency-Key` header is not signed. A receiver can
    still refuse old alerts by the signed `transitionAt`.
12. A key in a provider's host name is published unless `hideHost` is set; a key in the path of a literal URL is
    accepted and printed.
13. The text of the error that halted a chain, including a database server's message, reaches API callers and alert
    receivers through status and incident texts.
14. No protection against whoever can write to the database.
15. No size limit for the database and no retention for canonical data.
16. No npm vulnerability scan, no image digests, no artifact signing.
17. Below the limit on a provider's whole answer, no limit on the size of one log or on the number of logs of one
    block.
18. Block times are believed as a provider gives them.
19. No limit on the size of a single message's detail.
20. The simulator's checks (section 1) refuse the preset networks and every node that is not a development node. A
    network outside the presets whose node answered `anvil_nodeInfo` would pass.

## 6. Deployment checklist

- [ ] Keep `http.listen` on loopback or a private network. To offer it further, put a proxy in front with TLS,
  authentication, rate and connection limits and a content security policy, and restrict `/metrics`.
- [ ] Run the `api` role in its own process (`--roles api`) when others can reach it, so that it has its own pool.
- [ ] Give every chain at least two independently operated providers; three to outvote one that adds logs.
- [ ] Put keyed provider URLs in variables (`urlEnv`), and set `hideHost` when the host name carries the key.
- [ ] Use `https` for providers and webhooks, and set `secretEnv` on every webhook channel.
- [ ] Have receivers verify the signature, refuse alerts whose signed `transitionAt` is too old, and discard repeated
  idempotency keys.
- [ ] Use a strong database password, `sslmode=verify-full` when the database is on another host, and no public access
  to it.
- [ ] Give the service no superuser. `migrate up` creates tables, indexes, functions and triggers, so it needs a role
  that may; `run` works with rows, advisory locks and `LISTEN`/`NOTIFY`. The repository ships no roles or grants, and a
  restricted role for `run` has not been tested.
- [ ] Watch disk space and `sentinel_outbox_pending`; back up the database.
- [ ] Do not deploy `deploy/compose.yaml` as it is.
- [ ] Run `cmd/simulator` only against local development nodes.
