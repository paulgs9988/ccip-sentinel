# Architecture decision records

Each record states a decision, the alternatives that lost and why, and what the decision costs. The behaviour itself is
specified in `docs/spec/ARCHITECTURE.md`; section numbers in the records (for example §7.3) refer to that file. Protocol
and chain facts are cited from `docs/research/`.

| No. | Title | Summary |
|---|---|---|
| [0001](0001-postgresql-only-stateful-dependency.md) | PostgreSQL is the only stateful dependency | Data, cursors, leases, outbox and change notification live in one PostgreSQL; one primary is the ceiling. |
| [0002](0002-raw-log-identity-and-marking.md) | Raw logs are keyed by (chain, block hash, log index) and marked, not deleted, on reorganisation | Idempotent inserts that keep forks apart; reorganisations flip `canonical`; orphans expire after a retention period. |
| [0003](0003-sparse-block-window-anchored-reads.md) | A sparse block window with anchored range reads | Store only log blocks and range anchors, check the tip each observation; cost follows polls, not block rate. |
| [0004](0004-head-ingestion-rollback-and-finality-reconciliation.md) | Ingest at the head, roll back on reorganisation, reconcile at finality | Real-time reads, transactional rollback, a confirmed second read of final ranges; halt below finality. |
| [0005](0005-projection-inside-ingestion-transaction.md) | Derived state is written in the ingestion transaction | `core.LogSink` runs once inside each write transaction, so at-least-once reads give exactly-once state. |
| [0006](0006-leases-with-fencing-tokens.md) | Leases with fencing tokens for chain ownership | Expiry for liveness, a token checked in every protected transaction for safety against stalled holders. |
| [0007](0007-transactional-outbox-for-alerts.md) | Transactional outbox for alert delivery | Alerts enqueued with the incident, delivered at least once with idempotency keys, buried after max attempts. |
| [0008](0008-rpc-provider-pool.md) | RPC provider pool | Token buckets, rate-versus-range classification, per-method availability, circuit breakers, sticky pins, probes, secret URLs. |
| [0009](0009-minimal-json-rpc-client.md) | A minimal JSON-RPC client instead of go-ethereum | Five JSON-RPC methods and four header fields, decoded in-house; event ABIs written and verified by hand. |
| [0010](0010-injected-clock-and-deterministic-tests.md) | Injected clock and deterministic tests | `core.Clock` everywhere, lint-enforced; fake chain, per-test database, no sleeps or fixed ports. |
| [0011](0011-one-binary-with-roles.md) | One binary with roles | `sentinel run --roles` selects indexer, alerts and api; scale the API apart from indexing without separate services. |
| [0012](0012-bounded-workers-and-back-pressure.md) | Bounded workers and back-pressure without queues | Sequential live stream, fixed backfill workers, adaptive span; provider and database pools are the limiters. |
| [0013](0013-halting-and-resuming-a-chain.md) | Halting and resuming a chain | Failing ranges halt and retry slowly; finality contradictions get a second opinion, then wait for `chain resume`. |
| [0014](0014-event-rows-and-folded-summary.md) | Event rows, and a summary folded from them | One row per decoded log per fork; a pure `Fold` rewrites each message's summary under sorted row locks in the ingestion transaction. |
| [0015](0015-contract-discovery-from-the-router.md) | Contracts are discovered from the Router, at the latest block | One configured address per chain; ramps found by view calls, classified by `typeAndVersion()`; the filter only grows. |
| [0016](0016-quarantine-for-undecodable-logs.md) | A log that does not decode is quarantined | Recorded with its reason and decoder version, an incident per chain, the batch goes on; retried when the decoder changes. |
| [0017](0017-lateness-judged-when-read.md) | Lateness is judged when it is read, by one function | `core.AssessMessage` for API and alerts alike, on the destination chain's clock, within coverage; flags are never stored. |
| [0018](0018-api-reads-tables-it-does-not-own.md) | The API reads tables it does not own | Ownership is about writes; readers keep their own SQL, tested against the real schema, which becomes their contract too. |
| [0019](0019-event-stream-hints-over-listen-notify.md) | The event stream carries hints, over LISTEN and NOTIFY | SSE says what changed, never the value; REST is the truth; `resync` covers lost hints; notifying commits serialise. |
| [0020](0020-two-stage-alert-delivery.md) | Alerts are delivered in two outbox stages | Routing enqueues one message per accepting channel; a sender per channel delivers at least once with an idempotency key. |
| [0021](0021-local-harness-with-project-contracts.md) | The local harness uses contracts written for this project | Real event and view interfaces on two development chains; proves the pipeline, not CCIP; real bytes rest on fixtures. |
| [0022](0022-message-state-from-evidence.md) | A message's state is computed from evidence, and one state is inferred | Highest state with canonical evidence, per version; can regress; no `verified`; `source_finalized` is inferred. |
