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
