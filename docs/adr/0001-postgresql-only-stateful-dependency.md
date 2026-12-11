# 0001. PostgreSQL is the only stateful dependency
Status: Accepted · Date: 2026-12-10

## Context

The service keeps several kinds of state that must stay consistent with each other: the raw logs it read, the state
derived from them, the ingestion cursor that says how far it has read, the block window used to detect
reorganisations, the leases that decide which process does which work, the incidents it opened and the alert messages
that follow from them (`docs/spec/ARCHITECTURE.md` §2, §6.2, §7.1, §9; bare section numbers below refer to that file).

The correctness argument of the whole indexer rests on these pieces changing together. A crash between "logs stored"
and "cursor advanced", or between "incident opened" and "alert queued", must leave nothing half-done (§7.3, §9.2, §11).
Every additional stateful system adds a boundary across which that cannot be guaranteed by a single commit.

The expected scale is small: a handful of chains read through rate-limited public endpoints (§18 "Bounded
parallelism": "Public endpoints and one PostgreSQL are the scarce resources"). Throughput is limited by RPC budgets long
before a single database is.

## Decision

One PostgreSQL database holds all state:

- data: `raw_logs`, `blocks`, `chain_state`, `reorgs`, `reconciliation_runs`, `incidents`, and the projection tables
  owned by the protocol packages (`db/migrations/0001_foundation.sql`);
- progress: `ingest_cursors`, including why a stream halted (`halt_kind`, §7.1, §7.7);
- coordination: `leases` with fencing tokens (`core.LeaseManager`, §9.1) for chain ingestion, the alert evaluator and
  the retention job;
- hand-off of side effects: `outbox` (`core.Outbox`, §9.2);
- shared operational views: `provider_status`, written by the indexer so any API process can serve it (§5.2).

Change notification, where a component wants to be woken early (a delivery worker, the API's event stream), is a
wake-up hint only. Correctness never depends on a notification arriving: every consumer also polls the table it cares
about (ADR 0007 explains why notification is not a delivery mechanism).

Each table has one owning package and its SQL lives next to that package (§3, §13). Growth is bounded by a retention
job that deletes only rows whose purpose has expired (§9.4). Every process is otherwise stateless and may be killed at
any instant (§2).

## Alternatives considered

**A log (Kafka or NATS JetStream) between ingestion and projection.** Ingestion would publish logs, a projector would
consume them. This adds a second stateful system with its own delivery semantics (offsets, acknowledgements, retention,
redelivery after rebalancing) and its own failure modes, which then have to be reconciled with PostgreSQL's. It also
removes the property ADR 0005 depends on: raw logs, cursor, block window and derived state can no longer commit in one
transaction, so the projector needs its own cursor, its own reorganisation handling and its own deduplication. At this
scale it removes no bottleneck; the bottleneck is the RPC budget (§7.6).

**Redis (or another key-value store) for locks and leases.** A lock held in Redis cannot be checked inside the
PostgreSQL transaction that performs the protected write. The stalled-holder case of §9.1 then reappears: a process
whose Redis lock expired during a pause still commits. Making it safe needs a fencing token checked in PostgreSQL, at
which point the token might as well live there (ADR 0006).

**A separate queue service for alerts.** An alert must exist if and only if its incident committed (§9.2, §18). A queue
outside the database cannot share that transaction, which is the problem the transactional outbox solves (ADR 0007).

## Consequences

Better:

- Atomicity across data, progress, coordination and side-effect intent is a single `COMMIT`. The failure table of §11
  can be argued transaction by transaction.
- Operations back up, monitor and upgrade one stateful component. Tests need one database server (`NewDB`, §14).
- A failover that loses acknowledged commits moves data, cursors and leases back to the same earlier point together;
  ingestion repeats from there (§11). Because tokens can then be issued twice, the fence compares the holder as well
  as the token (§9.1, ADR 0006). Alerts already delivered may be delivered again, which at-least-once delivery allows.

Worse:

- One PostgreSQL primary is the availability ceiling. When it is unreachable, ingestion, alert delivery and the API
  all stop making progress; leases cannot be renewed, so engines stop at their local expiry (§11 "Database unreachable
  or restarted"). Nothing is lost or duplicated, but nothing moves.
- It is also the scaling ceiling. Write throughput, connection count (every process has a pool, §7.6) and row-lock
  traffic on `leases` and `outbox` all land on one server. Read replicas can serve the API later; writes cannot be
  spread without a redesign.
- Queue-like use of tables (outbox claims, cursor updates, retention deletes) produces dead tuples; autovacuum settings
  on those tables matter.

Must now be true:

- No package introduces another stateful store without a new decision record.
- Timestamps come from the application clock, not `now()`, so that tests control time (§12, ADR 0010).
