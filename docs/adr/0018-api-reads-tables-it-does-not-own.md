# 0018. The API reads tables it does not own
Status: Accepted · Date: 2026-12-11

## Context

Every table has one owning package, and only the owner writes it (`docs/spec/ARCHITECTURE.md` §3, §13; bare section
numbers below refer to that file). Packages at the same level do not import each other; they meet through interfaces
in `internal/core`. That rule exists for writes: a table with one writer has one place where its invariants are kept,
one lock order (§22.4) and one set of tests that attack it.

The HTTP API (§28) has to read almost everything: message summaries and their event rows (`internal/lifecycle`),
contracts and lane status (`internal/registry`), chain positions and cursors (`internal/chain`, `internal/ingest`),
providers (`internal/rpc`), incidents (`internal/incident`). Its queries join across owners: a lane joins
`lane_contracts` with `lanes` and counts over `messages` (§28.4); a message joins its summary with its event rows and
the destination chain's position, so that `core.AssessMessage` can be applied (§28.2, §28.3). The alert evaluator is
in the same position for the message rules (§25.3). The question is how a reader reaches tables it does not own.

## Decision

Ownership is about who writes. `internal/api` reads every table and writes none, and keeps its own read-only SQL
(§3, §28.1). The alert evaluator does the same for the tables its rules read. Each reader tests its queries against
the real schema, migrated into a per-test database (§14).

The owners' guarantees are what make direct reads safe: every derived row is committed together with the data it
derives from (ADR 0005, ADR 0014), so a reader under `READ COMMITTED` never sees a summary ahead of or behind its event
rows, whatever it joins.

## Alternatives considered

**Query methods on each owner, behind `core` interfaces.** `core` would gain a reader interface per owning package,
the API would call them and assemble the response. Each interface would be shaped by one consumer: the API's
filters, sort orders, cursors and projections would move into `core` and into the owners, which have no other use for
them. Every new API filter would then change a frozen contract. Worse, a response that spans owners, such as a lane
with its contracts, status and message counts, would be joined in Go from several round trips instead of one query,
and paging by an opaque cursor across a join assembled in Go is where correctness bugs live. The evaluator would need
its own set of methods, or would share the API's and couple the two.

**A separate read store.** Project the tables into a read-optimised copy (another schema, a search index, a cache)
that the API alone owns. It is a second consistency problem: the copy lags the source, the lag needs monitoring, and
a reorganisation must reach it in order. ADR 0005 avoided that window for derived state, and ADR 0001 keeps PostgreSQL
the only stateful dependency. Nothing at the scale this service targets calls for a second model; the benchmark
measures read latency while ingestion runs (§33), and a replica, if one is ever needed, serves the same tables.

## Consequences

Better:

- One query per response where the data allows it, using the indexes the owners created for exactly these reads
  (`db/migrations/0002_protocol.sql`, for example `messages_pending`).
- `core` stays small: it contains what packages need from one another to write, not every shape of every read.
- Adding a filter or a field to the API touches the API, its OpenAPI document and its tests, nothing else.

Worse:

- The schema is a contract for readers too. A column renamed or a meaning changed by an owner is a change to the API
  and to the evaluator, and their tests against the real schema are what catch it. Migrations are therefore frozen
  contracts like the rest of `db/migrations/`.
- Readers must understand the owners' conventions without the owners' code: that a row with `canonical = FALSE` is
  history, that a summary without a state cannot be committed, which times are block times and which are the service's
  (§22.2, §22.3). Getting that wrong shows the user something the owner never meant.
- Read load lands on the same primary as ingestion; a heavy API query competes with the write transactions for the
  database pool and for I/O (ADR 0001 "Worse").
