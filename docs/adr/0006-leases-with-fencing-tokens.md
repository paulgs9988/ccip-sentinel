# 0006. Leases with fencing tokens for chain ownership
Status: Accepted · Date: 2026-12-10

## Context

Any number of `sentinel` processes may run with the indexer role (`docs/spec/ARCHITECTURE.md` §4; bare section numbers
below refer to that file). Exactly one of them should ingest a given chain at a time: two readers double the RPC load on
endpoints that are already rate-limited (§18), and two writers interleaving their transactions can commit data from
different forks. When the owner dies, another process must take over without an operator. The alert evaluator and the
retention job have the same shape (`alerts/evaluator`, `maintenance/retention`, §9.1).

The hard case is not a dead owner but a stalled one. A process can stop for longer than its lease (a long pause, a
frozen virtual machine, a partition) without noticing, and then continue (§9.1, `core.LeaseManager` comment). Expiry
cannot protect against that, because the stalled process's own clock has not told it anything.

Spec §9.1 gives the concrete case. Process A reads a range at height 100 and stalls. Process B takes over, detects a
reorganisation, rolls the cursor back to 98 and ingests up to 100 again on the new fork. A resumes and finds the cursor
at 100, exactly where it expects it, and commits logs from the abandoned fork as canonical. The cursor has the same
value but not the same history.

## Decision

`core.LeaseManager`, table `leases` (§9.1). A lease names a piece of work and has a holder, an expiry and a fencing
token that increases every time the lease changes hands. The row is never deleted, so the token never restarts. A
holder name identifies one run of one process and is random per start, not a host name (`core.Lease.Holder`).

- `Acquire` inserts the row or takes over an expired one, incrementing the token; otherwise `ErrLeaseHeld`.
- `Renew` extends the expiry if the caller's token and holder are current; otherwise `ErrLeaseLost`. It runs under a
  lock timeout so that it fails rather than wait past the holder's deadline.
- `Release` expires the lease immediately.
- `CheckFence(tx, lease)` runs `SELECT holder, fencing_token ... FOR SHARE` inside the protected transaction and
  returns `ErrFenced` unless both match. The row lock makes a takeover wait until the transaction ends, so check and
  write are atomic with respect to a change of holder. Expiry is not part of the check: a holder whose lease ran out but
  was not taken over is still the only writer.
- `Revoke(tx, name, at)` increments the token and expires the lease inside the caller's transaction, so an operator
  command can invalidate whatever the holder has in memory (§7.7, ADR 0013).

Every protected transaction starts with `CheckFence`: the write transaction (§7.3 step 1), rollback (§7.4), repair
(§8 step 6). `ErrFenced` ends the engine. The holder is compared as well as the token because after a failover to a
replica that lacks recent commits a token value can be issued twice; the holder name differs (§9.1, §11).

Expiry provides liveness only. The holder renews every third of `coord.LeaseTTL` (30 s), and if it cannot renew before
its own clock says the lease expired it stops starting new work. Protected transactions are kept short: every statement
runs under `coord.TxStatementTimeout` (10 s), and a transaction that outlives the lease still commits safely, because a
takeover must update the same row and waits for it (§9.1).

## Alternatives considered

**No coordination; rely on the cursor compare-and-set.** The write transaction already checks `next_block = from` under
`FOR UPDATE` (§7.3 step 2). That catches a writer that is behind, but not the scenario above: the cursor value is equal
and the history is not (the ABA problem). Every process would also read every chain, multiplying RPC load.

**PostgreSQL advisory locks.** A session-level advisory lock belongs to a database connection. A transaction-mode
pooler, a network blip or a pool recycling the connection releases it silently, and the process that thinks it holds
the lock is not told. Nor does it fence anything: a write on another connection does not consult the lock. (The
migration runner does use one (§13): it holds one connection for one short, idempotent job.)

**Leader election through an external system** (etcd, ZooKeeper, Consul, a Kubernetes Lease). Its revision number could
serve as a token, but only if the protected write checks it, and that write is in PostgreSQL. The token would have to
be copied there and checked there, which is this design plus a second stateful system (ADR 0001).

## Consequences

Better:

- One reader per chain; standby processes take over within about one lease period after the holder dies.
- A stalled holder cannot commit, whatever its clock says; `sentinel_fenced_writes_total` counts the attempts (§16).
- Operator commands can change protected state while engines run, by revoking the lease in the same transaction.

Worse:

- Every protected transaction holds a share lock on its lease row until commit, and `Renew` waits behind it. A slow
  transaction can therefore cost the lease; the statement timeout bounds how slow.
- Failover is not instant: up to `coord.LeaseTTL` plus the standby's acquisition interval passes with no ingestion.
- The fence must be called first in every protected transaction. A new write path that forgets it is unprotected, and
  nothing in the schema enforces it.

Residual risk: work done outside a transaction by a stalled holder (RPC reads) is wasted, not harmful.
