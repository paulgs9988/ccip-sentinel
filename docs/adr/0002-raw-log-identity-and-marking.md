# 0002. Raw logs are keyed by (chain, block hash, log index) and marked, not deleted, on reorganisation
Status: Accepted · Date: 2026-12-10

## Context

Every log the indexer stores may later turn out to belong to a fork the chain abandoned. Logs are also read more than
once by design (section numbers refer to `docs/spec/ARCHITECTURE.md`): a crash before commit means the range is read
again (§7.3), reconciliation re-reads final ranges (§8), backfill ranges may overlap live ranges (§7.5), and providers
can return duplicates (§11). The key of `raw_logs` decides whether each of these is harmless.

Three properties are needed from the key:

1. Reading the same log twice must store it once, without a separate deduplication table.
2. Two different forks that both have a log at "block 100, index 3" must not overwrite each other, because the
   indexer may need to switch back (a fork it orphaned can become canonical again, §7.4).
3. After a reorganisation the stored data must still say what was observed and when, so that an operator, an
   incident's evidence, or a later reconciliation can explain what happened.

## Decision

`raw_logs` has primary key `(chain_id, block_hash, log_index)` (`db/migrations/0001_foundation.sql`). The same identity
is `core.LogID` and `core.Log.ID()` in `internal/core/types.go`: "the same event re-emitted on another fork has a
different block hash and is a different log". A block hash commits to the block's contents and ancestry, so the pair
identifies one log on one fork.

Inserts use `ON CONFLICT (chain_id, block_hash, log_index) DO UPDATE SET canonical = TRUE, orphaned_at = NULL WHERE
NOT raw_logs.canonical` (§7.3 step 4). A log already stored and canonical is left alone; a log whose block was orphaned
and is canonical again is restored.

A reorganisation, a reconciliation repair and an operator rewind never delete: they set `canonical = FALSE` and
`orphaned_at` (§7.4 step 3, §8 step 6, §7.7). A check constraint ties the two columns together:
`canonical = (orphaned_at IS NULL)`. Queries for current state use partial indexes `WHERE canonical`. The same
convention applies to `blocks` (§13).

Orphaned logs are evidence with a shelf life. The retention job deletes non-canonical `raw_logs` older than
`maintenance.OrphanedLogRetention` (30 days), in batches (§9.4, §17). The `reorgs` and `reconciliation_runs` rows that
describe what happened are kept (repaired and inconclusive runs indefinitely).

## Alternatives considered

**Key by (chain, block number, log index) and delete on reorganisation.** The key collides across forks: the log at
height 100, index 3 on fork A and the different log at the same position on fork B compete for one row. Either the
second insert silently overwrites the first, or it is rejected and the new fork's log is lost. Deleting on rollback
destroys the evidence of what was observed at the moment it is most interesting. Replay after a reorganisation becomes
ambiguous: a row found at (100, 3) does not say which fork it came from. Restoring a block that was orphaned only
because the ancestor is a lower bound on the fork point (§7.4) would require reading it again instead of flipping a
flag.

**Key by (chain, transaction hash, log index).** A transaction dropped by a reorganisation can be included again in a
different block of the new fork. Its hash is unchanged, but its logs may sit at different positions, and `log_index`
is the index within the block (`core.Log.LogIndex`). The old and new occurrences then either collide or coexist
without any link. Either way the key does not separate forks, which is the main thing it has to do.

**Key by a surrogate id with a unique constraint on content.** It moves the identity question into the unique
constraint without answering it, and adds a column every join must carry.

**Keep orphaned logs forever.** Rejected in §9.4: the table would grow without bound on chains that reorganise often,
and the incident and reorganisation records already keep what an operator needs after a month.

## Consequences

Better:

- At-least-once reading becomes exactly-once storage with no extra table (§7.3, §18). A replay after a crash, an
  overlapping backfill and a reconciliation insert all reduce to the same conflict rule.
- Logs from competing forks live side by side; switching back and forth is a flag change plus a `LogSink` call.
- The abandoned fork stays inspectable for the retention period; incidents and `reorgs` rows can point at concrete
  stored logs during that time.

Worse:

- Every query for current state must filter `canonical`. Forgetting the filter returns logs from dead forks. The
  partial indexes make the correct query cheap, not mandatory.
- Lookups by transaction (`raw_logs_tx`) can return more than one row for the same transaction hash; callers must pick
  the canonical one.
- After the retention period an incident's evidence may name log identities that are no longer stored.

Must now be true:

- Every log carries a block hash; the client rejects a log without one (§5.1 point 3, `KindInconsistent`).
- Derived state never keys on block number alone. `core.BlockRef` exists because "a height alone is ambiguous across
  reorganisations" (`internal/core/types.go`).
- `LogSink.Project` is idempotent, because a restored log is projected again (§7.3 step 6, ADR 0005).
- Retention deletes only rows with `canonical = FALSE`; a canonical log is never deleted.
