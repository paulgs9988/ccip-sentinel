# 0014. Event rows, and a summary folded from them
Status: Accepted · Date: 2026-12-11

## Context

A cross-chain message leaves evidence on two chains: a send on the source OnRamp, executions on the destination
OffRamp and, for CCIP 1.6, a commit root that covers a range of sequence numbers (`docs/spec/ARCHITECTURE.md` §19,
§20; bare section numbers below refer to that file). The two chains are read by two independent engines, possibly in
two processes, so the events of one message arrive in any order, any number of times, split across any number of
transactions (§11, §22.5). A reorganisation of either chain can take any of them away and give it back (§7.4).

The API has to list messages by state, lane, sender, time and transaction, sort them and page through them (§28.2).
That needs one row per message with indexed columns. ADR 0005 places derived state inside the ingestion transaction,
so whatever represents a message must be correct after every commit, not eventually.

The question is what is stored, what is computed, and how two engines that touch the same message at the same moment
avoid overwriting each other's work.

## Decision

Two kinds of rows (§22).

- **Event rows** (`message_sends`, `message_executions`, `commit_roots`, §22.1): one per decoded log per fork, keyed by
  the identity of the raw log plus the index of the root within its log. Storing the same log twice changes nothing;
  a reorganisation flips `canonical` and keeps the row, as for `raw_logs` (ADR 0002). Facts that depend on how far a
  chain has come (`final`, `ready`) are recorded on the row. Readiness always comes with the two times at which the
  service recorded it and with whether the service watched the send become ready (`ready_witnessed`); where it did
  not, the times are upper bounds (§22.3).
- **One summary per message** (`messages`, §22.2): every column but two timestamps is `lifecycle.Fold` of the message's
  event rows. `Fold` is a pure function: no clock, no configuration, no database. It is rewritten under a row lock,
  inside the ingestion transaction, whenever the transaction touched an event of the message (§22.4).

Concurrency (§22.4 steps 4 to 7, §22.5):

- **Placeholder, then one sorted locking pass.** For every collected message id, in ascending order, a placeholder
  summary is inserted if none exists, and then all of them are locked `FOR UPDATE`, again in ascending order. A
  transaction that arrives second waits, and its fold, a new statement under `READ COMMITTED`, sees the first one's
  committed event rows. A deferred trigger refuses to commit a placeholder that was never folded
  (`db/migrations/0002_protocol.sql`).
- **A lane lock for 1.6 commit roots.** A root does not name messages; it covers a range. The transaction that stores
  a root and the one that creates a summary in that range share no row, so neither would see the other. Both lock the
  lane's row first, so the second looks after the first has committed. 2.0 rows always carry the message id and need
  no lane lock.
- **One lock order everywhere**: lease, cursor, the chain's own rows, lanes by selector pair, summaries by message id.
  Two transactions can wait for each other but not in a cycle; the deadlock detector remains a backstop and its error
  is transient.

The property everything else rests on, and which the tests attack: for any set of event rows, any order of arrival,
any split into transactions and any number of repetitions, the stored summary equals `Fold` of the rows (§23.5).

## Alternatives considered

**Apply transitions as events arrive.** Keep a state column and move it on each event: send then `sent`, execution
then `executed`. The result depends on arrival order, which here is arbitrary: an execution read before its send, a
commit root before either (§32.4 "Out-of-order events"). A reorganisation needs the inverse of each transition, and
the inverse of "executed" depends on what was true before, which the state column no longer holds. Every rule would
need a hand-written undo, and each undo is a place for the stored state to drift from the evidence.

**A view computed when read.** No summary table; the API aggregates event rows per message on each request. Correct by
construction, but a list filtered by state and sorted by send time cannot use an index on a value that exists only
after aggregation, so every page would aggregate every message of the lane first. The list is the main thing the
dashboard shows.

**An asynchronous projector with its own checkpoint.** Ingestion writes event rows; a separate worker folds changed
messages later. It needs its own cursor over changes, its own crash recovery and its own way of learning about
reverts, and in between the raw data and the summary disagree. ADR 0005 rejected exactly that window for derived state
in general; nothing about summaries makes it acceptable here.

**`SERIALIZABLE` instead of explicit locks.** The database would detect the lost update of §22.5 on its own. The cost
is that every writer must be ready to retry any transaction, and the conflicts are not rare: on a busy lane the source
and destination engines touch the same messages continuously, and with whole batches in one transaction they would
abort each other repeatedly, each abort discarding a read range's worth of work.

**Advisory locks keyed by message id.** Same ordering, no placeholder rows. A batch can touch thousands of messages,
and advisory locks live in the server's fixed shared lock table, sized for a modest number per transaction. Row locks
are stored in the rows themselves and have no such ceiling.

## Consequences

Better:

- The summary is always exactly what the canonical evidence supports; there is no projection lag and no repair job.
- Reorganisations need no inverse logic: the rows change their `canonical` flag and the fold runs again (§23.2).
- `Fold` is tested and fuzzed without a database; the database tests only have to show that the fold sees every row.
- Rows of an abandoned fork remain, so the timeline can show what a reorganisation removed (§23.4).

Worse:

- Every event that changes a message rewrites an indexed summary row, inside the ingestion transaction. The fold
  reads all of the message's rows each time; for a message with many retries that is more than the event alone.
- Transactions of two chains can wait for one another on shared summaries and lane rows. A slow transaction on one
  chain delays ingestion of the other, and lengthens the time both hold their cursor locks (ADR 0005 "Worse").
- On a 1.6 lane the lane lock serialises every transaction of both chains that touches it.
- Facts recorded with a time are not reproducible from a fresh read: a backfill records them without one (§22.3).

Must now be true: every path that changes event rows (apply, revert, advance, retention, quarantine retry) ends with
the same locking pass and fold; `Fold` stays pure.
