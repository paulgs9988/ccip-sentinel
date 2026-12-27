# 0013. Halting and resuming a chain
Status: Accepted · Date: 2026-12-10

## Context

The engine never skips a range and never changes data it has declared final (`docs/spec/ARCHITECTURE.md` §7.3, §7.4;
bare section numbers below refer to that file). Two situations therefore leave it unable to continue on its own:

- **A range that keeps failing** for a reason not known to pass by itself: a constraint violation, an unclassified
  error, a range too heavy for one transaction (§7.3). Some are bugs fixed by a deployment; some disappear when a
  provider recovers. A log that cannot be decoded is not among them: it is set aside and the range goes on
  (§20.7, ADR 0016).
- **A contradiction of a block recorded as final** (`Reorg.BeyondFinality`, §6.3). Its cause is a provider serving a
  non-canonical chain, a finality policy too optimistic for the chain, or a real replacement of a final block (§7.4).
  Only the first is the service's to fix; the others put something already reported as final in doubt.

The Chainlink node treats a reorganisation at or below its finalized block as a finality violation: it marks itself
unhealthy and does not repair automatically (`docs/research/chainlink-node.md` §2 claims 23, 24).

## Decision

A halted stream records why in `ingest_cursors.halt_kind`: `range_failed` or `finality_violation`
(`db/migrations/0001_foundation.sql`); the chain is `halted` while its live stream is (§7.7).

**`range_failed`** (§7.3, §7.7). After `ingest.PoisonAttempts` (5) consecutive counted failures on one range the stream
halts and a `chain_halted` incident opens. The engine retries the range every `ingest.HaltedRetryInterval` (5 min); the
first success reactivates the stream and resolves the incident, with no operator command.

**Second opinion before a finality halt** (§7.4). When an observation reports `BeyondFinality`, the engine asks the
pool for another provider (`Pinner.PinOther`) and observes again through it. A provider that is behind may simply not
have seen the replacement, so its opinion counts only if its head is not older than the first provider's head by more
than `rpc.MaxHeadLag`, on block timestamps; one that is behind is released and the next is asked, avoiding both
(`PinOther(ctx, avoid...)`). If a current second provider agrees with the recorded finalized block, the first was
wrong: `Pinner.Distrust` opens its circuit until it passes its next health probes, the engine keeps the second
provider's observation and carries on. If the second provider also contradicts the record, or no other current
provider is left (`ErrNoProvider`), the engine changes no data: in one transaction it records the reorganisation with
`beyond_finality = TRUE`, halts the live stream with `finality_violation`, sets the chain to `halted` and opens a
`reorg_beyond_finality` incident. Nothing is retried automatically.

A wrong dismissal is bounded. If it was the second provider that was wrong, the contradiction returns as soon as it
catches up, and the engine halts then; until that moment it has stored only data that agrees with the record (§7.4).

**Operator resume** (§4, §7.7). `sentinel chain resume --chain <name>` runs one transaction that calls
`LeaseManager.Revoke` on the chain's lease, then locks the cursor, refuses a stream that is not halted (which rolls
the revocation back with everything else), re-activates it and resolves the incident. The lease row comes first
because an engine holds it before it asks for the cursor (§7.3); the other order could deadlock with a running
engine. Alone it fits a provider that has since been removed or repaired. `--rewind-to <block>` is the recovery
when the finality policy was wrong and has been corrected in configuration. The block must be below the recorded
finalized block (the one in doubt), and naming it is the operator's statement that the chain up to and including it is
still final: what was derived at or below it stands. The command runs the rollback of §7.4 with that block as the
ancestor, taking the orphaned blocks from `raw_logs` because the window no longer holds them, calls
`BlockWindowWriter.Rewind` and sets the cursor to the next block. `Rewind` clears the recorded safe and finalized
blocks until the next observation records them afresh and lowers the verified height; the chain then continues as one
followed for the first time from the next block. The first position the sink receives afterwards carries a zero
`PreviousFinalized`, and because a recorded fact is never derived a second time the sink keeps what it already holds,
with the original times (§7.7, `core.LogSink`).

**Lease revocation** makes the command safe while engines run: `Revoke` increments the token, so whichever process
holds the lease fails its next fence check or renewal, drops what it has in memory, and the next holder starts from the
stored state (§9.1, ADR 0006).

## Alternatives considered

**Halt on the first provider's word.** Public providers serve stale or wrong `finalized` blocks (the probe saw a cached
`finalized` on one endpoint and load-balancer skew on another, `docs/research/official-docs.md` §7). A halt that needs a
person for each such answer turns a provider fault into a chain outage. The second opinion costs one observation.

**Skip a poisoned range.** Keeps the chain live, but the logs of that range are silently missing from derived state and
nothing would bring them back; a message whose send event was in it would be reported as never sent. A halt is visible
and, with the slow automatic retry, recovers by itself once the cause is fixed.

**Rewind automatically below finality.** Treat a confirmed contradiction like an ordinary reorganisation and re-read.
It would rewrite state the service already declared final, and alerts already sent on that basis, without anyone
deciding that the finality policy or the provider set was the problem. If the policy is wrong it keeps being wrong;
if the provider set is wrong the rewind follows the bad chain. The node takes the same position.

**Resume without revoking the lease.** The running engine would continue from its in-memory position and could
overwrite the operator's changes; the fence would not stop it because its token would still be current.

## Consequences

Better: a transient cause never needs a person; a provider that alone contradicts final data is set aside instead of
stopping the chain; a real violation stops ingestion of that chain only, with no data changed, until someone decides.

Worse:

- A permanent bug behind `range_failed` means an open incident and five-minute retries until it is fixed.
- With a single provider, or none current besides the first, every contradiction halts.
- `--rewind-to` trusts the operator, with one check: the command refuses a block when the highest block at or below it
  that holds a stored log is not the one the asked provider serves (§7.7). Nothing else at or below the named block is
  checked again, by observation or by reconciliation, so a block named too high for a reason that provider cannot show
  leaves wrong final data in place for good. The command is recorded only through the incident it resolves.
