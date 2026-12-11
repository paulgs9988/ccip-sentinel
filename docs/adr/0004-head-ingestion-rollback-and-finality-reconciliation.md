# 0004. Ingest at the head, roll back on reorganisation, reconcile at finality
Status: Accepted · Date: 2026-12-10

## Context

The service exists to notice late, failed or stuck cross-chain messages while they matter (`docs/spec/ARCHITECTURE.md`
§1; bare section numbers below refer to that file). How soon it sees an event is bounded by when it chooses to read it.

Data at the head can be wrong in three ways: the block is later replaced by a reorganisation; the upstream is behind or
follows another fork (§11); or the two halves of an anchored read came from different forks (§6.4, ADR 0003). Data at
or below the finalized block is authoritative but late. Documented CCIP time to finality is about 12.8 minutes on
Ethereum, 17 on Arbitrum, 18 on Base, 20 on OP Mainnet and 17 on Polygon PoS (500-block depth); Avalanche is under one
second and BNB Chain five seconds (`docs/research/official-docs.md` §2 claim 13, §5). The probe's measured
`latest − finalized` gaps agree: 888 s on Ethereum, about 1,110 s on Arbitrum, about 1,010 s on Base, about 1,030 s on
OP (`docs/research/official-docs.md` §5, §7).

CCIP 2.0 waits for full source finality by default, but Faster-Than-Finality is opt-in per message
(`docs/research/official-docs.md` §2 claim 11, §5), so a message can be executed on its destination before its source
block is final.

What "final" means differs per chain. The Chainlink node trusts the RPC `finalized` tag on Ethereum, Arbitrum, Base,
OP, Avalanche and BSC (with an offset of 2 blocks on Avalanche and BSC) and uses a depth of 500 blocks on Polygon,
whose tag the node's configuration says has been violated in the past (`docs/research/chainlink-node.md` §3). On
Polygon the probe saw the `finalized` tag one block behind the head on one endpoint and 474 blocks behind on another
(`docs/research/official-docs.md` §5, §7).

## Decision

Three mechanisms, all inside the chain engine and under the chain's lease:

1. **Ingest at the head.** The live stream reads up to the current head each cycle and commits what it read (§7.2,
   §7.3). Blocks above the finalized block are appended to the block window (ADR 0003). Each recorded position is
   handed to the sink in the same transaction, as the `Advance` part of `LogSink.Project`, with head, safe and
   finalized blocks (§7.3 step 6, §10), so derived state can say how far each event has come, not only whether it is
   final.
2. **Roll back on reorganisation.** A `core.Reorg` that is not beyond finality is applied in one transaction: orphan
   stored blocks above the ancestor, mark their logs non-canonical, hand the affected blocks to `LogSink.Project` as
   `Reverted`, record a `reorgs` row, move the cursor to `ancestor + 1` (§7.4). The next cycles re-read the range on the new fork.
3. **Reconcile at finality.** Once blocks are final, the reconciler reads them again through `PinOther`, so the second
   read comes from a different provider, or from the same one when it is the only usable provider, and compares by
   identity and content. A difference is acted on only if a second read confirms it; the repair runs in one fenced
   transaction and opens a `reconciliation_mismatch` incident (§8). `chain_state.verified_number` records how far this
   has been done.

**Finality policy per chain** (`core.FinalityPolicy`, §6.1): `tag` (the node's `finalized` block minus `TagOffset`) or
`depth` (head minus `Depth`), configured per chain with its source. The per-chain table belongs to the protocol part of
the specification, which is not yet written; until then the values above from the research notes are the reference.
The recorded finalized block never moves backwards except by the operator's rewind (§6.1, §7.7, ADR 0013).

**A block recorded as final that a provider contradicts** is not acted on until a second, current provider has been
asked (one whose head is within `MaxHeadLag` of the first provider's, by block timestamp). If it confirms the record,
the first is distrusted and ingestion continues; otherwise the chain halts for an operator without changing data (§7.4). That procedure and the way out of it are ADR 0013. Blocks stored while still
unfinalized that are replaced later, even after a long downtime, are an ordinary reorganisation (`core.Reorg` comment).

## Alternatives considered

**Index only final blocks.** No rollback logic at all, and no block window. It loses on latency: every event is seen
13 to 20 minutes late on Ethereum, the L2s and Polygon, which is comparable to a whole CCIP delivery (the one measured
sample took 915 s end to end, `docs/research/official-docs.md` §5). A monitor that sees a message only when it would
already have been delivered cannot call it late in time to matter, and a faster-than-finality message would be observed
sent after it had already executed. (On Avalanche and BNB Chain the delay would be seconds; the design has to serve the
slow chains.)

**Trust head data without a second read.** Saves one read of each final range. It leaves two errors permanent: the
split-batch case of §6.4 (a log missing from the read is never found), and one wrong answer from one provider. The
second read costs one range read per span of final blocks, far less than the per-poll cost at the head.

**Silently re-index after a contradiction below the finalized block.** Rejected; see ADR 0013. The node takes the same
position: its log poller raises `ErrFinalityViolated`, marks itself unhealthy and does not repair automatically
(`docs/research/chainlink-node.md` §2 claims 23, 24).

## Consequences

Better: events are visible within a poll interval of their block; reorganisations are corrected automatically; every
block below `verified_number` has been read twice, once after finality, and matches the store (§8).

Worse:

- Three code paths (live, rollback, reconcile) must agree on the sink contract. Reverting a block must undo exactly
  what its logs derived, and also anything derived for it from the head or safe block of a recorded position (§10,
  `core.LogSink`).
- Derived state above the finalized height is provisional, and the API must say so through provenance (§1).
- A wrong finality policy is not caught until it is violated; then the chain stops until an operator acts (ADR 0013).

Residual risks: with one usable provider, reconciliation compares the provider with itself; it still catches the
split-batch case but not a provider that is consistently wrong. A log missed by a split read is late by the finality
delay plus the reconciler's lag (§6.4).
