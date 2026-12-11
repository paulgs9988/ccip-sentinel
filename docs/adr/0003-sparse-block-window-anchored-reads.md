# 0003. A sparse block window with anchored range reads
Status: Accepted · Date: 2026-12-10

## Context

To detect a reorganisation the indexer must remember which blocks it built its state on, and check at each look at the
chain whether they are still canonical (`docs/spec/ARCHITECTURE.md` §6.2, §6.3; bare section numbers below refer to
that file). The textbook way is a dense header chain: store every header above the finalized block, link each to its
parent, and walk back to the exact fork point when a new head does not link.

On the chains in scope a dense chain is expensive through public endpoints. Observed block times are about 0.2 s on
Base, 0.25 to 0.3 s on Arbitrum, about 2 s on OP and about 12 s on Ethereum (`docs/research/official-docs.md` §7,
notes). All reads go through per-provider token buckets, default 10 calls per second, and a JSON-RPC batch takes one
token per call it contains, because that is how providers count (§5.2, §17). Batching saves round trips, not budget.
A dense chain costs one `eth_getBlockByNumber` call per block produced:

- Arbitrum at 3.3 to 4 blocks per second: 86,400 × 4 = 345,600 header calls per day at the upper end (288,000 at
  0.3 s blocks), a sustained 3.3 to 4 calls per second, or 33 to 40 % of one provider's default budget, for one chain
  and before any log is read.
- Base at about 5 blocks per second: 432,000 per day, half the default budget.

The Chainlink node does keep a per-height history: its head tracker holds `HeadTracker.HistoryDepth` heads (100 by
default, 300 on Base and OP, 2,000 on Polygon) and its log poller resolves a reorganisation by finding the last common
ancestor and rewinding (`docs/research/chainlink-node.md` §2 claims 20, 23; §3). This service reads keyless public
endpoints, several of which already refuse or throttle `eth_getLogs` (`docs/research/official-docs.md` §7).

A second problem: `eth_getLogs` cannot be trusted near the head on its own. A node that has not yet seen block `to`
answers with the logs it has and no sign that it stopped early (§5.1). Behind a load balancer, consecutive calls can
reach different backends; on BSC the probe saw `finalized` and `safe` above `latest` for that reason
(`docs/research/official-docs.md` §7, notes). An indexer that advances to `to + 1` after such an answer has skipped
blocks it never read.

## Decision

**Anchored reads.** `core.ChainClient.Logs(filter, from, to)` returns the logs and the header of block `to` as the same
upstream saw it: the anchor (§5.1). Both calls travel in one batch where the upstream accepts batches, so one backend
answers both; otherwise the header is read from the same upstream immediately after. A `null` anchor is `KindNotFound`.
The client validates range, filter match, block hashes and uniqueness, and sorts (§5.1 point 3). Observation tolerates
the skew the probe saw: if the finalized or safe answer is above the reported head, the head was the stale answer and
the highest of the three is used (§6.3 step 1).

**Sparse window.** The `blocks` table holds only the header of every block that held a matching log and the anchor of
every range read, all above the finalized block (§6.2; `core.BlockWindow`, `core.BlockWindowWriter`). Because a block
hash commits to all its ancestors, if the newest stored block is still canonical then every stored block below it read
from the same chain is too. `ChainView.Observe` checks the tip each observation and walks the window downwards only on a
mismatch (§6.3). Every log's block hash is checked against the header at its height in the same cycle (§7.2 step 6).
Final blocks are pruned (§6.2).

The per-cycle cost is a handful of calls (latest, finalized, optionally safe, the header at the recorded final height,
the header at the tip height, logs plus anchor) plus one header per block that held a matching log (§7.2). It depends on
the poll interval and on how many blocks carry indexed events, not on how many blocks the chain produced. At a 1 to 2 s
poll interval this is about six or seven calls per poll, so the saving over a dense chain is the per-block term rather
than an order of magnitude; what matters is that the operator controls the cost through the poll interval.

## Alternatives considered

**Dense header chain.** Exact fork points and full parent linkage, at one call per produced block on top of the
per-poll calls both designs need. The cost scales with block rate, which differs by about 60× between the chains in
scope, and cannot be reduced by polling less often: the headers still have to be fetched.

**`eth_getLogs` without an anchor, trusting `latest`.** Cheaper by one call per read, and wrong in exactly the case
described above: a lagging or load-balanced upstream returns a short answer that looks complete.

**Stay a fixed number of blocks behind the head instead of anchoring.** Reduces but does not remove the lag problem
(a backend can be arbitrarily behind), and adds a fixed delay to every observation.

## Consequences

Better: following a chain costs a few calls per poll on every chain, whatever its block rate; a short answer from a
lagging upstream is detected instead of silently skipping blocks.

Worse (stated in §6.2 and §6.4):

- The fork point is only known to lie between two stored blocks. The depth in `reorgs` and `core.Reorg.Depth()` is an
  upper bound, and rollback may orphan blocks that were still canonical; they are restored when re-read (§7.4).
- Parent-hash linkage is verified only where two adjacent heights are both stored (`BlockWindowWriter.Append`). On slow
  chains that is every block; on fast chains it is rare.
- The anchor is not proof against a provider that answers the two halves of one batch from different forks. The hash
  checks of §7.2 catch it whenever the affected blocks hold matching logs on the logs' fork. A log that exists only on
  the anchor's fork is missing from the read and is found when reconciliation reads the final range again (§8). The
  effect is a log observed late, never lost: late by the finality delay plus the time the reconciler takes to reach the
  range, which grows when a pass is inconclusive and repeated (§6.4).

Must now be true: every range read appends its anchor (when above the finalized block) in the same transaction as its
logs (§7.3 step 3), and reconciliation runs for every chain, because it is the repair path for the split-batch race.
