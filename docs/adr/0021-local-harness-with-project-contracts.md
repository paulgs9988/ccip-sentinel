# 0021. The local harness uses contracts written for this project
Status: Accepted · Date: 2026-12-11

## Context

The demo stack and the end-to-end tests need CCIP traffic on local development chains: sends, executions that succeed
and fail, retries, 1.6 commit reports, curses, disabled lanes, and reorganisations of either chain at chosen moments
(`docs/spec/ARCHITECTURE.md` §32.2, §32.3; bare section numbers below refer to that file). The service must see it the
way it sees a public network: over JSON-RPC, from a real node, through contract discovery from a Router (ADR 0015).
No test may touch the internet, and the demo must run with no network access and no key (§32.2, §32.5).

The decoders are already checked against real bytes: every golden fixture under `fixtures/golden/` is a log captured
from a public chain and is decoded field by field (§20.8, ADR 0009). What the harness has to add is everything after
the decoder: ingestion, projection, detection, the API and the dashboard, under scripted timing and failure.

## Decision

`contracts/` is a Foundry project of small contracts written for this project (§32.1): `SimRouter`, 2.0 and 1.6
OnRamps and OffRamps, `SimRMN` and `SimReceiver`. They are not CCIP. Each emits the events of §20 with the real
signatures and encodings and answers the view calls of §21 with the real selectors and return layouts; the 2.0 OnRamp
builds the packed message on chain and derives the message id from it, and the 2.0 OffRamp follows the on-chain rules
of §20.4 (one failure at most, a failed retry reverts). `internal/sim` drives them on two development chains
(§32.2). Everything they produce is labelled simulated (§31).

## Alternatives considered

**Chainlink Local.** Its local mode deploys one mock router on one chain and delivers a message synchronously inside
`ccipSend`; it emits no `CCIPMessageSent`, no `ExecutionStateChanged` and no `CommitReportAccepted`, only a Router
`MessageExecuted` and a test-only event, and it has no OnRamp, OffRamp, sequence numbers, commits or reorganisations
(`docs/research/chainlink-local.md` §2.2 claims 21 to 26, §4). Its fork mode does use the real contracts, but it is a
Foundry test contract built on cheatcodes; its forks live inside the test process and an indexer polling a node cannot
see them (same note, §5.0). Neither mode produces the logs the service reads.

**Deploy the real CCIP contracts.** The only option that shows the indexer real contract bytes end to end
(`docs/research/chainlink-local.md` §5.2). Two things weigh against it. The ramps, the Router and the FeeQuoter are
published under BUSL-1.1, which allows copying and non-production use: a copy would stay under that licence, with its
notice, inside a repository that is otherwise MIT, and the project prefers one licence throughout (same note, §6.2).
That is a preference, not a reading of what the licence forbids. And a message does not move without the off-chain
network: for 2.0 the harness would have to deploy verifier, resolver, executor and
fee contracts and play the verifier signers itself; for 1.6 it would need OCR3 commit signatures, RMN blessing or its
disabling, Merkle proofs and more (same note, §2.4 claims 41 to 46, §5.2). That is a large build whose correctness is
the project's own, for scenarios (failures, retries, curses, timing) that the project's contracts script directly.

**Fork a public network.** Run a development node forked from a public chain so the real contracts are present. The
fork needs historical state from the public network, which the keyless endpoints this project uses refuse beyond
shallow depths (`docs/research/official-docs.md` §2 claim 31, §7); the demo would no longer run without network
access; and the traffic, timing and reorganisations of the forked history are whatever the public chain did, not what
a scenario needs. A message still needs its off-chain stages played, as above.

## Consequences

Better:

- Every scenario of §32.3 is scripted and deterministic: failures, retries, curses, disabled lanes and reorganisations
  happen when the test says.
- The demo runs offline, from a fixed deployment whose Router addresses are constants (§32.2).
- No source of Chainlink's enters the repository, so the repository has one licence. The contracts have event and
  function signatures in common with Chainlink's, and the formats those carry, written again from their
  definitions: the packed 2.0 message, the 1.6 message id and the hash of an executed 1.6 message, whose preimage
  follows Chainlink's field for field (§32.1). Chainlink's MIT codec libraries and interfaces could
  have been reused with their notices and are not, so that the harness and the decoders share no code that could hide
  the same mistake in both.

Worse, stated without softening:

- The harness proves the indexer against the event and view interface, not against CCIP's behaviour. A green run says
  nothing about who executes real messages, when, or why not, and its latencies are whatever the script chose (§32.1,
  "Not proved by them").
- Fidelity to real logs rests entirely on the golden fixtures (§20.8). If real contracts change an encoding and no new
  fixture is captured, the simulator will keep emitting the old one and every local test will pass.
- The contracts are the project's own model of the on-chain rules (§20.4, §20.5, §21.3). Where that model is wrong,
  the indexer and the simulator can agree with each other and both disagree with the protocol.
- Whether declaring the same event and function signatures as a BUSL-licensed source, or computing the same hash
  over the same fields, is itself a derivative use is a legal question this record does not answer. It is listed
  for the publication decision
  (`docs/research/chainlink-local.md` §7 question 6).
- `contracts/` is a second toolchain (Foundry) in the repository, with its own build and its own tests.
