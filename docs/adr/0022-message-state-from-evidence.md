# 0022. A message's state is computed from evidence, and one state is inferred
Status: Accepted · Date: 2026-12-11

## Context

Users ask one question of a cross-chain message: where is it? CCIP describes a message's progress as stages, and the
stages differ by version (`docs/spec/ARCHITECTURE.md` §19; bare section numbers below refer to that file). For 2.0 the
documentation names send, off-chain verification, indexing and execution; for 1.x, send, finality, commit, RMN
blessing and execution. The CCIP explorer and API report statuses such as `SOURCE_FINALIZED`, `COMMITTED`, `BLESSED`,
`VERIFYING` and `VERIFIED` (`docs/research/official-docs.md` §5, "Message stages").

Only some of these stages leave anything on a chain the service reads:

- a send leaves `CCIPMessageSent`; an execution attempt leaves `ExecutionStateChanged`, at most one failure and one
  success per message on one fork, and a refused attempt leaves nothing (§20.4,
  `docs/research/message-semantics.md` §2);
- a 1.6 commit leaves `CommitReportAccepted`, a root over a range of sequence numbers (§20.5);
- 2.0 verification leaves nothing on either chain before execution; the proofs appear only in the calldata of the
  execution (`docs/research/message-semantics.md` §2.1);
- source finality is announced by no contract; it follows from the position of the source chain (§22.3).

The evidence the service does have arrives in any order and can be taken away by a reorganisation (ADR 0014).

## Decision

The state is not a record of transitions. It is computed by `Fold` from the evidence canonical at the moment (§23):

- **The highest state with canonical evidence**, in the order `executed`, `failed`, `committed`, `source_finalized`,
  `sent`; `orphaned` when no row of the message is canonical (§23.1).
- **It can move backwards** when a reorganisation removes the evidence that decided it, and states are skipped when
  evidence arrives in another order than the protocol produced it (§23.2).
- **It differs by version.** `committed` exists only for 1.6; a message seen from one side has only the states that
  side can show (§23.3).
- **There is no `verified` state.** For 2.0 the timeline shows a `verification` entry with status `not_observable`
  so that the gap is visible and explained (§23.4).
- **One state is inferred.** `source_finalized` means that the service recorded the source-side condition the message
  asked for as met, by rule `source-ready/v1`, from the send's block, its requested finality, the recorded block that
  satisfied it and the chain's finality policy (§22.3, §24). It is the record of an observation: once recorded it
  stands for as long as the send is canonical, whatever the chain's head does afterwards, because a verifier that saw
  the condition hold has attested and does not take that back. Wherever it is reported, the rule and its inputs are
  reported with it, including whether the service witnessed the moment or only found the condition already met.
  Every other state is observed: a log the service read.
- **A state claims what its evidence shows, and no more.** `source_finalized` is about the default verifier; other
  verifiers a 2.0 message may require decide for themselves. `committed` says that a root over the range was accepted,
  not that the message is a leaf of it. `failed` says that the OffRamp recorded a failure: in 2.0 anyone can call
  `execute`, and the contract's own comments say that a recorded failure is not proof of a fault in the message
  (§23.1).
- **Lateness is not a state.** It is a judgement against operator thresholds and is reported as flags beside the
  state (§25.1, ADR 0017).

## Alternatives considered

**A transition log as the source of truth.** Record each transition as it happens and derive the current state from
the log. The log then records the order in which the service learned things, not the order in which they happened, so
two deployments reading the same chains would hold different logs. A reorganisation would have to be written as
compensating transitions, and each one is a chance for the log and the chain to disagree. The timeline (§23.4) gives
the history users want, built from the event rows, including what a reorganisation removed.

**States for stages that leave nothing on a chain.** Show `verifying`, `verified` or `blessed` as the CCIP explorer
does. The service could only fill them from off-chain sources it does not have: the verifier network's aggregator and
indexer have no documented public endpoint for EVM consumers, and the research advises against depending on the CCIP
API because of its terms of use (`docs/research/official-docs.md` §6). Without such a source a `verified` state
would be a guess presented as a fact. A 1.6 commit is different: the report is on chain, so `committed` is kept,
and it claims exactly what was seen, a root over the range, not that the message is a leaf of it (§23.1).

**One version-agnostic sequence of stages.** A single list (sent, finalised, committed, verified, executed) for every
message keeps the interface simple. For 2.0 it would show a commit stage that does not exist and that would never be
reached; for 1.6 a verification stage the commit already covers (§19). Each version would carry permanently empty
stages, and the reader could not tell "not yet" from "never".

## Consequences

Better:

- Every state shown is backed by a log the user can follow to its block, or by a named rule with its inputs.
- The state never depends on the order of arrival, so a restart, a back-fill or a second process cannot change it.
- A reorganisation needs no special handling in the state machine: the state is whatever the remaining evidence
  supports.

Worse:

- States are skipped: a message can go from `sent` straight to `executed` when the destination is read ahead of
  the service's view of source finality (§23.2). The interface has to present that as normal.
- States regress: a message can go from `executed` back to `source_finalized` after a reorganisation of the
  destination chain (§32.3 scenario 5). Consumers that assume monotonic progress will be wrong.
- Between `source_finalized` and execution a 2.0 message shows no progress at all, for as long as verification and
  execution take; the interface has to explain that gap rather than fill it.
- The name `source_finalized` covers messages that asked for a block depth or the `safe` block, which are ready before
  their block is final (§20.3, §22.3). The rule and its inputs, reported with the state, are what say which.
- `source_finalized` is the service's reading of the earliest moment CCIP's default verifier may act, not an
  observation of CCIP's own decision. Two things are not modelled, or not fully, and both can only make CCIP later
  than the service expects: the full finality a verifier waits for after a reorganisation, which the service applies
  only to the reorganisations it recorded itself, and further verifiers a message may require (§22.3,
  `docs/research/message-semantics.md` §3).
- A `failed` state on a 2.0 lane can be the trace of somebody's incorrect call. The detection rule waits before it
  counts a failure and never counts one for a message whose send was not seen (§25.3).
