# The life of a CCIP message, as CCIP Sentinel observes it

This document explains what each message state means, what evidence stands behind it, and what the service can and
cannot know. The contract is [the specification](spec/ARCHITECTURE.md); this text is a reading guide to
[part 23](spec/ARCHITECTURE.md#23-the-message-state-machine) and the sections it depends on, and where the two
differ the specification wins. The [status section of the README](../README.md#status) says what is implemented today.
[Failure scenarios](failure-scenarios.md) is the companion document: it covers what happens when a message, a chain,
a provider or the service itself misbehaves.

A message leaves evidence on two chains, at different times: a send event on the source chain, and, later, a
commit report (CCIP 1.6 only) and execution events on the destination chain. The service reads each chain with its own
engine, so the pieces arrive in any order, and any of them can be taken away again by a reorganisation of the chain
that holds it. The service reads only public chain data; everything the off-chain oracle networks do between those
events is outside what it sees ([1](spec/ARCHITECTURE.md#1-scope)).

The state is therefore not a log of transitions. It is computed, by one pure function (`lifecycle.Fold`), from the
evidence that is canonical now: the highest state that has canonical evidence
([22.2](spec/ARCHITECTURE.md#222-the-summary-row), [23](spec/ARCHITECTURE.md#23-the-message-state-machine),
[ADR 0022](adr/0022-message-state-from-evidence.md)). When a reorganisation removes the evidence that decided the
state, the state moves backwards. Every statement the service makes is one of two kinds, and the API says which:
**observed** (a log the service read, with its block and log index) or **inferred** (derived from observed facts by a
named rule, with the rule's inputs).

## 1. One message on a 1.6 lane

```mermaid
sequenceDiagram
  participant S as Sender
  participant A as Source chain
  participant O as Off-chain oracle networks
  participant B as Destination chain
  participant K as CCIP Sentinel

  S->>A: send the message through the Router
  A-->>K: CCIPMessageSent on the OnRamp
  Note over K: state sent - observed
  A-->>K: source chain reaches the finality the message asked for
  Note over K: state source_finalized - inferred by rule source-ready/v1
  Note over O: not observed - only what the networks write to a chain is
  O->>B: commit report
  B-->>K: CommitReportAccepted on the OffRamp
  Note over K: state committed - observed
  O->>B: execution report
  B-->>K: ExecutionStateChanged with state 3 - failure
  Note over K: state failed - observed
  B-->>K: ExecutionStateChanged with state 2 - success after a retry
  Note over K: state executed - observed
```

The dashed arrows are what the service reads. It reads nothing from the oracle networks. A failed attempt is not the
end: in 1.6 a failed message is executed again by hand, by anyone ([23.2](spec/ARCHITECTURE.md#232-transitions)), and
the second attempt, when it succeeds, is a second `ExecutionStateChanged`.

### CCIP 2.0 differs in two places

```mermaid
sequenceDiagram
  participant S as Sender
  participant A as Source chain
  participant V as Verifiers - off-chain
  participant B as Destination chain
  participant K as CCIP Sentinel

  S->>A: send the message through the Router
  A-->>K: CCIPMessageSent on the OnRamp
  Note over K: state sent - observed
  A-->>K: source chain reaches the finality the message asked for
  Note over K: state source_finalized - inferred by rule source-ready/v1
  Note over V: the default verifier leaves nothing on either chain before execution
  Note over K: no commit and no verified state - timeline entry verification is not_observable
  B-->>K: ExecutionStateChanged
  Note over K: state executed on success or failed on failure
```

There is no commit event on chain in 2.0, so there is no `committed` state. The service reads no signal of any verifier,
so there is no `verified` state either ([19](spec/ARCHITECTURE.md#19-protocol-scope)). Anyone may call `execute` in 2.0,
so a retry of a failed message can come from anyone.

## 2. The state machine

The states and transitions of [23.1](spec/ARCHITECTURE.md#231-states) and [23.2](spec/ARCHITECTURE.md#232-transitions).
Arrows to a higher state are what evidence arriving does; the arrows to a lower state are what a reorganisation does.

```mermaid
stateDiagram-v2
  [*] --> sent : a send is stored
  [*] --> failed : execution seen and send never seen
  [*] --> executed : execution seen and send never seen
  sent --> source_finalized : send is recorded ready
  sent --> committed : a root covers the message - 1.6
  source_finalized --> committed : a root covers the message - 1.6
  sent --> failed : failed attempt stored
  source_finalized --> failed : failed attempt stored
  committed --> failed : failed attempt stored
  sent --> executed : successful execution stored
  source_finalized --> executed : successful execution stored
  committed --> executed : successful execution stored
  failed --> executed : retry succeeds
  executed --> failed : evidence of the success is reorganised away
  failed --> committed : evidence of the failure is reorganised away
  committed --> source_finalized : evidence of the commit is reorganised away
  sent --> orphaned : last canonical row stops being canonical
  source_finalized --> orphaned : last canonical row stops being canonical
  committed --> orphaned : last canonical row stops being canonical
  failed --> orphaned : last canonical row stops being canonical
  executed --> orphaned : last canonical row stops being canonical
  orphaned --> sent : an event is canonical again
  orphaned --> executed : an event is canonical again

  note right of executed
    Any state can fall to the highest state
    that the remaining canonical evidence supports.
    Only the arrows above are drawn.
  end note
```

A fact the service has recorded (the send was ready) is not withdrawn because a later head position is lower; it goes
only when the send's own block stops being canonical
([22.3](spec/ARCHITECTURE.md#223-facts-that-depend-on-how-far-a-chain-has-come)). That is why `source_finalized` does
not fall back to `sent` when the source chain's head moves. In the specification `orphaned` can go to any state the
restored evidence supports; the diagram draws two of those arrows.

## 3. The states

| State | What it means | Evidence | Provenance | Versions |
|---|---|---|---|---|
| `sent` | The source OnRamp accepted the message. | A canonical `CCIPMessageSent`. | observed | 1.6, 2.0 |
| `source_finalized` | The source-side condition the message asked for has been reached: the earliest moment at which CCIP's default verifier (in 1.6, its commit process) may act on the message. | The send is recorded ready ([22.3](spec/ARCHITECTURE.md#223-facts-that-depend-on-how-far-a-chain-has-come)). | inferred, rule `source-ready/v1` | 1.6, 2.0 |
| `committed` | The destination OffRamp accepted a commit report whose range covers the message's sequence number. | A canonical `CommitReportAccepted` root covering the message. | observed | 1.6 |
| `failed` | The destination OffRamp recorded a failed execution, and no successful one has been seen. | A counted canonical `ExecutionStateChanged` with state 3, and none with state 2. | observed | 1.6, 2.0 |
| `executed` | Execution succeeded on the destination. | A counted canonical `ExecutionStateChanged` with state 2. | observed | 1.6, 2.0 |
| `orphaned` | Every event of the message was seen only on blocks that are no longer canonical. | Event rows, none of them canonical. | observed | 1.6, 2.0 |

The state is the highest one with evidence, in the order `executed`, `failed`, `committed`, `source_finalized`, `sent`.
An execution "counts" when its selectors and version agree with the message's lane; one that disagrees is kept, listed
with an anomaly, and does not decide the state ([22.2](spec/ARCHITECTURE.md#222-the-summary-row)).

What a message looks like depends on which side the service indexes
([23.3](spec/ARCHITECTURE.md#233-what-a-message-looks-like-from-one-side)). With the source only, it reaches
`source_finalized` and is never judged late, because nothing the service reads could show its execution. With the
destination only, it appears when its execution is seen, as `failed` or `executed`, without sender, receiver or
payload.

### What the states deliberately do and do not claim

- **`source_finalized` is about the default verifier.** A 2.0 message can name further verifiers, each of which decides
  for itself when it attests, by rules that are not public. The state says "the default verifier may act", not "CCIP
  may execute". The service computes the condition from its own view of the source chain's head, safe and finalized
  blocks, so the moment is an estimate of the earliest one, not CCIP's own
  ([research](research/message-semantics.md), section 3).
- **`committed` claims what was seen**: a root over a range of sequence numbers was accepted. That the message is a
  leaf of that root follows from how CCIP builds reports; the service has no Merkle proof before execution and does
  not check it.
- **`failed` claims what was recorded**: the OffRamp recorded a failure and no success has been seen since. It does not
  say the message, its receiver or its verifiers are at fault. In 2.0 anyone may call `execute`, and the contract's own
  comments say a recorded failure is not proof of a fault in the message; in 1.6 a manual caller supplies token data the
  root does not commit to, and wrong data fails the attempt too. No API text and no alert says otherwise.
- **There is no `verified` state.** 2.0 verification happens off-chain. The default Committee Verifier leaves nothing
  on either chain before execution, and the service reads no signal that is specific to one verifier. The timeline
  shows one `verification` entry with status `not_observable`, so that the gap is visible and explained.
- **Lateness is not a state.** It is a judgement against thresholds an operator chose, reported as flags beside the
  state (section 4 below).

## 4. Lateness and flags

Flags answer "is this message late?" without changing the state. They are computed when a request is served or a rule
is evaluated, by one function, `core.AssessMessage`, rule `execution-delay/v1`, so the API and the alert evaluator
cannot disagree ([25.1](spec/ARCHITECTURE.md#251-what-late-means), [ADR 0017](adr/0017-lateness-judged-when-read.md)).
They are not stored, and no event-stream hint announces that a message became late: a client that shows flags reads
again on a timer.

**The clock starts when the message is ready.** The base is `source_ready_head_time`: the block time of the source
chain's recorded head when the service recorded the message ready. The service never uses an estimate of the moment,
because an estimate can lie before it and a judgement that starts too early is a false alarm. When the service did not
witness the moment (it was recorded from a batch alone, or after a gap), the base is an upper bound: the message may
have waited longer than judged, never less. The API says which (`baseWitnessed`).

Two thresholds, set per lane, with defaults of 15 minutes (`DelayedAfter`) and 2 hours (`StalledAfter`). They are
operator choices, not protocol constants: CCIP promises no execution time.

| Flag | Meaning | Condition |
|---|---|---|
| `delayed` | Execution is overdue by the first threshold. | The service has seen the destination chain for the whole threshold since the message was ready, and found no execution. Both clocks must agree: the destination's block time `SeenUntil >= base + DelayedAfter`, and the service's own clock `SeenAt >= source_ready_observed_at + DelayedAfter`. |
| `stalled` | The same, by the second threshold. | As `delayed`, with `StalledAfter`. |
| `manual_execution_eligible` | The destination contract's rules let anyone execute the message now. Not a statement about lateness. | 2.0: state is `failed`. 1.6: state is `failed`, or state is `committed` and the destination has been seen for longer than the OffRamp's `permissionLessExecutionThresholdSeconds` (as last read) past the commit's block time. Unknown threshold: not set. |
| `reorged` | At least one event of the message was seen on a block that is no longer canonical. | A stored mark, observed. Set whatever the assessment says. |

Two clocks are used because each alone can be wrong. A chain whose head stands still (blocks only on demand) would start
a block-time rule too early; the service's clock can step, or the machine can be suspended, which would count time in
which nothing was seen.

**"Not flagged" never means "on time".** Before judging, the service decides whether it can judge, and reports the
reason beside every message (`assessment.reason`, [25.1](spec/ARCHITECTURE.md#251-what-late-means)):

| Reason | The message is not judged because |
|---|---|
| `executed` | it was executed: there is nothing to judge |
| `orphaned` | no event of it is canonical |
| `send_not_observed` | its send was never seen, so there is no time to measure from |
| `not_ready` | CCIP may not act on it yet |
| `destination_not_indexed` | its destination chain is not read |
| `destination_not_live` | the destination's status is not `live`, or the service cannot say until when it has seen the chain |
| `destination_incomplete` | the record of executions on the destination has a hole the service knows of |
| `before_coverage` | it was sent before the destination's live stream began; this does not pass with time |
| `destination_catching_up` | its execution may lie in blocks not read yet; this passes when the backfill completes |
| `assessed` | the message is judged |

## 5. A worked example

All times are invented, in UTC, and chain A and chain B are invented too: a 1.6 message whose source and destination are
both indexed, on a lane with the default thresholds (`DelayedAfter` 15 minutes, `StalledAfter` 2 hours), a finality
policy of `tag` on A, and a destination B whose status is `live` and fully covered. `FailedAfter` is its default of
10 minutes.

| Time | What happens on chain | State | Flags | Notes |
|---|---|---|---|---|
| 10:00:00 | The OnRamp on A emits `CCIPMessageSent`. | `sent` (observed) | none | Reason `not_ready`: CCIP may not act yet. |
| 10:16:30 | The service records A's finalized block at or above the send's block. Its position 10 seconds earlier did not satisfy the condition, so the moment is witnessed. `readyHeadTime` 10:16:30, `readyObservedAt` 10:16:31. | `source_finalized` (inferred, `source-ready/v1`) | none | Base is 10:16:30. Due at 10:31:30, stalled at 12:16:30. Reason `assessed`. |
| 10:19:12 | The OffRamp on B emits `CommitReportAccepted` with a root covering the message. | `committed` (observed) | none | Commit latency 1,152 s. |
| 10:24:40 | The OffRamp on B emits `ExecutionStateChanged`, state 3. | `failed` (observed) | `manual_execution_eligible` | 1.6 and `failed`, so anyone may execute it again. Not yet delayed. |
| 10:32:05 | The service has seen B up to 10:32:05 and its own clock agrees. | `failed` | `delayed`, `manual_execution_eligible` | Both clocks are past base plus 15 minutes. After the next evaluation `messages_delayed` opens a `warning` for the lane. |
| 10:34:45 | Nothing on chain. The failure has stood for 10 minutes on B's clock. | `failed` | `delayed`, `manual_execution_eligible` | After the next evaluation `executions_failed` opens a `warning` for the lane. |
| 10:41:20 | A retry on B is executed by hand; the OffRamp emits `ExecutionStateChanged`, state 2. | `executed` (observed) | none | Reason `executed`. `attempts` 2, `failedAttempts` 1. |

After step 7, if no other message of the lane is affected, both incidents are resolved as `cleared` at the next
evaluation. The latencies the API reports: `endToEnd` 2,480 s (10:41:20 less 10:00:00), `commit` 1,152 s,
`sourceFinality` 990 s (witnessed), `executionAfterReady` 1,490 s.

**Now the block holding the commit is reorganised away.** Suppose that at 10:21, after step 3, chain B replaces the
block that holds `CommitReportAccepted` with a block that does not. At its next observation the engine finds the
reorganisation and runs the rollback of [7.4](spec/ARCHITECTURE.md#74-rollback): the commit row becomes non-canonical,
and the summary is folded again from what remains canonical.

- The send is canonical and the fact that it was ready stands (a recorded fact is not withdrawn because B moved), so
  the state falls from `committed` to `source_finalized`, and `reorged` is set.
- The timeline still shows the commit entry, marked `canonical: false`. The orphaned row is kept for the retention
  period and then deleted.
- If a canonical block on B later holds a commit report for the same range, it is a new row with a new block hash; the
  state is `committed` again, and `reorged` stays until retention removes the orphaned row.
- Had the reorganisation come after step 7, the rollback orphans every stored block above the common ancestor, and the
  execution blocks come after the commit block. Both rows would go, and the state would fall to `source_finalized`.
  Lateness is computed again from what remains, so `delayed` can reappear.

A reorganisation of A that removes the send's block takes the readiness fact with it. If no row of the message is
canonical, the state is `orphaned`.

## 6. How the API reports this

The names are those of [`api/openapi.yaml`](../api/openapi.yaml); the rules for them are
[28.2](spec/ARCHITECTURE.md#282-messages-the-list) and [28.3](spec/ARCHITECTURE.md#283-messages-one-message).

| Field | What it carries |
|---|---|
| `state`, `stateProvenance` | The state, and `inferred` for `source_finalized`, `observed` otherwise. |
| `sourceReady` | Always inferred: `rule` (`source-ready/v1`), `ready`, `readyBy` (`finalized`, `safe` or `depth`), `readyBlockNumber`, `readyHeadTime` and `readyObservedAt` (the two clocks), `witnessed`, and `inputs` (the send's block, the requested finality, the chain's finality policy and its `source`). |
| `flags` | A subset of `delayed`, `stalled`, `manual_execution_eligible`, `reorged`. |
| `assessment` | In a list: `provenance`, `rule` (`execution-delay/v1`) and `reason`. |
| `send`, `commit`, `execution` | Pointers to the evidence: chain, block number and hash, log index, transaction, time, `final`. `execution` is the deciding one: the first success, or else the last failure. |
| `attempts`, `failedAttempts`, `firstAttemptAt`, `lastAttemptAt` | Counted attempts. |
| `dataSource` | `live` or `simulated`. |
| `timeline` (detail) | Entries of `kind` `send`, `source_finality`, `commit`, `verification`, `execution`, each with `status` (`done`, `pending`, `failed`, `not_observable`), `provenance`, `canonical`, `final`, `at` and `ref`. |
| `events` (detail) | Every event row, canonical or not. |
| `expectations` (detail) | The assessment with its inputs: `reason`, `base`, `baseWitnessed`, `executionDue`, `stalledAt`, the lane's thresholds, the destination view (`seenUntil`, `seenAt`, `liveFrom`, `coverageFrom`, `catchingUp`, `incomplete`). |
| `latency` (detail) | `endToEnd`, `commit`, `sourceFinality`, `executionAfterReady`, each with `seconds`, `provenance`, and `lowerBound` where it is a bound. |
| `anomalies` (detail) | Anything the protocol rules out that the fold recorded. |

An illustration, trimmed, of the message of section 5 at 10:35:00. Omitted parts are marked; this is not a recorded
response:

```jsonc
{
  "messageId": "0x4be2a7c1d09f3e568a1b7c2d4e6f8091a3b5c7d9e1f20416283a4c5e6f708192",
  "version": "1.6",
  "state": "failed",
  "stateProvenance": "observed",
  "dataSource": "live",
  "sentAt": "2026-12-11T10:00:00Z",
  "sourceReady": {
    "provenance": "inferred",
    "rule": "source-ready/v1",
    "ready": true,
    "readyBy": "finalized",
    "readyHeadTime": "2026-12-11T10:16:30Z",
    "readyObservedAt": "2026-12-11T10:16:31Z",
    "witnessed": true
    // readyBlockNumber and inputs omitted
  },
  "commit": { "at": "2026-12-11T10:19:12Z", "final": true /* location fields omitted */ },
  "execution": { "at": "2026-12-11T10:24:40Z", "success": false /* location fields omitted */ },
  "attempts": 1,
  "failedAttempts": 1,
  "flags": ["delayed", "manual_execution_eligible"],
  "assessment": { "provenance": "inferred", "rule": "execution-delay/v1", "reason": "assessed" },
  "expectations": {
    "reason": "assessed",
    "base": "2026-12-11T10:16:30Z",
    "baseWitnessed": true,
    "executionDue": "2026-12-11T10:31:30Z",
    "stalledAt": "2026-12-11T12:16:30Z"
    // inputs omitted
  },
  "timeline": [
    { "kind": "send", "status": "done", "provenance": "observed", "canonical": true },
    { "kind": "source_finality", "status": "done", "provenance": "inferred", "canonical": null },
    { "kind": "commit", "status": "done", "provenance": "observed", "canonical": true },
    { "kind": "execution", "status": "failed", "provenance": "observed", "canonical": true }
  ]
  // other fields omitted
}
```

## 7. What the service cannot see

- **Anything off-chain.** The oracle networks, the verifiers and the executors leave nothing the service reads until
  they write to a chain. It has no access to Chainlink's internal systems and is not affiliated with Chainlink Labs.
- **2.0 verification.** Whether, when and by whom a message was verified is not observed. Between `source_finalized` and
  `executed` the service knows only that no execution has been seen.
- **An attempt that left no event.** An attempt that reverts, or is refused before execution (a curse, a disabled lane,
  too little gas), emits nothing. The absence of an execution event never shows that nobody tried
  ([20.4](spec/ARCHITECTURE.md#204-a-20-execution)).
- **Why an execution failed.** The event can carry a truncated error from the OffRamp. It does not always show the
  complete cause, and it never shows whose fault the failure was.
- **When CCIP itself considered a message ready.** The service applies the verifier's published condition to its own
  view of the source chain. A message that needs another verifier can be ready here and still waiting there. After a
  reorganisation the verifier waits for full finality for the affected sequence numbers; the service applies that rule
  to the reorganisations it recorded itself, and the two need not have seen the same ones. Both gaps can only make CCIP
  later than the service expects, never earlier, except for the case stated in
  [22.3](spec/ARCHITECTURE.md#223-facts-that-depend-on-how-far-a-chain-has-come) (a message that asked for less than
  finality, by at most the chain's finality delay).
- **A chain before the service started reading it**, a destination that is not configured, or a non-EVM chain. Such a
  message is tracked as far as the indexed side allows and is not judged late.
- **Whether the data is complete right now.** A quarantined execution log, an OffRamp the service cannot read, or a
  backfill that has not finished each make the service say "cannot tell", with a reason, and not "on time".
- **Real time across chains.** A latency between two chains assumes their clocks agree ([section
  12](spec/ARCHITECTURE.md#12-time)).

Simulated data is labelled everywhere it appears (`dataSource`, [31](spec/ARCHITECTURE.md#31-simulated-and-live-data)).
It shows that the pipeline works, not how the protocol behaves.
