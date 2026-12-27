# Failure scenarios: what goes wrong, and what CCIP Sentinel does and shows

This document lists what can go wrong with a message, a lane, a chain, a provider or the service itself, and what the
service does and shows in each case. The contract is [the specification](spec/ARCHITECTURE.md), mainly
[section 11](spec/ARCHITECTURE.md#11-failure-model) (the failure model) and
[section 25](spec/ARCHITECTURE.md#25-detection) (detection); where this text and the specification differ, the
specification wins. The [status section of the README](../README.md#status) says what is implemented today. For what
each message state means, read [the message lifecycle](message-lifecycle.md) first.

One principle runs through all of it: the service says "late" only where it has looked, and "cannot tell" is never shown
or alerted as "on time" nor as "late" ([25](spec/ARCHITECTURE.md#25-detection)). Every conclusion of Part 1 is
**inferred**: it carries the rule that produced it and can be reproduced from stored rows.

## Part 1. Messages and lanes

The alert rules are named by the incident kind they open (`core.IncidentKind`). The evaluator runs them every
`alert.EvaluateInterval` (30 seconds by default) as a leased singleton. A finding opens or refreshes one incident per
key, not one per message; a clear key resolves it; an unknown key leaves it as it is
([25.2](spec/ARCHITECTURE.md#252-the-evaluator)).

| Scenario | Evidence the service reads | State and flags | Alert rule (kind, key, severity) | Does not claim |
|---|---|---|---|---|
| Not executed by the first threshold | Send ready, destination seen past the threshold, no execution | any pending state, `delayed` | `messages_delayed`, lane, `warning` | That CCIP is at fault: it promises no time |
| Stalled | The same, past the second threshold | `stalled` (with `delayed`) | `messages_delayed`, lane, `critical` | The same |
| Execution failed | `ExecutionStateChanged` with state 3, no success after | `failed`, `manual_execution_eligible` | `executions_failed`, lane, `warning` | That the message, receiver or verifier is at fault |
| Committed, never executed (1.6) | `CommitReportAccepted` roots whose sequence numbers have no execution event | none: such messages may have no summary | `commit_unexecuted`, destination chain and source selector, `warning` | That a particular message is lost |
| Source chain stops finalising | Head block time far ahead of the finalized block's | none | `finality_stalled`, chain, `critical` | That the chain is halted |
| Chain head stops advancing | Recorded head older than the service's clock by `HeadStallAfter` | none | `head_stalled`, chain, `warning` | That the chain is down: the service's clock is an input |
| Lane cursed | `isCursed` answers on the ramps' RMN contracts and the Router | none | `lane_cursed`, lane or `chain:<selector>`, `critical` | Anything about cause |
| Lane disabled | Ramp or FeeQuoter configuration answers | none | `lane_disabled`, lane, `info` | Anything about intent |
| Cannot tell | Destination not live, not complete or not covered | any, no `delayed` or `stalled`, `assessment.reason` says why | rules answer `unknown`: incidents are left as they are | That the message is on time |
| Evidence reorganised | Rows on blocks that stopped being canonical | state may fall, `reorged` | none | That the message was lost |

### Delayed and stalled messages

**What happened.** A message became ready on the source chain and the destination chain has been read for longer than
`DelayedAfter` (default 15 minutes, per lane) without an execution event; `StalledAfter` (default 2 hours) is the second
step. **Evidence.** The send's readiness fact and its time (`source_ready_head_time`, `source_ready_observed_at`), and
the destination view: how far the service has seen that chain. **Reported.** Flags `delayed` and `stalled` beside the
state, from rule `execution-delay/v1`, and, per lane, an incident of kind `messages_delayed`, `warning`, and `critical`
once any message is stalled. The evidence of the incident is the count, the oldest message and up to 20 ids. The rule
looks back `DelayedLookback` (7 days); when the only evidence of an open incident has aged out, the incident is resolved
as `expired`, not `cleared`, so nobody reads the end of an alert as the end of the problem
([25.2](spec/ARCHITECTURE.md#252-the-evaluator)). **Does not claim** a cause, or that the delay is CCIP's. When the base
time was not witnessed it is an upper bound: the message is flagged later than it should be, never earlier.

### Failed executions

**What happened.** The destination OffRamp recorded a failed attempt. **Evidence.** A canonical `ExecutionStateChanged`
with state 3. **Reported.** State `failed`; flag `manual_execution_eligible`
([25.1](spec/ARCHITECTURE.md#251-what-late-means)); and an incident `executions_failed`, `warning`, per lane, but only
for a failure that has stood for `FailedAfter` (10 minutes) on the destination's clock, is younger than `FailedLookback`
(24 hours), and lies after the destination's coverage time. A 2.0 failure whose send was never observed is shown with
its message and never counted for a lane, because anyone can have a 2.0 OffRamp record a failure for a message that was
never sent. **Does not claim** whose fault it is. The contract's own comments say a recorded failure is not proof of a
fault in the message ([23.1](spec/ARCHITECTURE.md#231-states)).

### Committed and never executed (1.6)

**What happened.** On a 1.6 lane whose source chain is not indexed, the service sees commit reports and executions but
no sends. A commit root covers sequence numbers `min..max` of one source chain, and each should eventually have an
execution event. **Evidence.** For roots whose block time is after the destination's coverage time, at most
`CommitLookback` (7 days) and at least `CommitExecutionBudget` (1 hour) before the point the service has seen up to, it
counts sequence numbers in the range with no canonical execution row from the same OffRamp, successful or not.
**Reported.** An incident `commit_unexecuted`, `warning`, keyed by destination chain and source selector, with the roots
and the first missing sequence numbers as evidence. A sequence number with only failed attempts is not missing: it is
`executions_failed`'s business. The work is bounded (`alert.ScanLimit`, `alert.CommitSpanLimit`); when a limit is
reached the key is a finding if one of the oldest roots has a message missing, and unknown otherwise. **Does not claim**
that a given message is stuck: the service never saw it sent. The incident resolves as `cleared` when every root read
has its executions, otherwise as `expired` ([25.4](spec/ARCHITECTURE.md#254-committed-and-never-executed-16)).

### Chain-level conditions

- **`finality_stalled`** compares two block times of the same chain (the recorded head and the recorded finalized
  block) against `FinalityStallAfter` (three times the chain's `ExpectedFinality`, at least ten minutes). It needs no
  clock of the service. It does not apply under a `depth` policy, where the final block moves with the head by
  construction.
- **`head_stalled`** compares the chain's clock with the service's own, so it is wrong by whatever the service's clock
  is wrong: a clock running ahead opens it on every chain at once, which is how to recognise that cause. It is off for
  chains that produce blocks only on demand (`HeadStallAfter` zero) and `unknown` while the chain's status is anything
  but `live`, because then it is the service that is not looking.

Chain health otherwise (providers, lag, reorganisations) is reported through metrics and the chain's status, not
incidents: an incident is for something a person should look at.

### Lane status

Every `registry.StatusInterval` the registry reads the contracts that can stop a lane (rule `lane-status/v1`,
[21.3](spec/ARCHITECTURE.md#213-lane-status)). `lane_cursed` (`critical`) fires when a curse gate answers that it is
cursed, including a global curse (key `chain:<selector>`); `lane_disabled` (`info`) when a configuration gate says so. A
gate that blocks decides whatever the others say. An answer that could not be obtained is stored as unknown with the
reason and is never read as "enabled" or "not cursed". A cursed 2.0 lane shows nothing in ramp logs: sends and
executions revert. A cursed 1.6 lane shows reverted commits and executions that succeed while skipping the cursed
source. In both cases messages stop moving, which is why the status is read from the contracts.

### Messages the service cannot judge

No incident and no flag: `assessment.reason` is one of `destination_not_indexed`, `destination_not_live`,
`destination_incomplete`, `before_coverage`, `destination_catching_up`, `send_not_observed`, `not_ready`. Examples:

- the destination chain is `degraded`, `halted` or `syncing`, or the service cannot say until when it has seen it;
- a log of an execution event on that chain is quarantined, so an execution may exist that the service cannot attribute
  ([20.7](spec/ARCHITECTURE.md#207-logs-that-cannot-be-decoded));
- the Router named an OffRamp the service cannot read or does not follow yet;
- the message was sent before the destination's live stream began (`before_coverage`; never passes with time), or a
  backfill that could hold its execution has not finished (`destination_catching_up`; passes when it completes).

The message rules answer `unknown` for the lane in these cases, so an open incident is left as it is and a clear is not
declared. A rule that finds nothing because the scan limit was reached also answers `unknown`.

### Reorganised evidence and anomalies

A message whose evidence was reorganised away shows `reorged`, and its state is whatever the remaining canonical
evidence supports; with none, `orphaned` ([23](spec/ARCHITECTURE.md#23-the-message-state-machine)). Nothing is alerted.
An execution stored before the send is recorded ready is counted in `sentinel_messages_executed_before_ready_total`; a
steady stream on one chain says the finality policy configured for it is more cautious than CCIP's
([23.2](spec/ARCHITECTURE.md#232-transitions)). The fold records anomalies (`duplicate_send`, `selector_mismatch`,
`version_mismatch`, `multiple_success`) that the protocol rules out; none changes the state.

## Part 2. The service and its inputs

An operator sees the service through metrics ([16](spec/ARCHITECTURE.md#16-metrics),
[30](spec/ARCHITECTURE.md#30-protocol-metrics)), through incidents of the kinds `all_providers_down`, `chain_halted`,
`reorg_beyond_finality`, `reconciliation_mismatch`, `unsupported_contract` and `decode_failures` (opened by the indexer;
the evaluator never touches them), and through the API: a chain's `status` (`syncing`, `live`, `degraded`, `halted`,
`unknown`), its sync streams with the kind of any halt, providers, reorganisations and reconciliation runs
([28.5](spec/ARCHITECTURE.md#285-chains-providers-incidents)).

| Failure | What the service does | Operator sees | Specified in |
|---|---|---|---|
| A provider is down, slow, rate limited, lagging or lacks a method | Retries with backoff and jitter on another provider, opens its circuit after repeated faults, pauses it for a rate limit, skips one that lags, remembers unavailable methods and history floors | `sentinel_rpc_circuit_state`, `sentinel_rpc_provider_healthy`, `sentinel_rpc_retries_total`, `sentinel_rpc_method_unavailable` | [5.2](spec/ARCHITECTURE.md#52-provider-pool), [ADR 0008](adr/0008-rpc-provider-pool.md) |
| Every provider of a chain is down | The engine retries with capped backoff; other chains are unaffected | Chain `degraded`, incident `all_providers_down` | [7.2](spec/ARCHITECTURE.md#72-the-live-cycle), [7.7](spec/ARCHITECTURE.md#77-status-halting-and-resuming) |
| A provider returns wrong data | Block-hash checks on every read; a second provider contradicts it in finality reconciliation | `sentinel_chain_observations_total` outcome `inconsistent`, reconciliation runs, `reconciliation_mismatch` | [6.4](spec/ARCHITECTURE.md#64-what-an-observation-does-and-does-not-prove), [8](spec/ARCHITECTURE.md#8-finality-reconciliation) |
| Reorganisation above the finalized block | Orphans the logs, reverts derived state, re-reads | `sentinel_chain_reorgs_total`, depth histogram, `reorgs` in the API, `reorged` on messages | [7.4](spec/ARCHITECTURE.md#74-rollback), [ADR 0004](adr/0004-head-ingestion-rollback-and-finality-reconciliation.md) |
| A final block changes | Second opinion, then halt | `reorg_beyond_finality`, `sentinel_chain_finality_violations_total`, chain `halted` | [7.4](spec/ARCHITECTURE.md#74-rollback), [ADR 0013](adr/0013-halting-and-resuming-a-chain.md) |
| Crash in the middle of a write | Nothing partial exists; re-reads from the cursor | Restart; `sentinel_lease_acquisitions_total` | [7.3](spec/ARCHITECTURE.md#73-the-write-transaction) |
| Two processes for one chain | Lease and fencing token; the stale writer's write fails | `sentinel_lease_held`, `sentinel_lease_lost_total`, `sentinel_fenced_writes_total` | [9.1](spec/ARCHITECTURE.md#91-leases-and-fencing), [ADR 0006](adr/0006-leases-with-fencing-tokens.md) |
| Database unavailable | Transactions retried with backoff, without counting against the range; engines stop at local lease expiry | Readiness `503`; the pool gauges `sentinel_db_pool_acquired_connections`, `sentinel_db_pool_idle_connections`, `sentinel_db_pool_max_connections` | [11](spec/ARCHITECTURE.md#11-failure-model), [9.1](spec/ARCHITECTURE.md#91-leases-and-fencing) |
| A log cannot be decoded | Quarantined, incident, the batch goes on | `decode_failures`, `sentinel_ccip_quarantined_logs` | [20.7](spec/ARCHITECTURE.md#207-logs-that-cannot-be-decoded), [ADR 0016](adr/0016-quarantine-for-undecodable-logs.md) |
| A chain halts, and resumes | Range failures retry on a slow interval; finality violations wait for an operator | `chain_halted`, sync stream `halt_kind`, chain `halted` | [7.7](spec/ARCHITECTURE.md#77-status-halting-and-resuming), [ADR 0013](adr/0013-halting-and-resuming-a-chain.md) |
| An alert sink is down | Retries with backoff, buries after `OutboxMaxAttempts` | `sentinel_outbox_pending`, `sentinel_outbox_retries_total`, `sentinel_outbox_buried_total` | [26](spec/ARCHITECTURE.md#26-alert-delivery), [9.2](spec/ARCHITECTURE.md#92-outbox), [ADR 0007](adr/0007-transactional-outbox-for-alerts.md), [ADR 0020](adr/0020-two-stage-alert-delivery.md) |
| A panic | Not recovered: the process exits non-zero. A panic while serving one API request ends that request only | Supervisor restarts; leases expire and are taken over | [4](spec/ARCHITECTURE.md#4-process-model), [11](spec/ARCHITECTURE.md#11-failure-model) |

### Providers: down, slow, limited, lagging, wrong

- **Timeout, connection error, 5xx.** Retried with backoff and jitter, on another provider when there is one. Repeated
  faults open the provider's circuit; a probe every `ProbeInterval` is the trial request that closes it.
- **Rate limited.** The provider is paused for the indicated delay; callers wait on a token bucket. Rate limits are
  classified apart from range limits and do not trip the circuit.
- **Range or response too large.** The span shrinks and the read repeats
  ([7.6](spec/ARCHITECTURE.md#76-bounded-work-and-back-pressure)).
- **Lagging.** A read past the provider's head fails on its anchor, an observation below the stored tip is treated as
  stale and writes nothing, and the pool skips a provider whose head is older than the newest by more than `MaxHeadLag`,
  judged on block timestamps.
- **A provider that cannot serve a method, or has no history below some depth.** The method is marked unavailable for a
  cooldown; the depth is remembered as that provider's history floor and reads at or below it go elsewhere, or fail as
  unsupported when no provider serves them.
- **Another fork.** It appears as a reorganisation and is handled as one; the pin is sticky so the service does not
  alternate between two views.
- **A wrong answer for a final range.** Finality reconciliation reads the range again through another provider. When the
  first omitted or altered what is stored, it is distrusted and the pass is a match. When a read holds a log nobody else
  has, the pass is inconclusive and repeated with growing pauses, up to 32 times the interval. Nothing in the store
  changes on one provider's word. When the two providers confirm a difference and every block hash agrees, the store is
  repaired in one transaction and `reconciliation_mismatch` opens ([8](spec/ARCHITECTURE.md#8-finality-reconciliation)).
- **A race the checks cannot catch.** Logs and anchor of one read from different forks can hide a log that exists only
  on the anchor's fork. It is found when the range is final and read again: a log observed late, never lost
  ([6.4](spec/ARCHITECTURE.md#64-what-an-observation-does-and-does-not-prove)).

### Reorganisations and final blocks

A reorganisation above the finalized block is found at the next observation. In one transaction the engine marks the
orphaned logs (not deleted: the record of the abandoned fork is kept), reverts the derived state, records a `reorgs`
row and sets the cursor back; the range is then re-read. A reorganisation at or below the finalized block is different:
the provider may be on another fork, the policy may be too optimistic, or the chain may really have replaced a final
block. The engine asks a second provider that is current. If it agrees with the record, the first provider is
distrusted (a warning in the log, and the counter `sentinel_rpc_provider_distrusted_total`) and nothing halts. If it
also contradicts the record, or none is left, no data is changed: the stream halts with `halt_kind =
'finality_violation'`, the chain is `halted`, and `reorg_beyond_finality` opens. Nothing retries; an operator decides
([7.4](spec/ARCHITECTURE.md#74-rollback), [7.7](spec/ARCHITECTURE.md#77-status-halting-and-resuming)).

### A crash in the middle of a write

The cursor, the logs, the block window and everything derived from them commit in one transaction. A crash before the
commit leaves the cursor where it was and the range is read again; inserts are keyed by log identity (`chain_id`,
`block_hash`, `log_index`, [ADR 0002](adr/0002-raw-log-identity-and-marking.md)) and the sink is idempotent, so
at-least-once reading becomes exactly-once state. Nothing is held in memory that the store does not hold. The same
holds for a killed process and for a panic.

### Two processes for one chain

A lease per chain (`ingest/<chain id>`) has a holder, an expiry and a fencing token that rises on every change of hands.
Expiry is judged by the application clock and exists for liveness; safety comes from `CheckFence`, which every protected
transaction runs first. A holder that stalls past its expiry and continues finds its write fails: another process holds
a newer token. The cursor alone would not catch it (it can hold the same value with a different history), and the holder
is compared as well as the token because a failover to a replica that lacks recent commits can issue a token twice.
Clocks of two processes that disagree move a lease early or late, affecting liveness only. The `alerts/evaluator` and
`maintenance/retention` roles are leased singletons in the same way ([9.1](spec/ARCHITECTURE.md#91-leases-and-fencing)).

### The database is unavailable

Transactions fail and are retried with backoff and jitter. A failure that says nothing about the range (the database or
a provider unavailable, the process shutting down) does not count toward halting it. Leases cannot be renewed, so
engines stop at their local expiry and acquire again later; `/readyz` answers `503`. A statement cancelled for running
longer than the transaction timeout halves the span, and only a single-block range that still fails counts toward a halt
([7.3](spec/ARCHITECTURE.md#73-the-write-transaction)). If PostgreSQL loses acknowledged commits (failover to a replica
that was behind), data, cursors and leases move back together, ingestion repeats from there, and alerts already
delivered may be delivered again. The metrics endpoint keeps serving the series that do not need the database.

### A log that cannot be decoded

The raw log is stored; the projector writes a row to `decode_failures`, opens or refreshes incident `decode_failures`
for the chain, counts it in `sentinel_ccip_decode_failures_total`, and carries on with the batch. A send whose source
selector is not the configured chain's, and a commit root wider than `lifecycle.MaxRootSpan`, are quarantined in the
same way. The log is decoded again when the decoder's version changes, and the incident resolves when none is left. An
operator can ask for another attempt with `sentinel decode retry --config FILE --chain NAME`, which marks the chain's
quarantined logs and revokes the chain's ingestion lease, so that the next run decodes them first. While an
execution-event log is quarantined, no message bound for that chain is judged late
([20.7](spec/ARCHITECTURE.md#207-logs-that-cannot-be-decoded), [ADR 0016](adr/0016-quarantine-for-undecodable-logs.md)).

### A chain halts and resumes

Two halts. A range that keeps failing (`range_failed`) halts after `PoisonAttempts` (5) counted failures, opens
`chain_halted`, and is tried again every `HaltedRetryInterval` (5 minutes); the first success resumes it and resolves
the incident. A finality violation stays halted until an operator resumes the chain with `sentinel chain resume`,
after `sentinel chain inspect` has supplied the evidence. The engine never skips a range to get past an error
([7.7](spec/ARCHITECTURE.md#77-status-halting-and-resuming)). While a chain is halted, messages bound for it are not
judged (`destination_not_live`) and `head_stalled` is `unknown`.

**What the operator does.** Both commands take `--config FILE --chain NAME` and can be run while the service runs.

- `sentinel chain inspect` changes nothing. It asks one provider, the chain's first or the one named with
  `--provider`, for the block hashes the service has stored, downward from the recorded finalized block. It prints
  the highest block both agree on (`agreement_block`), the first stored block the provider does not serve
  (`mismatch_block`), and one of three conclusions: the evidence supports `--rewind-to` the agreement block; it
  supports a resume without a rewind, because the provider contradicts nothing that is stored; or it supports no
  conclusion.
- `sentinel chain resume` reactivates the chain in one transaction and revokes the chain's lease in it, so the
  running service takes the chain up again by itself. Without `--rewind-to` the stored record stays as it is. That
  is the recovery when the record was right and the contradiction came from elsewhere, for example from a provider
  that has since been taken out of the configuration. Nothing checks that the cause is gone: if the record still
  contradicts the chain, the chain halts again.
- `sentinel chain resume --rewind-to BLOCK` first discards everything above that block, including blocks recorded
  as final, and the service reads the chain again from the next block. The block is a decimal number below the
  recorded finalized block. The command asks a provider (`--provider` as above) and refuses when the highest stored
  block at or below the rewind block is not the block the provider serves; it reads the stored block a second time
  inside its transaction, so a block stored in the meantime cannot slip past the check.

A refusal, and a failure before the transaction, end with "nothing was changed". If the connection to the database
is lost at the moment of the commit, the command says that the outcome is not known: the change was made in full or
not at all, and the chain's status tells which. The exit status is 0 for success, 1 for a refusal or a failure, and 2
for a usage error.

The evidence is as good as the provider that gave it. A provider on a stale or wrong fork can agree with a wrong
record or contradict a right one, and the commands do not compare providers. Before a rewind, run `chain inspect`
against a second provider with `--provider`. A rewind to a lower block than needed discards a correct part of the
record, which the service then reads again from the chain.

### An alert sink is down

An incident transition writes an outbox row in the same transaction, so an alert exists if and only if the change
committed. Routing and sending are separate stages. A webhook succeeds on any 2xx; 408, 429, 5xx, timeouts and
connection errors are retried with full-jitter backoff (capped at 10 minutes, honouring `Retry-After`); any other status
buries the message at once. After `OutboxMaxAttempts` (10) it is buried: kept for inspection, never claimed again.
Other channels are unaffected, because each has its own topic. Delivery is at least once; a worker that crashes after
sending causes a second send, and receivers de-duplicate on the `Idempotency-Key`. A channel removed from the
configuration keeps its messages pending, and they are delivered if it returns
([26](spec/ARCHITECTURE.md#26-alert-delivery)).

### A panic

A panic is a defect and is not recovered. The process exits non-zero, its supervisor starts it again, and meanwhile its
leases expire and are taken over from the stored state. One case is handled differently: a panic while serving a
single API request, which only reads, is logged, answered with status 500, and ends that request alone.

An error is not a panic. A chain's role, the alert evaluator or a delivery worker that ends with an error other than a
lost lease is started again by the binary after a growing pause, and counted in `sentinel_role_restarts_total`
([4](spec/ARCHITECTURE.md#4-process-model)). It does not stop another chain or another role.

## Part 3. How this is tested today

The tests below exist in the tree and each was opened to confirm it exercises the behaviour. Most run at package
level: each package against PostgreSQL, a scripted chain, or local development chains. The last rows are from the
integration suite (`test/integration`, `make integration`), which starts the built binary against a scripted chain and
PostgreSQL. The fault-injection suite beside it, run by the same target, has its own table below.

| Scenario | Test (file and function) | What it shows |
|---|---|---|
| Provider fails over | `internal/rpc/pool_regression_test.go` `TestRetrySwitchesProvider` | A failed call goes to the second provider |
| Circuit opens | `internal/rpc/pool_test.go` `TestPoolBreakerThreshold` | Not open before the threshold, open after |
| Lagging provider | `internal/rpc/pool_test.go` `TestPoolLaggingProviderSkippedByTimestampAndUsedWhenAlone` | Skipped by timestamp, used when alone |
| Rate limit | `internal/rpc/pool_regression_test.go` `TestRateLimitRetryAfterPausesSourceWithoutDelayingAlternate` | Source paused, call moves on |
| History floor | `internal/rpc/pool_behavior_test.go` `TestPoolHistoryFloorRememberedAndNearHeadRefusalIsNotFloor` | Old range goes to another provider |
| Providers down | `internal/ingest/engine_test.go` `TestProvidersDownDegradesAndRecovers` | Degraded state and incident, then recovery |
| Range too large | `internal/ingest/engine_test.go` `TestSpanAdapts` | Span shrinks on provider limits |
| Reorganisation at the head | `internal/ingest/engine_test.go` `TestReorgRollsBack` | Depths 1 to 20: old logs no longer canonical |
| Final block changes | `internal/ingest/regression_test.go` `TestIngestionModelDeepReorgHaltsAtFinality` | Halts with `finality_violation`, stored state unchanged, incident open |
| Second opinion | `internal/ingest/engine_test.go` `TestSecondOpinion` | First provider wrong: distrusted, no halt. Both contradict: halt |
| Crash mid-write | `internal/ingest/engine_test.go` `TestCrashBeforeCommitRereads` | A failure at each of eight stages leaves nothing, then the range is read again |
| Stale writer | `internal/ingest/engine_test.go` `TestFencedEngineWritesNothing`; `internal/coord/leases_test.go` `TestStaleHolderEqualCursorIsFencedAndCommitsNothing` | A revoked or stale holder gets `ErrFenced` and commits nothing |
| Lease loss | `internal/coord/runner_test.go` `TestRunnerEndsRoleContextOnLeaseLostAndStartsWithNewToken` | Role ends, restarts with a new token |
| Transient failure | `internal/ingest/regression_test.go` `TestTransientPositionFailureWaitsAndRetries` | A transient error (injected through the sink) retries and halts nothing |
| Statement timeout | `internal/ingest/regression_test.go` `TestStatementTimeoutSpanReductionWaitsAndPoisonsOnlyAtOneBlock` | Span halves, halts only at one block |
| Quarantine | `internal/lifecycle/projector_test.go` `TestProjectQuarantinesBadLogAndContinuesThenRevertClearsIt`; `TestProjectQuarantinesSelectorMismatchAndWideRoot`; `internal/ingest/engine_test.go` `TestRetriesQuarantinedLogsFirst` | Bad log set aside with an incident, batch continues, retried first |
| Halt and resume | `internal/ingest/engine_test.go` `TestPoisonRangeHaltsAndResumes` | `range_failed` halt, one open `chain_halted`, then active again |
| Reconciliation | `internal/ingest/reconciliation_test.go` `TestReconciliationDistrustsProviderThatOmittedRecordedLog`; `TestReconciliationDoesNotMatchOnOneProvidersInventedLog`; `TestReconciliationAnotherFinalBlockFromTwoProvidersHalts`; `TestReconciliationRepairsEveryDifferenceKindAndCombined` | Distrust, inconclusive, halt, repair with incident |
| Outbox claims | `internal/coord/outbox_test.go` `TestOutboxEnqueueFollowsCommitAndRollback`; `TestExpiredClaimIsReclaimedWithIncrementedAttemptsAndLateAckSkipped` | Row exists only if the change committed; expired claim reclaimed |
| Alert delivery | `internal/alert/delivery/delivery_test.go` `TestWebhookOutcomeRulesAndRedirects`; `TestRetrySchedulingRetryAfterAndBurial`; `TestRoutingCommitsAllChannelsBeforeAcknowledging` | Status rules, retry then burial, routing before acknowledgement |
| State fold | `internal/lifecycle/fold_test.go` `TestFoldStatesRulesAnomaliesAndOrphans`; `internal/lifecycle/projector_test.go` `TestProjectAssociatesCommitRegardlessOfArrivalOrder` | States, anomalies, orphans; commit matched in either order |
| Message rules | `internal/alert/rules_test.go` `TestMessagesDelayedBoundariesAndVisibility`; `TestExecutionsFailedBoundariesAndVersions`; `TestCommitUnexecutedMissingAndAttemptMatching`; `TestChainRuleBoundaries`; `TestLaneStatusRules`; `TestMessageRuleExpiredClearedAndUnknown` | Findings, clear, unknown, expiry |
| Cannot tell | `internal/alert/rules_regression_test.go` `TestMessageVisibilityUnknownConditions`; `TestDisabledRuleExpiresOpenIncidents` | Rules answer unknown; a disabled rule expires its incidents |
| Lost lease at evaluation | `internal/alert/evaluator_test.go` `TestEvaluatorLostFenceCommitsNothing` | A fenced evaluator commits nothing |
| Panic in one API request | `internal/api/readonly_test.go` `TestPanicReturnsProblemAndReleasesTransaction` | Answered with a problem response; the transaction is released |
| API reports reorganised and missing evidence | `internal/api/message_detail_test.go` `TestMessageDetailVersion16AndReorganisedRows`; `TestMessageDetailWithoutObservedSend`; `internal/api/messages_test.go` `TestMessageSummaryEveryAssessmentReason` | Detail with orphaned rows; every assessment reason |
| A role ends with an error | `cmd/sentinel/roles_test.go` `TestRoleSupervisorCountsAndBacksOffBeforeRestart`; `TestIndexerRoleRestartsFailingChainWithoutStoppingOthers`; `TestAlertsRoleRestartsOneComponentWithoutStoppingTheOther` | Restarted after a pause and counted; the other chain and the other alert component keep running |
| Process killed (built binary) | `test/integration/boot/boot_test.go` `TestKilledProcessContinuesWithoutDuplicate` | The next process takes the lease with a higher token and the message has one send and one execution |
| Two processes, one chain (built binary) | `test/integration/boot/boot_test.go` `TestTwoProcessesIngestEachChainOnce` | Each lease is held once across both; the message's events are recorded once |
| Clean stop (built binary) | `test/integration/boot/boot_test.go` `TestSIGTERMReleasesLeasesForImmediateTakeover`; `TestEventStreamClosesDuringCleanSIGTERM` | A second process holds the leases within a second; exit 0 with an event-stream client connected |
| One chain's providers fail (built binary) | `test/integration/boot/boot_test.go` `TestFailingChainDoesNotStopOtherChain` | The other chain's message is still tracked and the process stays up |
| Reorganised send (built binary) | `test/integration/boot/boot_test.go` `TestUnfinalizedSendReorganisationBecomesOrphaned` | The message becomes `orphaned` |
| Late message to alert (built binary) | `test/integration/boot/boot_test.go` `TestEvaluatorAndDeliverySendAlert` | A `messages_delayed` alert reaches a webhook; the test moves the stored readiness time back to pass the threshold |
| Schema changes under a running process (built binary) | `test/integration/boot/boot_test.go` `TestReadinessTurnsUnavailableWhenSchemaChanges` | Readiness turns unavailable |
| Halted chain inspected and rewound (built binary) | `test/integration/operator/operator_test.go` `TestFinalityViolationIsInspectedAndRewoundWhileServiceRuns` | With the service running, a replaced final block halts the chain; `chain inspect` prints the agreement and mismatch blocks; `chain resume --rewind-to` resumes the chain, the incident resolves, the replacing message is found and the message at the rewind block is unchanged |
| Resume of a chain that is not halted (built binary) | `test/integration/operator/operator_test.go` `TestResumeActiveChainIsRefusedWithoutDisturbingService` | The command is refused with exit status 1 and "nothing was changed"; the service goes on and records the next message |

### Faults injected into the built binary

`test/integration/reliability` starts the built binary against scripted chains and PostgreSQL
([32.4](spec/ARCHITECTURE.md#324-reliability-tests)). Provider faults come from the scripted RPC servers themselves
(answers held back, HTTP errors, repeated logs, range limits that change); database faults from a proxy in front of
PostgreSQL that cuts connections and refuses new ones; the process is killed, stopped and resumed with signals. Every
scenario ends with the same closing check. A model of the script folds the events the scripted chains hold as
canonical, by rules written for the test,
and the result is compared with what the service says and stores: the API's message list, every message's detail and
timeline, and the rows of `raw_logs` and of the event tables. Nothing may be missing and nothing may be there twice.
For the script in which a final block is replaced, the check is the halt, its reason, and that every stored row is
what it was before. The check has tests of its own, which hand it wrong records and expect each to be refused.

| Scenario of the specification | Tests in `test/integration/reliability` |
|---|---|
| Duplicate events | `TestScenarioDuplicateEventsProviderReturnsRepeatedLogAndRange`; `TestScenarioDuplicateEventsStoredLogWrittenAgainAfterForkReturns`; `TestScenarioDuplicateEventsRestartReReadsRange` |
| Out-of-order events | `TestScenarioOutOfOrderEventsCommitAndExecutionReadableBeforeSend`; `TestScenarioOutOfOrderEventsCommitAndExecutionWithoutStoredSend`; `TestScenarioOutOfOrderEventsChainsStartedInEitherOrder` |
| Worker crash | `TestScenarioWorkerCrashAtSeededIngestionPoints`: killed inside the write transaction, during a rollback, between two ranges, and with an answer held |
| RPC timeouts and rate limits | `TestScenarioRPCTimeoutRateLimitsAndChangingRangeLimit` |
| Chain unavailable | `TestScenarioChainUnavailableWhileOtherChainAdvancesThenRecovers` |
| Source reorganisation | `TestScenarioSourceReorganisationAtSeededDepthsAboveFinality`; `TestScenarioSourceReorganisationRemovesSendWithoutReplacement`; `TestScenarioSourceReorganisationReplacedFinalBlockHaltsWithoutChangingRows`; on the destination chain `TestScenarioDestinationReorganisationRemovesExecutionThenExecutesAgain` and `TestScenarioDestinationReorganisationRemovesCommitRoot` |
| Database interruption | `TestScenarioDatabaseInterruptionMidTransactionAndOutage` |
| Concurrent processing | `TestScenarioConcurrentProcessingForWholeScript`; `TestScenarioConcurrentProcessingStoppedBeyondExpiryWritesNothingAfterTakeover`; `TestScenarioConcurrentProcessingRevokedLeaseRefusesTheWriteInFlight` |
| Restart and recovery | `TestScenarioRestartRecoveryAfterEveryMessageStage` |
| High volume | `TestScenarioHighVolumeMixedFaults5000Events`; `TestScenarioHighVolumeMixedFaults100000Events`, which is opt-in (`SENTINEL_TEST_PLANS=1`) and has not been run yet |

Not in the suite yet: overlapping backfill and live ranges, and an operator's rewind.

Scenarios with no automated test yet: a panic that ends the process; a database failover (the tests above inject
errors, cut connections and make the database unreachable through a proxy; none stops or replaces PostgreSQL); a dead
alert endpoint exercised through the running service; what `decode retry` does to quarantined logs, at the level of
the command (the fault-injection suite runs it only for the lease it revokes); `finality_stalled` and `head_stalled`
against a live chain.
