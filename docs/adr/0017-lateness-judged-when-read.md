# 0017. Lateness is judged when it is read, by one function
Status: Accepted · Date: 2026-12-11

## Context

Detecting late messages is the point of the service, and "late" is the most dangerous word it uses
(`docs/spec/ARCHITECTURE.md` §1, §25; bare section numbers below refer to that file). CCIP promises no execution time
(`docs/research/official-docs.md` §5, "End-to-end latency guidance"), so lateness is a judgement against thresholds an
operator chose, per lane, and those thresholds change with the configuration (§25.1, §29).

Three properties make the judgement hard to store:

- It changes as time passes without any event: a message that was on time a minute ago is delayed now.
- It depends on how far the service has seen. A message whose execution lies in blocks the service has not read yet,
  or on a contract it does not follow, is not late; the service is behind (§25.1).
- It is reported in two places: the API's lists and detail pages (§28.2, §28.3), and the alert evaluator's incidents
  (§25.2, §25.3). If they disagree, the dashboard shows a message as late that never raised an alert, or the other way
  round.

## Decision

Flags are not stored. `core.AssessMessage` (`internal/core/message.go`), a pure function with rule id
`execution-delay/v1`, computes them from a message's summary, the lane's thresholds and a view of the destination
chain, whenever they are needed (§25.1):

- **The clock starts when the message is ready**, at the time the service recorded that. An estimate of that moment is
  never used: an estimate can lie before the moment itself, and then the judgement is a false alarm. When the service
  did not witness the moment, the recorded time is an upper bound, and the message is flagged late, never early.
- **The service says "late" only as far as it has seen the destination.** `core.DestinationFacts.View` turns what is
  stored about the chain into a view: until when the service has seen it (the earlier of its recorded head, once the
  live stream has reached that head, and the last read of the Router's list of OffRamps, ADR 0015), from when its
  record is complete (the coverage time, `core.CoverageTime`), and whether there is a hole it knows of.
- **Two clocks must agree.** A message is late when the destination was seen for the whole threshold on the chains'
  block times and also on the service's own clock, each measured from when the message was recorded ready. Block
  times can stand still while time passes; the service's clock can step. Each covers what the other cannot.
- **Otherwise the function returns no flag and says why.** "Not flagged" is never allowed to mean "on time" when the
  truth is "cannot tell".

The API calls it for every message it returns (§28.2). The evaluator calls it for the candidates of each lane, up to
`alert.ScanLimit`, and opens one incident per lane, not per message (§25.3). Where it cannot tell for a lane, the rule
reports `unknown` and the incident is left as it is (§25.2). Both load the destination facts with a query of their
own, before the messages, and leave the judgement to the same two functions.

Evidence stops counting after a lookback period, so that a message which is never executed does not keep an incident
open for ever. An incident that ends that way is resolved as `expired`, not `cleared`: nothing was fixed (§25.2).

## Alternatives considered

**A stored flag kept by a periodic job.** A job would recompute `delayed` and `stalled` for pending messages every
interval and write them, so lists could filter on an indexed column. The stored flag is stale between runs, in both
directions. A change to a lane's thresholds makes every stored flag of the lane wrong until the next run. The job would
rewrite every pending message on every run, because their lateness changes with time even when nothing about them
does, which on a lane in an outage is the whole backlog, every interval. And there would still be two computations,
the job's and whatever the evaluator does, unless the evaluator read the flags, in which case alerts lag the job.

**The service's own clock alone.** `now - base` is the obvious measure. But a service that lags the destination
chain, or whose providers do, would call messages late whose executions it simply has not read: an indexer problem
reported as a protocol problem. And a clock that steps forward, or a machine that was suspended, would make every
pending message late at once.

**Block times alone.** Comparing the destination's recorded head with the source block time at which the message
became ready needs no clock of the service at all. But a chain's head can stand still while time passes, on a chain
that produces blocks only when there is a transaction: the block time recorded with the readiness is then older than
the moment it describes, and the clock starts too early. The decision requires both measures, so that an error needs
a quiet source head and a step of the service's clock at once (§25.1, "What remains").

**An estimated start for messages whose readiness was not witnessed.** `sent_at` plus the chain's expected finality
gives a time for every message, including those found by a backfill. It is an estimate of a moment the service did
not see, and when finality took longer than expected it lies before the true moment. The recorded time is used
instead: it is late by however long the service took to look, which makes the judgement late, and that direction is
the safe one.

**One incident per message.** Precise, and simple to evaluate. An outage on a busy lane delays thousands of messages at
once; one incident each would be thousands of alerts for one cause, and the outbox would carry all of them (ADR 0007,
ADR 0020). A lane incident whose evidence counts the messages and names the oldest says the same thing once (§25.3).

## Consequences

Better:

- A message cannot be late on the dashboard and on time in the alerts: both call the same function on the same inputs.
- Changing a threshold takes effect on the next request and the next evaluation, with nothing to migrate.
- Lateness never fires because the service fell behind, was restarted, or lost a provider; the reason codes say when
  it could not judge.
- Nothing is written as time passes; only events write the summary.

Worse:

- A list filtered by `delayed`, `stalled` or `manual_execution_eligible` cannot use an index on the flag. It selects
  unexecuted candidates in SQL and applies the function to each, up to `api.FlagScanLimit` rows (§28.2). A page can be
  shorter than `limit` and still have a next cursor, and counts of delayed messages are lower bounds when the limit was
  reached or a lane could not be judged, and are marked as such (§28.4).
- The same holds for the evaluator: its evidence is a lower bound when `alert.ScanLimit` is reached (§25.3).
- Every request that shows flags needs the destination facts, read before the messages.
- A message that falls outside coverage gets no lateness at all, however late it is; after a late start or a filter
  change a chain is catching up, and the message rules report `unknown` until the back-fill completes (§25.1, §25.2).
- Lateness is reported later than the thresholds alone would have it: by up to `registry.StatusInterval`, and for a
  message whose readiness was not witnessed by however long the service took to look.
- On a destination chain that produces no block, nothing becomes late. That a chain has stopped is reported by other
  rules (§25.3).
- The errors that remain are listed in §25.1 and in `docs/limitations.md`, not eliminated.
