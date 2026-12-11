# 0016. A log that does not decode is quarantined
Status: Accepted · Date: 2026-12-11

## Context

Decoding is strict on purpose: every decoded value becomes a row that other conclusions are drawn from, so a wrong
offset, a field above its width or a message id that does not match its hash fails the decode
(`docs/spec/ARCHITECTURE.md` §20.2, §20.6; bare section numbers below refer to that file). The filter names only
contracts the registry has classified and the five topics the decoder knows (§21.2), so a log that reaches the decoder
and fails is not noise from the chain. It is a fact about the service: the decoder has a defect, a later message format
arrived that it does not handle, or a contract was configured that is not what it was taken for (§20.7). The same holds
for a decoded send that names another source chain than the one it was read from (§22.1).

Before this record, the only answer to a range the sink cannot process was the one of ADR 0005 and ADR 0013: count the
failure, halt the stream after `PoisonAttempts`, retry slowly. ADR 0013 lists "a log the sink cannot decode" among the
causes of `range_failed`. For decode failures that answer is replaced by the one below; the halt remains for every
other failure of the sink.

## Decision

The projector quarantines the log and carries on with the batch (§20.7, §22.4 step 2):

- a row in `decode_failures` with the log's identity, the contract, the first topic, the reason from the fixed set of
  §20.6, and `ccip.DecoderVersion`, written in the same transaction as the rest of the batch;
- the incident `decode_failures` for the chain opened or refreshed, with the count and the first few identities;
- the metric `sentinel_ccip_decode_failures_total`, labelled by reason.

A quarantined log is decoded again when a different result can be expected: at the start of each run of the chain's
engine for rows written by a different decoder version, and on `sentinel decode retry`. A log that now decodes is
projected exactly as if it had just arrived, in a fenced transaction. The quarantine holds canonical logs only; a
reverted block takes its rows with it. The incident resolves when the chain has none left.

`ccip.DecoderVersion` changes with every change to decoding behaviour, so that a deployment that fixes the decoder
retries exactly the logs it might now accept.

## Alternatives considered

**Halt the chain.** The general rule for a range the sink cannot process (§7.3). It would stop every lane of the chain
for one odd log, and the raw log is already safely stored (`raw_logs`, ADR 0002), so nothing is gained by refusing the
rest of the range: a later decode can be done from the stored copy without reading the chain again. A halt is the
right answer when the database or an invariant of the projector fails, because then nothing written by the transaction
can be trusted (§20.7, last paragraph); here everything else in the batch is fine.

**Skip the log silently.** Cheapest, and equivalent in effect for the summary. But the evidence that the service
missed something is lost: nobody learns that the decoder has a defect, a message lacks an event with no trace of why,
and a deployment that fixes the decoder has nothing to retry.

**The outbox's dead letters.** The outbox already has a place for things that failed too often (buried messages,
ADR 0007). It is the wrong home: the outbox is for side effects that must follow a committed change, claimed and
delivered by workers. A log that does not decode is not a delivery; it has no consumer and no retry schedule, and
retrying it means running the projector, under the chain's fence, in the projector's lock order.

## Consequences

Better:

- One bad log costs the lanes of its chain nothing; the rest of every batch is projected.
- A decoder defect becomes an incident with the exact logs and reasons, and the fix is applied to them automatically on
  the next start after deployment.
- Nothing is guessed: no partial event row is written for a log that failed, and the summary reflects only what was
  decoded (§11).

Worse:

- A summary can lack an event until the retry: a message whose execution was quarantined is shown without it. It is
  not judged late for that. While a chain holds a quarantined log with the topic of an execution event, its view is
  incomplete and no message bound for it is judged late, on any lane, until a retry or a reorganisation removes the
  log (§25.1). One execution that cannot be decoded therefore silences the lateness rules for a whole destination
  chain; the open incident is what tells the reader why.
- The automatic retry depends on `ccip.DecoderVersion` being changed with every change to decoding behaviour. A change
  that forgets it leaves earlier failures in quarantine until someone runs `decode retry`.
- A quarantine caused by the configuration (a send with the wrong source selector) is not fixed by a new decoder; only
  correcting the configuration and running the retry clears it.
- The incident is per chain, not per lane; it says that something is missing, not which messages are affected.
