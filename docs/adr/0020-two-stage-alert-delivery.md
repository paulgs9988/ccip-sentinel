# 0020. Alerts are delivered in two outbox stages
Status: Accepted · Date: 2026-12-11

## Context

Incidents announce themselves: `IncidentStore.Open` and `Resolve` enqueue an outbox message of topic `incident` in
the transaction of the transition, so there is exactly one message per transition, whichever part of the service
caused it (`docs/spec/ARCHITECTURE.md` §9.2, §9.3; bare section numbers below refer to that file; ADR 0007).

An operator configures several channels: a log, one or more webhooks, each with its own filter on severity, kind and
data source (§26, §29, §31). One transition may go to several of them. They fail independently: a webhook receiver
can be down for hours while the log channel always works. The evaluator that opens most incidents is a leased
singleton that runs every `alert.EvaluateInterval` (§25.2); the indexer opens the others inside its own transactions.

The question is how one committed transition becomes one delivery per accepting channel, without losing any and
without letting one channel's trouble reach another.

## Decision

Two stages, both outbox consumers in the `alerts` role, neither needing a lease (§26):

1. **Routing.** A worker claims `incident` messages, reads the incident, and for every channel whose filter accepts
   it enqueues one message of topic `alert/<channel>`, keyed by the incident message's key. The enqueues of one
   incident message are one transaction. The worker acknowledges the incident message only after that transaction
   has committed, and the acknowledgement is a transaction of its own (`Outbox.Ack` takes none). A crash between the
   two routes the message again when its visibility period ends, and because enqueue is idempotent on `(topic, key)`,
   routing the same transition twice creates nothing new.
2. **Sending.** A worker per channel claims its own topic and delivers, at least once, with
   `Idempotency-Key: <topic>/<key>`. The incident is read at delivery time, so a retry sends its current state; the
   transition and its time come from the message. Retries use full-jitter backoff and honour `Retry-After`; a
   permanent HTTP status buries the message at once; `coord.OutboxMaxAttempts` buries it in any case.

Exactly once is not offered. Receivers de-duplicate on the idempotency key (§26, §18 "Left out on purpose").

## Alternatives considered

**Send from the evaluator.** The evaluator knows the transition the moment it commits it, so it could call the
webhooks right after. A crash between the commit and the call loses the alert with no record that it was owed; a crash
after the call and before noting it sends it again on the next run, and again nothing records that. The evaluator is
also a singleton on a fixed interval: a slow receiver would delay the evaluation of every rule. And the indexer opens
incidents too (`chain_halted`, `decode_failures`, §25.2), which would need a sending path of their own. ADR 0007 covers
the general case; this is that case applied to the evaluator.

**One outbox message for all channels.** The incident message itself is delivered to every channel by one worker,
and acknowledged when all have succeeded. A channel that is down then holds the message for all of them: the healthy
channels are delayed by its retries, and each retry delivers to them again because the message is not done until the
broken one succeeds. After `OutboxMaxAttempts` the message is buried for everyone. Tracking per-channel progress
inside one message would rebuild the second stage by hand.

**Promise exactly once.** A webhook is an HTTP request to a system the service does not control. A receiver that
processes the request and loses the response looks, from the sender, exactly like one that never received it; the
sender must either retry (at least once) or not (at most once). No protocol over plain HTTP closes that gap without
the receiver's cooperation, and the idempotency key is that cooperation.

## Consequences

Better:

- A broken channel delays and repeats only its own deliveries; the others proceed (§11 "An alert webhook is down").
- Every transition is routed exactly once in effect, and every channel's delivery is a row that can be inspected,
  retried or found buried.
- A channel's filter is applied once per transition, at routing; an escalation is a transition of its own and is
  routed again (§9.3).
- Delivery scales by adding workers per channel, with no lease.

Worse:

- Channels are chosen when a transition is routed. A channel added to the configuration later does not receive
  transitions routed before it existed, and one whose filter is widened does not receive earlier transitions that
  the old filter refused.
- Two claim cycles stand between a transition and its delivery, and a crashed routing worker delays every channel by
  up to `OutboxVisibility` (ADR 0007).
- Because the incident is read at delivery time, a delayed `opened` delivery can carry the state of an incident that
  has since resolved. The transition in the message is the authority; receivers must use it and its timestamp.
- Receivers see duplicates and must de-duplicate on the key; per-incident order is not guaranteed (ADR 0007).
- Each transition leaves one outbox row per accepting channel besides its own, for the retention job to delete (§9.4).
