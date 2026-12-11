# 0015. Contracts are discovered from the Router and followed once the discovery is final
Status: Accepted · Date: 2026-12-11

## Context

The indexer reads logs of specific contracts: the OnRamps and OffRamps of each chain (`docs/spec/ARCHITECTURE.md`
§19, §21; bare section numbers below refer to that file). Which ramps those are changes over time. On mainnet one
2.0.0 OnRamp and one 2.0.0 OffRamp per chain serve every lane among the configured chains, while the Ethereum Router
still lists 1.2.0 and 1.5.0 OffRamps, and for some sources a 1.6.0 one, beside the 2.0.0 OffRamp
(`docs/research/official-docs.md` §4). A ramp that is replaced stops receiving sends, but executions of messages it
sent can still arrive on the old OffRamp.

The Router is the one contract per chain whose address is stable and which knows the current ramps:
`getOnRamp(selector)` per destination, `getOffRamps()` for all sources, several OffRamps per source allowed
(`docs/research/contract-views.md` §1). Every ramp answers `typeAndVersion()`, and its static configuration names its
own chain selector and the RMN contract it asks about curses (same note, §2, §4.4).

## Decision

An operator configures one address per chain, the Router; presets supply it for known chains (§24, §29).
`internal/registry` finds the rest by asking the contracts (§21.1):

- under the chain's lease, before the engine starts and every `registry.RefreshInterval`;
- all view calls to one pinned provider, at one block, that provider's latest, so they describe one state;
- each ramp classified by its own `typeAndVersion()`. 1.6 and 2.0 are supported. Anything else is recorded as
  unsupported with one of four reasons; a ramp of 1.5 or earlier is the expected case and is only recorded, every
  other reason opens an incident;
- a ramp whose static configuration names another chain selector than the configured one is unsupported.

**A ramp is followed only once its discovery is final.** The latest block can be replaced. A pair that the Router named
is therefore recorded unconfirmed, with the block of the read, and becomes confirmed when the Router names it at the
chain's final block, where the ramp is classified again, or when the block of the read has itself become final. A pair
found only on a block that was abandoned is deleted; nothing was read from its ramp. The log filter holds the ramps of
confirmed pairs, so a chain without one has no engine yet (§21.2).

**The Router's list of OffRamps is read again every `registry.StatusInterval`**, and the block and time of that read
are recorded. An execution on an OffRamp the service has not heard of is in no log it asks for, so how far the service
has seen a chain is bounded by when it last knew the chain's OffRamps (§25.1). A read that names a pair not on record
starts a discovery at once. The record of a read is void once a reorganisation is recorded that reaches below its
block.

The filter is every supported ramp with a confirmed pair, active or not; addresses are never removed (§21.2). A
change to the set restarts the engine and back-fills the new addresses (§7.5). `extraContracts` lets an operator add
a ramp the Router no longer names.

Lane status (enabled, cursed) is read at the latest block, and only for pairs whose remote selector is watched
(§21.3).

## Alternatives considered

**Address lists in the configuration.** Simple and explicit, but stale on the day a ramp is replaced, and the failure
is silent: sends go to the new OnRamp, the old one goes quiet, and the service reports a lane with no traffic. The
operator would also have to know the OffRamps of every source and their versions, which the Router already holds.
`extraContracts` keeps the one case that needs a hand-written address.

**A directory or API maintained by someone else.** The CCIP documentation publishes the lane data, and the CCIP API
serves lanes (`docs/research/official-docs.md` §4, §6). Neither is on-chain truth: the directory labels a 1.6 ramp
`1.6.0` where the contract reports `1.6.2-dev` (`docs/research/contract-views.md` §2), and it is updated by a process
the service cannot observe. The API's terms of use contain a clause on benchmarking and competing products that could
be read to cover an observability service, and the research recommends treating it as optional cross-checking, not a
dependency (`docs/research/official-docs.md` §6). Its availability is also outside the operator's control. The
directory still supplies the one address the presets need, the Router, and that address is checked on chain by its
`typeAndVersion()`.

**Router events from genesis.** The Router emits `OnRampSet`, `OffRampAdded` and `OffRampRemoved`
(`docs/research/contract-views.md` §1), so replaying them would give the full history of every lane. That means
reading logs from the Router's deployment onwards, and the public endpoints this project targets refuse deep history
or cap ranges at 50 to 200 blocks (`docs/research/official-docs.md` §2 claim 31, §7). The current answer of
`getOnRamp` and `getOffRamps` needs no history at all.

**Read at a final block only.** It makes discovery immune to reorganisations with no bookkeeping at all. But not
every provider serves contract state at an older block: public endpoints commonly keep the state of the last hundred
or so blocks, and a final block on Ethereum is about a quarter of an hour behind the head
(`docs/research/official-docs.md` §5, §7). With such a provider the chain could never start. The decision uses the
final block where the provider can answer there, which confirms a pair within seconds, and falls back to waiting for
the block of the read to become final, which every provider supports.

**Follow at once and undo on a reorganisation.** An earlier draft followed a ramp from the moment it was found, on
the argument that a wrong answer is cheap because the filter only grows. It is not cheap. Logs of a contract that the
Router named only on an abandoned fork would be decoded as CCIP events and folded into messages, and taking them out
again means a retraction path through the event tables, the summaries and the alerts, exercised only by an event that
cannot be produced on demand on a public network. Waiting for finality removes the path instead of testing it.

**Follow without re-reading the list.** Discovery every five minutes alone would leave a window in which an OffRamp
exists and executes messages while the service judges those messages late. The window cannot be closed by reading
faster; it is closed by recording when the list was last read and never claiming to have seen the chain past that
read (§25.1). A read of one view call per minute and chain is what that costs.

## Consequences

Better:

- A new or replaced ramp is picked up without a configuration change or a deployment.
- The version of every indexed contract is what the contract says about itself, and a ramp the service cannot read is
  visible as an incident rather than silently ignored.
- A Router at the wrong chain, or a configuration naming the wrong selector, is caught before any log is read.
- No log is ever read from a contract whose discovery was not final, so there is nothing to retract.
- The service can say until when it knew a chain's OffRamps, which is what makes "not executed" a statement it can
  stand behind.

Worse:

- A new ramp is followed late: within `StatusInterval` of the block that named it becoming final where the provider
  serves that block's state, and one finality delay after its discovery otherwise. Its earlier logs arrive with the
  back-fill (§7.5), and messages on its lanes are not judged late meanwhile (§25.1).
- A first start takes as long: seconds with a provider that serves the state of the final block, one finality delay
  with one that does not. The chain's status says why it is waiting.
- The filter never shrinks, so every replaced ramp stays in every `eth_getLogs` request for the chain.
- An OffRamp that the Router names and removes again between two reads of its list is never seen (§25.1). The
  limitation is stated, not handled. So is a read answered from abandoned blocks by a provider that still serves them
  after the service recorded the reorganisation; it lasts until the next read (§21.1).
- The history of a new ramp is read from the first block of the live stream, which can lie before the block in which
  the Router first named it. The service takes the Router's word for the contract, not for a period: logs that
  another contract emitted at the same address before, with the same signatures, would be read as CCIP events
  (§21.2).
- While the Router names an OffRamp of a kind the service does not know, the messages from that source are not judged
  late at all: they may be executed where the service cannot look.
- Lane status is read only for watched lanes; other lanes are listed without one, because reading it for every lane of
  a large chain costs more calls than public endpoints grant (§21.3).
- The Router is a single point of entry: until a discovery succeeds, the chain does not start.
