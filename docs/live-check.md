# Live check

`sentinel live-check` reads from the endpoints named in a configuration and prints what it found. It opens no
database and writes nothing, on a chain or on disk. It answers one question: do the service's discovery and its
decoders work against real networks today?

It is not the service running live. `sentinel run` follows chains continuously and stores what it reads; that has
not yet been run against a public network (see [Limits](#limits)).

## What it does

For each chain of the configuration, in this order:

1. **Identity.** Every configured provider is asked for its chain id. A provider that reports another chain id fails
   the chain. A provider that cannot be reached does not, as long as another provider of the chain matches.
2. **Head and finality.** The latest block and the final block, as the chain's finality policy defines it, with their
   numbers, hashes and times and the distance between them.
3. **Discovery.** The Router is read at the latest block: the lanes it names, and every OnRamp and OffRamp with its
   `typeAndVersion`. A ramp of a version the service does not decode is listed with `supported=false`.
4. **Short read.** The most recent final blocks (1,000 unless `--blocks` says otherwise) are read through the log
   filter the service builds for the supported ramps. Every log is decoded and counted by kind and protocol version.
   Up to three message ids per lane are printed, so that the same messages can be looked up elsewhere.

A chain fails when one of the four steps fails. A short read that could not be completed fails too, and the output
lists the block ranges that were not examined. The exit status is 0 when every chain passed and 1 otherwise.

## Running it

```bash
make live-check
```

This builds the binary and runs `bin/sentinel live-check --config config/live.example.yaml`. The command is opt-in:
it is never part of `make verify`, `make integration` or `make e2e`, and no test reaches the internet.

It sends requests only to the endpoints the configuration names. `config/live.example.yaml` names one keyless public
endpoint for Ethereum and one for BNB Smart Chain. A second, private endpoint per chain is taken from the environment
variables `ETHEREUM_RPC_URL` and `BSC_RPC_URL` when they are set.

| Option | Meaning |
|---|---|
| `--config FILE` | The configuration to check. Required. |
| `--blocks N` | The number of most recent final blocks in the short read. Default 1000. |
| `--json` | One JSON document instead of text. |

The command is bounded. It stops after five minutes, makes at most 1,024 JSON-RPC calls per chain with retries
counted, and makes at most 32 log requests per chain. Reaching a bound is reported and fails the chain.

## Reading the output

These lines are taken from the record below.

```text
live-check passed=true blocks=1000 deadline=5m0s call_limit_per_chain=1024
chain=ethereum-mainnet configured_chain_id=1 actual_chain_id=1 identity=true head=true discovery=true read=true
  latest number=26724053 hash=0x129385a3be59b7e70655f1104c105ccf7516c23eb0a363775c7bed0e854ca48c time=2026-12-27T20:28:59Z
  finalized number=26723975 hash=0x1d6648a7947ca08f1c7fbcbb87f9e0a1a54468ec86c3d83eaa6ce52d75a06137 time=2026-12-27T20:13:11Z distance=78
  router="Router 1.2.0" discovery_block=26724053 router_lanes=239
  ramp role=onramp remotes=4741433654826277614,16448340667252469081,17529533435026248318 address=0x913814782144864e523c3fdb78e3ca25d2c2aeca type="OnRamp 1.6.0" family=1.6 supported=true reason=
  ramp role=offramp remotes=4348158687435793198 address=0x0ab48c500abd8392620c3c4e4fdd5d7063c44554 type="EVM2EVMOffRamp 1.5.0" family= supported=false reason=older_version
  read from=26722976 to=26723975 ends_at_final_block=true passed=true range_reads=1 undecoded=0 no_events=false
  event kind=commit_report version=1.6 count=89 roots=3
  event kind=execution version=1.6 count=3 roots=0
  event kind=execution version=2.0 count=52 roots=0
  event kind=send version=2.0 count=37 roots=0
  lane source=2988178761202034333 destination=5009297550715157269 message_ids=0xe49e06a7bd77360260caf4f7e3b43b57ee4e8e745bd8307a1cf9d590d912b3d0
  provider=publicnode host=https://ethereum-rpc.publicnode.com actual_chain_id=1 identity=matched state=healthy calls=169 duration=33.553355377s known_limit=maxRange=10000 refusal=none last_error=
```

- The first line gives the result of the whole run and the bounds it ran under.
- `chain=` starts a chain: the chain id of the configuration, the one the providers reported, and the result of each
  of the four steps.
- `latest` and `finalized` are the two blocks of step 2; `distance` is how many blocks the final block is behind.
- `router=` gives the Router's `typeAndVersion`, the block discovery was read at, and the number of entries the Router
  names: one for each remote chain, direction and ramp.
- Each `ramp` line is one contract: its role, the selectors of the remote chains it serves, its address and
  `typeAndVersion`, the protocol family the service reads it as, and whether the service reads it at all.
- `read` gives the block range of step 4, the number of log requests it took, and how many logs did not decode.
- Each `event` line counts one kind of event of one protocol version. For commit reports, `roots` is the number of
  Merkle roots those reports carried.
- Each `lane` line names a source and a destination selector and up to three message ids seen on that lane.
- `provider=` closes the chain: the provider's name and host, the chain id it reported, its state, the number of
  calls made to it and the time they took, and any refusal or error.

## Record of 27 December 2026

Run from commit `80c4c1a` with `bin/sentinel live-check --config config/live.example.yaml`, started at 20:29:09 UTC
and finished at 20:30:02 UTC, exit status 0, Go 1.26.12 on macOS (arm64). `ETHEREUM_RPC_URL` and `BSC_RPC_URL` were
not set, so each chain had its one public endpoint. The complete output is in
[records/live-check-2026-12-27.txt](records/live-check-2026-12-27.txt); every figure in the table is computed from
that file.

| | Ethereum | BNB Smart Chain |
|---|---|---|
| Chain id, configured and reported | 1 and 1 | 56 and 56 |
| Latest block | 26,724,053 (20:28:59 UTC) | 141,856,513 (20:29:43 UTC) |
| Final block | 26,723,975 (20:13:11 UTC), 78 behind | 141,856,510 (20:29:41 UTC), 3 behind |
| Router | Router 1.2.0 | Router 1.2.0 |
| Entries the Router names (remote chain, direction, ramp) | 239 | 146 |
| Ramps found | 73 | 44 |
| Ramps the service reads | 4 (versions 1.6.0, 2.0.0), serving 170 of the entries | 4 (versions 1.6.0, 2.0.0), serving 106 of the entries |
| Ramps listed and not read | 69 (versions 1.2.0, 1.5.0), serving 69 of the entries | 40 (versions 1.2.0, 1.5.0), serving 40 of the entries |
| Remote chain and direction pairs with a ramp the service reads | 140 of 152 | 88 of 91 |
| Blocks read | 26,722,976 to 26,723,975 (1,000 blocks) in 1 log request | 141,855,511 to 141,856,510 (1,000 blocks) in 1 log request |
| Sends decoded | 37 (version 2.0) | 3 (version 1.6) |
| Commit reports decoded | 89 (version 1.6), carrying 3 roots | 17 (version 1.6), carrying 9 roots |
| Executions decoded | 3 (version 1.6); 52 (version 2.0) | 12 (version 1.6); 1 (version 2.0) |
| Logs that did not decode | 0 | 0 |
| Lanes with at least one message in the window | 16 | 3 |
| Provider | publicnode, healthy: 169 calls in 33.6 s | publicnode, healthy: 108 calls in 20.3 s |

What was observed in this run:

- Both endpoints reported the configured chain ids, and both chains passed all four steps.
- Discovery read every entry the two Routers name.
- Every log the filter returned in the two windows decoded: 0 logs were left undecoded. The decoded
  events are sends, commit reports and executions of protocol versions 1.6 and 2.0.

What this run does not show, and is inferred from the tests instead: that the service stores these events and
reconstructs the messages from them. Discovery and the decoders are the code the service uses; ingestion, the
message lifecycle and the API are tested against scripted and local chains, not against these networks.

## Limits

- Nothing is stored and nothing is followed over time. The run is one look at each chain.
- The window is short: the last 1,000 final blocks of each chain.
- Each chain had one provider, so nothing was read a second time through another provider, as the service does for
  final block ranges ([specification, section 8](spec/ARCHITECTURE.md#8-finality-reconciliation)).
- Ramps of versions 1.2 and 1.5 are listed and not read: 69 of 73 on Ethereum and 40 of 44 on BNB Smart Chain. A
  message that travels through one of them is not seen by the service. Counted by remote chain and direction, 12 of
  152 on Ethereum and 3 of 91 on BNB Smart Chain have no ramp the service reads.
- Public endpoints change their limits without notice. The record says what held on that day; run the command again
  before relying on the example configuration.
