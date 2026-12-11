# CCIP golden event fixtures

These fixtures preserve logs returned by public JSON-RPC nodes and decodes produced with Foundry `cast`. They test
event and message-wire decoders without using a decoder from this project.

## Layout and schema

Each event file is under `<family>/<event_snake_case>/<network>-<n>.json` and contains:

- `description`, `network`, `contract`, and `event`: context, chain identifiers, the emitter and its
  `typeAndVersion()`, and the canonical signature with its pinned Solidity citation.
- `log`: the node's address, topics, data, block number/hash, transaction hash/index, and log index, unchanged from
  `eth_getTransactionReceipt`.
- `block`: decimal block number and timestamp plus the block hash from `eth_getBlockByNumber`.
- `transaction`: hash, sender, recipient, decimal transaction index, and four-byte calldata selector from
  `eth_getTransactionByHash`.
- `decoded`: indexed values decoded from topics and non-indexed values decoded with `cast abi-decode`. Integers are
  decimal strings. Addresses, hashes, and other byte strings are lowercase `0x` hex. Struct field names follow the
  cited Solidity source. The original node casing remains untouched in `log` and `transaction`.
- `packedMessage` on 2.0 sends: the output of `tools/fixtures/decode-message-v1.sh`.
- `provenance`: RPC hostname, UTC fetch time, and tool versions.

`abi.json` records every event input, including tuple components and indexed status, plus each packed wire format
used here. Scenario files name member fixtures relative to this directory. Their non-empty `checks` lists describe
the links that the offline checker recomputes; event fixtures deliberately contain no stored check results.
`observations/receipt_logs.json` stores the ordered log summaries of the three 2.0 execution receipts.

## Verification

`tools/fixtures/check-offline.sh` derives each canonical event signature from the ABI input descriptors, including
tuples and arrays, and derives topic0 with `cast sig-event`. It then selects the ABI entry by fixture family, event,
and `typeAndVersion()`, decodes indexed topics and `log.data`, re-encodes the non-indexed values to reject trailing
bytes, and compares the complete result with `decoded`. It checks each chain ID, network name, and chain selector
against the table in `tools/fixtures/common.sh`, ties send source selectors to their messages, checks emitter
equality, recomputes 2.0 message IDs and packed messages, and recomputes every scenario and receipt-observation link.
It makes no network requests.

`tools/fixtures/selftest.sh` first requires an unmodified copy of the tree to pass. Each isolated corruption must
then fail with the stable check ID expected for that mutation. A nested self-check corrupts the baseline and proves
that this causes the self-test itself to fail.

`tools/fixtures/verify.sh <fixture.json>` selects its public endpoint in `tools/fixtures/common.sh`, retrieves the
receipt by transaction hash, selects the exact log index, and compares every stored log field. It also re-fetches the
block and transaction and calls `typeAndVersion()` on the emitter at the fixture block. If a public endpoint does not
retain historical state, the shared helper retries that call at `latest`. `tools/fixtures/build-fixture.sh` uses the same
endpoint selection and requires an expected emitter and expected `typeAndVersion()`; an exact log index may also be
supplied. When passed `observations/receipt_logs.json`, `verify.sh` re-fetches all three receipts and compares their
ordered log summaries. No endpoint contains a key or token.

The 2.0 packed layout is taken from
`chainlink-ccip@c2c125c27f056db2e98d21501922b6eff5750f36:chains/evm/contracts/libraries/MessageV1Codec.sol:370-397`.
The fixed fields occupy 69 bytes; byte 69 is the first length prefix. A message with all seven variable fields empty
is 79 bytes because its four one-byte and three two-byte length prefixes still remain.

| Offset | Size (bytes) | Field |
|---:|---:|---|
| 0 | 1 | version |
| 1 | 8 | source chain selector |
| 9 | 8 | destination chain selector |
| 17 | 8 | message number |
| 25 | 4 | execution gas limit |
| 29 | 4 | CCIP receive gas limit |
| 33 | 4 | finality |
| 37 | 32 | CCV and executor hash |
| 69 | 1 | on-ramp length |
| after previous | on-ramp length | on-ramp address |
| after previous | 1 | off-ramp length |
| after previous | off-ramp length | off-ramp address |
| after previous | 1 | sender length |
| after previous | sender length | sender |
| after previous | 1 | receiver length |
| after previous | receiver length | receiver |
| after previous | 2 | destination blob length |
| after previous | destination blob length | destination blob |
| after previous | 2 | token transfer length |
| after previous | token transfer length | token transfer |
| after previous | 2 | data length |
| after previous | data length | data |

The token-transfer sub-layout is cited in `abi.json`. The decoder extracts hex ranges with POSIX `cut` and converts
integers with `cast to-dec`; it does not call application code.

Fixture content comes exclusively from the public JSON-RPC hosts recorded in each file. The official API at
`api.ccip.chain.link` was used only to identify recent transaction hashes. No explorer page or CCIP Explorer endpoint
was used.

## Coverage

| Family and event | Networks | Count |
|---|---|---:|
| 2.0 `CCIPMessageSent` | Ethereum, Base, BSC | 3 |
| 2.0 `ExecutionStateChanged` | Arbitrum, Ethereum | 3 |
| 1.6 `CCIPMessageSent` | Sepolia, Base | 3 |
| 1.6 `CommitReportAccepted` | Ethereum, Sepolia, Base | 4 |
| 1.6 `ExecutionStateChanged` | Ethereum, Base | 3 |

`scenarios/v2_token_ethereum_arbitrum` is a complete token-transfer message.
`scenarios/v2_data_base_ethereum` is a complete data-only message. Both executions are SUCCESS and their packed
on-ramp and off-ramp addresses link to the event emitters. `scenarios/v1_6_commit_execution_ethereum` links an
unblessed 1.6 Merkle root covering sequence 9803 to its execution three blocks later.

One 2.0 `DestChainConfigSet` fixture is included from the Ethereum 2.0 rollout transaction.

## What the fixtures show

- In all three 2.0 sends, packed EVM on-ramp and sender addresses are left-padded to 32 bytes, while off-ramp and
  receiver addresses are raw 20 bytes. The Ethereum and BSC token-transfer fixtures additionally show padded
  32-byte source-pool and source-token addresses and raw 20-byte destination-token and token-receiver addresses;
  the Base fixture has no token transfer (`v2_0/ccip_message_sent/*.json`).
- Receipt array order is significant. The Ethereum token fixture records issuers `0x2caafd…`, `0x8384b1…`,
  `0x6608d9…`, then Router `0x80226f…`; the BSC fixture has the analogous CCV, token-pool, executor, Router order.
  The last receipt is issued by the Router in all three sends (`v2_0/ccip_message_sent/*.json`). Router addresses
  named in this file are the ones the deployment directory lists for each chain (`docs/research/official-docs.md`,
  section 3).
- Every stored 2.0 send has one verifier blob, exactly `0xe9a05a20` (`v2_0/ccip_message_sent/*.json`).
- Direct 2.0 sends use selector `0x96f4e9f9`; the intermediate-contract Base send uses `0x33bcc1c8`. The 2.0 execute
  selector is `0x3b81ab9b`; the 1.6 execute selector is `0xf58e03fc` (the corresponding send and execution fixtures).
- The Base 2.0 send went through an intermediate contract: transaction sender `0xb4e56c…` differs from event sender
  `0x6b79dc…`, and transaction recipient `0x85056a…` differs from Router `0x881e3a…`
  (`v2_0/ccip_message_sent/base-1.json`).
- The Solana-mainnet destination uses 32-byte receiver and destination-token values and extraArgs tag `0x1f3b3aba`
  (`v1_6/ccip_message_sent/base-1.json`). TON testnet uses 36-byte receiver and destination-token values and tag
  `0x181dcf10` (`v1_6/ccip_message_sent/sepolia-1.json` and `sepolia-2.json`).
- `observations/receipt_logs.json` shows that a successful 2.0 execution receipt need not contain a Router
  `MessageExecuted` log. The Arbitrum and Ethereum token execution receipts omit topic
  `0x9b877de93ea9895756e337442c657f95a34fc68e7eb988bdfa693d5be83016b6`; the Ethereum data-only receipt contains it.
- A 1.6 commit can have no price updates and one unblessed root. In `v1_6/commit_report_accepted/ethereum-2.json`,
  the root covers only sequence 9803. Because its minimum and maximum sequence numbers are equal, the offline link
  check also requires its Merkle root to equal that execution fixture's `messageHash`.

## Items not found

No synthetic substitute is provided for any missing item. A bounded empty search only establishes that the event was
not present in that range; it does not show that the event never occurs.

- No FAILURE execution, later FAILURE-to-SUCCESS retry, or non-zero-finality 2.0 send was found. The six stored
  execution samples are all SUCCESS: OffRamp `0x408428…` on Ethereum, blocks 26604240 to 26604268; OffRamp
  `0xd4ad79…` on Arbitrum, block 532159865; OffRamp `0x26d368…` on Ethereum, blocks 26602833 to 26602963; and OffRamp
  `0xf09afe…` on Base, block 68826263. The three stored sends, at Ethereum block 26602329, Base block 68837273, and
  BSC block 138650026, all have finality `0x00000000`.
- No complete 1.6 EVM-to-EVM scenario was found. The deployment directory pinned at
  `smartcontractkit/documentation@45a34b6229d645b366e2bd3dc1d7ec4b4d49d2c4` and catalogued on 2026-12-11 in
  `docs/research/official-docs.md` section 4 has 1.6 candidate-chain lanes only to Aptos, Solana, and TON. The
  fixtures instead link the Ethereum-side commit and execution for a Solana-to-Ethereum message.
- Searched Router `0x80226fc0ee2b096224eeac085bb9a8cba1146f7d` on Ethereum, blocks 18622113 to 18623113
  (2023-11-21 anchor), for `OnRampSet`, `OffRampAdded`, and `OffRampRemoved`; none found. Searched the same contract,
  blocks 25795091 to 25796091 (2026-08-20 anchor); none found.
- Searched 2.0 OffRamp `0x408428bca0e24a25ac8baac1b70f64af257717c3` on Ethereum, blocks 25225111 to
  25226111 (2026-06-01 anchor), for `SourceChainConfigSet`; none found.
- Searched 1.6 OnRamp `0x913814782144864e523c3fdb78e3ca25d2c2aeca` on Ethereum, blocks 22277110 to
  22278110 (2025-04-15 anchor), for `DestChainConfigSet`; none found. Searched 1.6 OffRamp
  `0x26d3681dfc9e4c8c79cfbf461adec8a21d5d73c5`, blocks 22277111 to 22278111 (2025-04-15 anchor), for
  `SourceChainConfigSet`; none found.
- Searched RMN implementation `0x0b047953451a207743fb62541b21199b95190602` on Ethereum, blocks 26603268 to
  26604268 (2026-12-11 anchor), for `Cursed(bytes16[])` and `Uncursed(bytes16[])`; none found.
