# Research: `chainlink-ccv` (CCIP "CCV" architecture, a.k.a. CCIP 2.0 / Go-side "v1.7")

## 1. Pinned source

| Repo | Commit | Date | Notes |
|---|---|---|---|
| chainlink-ccv | `8aa96bb6ceefbf0ef0dccb58e26daa5c86cc2b0c` (main) | 2026-12-08 | Tags fetched read-only: `v0.24.0` (= `26b309aa`), `v0.16.0`. `git diff v0.24.0 HEAD` is empty for `protocol/message_types.go`, `protocol/finality.go`, `indexer/indexer_opanapi_v1.yaml`, `aggregator/pkg/server.go`. `v0.16.0`→HEAD changes `protocol/message_types.go` only by adding `VerifierNodeResult.DedupKey()` (no codec change). `deployment/v0.2.0` not fetched; its notes are in `deployment/CHANGELOG.md`. |
| chainlink-ccip | `96d7617558db40884820cda4641d3ff4f5de5417` | 2026-12-10 | On-chain contracts (`chains/evm/contracts`) and Go bindings (`chains/evm/gobindings/generated/{v1_6_0,v2_0_0,latest}`). |
| chainlink | `9280b16a` (main); tag `v2.76.0` = `2ddbca4e` (2026-12-02) | | `go.mod` only. |
| documentation | `45a34b6229d645b366e2bd3dc1d7ec4b4d49d2c4` | 2026-12-11 | `src/content/ccip/v2/**`, `src/config/data/ccip/v1_2_0/{mainnet,testnet}/*.json`. |

Live checks (accessed 2026-12-10, public RPC `ethereum-rpc.publicnode.com`, `ethereum-sepolia-rpc.publicnode.com`, plus unauthenticated HTTPS GETs to `indexer-1.ccip.chain.link`, `indexer-1.testnet.ccip.chain.link`, `api.ccip.chain.link`). Ethereum mainnet head at check time ≈ block 26,604,065; Sepolia ≈ 12,312,942.

Naming: the Go code calls the format "CCIP v1.7" (`chainlink-ccv@8aa96bb6:protocol/message_types.go:14`, `:25`; `pricer/README.md:3`), while the contracts report `typeAndVersion` "OnRamp 2.0.0" / "OffRamp 2.0.0" / "CommitteeVerifier 2.0.0" and the official docs call it "CCIP 2.0" (`documentation@45a34b62:src/content/ccip/v2/concepts/architecture/overview.mdx:15`). They refer to the same thing; the docs also say "pre-1.7 lanes" for older lanes (`documentation@45a34b62:src/content/ccip/v2/evm/api-reference/v2.0.0/i-fee-quoter.mdx:203`).

## 2. Claims

Abbreviations: `ccv@` = `chainlink-ccv@8aa96bb6`, `ccip@` = `chainlink-ccip@96d76175`, `docs@` = `documentation@45a34b62`, `cl@` = `chainlink`.

| # | Claim | Evidence | Status | Confidence |
|---|---|---|---|---|
| 1 | chainlink-ccv contains the **off-chain** services of the CCV architecture (committee verifier, aggregator, indexer, executor, pricer, bootstrap runtime) plus deployment changesets; the on-chain contracts live in chainlink-ccip `chains/evm/contracts`. | `ccv@:README.md:46-55` (published verifier/aggregator/executor images); `ccv@:bootstrap/README.md:3-5`; `ccv@:pricer/README.md:3-4`; `ccip@:chains/evm/contracts/{onRamp,offRamp,ccvs,executor}/` | released | high |
| 2 | Contracts report version 2.0.0: `OnRamp 2.0.0`, `OffRamp 2.0.0`, `CommitteeVerifier 2.0.0`, `VersionedVerifierResolver 2.0.0`, `Executor 2.0.0`; Router stays `Router 1.2.0`. | `ccip@:chains/evm/contracts/onRamp/OnRamp.sol:149`, `offRamp/OffRamp.sol:99`, `ccvs/CommitteeVerifier.sol:42`, `ccvs/VersionedVerifierResolver.sol:39`, `executor/Executor.sol:49`, `Router.sol:48` | deployed (mainnet, see #25) | high |
| 3 | The source event is `CCIPMessageSent(uint64 indexed destChainSelector, address indexed sender, bytes32 indexed messageId, address feeToken, uint256 tokenAmountBeforeTokenPoolFees, bytes encodedMessage, Receipt[] receipts, bytes[] verifierBlobs)`; topic0 `0x371bc2ff…32cc`. | `ccip@:chains/evm/contracts/onRamp/OnRamp.sol:59-68`; `cast sig-event`; binding `ccip@:chains/evm/gobindings/generated/v2_0_0/onramp/onramp.go:1333-1335` | deployed (mainnet + Sepolia logs observed) | high |
| 4 | This topic0 differs from the 1.6 `CCIPMessageSent` topic0 `0x192442a2…6f32`, so a 1.6 indexer will not see 2.0 sends. | `ccip@:chains/evm/gobindings/generated/v1_6_0/onramp/onramp.go:1789-1791` vs #3 | deployed | high |
| 5 | The destination event is `ExecutionStateChanged(uint64 indexed sourceChainSelector, uint64 indexed messageNumber, bytes32 indexed messageId, uint8 state, bytes returnData)`; topic0 `0x8c324ce1…6df2` (1.6: `0x05665fe9…e48b`, different signature). | `ccip@:chains/evm/contracts/offRamp/OffRamp.sol:58-64`; `ccip@:…/v2_0_0/offramp/offramp.go:1128-1130`; `ccip@:…/v1_6_0/offramp/offramp.go:2440-2442` | deployed (mainnet logs observed) | high |
| 6 | `state` is `Internal.MessageExecutionState` {0 UNTOUCHED, 1 IN_PROGRESS, 2 SUCCESS, 3 FAILURE}; only SUCCESS or FAILURE is emitted (state is set then emitted at end of `execute`). | `ccip@:chains/evm/contracts/libraries/Internal.sol:160-165`; `offRamp/OffRamp.sol:255-260` | deployed | high |
| 7 | OffRamp 2.0 has **no commit/Merkle-root event**; its only events are `StaticConfigSet`, `ExecutionStateChanged`, `SourceChainConfigSet`. Verification is per-message at execution time. | `ccip@:chains/evm/contracts/offRamp/OffRamp.sol:57-65`, `:188-262` | deployed | high |
| 8 | Message ID = `keccak256(encodedMessage)` where `encodedMessage` is the MessageV1 byte encoding emitted in `CCIPMessageSent`; the OffRamp recomputes the same. | `ccip@:chains/evm/contracts/onRamp/OnRamp.sol:328-329`; `offRamp/OffRamp.sol:228`; `ccv@:protocol/message_types.go:529-536` | deployed — verified on 10/10 mainnet logs (Ethereum OnRamp `0xc3423F3F…50b7`, blocks 26,603,765–26,604,065) | high |
| 9 | MessageV1 wire format: `version(1)=1, sourceChainSelector(8), destChainSelector(8), messageNumber(8), executionGasLimit(4), ccipReceiveGasLimit(4), finality(4), ccvAndExecutorHash(32)`, then length-prefixed `onRamp(u8), offRamp(u8), sender(u8), receiver(u8), destBlob(u16), tokenTransfer(u16), data(u16)`; integers big-endian. | `ccip@:chains/evm/contracts/libraries/MessageV1Codec.sol:85-121`, `:337`; `ccv@:protocol/message_types.go:251-331` | deployed (decoded live) | high |
| 10 | Source-side EVM addresses (onRamp, sender, source pool/token) are 32-byte `abi.encode(address)`; destination-side addresses (offRamp, receiver, dest token, token receiver) are raw 20 bytes for EVM. | `ccip@:chains/evm/contracts/libraries/MessageV1Codec.sol:114-118`; `onRamp/OnRamp.sol:246-249` | deployed (observed in live encodedMessage) | high |
| 11 | Finality is a per-message `bytes4` field: `0x00000000` = wait for finality; `0x00010000` = wait for `safe`; `0x00000001..0x0000FFFF` = N block confirmations (capped by finality). Unknown flag bits fall back to full finality (Go side). | `ccv@:protocol/finality.go:3-22`, `:98-120`; `ccip@:chains/evm/contracts/libraries/FinalityCodec.sol:19-45` | deployed (field present; values 0 and 1 observed) | high |
| 12 | The per-lane counter is called `messageNumber` on-chain (Go: `SequenceNumber`); the contract comment says it is **not guaranteed unique** after a re-org when faster-than-finality is used. | `ccip@:chains/evm/contracts/libraries/MessageV1Codec.sol:128-131`; `ccv@:protocol/message_types.go:236` | deployed | high |
| 13 | `ccvAndExecutorHash = keccak256(addrLen(1) ‖ ccv_1 ‖ … ‖ ccv_n ‖ executor)`; the CCV list itself is not in the message, but receipts list issuers in CCV order, then token pool (if any), then executor, then network fee, so the list can be rebuilt from the event and checked against the hash. | `ccip@:chains/evm/contracts/libraries/MessageV1Codec.sol:186`; `ccv@:protocol/message_types.go:769-818`; `ccip@:onRamp/OnRamp.sol:128-133` (receipt order) | deployed — recomputed hash `0x57f26601…a7ae3` from live receipts (`0x2CaAfd3B…`, executor proxy `0x6608d995…`) | high |
| 14 | Source-side CCV list = sender's `extraArgs.ccvs` (or lane `defaultCCVs` if none) ∪ lane `laneMandatedCCVs` ∪ token-pool-required CCVs. Executor = sender's `extraArgs.executor` or lane `defaultExecutor`. | `ccip@:chains/evm/contracts/onRamp/OnRamp.sol:94-108`, `:231-280`, `:407-440`, `:791-842`; `libraries/ExtraArgsCodec.sol` (GenericExtraArgsV3 `ccvs`, `executor`, `requestedFinalityConfig`) | deployed | high |
| 15 | Destination-side requirement = receiver's `getCCVsAndFinalityConfig` (required CCVs, optional CCVs, optional threshold) or OffRamp `defaultCCVs` if empty, plus `laneMandatedCCVs` and pool-required CCVs; token-only transfers skip receiver CCVs. Execution reverts unless every required CCV and `optionalThreshold` optional CCVs are supplied and verify. | `ccip@:chains/evm/contracts/offRamp/OffRamp.sol:470-613`, `:623-672`, `:684-730`; `interfaces/IAny2EVMMessageReceiverV2.sol:33-44` | deployed | high |
| 16 | `OffRamp.execute(bytes encodedMessage, address[] ccvs, bytes[] verifierResults, uint32 gasLimitOverride)` (selector `0x3b81ab9b`) is permissionless; a FAILURE can be retried, and a retry that fails again reverts (no new event). | `ccip@:chains/evm/contracts/offRamp/OffRamp.sol:180-262` | deployed (live tx decoded) | high |
| 17 | Committee verification is `view` (`verifyMessage`): it emits **no event**. It checks ≥`threshold` ordered ECDSA signatures (v fixed to 27) over `keccak256(versionTag(4) ‖ messageId)` against a per-source-chain signer set. | `ccip@:chains/evm/contracts/ccvs/CommitteeVerifier.sol:85-121`; `ccvs/components/SignatureQuorumValidator.sol:62-100` | deployed | high |
| 18 | Committee `verifierResults` layout = `versionTag(4) ‖ sigLen(uint16) ‖ (r‖s)×k`. These bytes become public only as `execute()` calldata on the destination chain. | `ccip@:chains/evm/contracts/ccvs/CommitteeVerifier.sol:44-46`, `:96-120`; `ccv@:protocol/signature.go:142-144` | deployed — live mainnet execute calldata starts `0xe9a05a20 0240…` (576 B = 9 sigs) | high |
| 19 | On Ethereum mainnet, the committee implementation behind resolver `0x2CaAfd3B…` for source Ronin (selector 6916147374840168594) has 16 signers, threshold 9, and `getStorageLocations()` = `["aggregator-1.ccip.chain.link","aggregator-2.ccip.chain.link"]`. | `cast call` on `0x2CaAfd3B4Cf606220580c885Bd2B448FB93dC03b.getInboundImplementation(0xe9a05a20)` → `0x7BcE1A32…1B7F` (`CommitteeVerifier 2.0.0`), `getSignatureConfig`, `getStorageLocations`; accessed 2026-12-10 | deployed (mainnet) | high |
| 20 | The committee verifier also signs "discovery-only" results tagged `0x3c4605eb` (`keccak("CCIP1.7_MessageDiscovery_Version")[:4]`) for messages that do not use it but use the default executor, so the indexer can discover them; these are not meant for on-chain verification. | `ccv@:protocol/message_types.go:24-31`; `ccv@:verifier/pkg/commit/verifier.go:220-221`; `ccv@:indexer/pkg/common/discovery.go:28-32` | released | medium |
| 21 | Aggregator exposes gRPC services `Verifier`, `MessageDiscovery`, `MessageRules`, `CommitteeVerifier`, `HeartbeatService`; HMAC auth is required except for the `Verifier` service and `CommitteeVerifier.GetMessageStatus`, which allow anonymous callers. | `ccv@:aggregator/pkg/server.go:431-466`, `:525-529`; `ccv@:aggregator/pkg/middlewares/hmac_auth_middleware.go:48-82` | released | high |
| 22 | Indexer exposes REST `GET /v1/messages`, `GET /v1/verifierresults`, `GET /v1/verifierresults/{messageID}`, `/health`, `/ready`, with a rate-limit middleware and no auth middleware in the router. | `ccv@:indexer/indexer_opanapi_v1.yaml:287-560`; `ccv@:indexer/pkg/api/api.go:31-52` | released | high |
| 23 | Public indexers `https://indexer-1.ccip.chain.link` (mainnet) and `https://indexer-1.testnet.ccip.chain.link` answer unauthenticated GETs; the official docs data lists `indexer-1`/`indexer-2.ccip.chain.link` as primary/backup indexer for a chain. | curl 2026-12-10: `/health` 200, `/v1/messages?limit=1` 200 JSON; `docs@:src/config/data/ccip/v1_2_0/mainnet/chains.json:394-397`; `ccv@:build/devenv/env-prod-mainnet.toml:1` | deployed (mainnet + testnet) | high (reachable) / low (intended for third-party use: undocumented) |
| 24 | The official docs document a separate CCIP API endpoint `GET https://api.ccip.chain.link/v2/messages/{messageId}/execution-inputs` returning `encodedMessage`, `verifierAddresses`, `ccvData`, `verificationComplete`. It is not part of chainlink-ccv. | `docs@:src/content/ccip/v2/concepts/manual-execution.mdx:145-162`; curl 2026-12-10 returned 200 JSON | deployed | high |
| 25 | **CCIP 2.0 is live on mainnet**: Ethereum OnRamp `0xc3423F3F…50b7` returns `"OnRamp 2.0.0"`, OffRamp `0x408428bc…17c3` returns `"OffRamp 2.0.0"`, and 390 `CCIPMessageSent` (2.0 topic0) logs were emitted by that OnRamp in blocks ~26,599,065–26,604,065; 13 `ExecutionStateChanged` logs (all state 2) in 300 blocks on the OffRamp. | `cast call typeAndVersion` + `cast logs`, accessed 2026-12-10; addresses from `docs@:src/config/data/ccip/v1_2_0/mainnet/lanes.json` | deployed (mainnet) | high |
| 26 | Official docs data lists 694 mainnet lanes and 360 testnet lanes on OnRamp/OffRamp 2.0.0, versus 88 / 71 on 1.6.0 and 2 / 9 on 1.5.0. | `docs@:src/config/data/ccip/v1_2_0/{mainnet,testnet}/lanes.json` (counted) | deployed (per docs) | high (count) / medium (every lane carrying traffic) |
| 27 | Official docs data lists the "chainlink" committee verifier (role `default`, v2.0.0) on 69 mainnet EVM chains at `0x2CaAfd3B4Cf606220580c885Bd2B448FB93dC03b` (plus one Canton party), CCTP verifier `0xBfD2109d…ff12` on 21, Lombard `0xd3143368…74A8` on 12. | `docs@:src/config/data/ccip/v1_2_0/mainnet/verifiers.json`; descriptions in `verifiers-desc.json` | deployed (per docs; Ethereum entry checked on-chain, #19) | high |
| 28 | Testnet: Sepolia OnRamp `0x8dcf17f2…6777` returns `"OnRamp 2.0.0"` and emitted 18 2.0 `CCIPMessageSent` logs in the last 2,000 blocks. | `cast`, accessed 2026-12-10 | deployed (testnet) | high |
| 29 | The released Chainlink node `v2.76.0` depends on `github.com/smartcontractkit/chainlink-ccv v0.16.0` (and chainlink-protos ccv packages). | `cl@v2.76.0:go.mod:85`, `:345-349` (`git show v2.76.0:go.mod`) | released | high |
| 30 | chainlink-ccv releases are pre-1.0 and frequent: 28 root releases from v0.1.0 (2026-07-14) to v0.24.0 (2026-11-30); breaking changes bump minor. | `ccv@:CHANGELOG.md:3`, `:435`; `ccv@:README.md:39-44` | released | high |
| 31 | Repo ops docs describe three environments, `prod_mainnet`, `prod_testnet`, `staging_testnet`, and cite a hyperliquid-mainnet → ethereum-mainnet message verified by a 10-member committee. | `ccv@:docs/runbooks/unverified-message-after-15-minutes.md:43-55`, `:66-83` | deployed (per repo docs) | medium |
| 32 | Prod-testnet off-chain components were migrated from "CL mode" (inside the Chainlink node) to standalone binaries; prod-mainnet migration/external-operator path is still pending a go/no-go. | `ccv@:docs/migration/prod-testnet-migration-plan.md:1-71`, `:421-473` | deployed (testnet standalone); mainnet run mode not stated | medium |
| 33 | Verifier signatures held by aggregators, per-verifier timestamps, and indexer status (`PROCESSING`/`SUCCESS`/`TIMEOUT`) are off-chain only; nothing on-chain marks "verified" before execution. | #7, #17; `ccv@:indexer/pkg/common/status.go:7-26` | released | high |
| 34 | Licence: everything under `aggregator, indexer, protocol, common, deployment, build, verifier, executor, pricer` is BUSL-1.1 (Change Date 2030-01-01 → MIT); the rest is MIT. Go files carry no SPDX headers. | `ccv@:LICENSE` (bullets at end); `ccv@:protocol/LICENSE:9-17`; `rg SPDX --glob '*.go'` = 0 hits | released | high |
| 35 | The Solidity codecs needed to decode messages are MIT (`MessageV1Codec.sol`, `FinalityCodec.sol`, `ExtraArgsCodec.sol`, `Internal.sol`, `ICrossChainVerifierV1.sol`, `IAny2EVMMessageReceiverV2.sol`); OnRamp/OffRamp/CommitteeVerifier/Executor are BUSL-1.1. | `ccip@:chains/evm/contracts/<file>:1` | released | high |

## 3. Event reference

All topic0 values computed with `cast sig-event` and matched to the generated Go bindings in chainlink-ccip. `Receipt` = `(address issuer, uint32 destGasLimit, uint32 destBytesOverhead, uint256 feeTokenAmount, bytes extraArgs)`.

| Contract | Event | Canonical signature | topic0 | Indexed | Non-indexed ABI layout (data) | Source |
|---|---|---|---|---|---|---|
| OnRamp 2.0.0 | CCIPMessageSent | `CCIPMessageSent(uint64,address,bytes32,address,uint256,bytes,(address,uint32,uint32,uint256,bytes)[],bytes[])` | `0x371bc2ff0a006f4ef863b1d27a065d4e9f938b6d883eb154572b4aea593b32cc` | t1 `destChainSelector` uint64, t2 `sender` address, t3 `messageId` bytes32 | `address feeToken, uint256 tokenAmountBeforeTokenPoolFees, bytes encodedMessage, Receipt[] receipts, bytes[] verifierBlobs` | `ccip@:chains/evm/contracts/onRamp/OnRamp.sol:59-68` |
| OffRamp 2.0.0 | ExecutionStateChanged | `ExecutionStateChanged(uint64,uint64,bytes32,uint8,bytes)` | `0x8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2` | t1 `sourceChainSelector` uint64, t2 `messageNumber` uint64, t3 `messageId` bytes32 | `uint8 state` (2 SUCCESS, 3 FAILURE), `bytes returnData` | `ccip@:chains/evm/contracts/offRamp/OffRamp.sol:58-64` |
| Router 1.2.0 | MessageExecuted | `MessageExecuted(bytes32,uint64,address,bytes32)` | `0x9b877de93ea9895756e337442c657f95a34fc68e7eb988bdfa693d5be83016b6` | none | `bytes32 messageId, uint64 sourceChainSelector, address offRamp, bytes32 calldataHash` | `ccip@:chains/evm/contracts/Router.sol:36`, `:177`; only when OffRamp calls `routeMessage` (`OffRamp.sol:398`), i.e. not on token-only transfers (seen in 1 of 4 sampled mainnet receipts) |
| CommitteeVerifier (SignatureQuorumValidator) | SignatureConfigSet | `SignatureConfigSet(uint64,address[],uint8)` | `0x3780850db9abcff2be2b607bfbc2b86c9c131d50e456bf09dbaf923039ad4b83` | t1 `sourceChainSelector` | `address[] signers, uint8 threshold` | `ccip@:chains/evm/contracts/ccvs/components/SignatureQuorumValidator.sol:16` (config only) |
| For comparison: OnRamp 1.6 | CCIPMessageSent | (1.6 struct form) | `0x192442a2b2adb6a7948f097023cb6b57d29d3a7a5dd33e6666d33c39cc456f32` | | | `ccip@:chains/evm/gobindings/generated/v1_6_0/onramp/onramp.go:1790` |
| For comparison: OffRamp 1.6 | ExecutionStateChanged | `ExecutionStateChanged(uint64,uint64,bytes32,bytes32,uint8,bytes,uint256)` | `0x05665fe9ad095383d018353f4cbcba77e84db27dd215081bbf7cdf9ae6fbe48b` | | | `ccip@:…/v1_6_0/offramp/offramp.go:2441` |

Other 2.0 events are configuration only (OnRamp `ConfigSet`, `DestChainConfigSet`; OffRamp `StaticConfigSet`, `SourceChainConfigSet`; Executor `CCVAdded/Removed`, `DestChainAdded/Removed`; BaseVerifier `RemoteChainConfigSet`, `StorageLocationsUpdated`, `FinalityConfigSet`; VersionedVerifierResolver `Inbound/OutboundImplementationUpdated`). See `ccip@:chains/evm/contracts/onRamp/OnRamp.sol:57-58`, `offRamp/OffRamp.sol:57,65`, `executor/Executor.sol:25-30`, `ccvs/components/BaseVerifier.sol:32-37`, `ccvs/VersionedVerifierResolver.sol:23-27`. **No event is emitted when a CCV verifies a message.**

Readable state: `OffRamp.getExecutionState(bytes32 messageId) → uint8` (`OffRamp.sol:172-176`); `OffRamp.getCCVsForMessage(...) → (required[], optional[], threshold)` (`OffRamp.sol:436-438`); committee `getSignatureConfig(uint64) → (address[], uint8)` and `getStorageLocations() → string[]`.

## 4. Details

### 4.1 Message format and ID

Go encoder, same order as Solidity `_encodeMessageV1` (`ccv@:protocol/message_types.go:260-288`):

```go
	_ = buf.WriteByte(m.Version)
	// Chain selectors and sequence number (8 bytes each, big-endian)
	if err := binary.Write(&buf, binary.BigEndian, uint64(m.SourceChainSelector)); err != nil {
	...
	// Finality (4 bytes, big-endian)
	if err := binary.Write(&buf, binary.BigEndian, m.Finality); err != nil {
	...
	// CCV and executor hash (32 bytes)
	_, _ = buf.Write(m.CcvAndExecutorHash[:])
```

ID (`ccip@:chains/evm/contracts/onRamp/OnRamp.sol:326-329`):

```solidity
    // 5. encode message and calculate messageId.
    eventData.encodedMessage = MessageV1Codec._encodeMessageV1(newMessage);
    messageId = keccak256(eventData.encodedMessage);
```

Live check (Ethereum mainnet, 10 logs): for each `CCIPMessageSent`, `keccak256(encodedMessage) == topics[3]`; decoded header e.g. `ver=01 src=5009297550715157269 (Ethereum) msgnum=735 execGas=1100000 rcvGas=400000 finality=0x00000000`. The chainlink-ccv source reader does the same check and treats a mismatch as an invariant violation (`ccv@:integration/pkg/accessors/evm/evm_source_reader.go:396-398`, `:488`).

`TokenTransferV1` (at most one per message, `OnRamp.sol:263`): `version(1), amount(32), sourcePool(u8+bytes), sourceToken(u8+bytes), destToken(u8+bytes), tokenReceiver(u8+bytes), extraData(u16+bytes)` (`ccv@:protocol/message_types.go:52-97`).

### 4.2 Verification flow

1. **Send** – Router → OnRamp `forwardFromRouter`: resolves CCVs/executor/finality from `GenericExtraArgsV3` with lane defaults, merges lane-mandated and pool-required CCVs, computes `ccvAndExecutorHash`, collects fees, lock/burns tokens, computes `messageId`, calls each CCV's `forwardToVerifier` (whose return value becomes `verifierBlobs[i]`), emits `CCIPMessageSent` (`OnRamp.sol:231-363`).
2. **Verify (off-chain)** – Each committee verifier node reads `CCIPMessageSent` via `eth_getLogs` or a log poller, waits for the message's finality requirement (`ccv@:protocol/finality.go:98-120`), signs `keccak256(versionTag ‖ messageId)` (`CommitteeVerifier.sol:113-116`), and writes its result to the aggregators (`BatchWriteCommitteeVerifierNodeResult`, HMAC-authenticated). Aggregators commit once quorum is reached (`ccv@:docs/runbooks/unverified-message-after-15-minutes.md:30-35`). Other CCVs (CCTP, Lombard, …) publish through their own APIs (`docs@:src/content/ccip/v2/concepts/message-lifecycle.mdx:144-147`).
3. **Index (off-chain, optional)** – The indexer polls aggregators with `GetMessagesSince` (cursor) and fetches other CCVs' results; stores them by messageId + CCV (`message-lifecycle.mdx:152-168`).
4. **Execute** – An executor (default Chainlink executor, or anyone) picks required CCVs plus `optionalThreshold` optional CCVs (`ccv@:protocol/ccv_selection.go:3-16`) and calls `OffRamp.execute`. The OffRamp verifies each through the CCV's resolver → implementation `verifyMessage`, releases/mints tokens, calls the receiver, sets state, emits `ExecutionStateChanged` (`OffRamp.sol:188-262`, `:308-350`).

Difference from 1.6: there is no `CommitReportAccepted`/Merkle-root commit step on the destination chain and no RMN blessing of roots in the OffRamp's events. The "verified" milestone exists only off-chain (aggregator/indexer) until the execute transaction exposes the signatures in calldata.

Quorum check (`ccip@:chains/evm/contracts/ccvs/components/SignatureQuorumValidator.sol:76-95`, abbreviated):

```solidity
    // We allow more signatures than the threshold, but we will only validate up to the threshold to save gas.
    if (numberOfSignatures < threshold) revert WrongNumberOfSignatures();
    for (uint256 i; i < threshold; ++i) {
      ...
      if (!cfg.signers.contains(signer)) revert UnauthorizedSigner();
      if (uint160(signer) <= lastSigner) revert NonOrderedOrNonUniqueSignatures();
```

### 4.3 Off-chain APIs

**Aggregator (gRPC)** – services and auth (`ccv@:aggregator/pkg/server.go:433-437`):

```go
	// GetMessageStatus is the only public method of the CommitteeVerifier service.
	isAnonymousAPI := func(callMeta interceptors.CallMeta) bool {
		return callMeta.Service == verifierpb.Verifier_ServiceDesc.ServiceName ||
			callMeta.FullMethod() == committeepb.CommitteeVerifier_GetMessageStatus_FullMethodName
	}
```

Methods: `Verifier.GetVerifierResultsForMessage` (anonymous allowed), `CommitteeVerifier.{Write,BatchWrite,Read}CommitteeVerifierNodeResult` (HMAC), `CommitteeVerifier.GetMessageStatus` (anonymous allowed), `MessageDiscovery.GetMessagesSince` (HMAC), `MessageRules.ListMessageRules` (HMAC), `HeartbeatService.SendHeartbeat` (HMAC) (`server.go:87-120`). HMAC headers: `authorization`, `x-authorization-timestamp`, `x-authorization-signature-sha256` (`aggregator/pkg/middlewares/hmac_auth_middleware.go:48-56`). Proto definitions live in the external `chainlink-protos/chainlink-ccv/*` modules (not inspected). Mainnet aggregator hostnames come from on-chain `getStorageLocations()` (#19); testnet: `aggregator-1/2.testnet.ccip.chain.link` (`ccv@:docs/migration/prod-testnet-migration-plan.md:8-9`). I did not call the aggregators over gRPC.

**Indexer (REST, OpenAPI `ccv@:indexer/indexer_opanapi_v1.yaml`)** – `GET /v1/messages?sourceChainSelectors&destChainSelectors&start&end&limit(≤1000)&offset` → `{success, messages: {<id>: {message, metadata{status,ingestionTimestamp}, messageCCVAddresses}}}`; `GET /v1/verifierresults` (same filters) and `GET /v1/verifierresults/{messageID}` → `{success, messageID?, results:[{verifierResult{message_id, message, message_ccv_addresses, message_executor_address, ccv_data, timestamp, verifier_source_address, verifier_dest_address}, metadata{verifierName, attestationTimestamp, ingestionTimestamp}}]}`. `status`: 0 PROCESSING, 1 SUCCESS, 2 TIMEOUT (`ccv@:indexer/pkg/common/status.go:15-19`). Router (`ccv@:indexer/pkg/api/api.go:31-52`): rate limit (default 10 req/s when enabled), no auth. Live mainnet response contained a plume→0g message with `messageCCVAddresses:["0x2caafd3b…"]` and its committee `ccv_data`.

**Public availability**: the indexers answer anonymously, and the docs data names them in `chains.json`, but I found no docs page describing the indexer API, rate limits or terms for third parties. The documented public route is `api.ccip.chain.link` (CCIP API, separate product), used by the CCIP SDK/CLI.

## 5. Production status evidence

- **On-chain, mainnet (direct)**: Ethereum OnRamp/OffRamp 2.0.0 respond with the right `typeAndVersion`, emit 2.0-topic events at about 78 sends per 1,000 blocks, and executions succeed (#25). Committee verifier configured with 16 signers / threshold 9 for Ronin as a source (#19).
- **On-chain, testnet (direct)**: Sepolia OnRamp 2.0.0 emitting (#28).
- **Official docs**: CCIP 2.0 architecture pages (`docs@:src/content/ccip/v2/**`); lanes data with 694 mainnet 2.0 lanes (#26); verifiers data (#27); indexer URLs (#23); docs say the default committee has "16 independent node operators" (`architecture/overview.mdx:15`).
- **Repo**: runbooks reference `prod_mainnet` (#31); migration plan says prod-testnet now runs standalone binaries and prod-mainnet migration needs a go/no-go (#32); `env-prod-mainnet.toml` holds real mainnet addresses for 0g and Plume (OnRamp/OffRamp/CommitteeVerifier/Resolver/Executor 2.0.0, e.g. 0g OffRamp `0xA7D08c82…98C4` = docs lane address) (`ccv@:build/devenv/env-prod-mainnet.toml`). The `deployment/` module itself contains changesets (consumed by the private `chainlink-deployments` repo) and no production address book; addresses in it appear only in tests.
- **Releases**: root v0.1.0–v0.24.0 in ~5 months, weekly or faster in Nov 2026; public ECR images for verifier/aggregator/executor (`README.md:46-55`); `deployment/v0.2.0` 2026-11-25 with breaking changes (`deployment/CHANGELOG.md:3-10`). Chainlink node v2.76.0 pins chainlink-ccv v0.16.0 (#29).
- **Unknown**: which chainlink-ccv version or run mode the mainnet committee nodes run; whether deployed bytecode exactly matches `chainlink-ccip@96d76175` (only the ABI/event/ID behaviour was checked live).

**Conclusion: live on mainnet** (and on testnets). Confidence **high** for the on-chain contracts and event formats (checked directly on Ethereum and Sepolia), **medium** for the exact chain and lane coverage (taken from docs data, spot-checked on one chain).

## 6. Licences

- chainlink-ccv root `LICENSE`: MIT for content outside the listed directories; `aggregator, indexer, protocol, common, deployment, build, verifier, executor, pricer` are **BUSL-1.1**, Change Date 2030-01-01, Change License MIT. Per-directory `LICENSE` files (e.g. `protocol/LICENSE`) say Licensor "Chainlink Labs Inc. and its affiliates", Additional Use Grant "Any uses listed and defined in this repository". Only `aggregator/ADDITIONAL_USE_GRANT.md` and `verifier/ADDITIONAL_USE_GRANT.md` exist, granting use "solely for … developing, deploying and operating the Licensed Work in connection with CCIP". BUSL permits copying and non-production use; production use of `protocol/` (the Go codec) by a third-party observer is not clearly covered by a grant.
- `DISCLAIMER.md`: code provided "AS IS", may be unaudited; use is also subject to the Chainlink Foundation Terms of Service; the software licence governs copyright.
- Go files have **no SPDX headers**; the licence is set by directory.
- chainlink-ccip contracts: `chains/evm/contracts/LICENSE.md` = BUSL-1.1 for "Cross-Chain Interoperability Protocol v2.0", Change Date 2030-04-01, grants in `v2.0-CCIP-License-grants.md` (client-side libraries, token pools, running committee verifiers; explicitly no competing messaging service). But the per-file SPDX of the decoding pieces is **MIT**: `libraries/MessageV1Codec.sol`, `FinalityCodec.sol`, `ExtraArgsCodec.sol`, `Internal.sol`, `interfaces/ICrossChainVerifierV1.sol`, `IAny2EVMMessageReceiverV2.sol`. OnRamp/OffRamp/CommitteeVerifier/SignatureQuorumValidator/Executor/VersionedVerifierResolver are BUSL-1.1.
- Practical reading (not legal advice): an independent decoder can be written from the MIT Solidity codec plus the public ABI, without copying BUSL Go code. The event ABI (signature strings) is a fact needed for interoperability.

## 7. Open questions

1. Are `indexer-1.ccip.chain.link` and the aggregators' anonymous `Verifier` service intended for third-party use? Are there rate limits, terms or SLAs? (No docs found; the indexer code's default rate limit is 10 req/s if enabled.)
2. What are the exact proto shapes of `GetVerifierResultsForMessage` / `GetMessageStatus`? They live in `chainlink-protos/chainlink-ccv/*`, which I did not inspect.
3. Does deployed bytecode match `chainlink-ccip@96d76175`? Event ABIs and ID derivation match, but storage/logic was not compared.
4. Lane coverage: are all 694 docs-listed mainnet 2.0 lanes active, and do some chains still route sends to 1.6 OnRamps? (Router picks the OnRamp per destination; `Router.OnRampSet` events would show switches. Not checked.)
5. How are non-EVM sources/destinations (Solana, Canton: docs list Canton party IDs as verifiers and ramps) represented? The address-length rules suggest the same codec, but this was not verified.
6. Re-org behaviour with block-depth finality: `messageNumber` may be reused after a re-org (#12). The messageId would change; how should the "message" identity be handled for FTF messages that are reorged out?
7. Do the CCTP/Lombard verifiers emit their own on-chain events that would show verification progress (e.g. Circle `MessageReceived`)? Not investigated.
8. Does BUSL `protocol/` have a grant that covers an independent observer importing it? This is unclear, so treat it as no.
9. Which chainlink-ccv release runs on prod-mainnet committee nodes, and in which mode (CL node v0.16.0 vs standalone)? Not stated in the repo.

## 8. Summary

- **What it is:** chainlink-ccv holds the off-chain services (committee verifier, aggregator, indexer, executor, pricer, bootstrap) of the architecture the docs call **CCIP 2.0**. The Go code calls it "v1.7". Contracts (OnRamp/OffRamp/CommitteeVerifier 2.0.0) are in chainlink-ccip.
- **Status: live on mainnet (high confidence).** Ethereum OnRamp `0xc3423F3F…` / OffRamp `0x408428bc…` report 2.0.0 and emitted ~390 sends in 5k blocks on 2026-12-10. Docs list 694 mainnet 2.0 lanes vs 88 on 1.6. Sepolia is live too.
- **New topics, not seen by a 1.6 indexer:** `CCIPMessageSent` `0x371bc2ff…32cc` (topics: dest, sender, messageId) and `ExecutionStateChanged` `0x8c324ce1…6df2` (topics: source, messageNumber, messageId; data: state uint8, returnData).
- **Message ID = keccak256(encodedMessage)** (MessageV1 bytes in the event). Checked on 10/10 mainnet logs. The decoder can be ported from MIT `MessageV1Codec.sol`.
- **Per-message finality** is a `bytes4` in the message: 0 = finalized, 0x00010000 = safe, 1..65535 = block depth (capped at finality). It is readable from the event.
- **Verification model:** per-message, with no Merkle-root commit. Sender `extraArgs.ccvs` or lane defaults, plus lane-mandated and pool-required CCVs, on the source side. On the destination, the receiver (or defaults) sets required CCVs plus optional CCVs with a threshold. The default committee uses k-of-n ECDSA (example: Ronin→Ethereum 9 of 16). Execution is permissionless.
- **Invisible on-chain:** there is no event when a CCV verifies (`verifyMessage` is view). Signatures, per-node timing and "verified" status exist only in the aggregator/indexer until execution. After execution, signatures are visible in `execute()` calldata (`0xe9a05a20 ‖ len ‖ r,s…`).
- **Observer can support with public RPC only:** send detection plus full decode (selectors, messageNumber, sender, receiver, token transfer, gas, finality); CCV and executor list (rebuilt from receipts and checked against `ccvAndExecutorHash`); source-finality readiness, computed from the finality field and chain heads; execution SUCCESS/FAILURE and retries; post-hoc signer set and threshold via `getSignatureConfig`; config events.
- **Needs off-chain data:** the "verified/quorum reached" milestone and its timestamp, which CCVs have attested before execution, the reason for a verification stall, and non-committee CCV attestations. Sources are public indexers `indexer-1.ccip.chain.link` (unauthenticated today, undocumented for third parties) and `api.ccip.chain.link` (documented). Both are third-party dependencies.
- **Unstable or caution:** chainlink-ccv is pre-1.0 with 28 releases in 5 months. The indexer/aggregator APIs have no published stability or terms. `messageNumber` is not unique under faster-than-finality re-orgs. Non-EVM (Solana/Canton) encoding was not verified.
- **Licence:** chainlink-ccv `protocol/`, indexer and others are BUSL-1.1 until 2030, so don't import them. The Solidity codecs are MIT.
- **Open:** API terms, proto shapes, bytecode-vs-source match, the prod-mainnet node software version, and full lane coverage.
