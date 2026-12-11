# chainlink-ccip: protocol research for CCIP Sentinel

Scope: the `chainlink-ccip` repository (EVM contracts, 1.6 off-chain plugins), plus the legacy 1.5 contracts that no longer live in it, as far as an outside observer reading public EVM logs over JSON-RPC needs them.

## 1. Pinned source

| Source | Ref | Commit | Date |
|---|---|---|---|
| chainlink-ccip (main) | `main` | `96d7617558db40884820cda4641d3ff4f5de5417` | 2026-12-10 |
| chainlink-ccip tag | `contracts-ccip-v1.6.0` | `e9476e9948c5f84fd4e980484a520085bcc1b9d5` | 2025-05-20 |
| chainlink-ccip tag | `contracts-ccip-v1.6.1` | `bbab0601244ce58e2ffac0dbc178a80aab1fa4a3` | 2025-08-28 |
| chainlink-ccip tag | `contracts-ccip-v1.6.2` | `0e3e0fc5c0f70f0d50dca66b139142ddf3009294` | 2025-10-01 |
| chainlink-ccip tag | `contracts-ccip-v1.6.3` | `279b542b5c23646fd3dbbde5ca7c46ca501cb6df` | 2025-10-15 |
| chainlink-ccip tag | `contracts-ccip-v1.6.4` | `bccdd15b734ea6c0e6d1b3d36c482e64ced2d441` | 2025-11-17 |
| chainlink-ccip tag | `contracts-ccip-v2.0.0` | `c2c125c27f056db2e98d21501922b6eff5750f36` | 2026-06-17 |
| smartcontractkit/ccip (legacy 1.5, read via raw.githubusercontent.com, accessed 2026-12-10) | `contracts-ccip/v1.5.0` | `ee7c9c1dd6c7866825a1c5248b5ccb1d5696bf11` | n/a |
| chainlink-common (Merkle tree, read via raw.githubusercontent.com, accessed 2026-12-10) | pseudo-version pinned in chainlink-ccip `go.mod:12` | `c5164e0f09e2` | 2026-12-07 |
| documentation (deployment data) | local clone | `45a34b6229d645b366e2bd3dc1d7ec4b4d49d2c4` | 2026-12-11 |

Citation shorthand used below:
- `ccip@96d76175:` = chainlink-ccip main at the pinned commit. Paths are relative to the repo root.
- `ccip@v1.6.0:` / `ccip@v1.6.4:` / `ccip@v2.0.0:` = the `contracts-ccip-vX` tags above (read with `git show <tag>:<path>`).
- `ccip15@v1.5.0:` = `https://raw.githubusercontent.com/smartcontractkit/ccip/contracts-ccip/v1.5.0/contracts/src/v0.8/ccip/<path>` (accessed 2026-12-10).
- `common@c5164e0f:` = `https://raw.githubusercontent.com/smartcontractkit/chainlink-common/c5164e0f09e2/<path>` (accessed 2026-12-10).
- `docs@45a34b62:` = documentation clone, `src/config/data/ccip/...`.
- `EVM` below = `chains/evm/contracts`.

Every topic0 below was computed with `cast sig-event` from the canonical signature and cross-checked against the `Topic()` constant in the generated Go binding for the same version (`ccip@96d76175:chains/evm/gobindings/generated/<version>/<contract>/*.go`). All event rows matched the bindings.

## 2. Claims

| # | Claim | Evidence | Status | Confidence |
|---|---|---|---|---|
| 1 | The default branch of chainlink-ccip contains the **2.x** EVM contract line, not 1.6. `OnRamp` and `OffRamp` report `"OnRamp 2.0.0"` / `"OffRamp 2.0.0"`. | `ccip@96d76175:EVM/onRamp/OnRamp.sol:149`, `EVM/offRamp/OffRamp.sol:99` | released (tag `contracts-ccip-v2.0.0`, npm `@chainlink/contracts-ccip@2.0.0`) | high |
| 2 | On main, the OnRamp and OffRamp sources differ from `contracts-ccip-v2.0.0` only in formatting (no ABI change). | `git diff contracts-ccip-v2.0.0 96d76175 -- EVM/onRamp/OnRamp.sol EVM/offRamp/OffRamp.sol` (only reformatting at OffRamp.sol:345-349, OnRamp.sol:1074-1078) | released | high |
| 3 | Main also carries 2.1.0-labelled contracts: `RMN 2.1.0`, `CCTPVerifier 2.1.0`, `LombardVerifier 2.1.0`, `LombardTokenPool 2.1.0`, `RegistryModuleExternalAccessControl 2.1.0`, and `SuccinctZKVerifier 0.0.1-dev`. | `ccip@96d76175:EVM/rmn/RMN.sol:24`, `EVM/ccvs/CCTPVerifier.sol:92`, `EVM/ccvs/LombardVerifier.sol:99`, `EVM/ccvs/SuccinctZKVerifier.sol:79` | default-branch only (a beta tag `contracts-ccip-v2.1.0-beta.0` exists; npm dist-tag `beta` = `2.1.0-beta.0`) | high |
| 4 | The 1.6 line is available only on tags `contracts-ccip-v1.6.0` … `v1.6.4`. It contains `OnRamp`, `OffRamp`, `FeeQuoter`, `NonceManager`, `RMNRemote`, `RMNHome`, `CCIPHome`, `Router 1.2.0`, and multi-OCR3 commit/execute on the OffRamp. | `git ls-tree contracts-ccip-v1.6.0 chains/evm/contracts`; `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:149` (`"OffRamp 1.6.0"`), `EVM/onRamp/OnRamp.sol:109`, `EVM/NonceManager.sol:32`, `EVM/rmn/RMNRemote.sol:68`, `EVM/FeeQuoter.sol:175` | released (npm 1.6.0–1.6.4) | high |
| 5 | In tags v1.6.1–v1.6.4, `OnRamp.typeAndVersion()` returns `"OnRamp 1.6.2-dev"` and `OffRamp.typeAndVersion()` returns `"OffRamp 1.6.2-dev"`. A deployed 1.6 ramp can therefore report either `…1.6.0` or `…1.6.2-dev`. | `ccip@v1.6.4:EVM/onRamp/OnRamp.sol:145-147`, `EVM/offRamp/OffRamp.sol:212-214`. The same strings appear at v1.6.1. | released | high |
| 6 | Between v1.6.0 and v1.6.4, no OnRamp or OffRamp event declaration changes. The diffs are imports, a new public `generateMessageId(EVM2AnyRampMessage)` view, `_verifyReport` refactoring, an `InsufficientGasToCompleteTx` error, and the `amount`→`sourceDenominatedAmount` pool-arg rename. | diff of `git show` outputs for `EVM/onRamp/OnRamp.sol` and `EVM/offRamp/OffRamp.sol` between the two tags | released | high |
| 7 | Token pool events differ by patch: v1.6.0 pools emit `Locked/Burned/Released/Minted` (1.5 shape). From v1.6.1, pools emit `LockedOrBurned/ReleasedOrMinted` plus `OutboundRateLimitConsumed/InboundRateLimitConsumed`, and the per-bucket `TokensConsumed` is removed. | `ccip@v1.6.0:EVM/pools/TokenPool.sol:62-65`; `ccip@v1.6.4:EVM/pools/TokenPool.sol:58-61,80-81`; `ccip@96d76175:chains/evm/CHANGELOG.md` (1.6.1 section) | released | high |
| 8 | The 1.5 contracts (`EVM2EVMOnRamp 1.5.0`, `EVM2EVMOffRamp 1.5.0`, `CommitStore 1.5.0`, `RMN 1.5.0`) are not in chainlink-ccip. They were released from `smartcontractkit/ccip` at tag `contracts-ccip/v1.5.0` under `contracts/src/v0.8/ccip/`. chainlink-ccip keeps only their generated Go bindings. | `ccip15@v1.5.0:onRamp/EVM2EVMOnRamp.sol:152`, `offRamp/EVM2EVMOffRamp.sol` (typeAndVersion line), `CommitStore.sol:62`; `ccip@96d76175:chains/evm/gobindings/generated/v1_5_0/` | released (npm `@chainlink/contracts-ccip@1.5.0`, 2024-10-11) | high |
| 9 | The docs deployment data at `documentation@45a34b62` lists, for mainnet, 694 lane entries with a 2.0.0 OffRamp, 88 with 1.6.0, and 2 with 1.5.0. The OnRamp counts are 694 / 88 / 2. | `docs@45a34b62:v1_2_0/mainnet/lanes.json` (tallied by script) | deployed | high (for what the docs claim) |
| 10 | In the docs data, every remaining 1.6.0 mainnet lane has a non-EVM chain on one side (Solana, Aptos or TON). The only 1.5.0 mainnet lane is `mainnet`↔`cronos-zkevm-mainnet`. EVM↔EVM mainnet lanes are 2.0.0. | same file; the list of non-2.0 lanes was printed and inspected | deployed | high (for docs data); medium (that the docs are complete) |
| 11 | In `lanes.json`, entry `[A][B]` gives addresses that live on chain A. All `[mainnet][*]` entries share one 2.0.0 OnRamp (`0xc3423F3F…`) and one 2.0.0 OffRamp (`0x408428bc…`). So 1.6 and 2.0 use one OnRamp per source chain and one OffRamp per destination chain, while 1.5 uses one per lane. | `docs@45a34b62:v1_2_0/mainnet/lanes.json` (`mainnet` key) | deployed | medium (orientation is inferred from address reuse; `types.ts` does not document it) |
| 12 | 2.0 source event: `CCIPMessageSent(uint64 indexed destChainSelector, address indexed sender, bytes32 indexed messageId, address feeToken, uint256 tokenAmountBeforeTokenPoolFees, bytes encodedMessage, Receipt[] receipts, bytes[] verifierBlobs)`, topic0 `0x371bc2ff…32cc`. | `ccip@96d76175:EVM/onRamp/OnRamp.sol:59-68,134-146` | deployed | high |
| 13 | 2.0 message ID = `keccak256(encodedMessage)`, where `encodedMessage` is the MessageV1 wire encoding emitted verbatim in `CCIPMessageSent`. The destination recomputes it the same way. An observer can verify the ID from the send event alone. | `ccip@96d76175:EVM/onRamp/OnRamp.sol:328-329`; `EVM/offRamp/OffRamp.sol:228`; `EVM/libraries/MessageV1Codec.sol:337-397` | deployed | high |
| 14 | 2.0 has **no on-chain commit step**: OffRamp 2.0.0 declares only `StaticConfigSet`, `ExecutionStateChanged` and `SourceChainConfigSet`. Verifier (CCV) attestations are passed as `verifierResults` calldata to `execute`, and no event records them. | `ccip@96d76175:EVM/offRamp/OffRamp.sol:57-65,188-193` | deployed | high |
| 15 | 2.0 `ExecutionStateChanged(uint64 indexed sourceChainSelector, uint64 indexed messageNumber, bytes32 indexed messageId, uint8 state, bytes returnData)`, topic0 `0x8c324ce1…6df2`. It has no `messageHash` and no `gasUsed`. | `ccip@96d76175:EVM/offRamp/OffRamp.sol:58-64` | deployed | high |
| 16 | 2.0 execution is permissionless at any time (no time threshold). A retry from FAILURE that fails again reverts with `NoStateProgressMade`, so no event is emitted. Re-executing a SUCCESS or IN_PROGRESS message reverts with the error `SkippedAlreadyExecutedMessage(bytes32,uint64,uint64)`. In 2.0 this is an error, not an event. | `ccip@96d76175:EVM/offRamp/OffRamp.sol:182-193,235-238,248-253` | deployed | high |
| 17 | 2.0 has no in-protocol ordering. `messageNumber` is per (OnRamp, destChainSelector), starts at 1 and is not an execution-order constraint. With faster-than-finality, a re-org can change a message's `messageNumber`. | `ccip@96d76175:EVM/invariants/MESSAGE_LIFECYCLE_INVARIANTS.md` (INV-SEQ-1..4, INV-EXEC-2/3); `EVM/libraries/MessageV1Codec.sol:128-131` | deployed | high |
| 18 | 2.0 per-message finality is a `bytes4` field in the message: `0x00000000` = wait for finality; `0x00010000` = wait for the `safe` tag; `0x00000001..0x0000FFFF` = block depth N. Bits 17–31 are reserved. | `ccip@96d76175:EVM/libraries/FinalityCodec.sol:8-27,43-45` | deployed | high |
| 19 | 1.6 source event: `CCIPMessageSent(uint64 indexed destChainSelector, uint64 indexed sequenceNumber, Internal.EVM2AnyRampMessage message)`, topic0 `0x192442a2…6f32`. `messageId` is not indexed; it is inside `message.header`. | `ccip@v1.6.0:EVM/onRamp/OnRamp.sol:54-56,257` | deployed | high |
| 20 | 1.6 message ID = `Internal._hash(EVM2AnyRampMessage with header.messageId = 0, keccak256(abi.encode(keccak256("EVM2AnyMessageHashV1"), sourceChainSelector, destChainSelector, onRampAddress)))`. It is computable from the send event plus the emitting OnRamp address. | `ccip@v1.6.0:EVM/onRamp/OnRamp.sol:247-252`; `EVM/libraries/Internal.sol:104,135-158` | deployed | high |
| 21 | 1.6 Merkle leaves are **not** the message ID. Leaf = `Internal._hash(Any2EVMRampMessage, keccak256(abi.encode(keccak256("Any2EVMMessageHashV1"), sourceChainSelector, destChainSelector, keccak256(onRamp bytes from OffRamp sourceChainConfig))))`. The leaf value is emitted as `messageHash` in 1.6 `ExecutionStateChanged`. | `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:399-425,527-537`; `EVM/libraries/Internal.sol:103,112-133` | deployed | high |
| 22 | 1.6 commit event: `CommitReportAccepted(MerkleRoot[] blessedMerkleRoots, MerkleRoot[] unblessedMerkleRoots, PriceUpdates priceUpdates)`, topic0 `0xb967c9b9…3e47`, with no indexed params. Each `MerkleRoot` = `(uint64 sourceChainSelector, bytes onRampAddress, uint64 minSeqNr, uint64 maxSeqNr, bytes32 merkleRoot)`. RMN signatures are **not** in the event; they are only in `commit()` calldata. | `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:88-92,133-139,852-854`; `EVM/libraries/Internal.sol:297-303` | deployed | high |
| 23 | 1.6 commit requires `root.minSeqNr == sourceChainConfig.minSeqNr` (contiguous intervals per source chain). It then sets `minSeqNr = maxSeqNr + 1` and stores `s_roots[source][root] = block.timestamp`. A root that has already been committed reverts. | `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:883-896` | deployed | high |
| 24 | 1.6 blessed vs unblessed is a per-source-chain flag (`isRMNVerificationDisabled`). Blessed roots go through `RMNRemote.verify` (f+1 RMN signatures). Committing a root in the wrong array reverts `RootBlessingMismatch`. "Unblessed" never later becomes blessed. | `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:107-113,819-822,859-877`; `EVM/rmn/RMNRemote.sol:96-110` | deployed | high |
| 25 | 1.6 `ExecutionStateChanged(uint64 indexed sourceChainSelector, uint64 indexed sequenceNumber, bytes32 indexed messageId, bytes32 messageHash, uint8 state, bytes returnData, uint256 gasUsed)`, topic0 `0x05665fe9…e48b`. | `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:75-83,527-537` | deployed | high |
| 26 | 1.6 manual execution: anyone may call `manuallyExecute`. It is allowed if `block.timestamp - rootCommitTimestamp > permissionLessExecutionThresholdSeconds` or the message is in FAILURE. Gas overrides may only raise limits. A manual retry from FAILURE that fails reverts (no event). | `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:279-331,456-469,509-517` | deployed | high |
| 27 | `permissionLessExecutionThresholdSeconds` is in the 1.6 OffRamp `DynamicConfig` (readable via `getDynamicConfig()` and logged by `DynamicConfigSet`). In 1.5 it is in the EVM2EVMOffRamp `DynamicConfig`. Repo examples use 20 minutes; the production values are not in this repo. | `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:127-131`; `ccip15@v1.5.0:offRamp/EVM2EVMOffRamp.sol:90-96`; `ccip@96d76175:deployment/docs/consuming.md:94` | deployed (field); unknown (value) | high |
| 28 | 1.6 DON execution skips a message whose state is not UNTOUCHED: `AlreadyAttempted` if it is FAILURE, `SkippedAlreadyExecutedMessage` if it is SUCCESS or IN_PROGRESS. A curse on the source chain makes DON execution emit `SkippedReportExecution(sourceChainSelector)` and skip the whole report. | `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:378-386,443-454,470-476` | deployed | high |
| 29 | 1.6 ordered messages (`nonce != 0`) call `NonceManager.incrementInboundNonce`. On a nonce gap, the **NonceManager** emits `SkippedIncorrectNonce(uint64,uint64,bytes)`. The OffRamp skips the message, leaving it UNTOUCHED with no OffRamp event. `nonce == 0` means out-of-order. | `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:485-494`; `EVM/NonceManager.sol:16,84-101`; `EVM/onRamp/OnRamp.sol:236-238` | deployed | high |
| 30 | 1.6 `FeeQuoter.DestChainConfig.enforceOutOfOrder` forces `allowOutOfOrderExecution = true`. Messages to SVM destinations always get `allowOutOfOrderExecution = true`. | `ccip@v1.6.0:EVM/FeeQuoter.sol:115,1131-1153` | deployed | high |
| 31 | `RootRemoved(bytes32)` is declared in the 1.6 OffRamp but never emitted (v1.6.0 and v1.6.4). It is emitted only by 1.5 `CommitStore.resetUnblessedRoots`. | `grep -c 'emit RootRemoved'` = 0 in both tags; `ccip15@v1.5.0:CommitStore.sol:27,160-168` | deployed | high |
| 32 | 1.5 message ID = leaf hash = `Internal._hash(EVM2EVMMessage, keccak256(abi.encode(keccak256("EVM2EVMMessageHashV2"), sourceChainSelector, destChainSelector, onRamp)))`. The `messageId` field is excluded from the preimage, and the OffRamp asserts `leaf == messageId`. | `ccip15@v1.5.0:libraries/Internal.sol:150,158-182`; `onRamp/EVM2EVMOnRamp.sol:219-223,390`; `offRamp/EVM2EVMOffRamp.sol:301-305` | deployed | high |
| 33 | 1.5 commit: `CommitStore` emits `ReportAccepted((PriceUpdates,(uint64 min,uint64 max),bytes32 merkleRoot))`, one root per report per lane. Execution requires the root to be blessed on the legacy RMN (`isBlessed(TaggedRoot{commitStore, root})`). | `ccip15@v1.5.0:CommitStore.sol:25,48-59,152-154,175-182,221-232` | deployed | high |
| 34 | Merkle tree (1.5 and 1.6): leaves in ascending sequence order, no gaps. Internal node = `keccak256(0x00…01 ‖ min(a,b) ‖ max(a,b))` (sorted pair). Odd layers are padded with `0xFF…FF`. Leaf domain separator is 32 zero bytes. A single-leaf tree's root is the leaf. Maximum is 256 leaves. | `ccip@v1.6.0:EVM/libraries/MerkleMultiProof.sol:6-9,97-105`; `common@c5164e0f:pkg/merklemulti/merkle_multi.go:35,83-101,133-145`; `common@c5164e0f:pkg/hashutil/keccak.go:36-54`; `ccip@96d76175:commit/merkleroot/observation.go:868-915` | deployed | high |
| 35 | The 1.6 commit plugin reads `CCIPMessageSent` with `Confidence(Finalized)`. What "finalized" means (finality tag vs depth) is decided by the node's chain reader configuration, which is not in this repo. | `ccip@96d76175:pkg/chainaccessor/default_accessor.go:325-343,422-430` | default-branch only (plugin code); deployed behaviour unknown | medium |
| 36 | Commit plugin defaults: `NewMsgScanBatchSize` = `MaxMerkleTreeSize` = 256, `RemoteGasPriceBatchWriteFrequency` = 1m, `TransmissionDelayMultiplier` = 30s, async observer sync 5s / timeout 10s, `RMNSignaturesTimeout` = 0. Exec plugin: `MaxCommitReportsToFetch` = 250. `BatchGasLimit`, `InflightCacheExpiry`, `RootSnoozeTime` and `MessageVisibilityInterval` have **no defaults** (they must be set in the OCR offchain config). | `ccip@96d76175:pluginconfig/commit.go:17-28,167-200`; `pluginconfig/execute.go:11-13,76-114` | default-branch only | high |
| 37 | Router `MessageExecuted(bytes32 messageId, uint64 sourceChainSelector, address offRamp, bytes32 calldataHash)` is emitted only when the receiver's `ccipReceive` is called, and it survives only if that call succeeded. Token-only transfers and failed receivers leave no Router event. | `ccip@96d76175:EVM/Router.sol:36,160-178`; `EVM/offRamp/OffRamp.sol:373,397-401` (receiver failure reverts the inner self-call); `ccip@v1.6.0:EVM/offRamp/OffRamp.sol:635-644` | deployed (Router 1.2.0) | high |
| 38 | Curse events: RMNRemote 1.6.0 and RMN 2.x emit `Cursed(bytes16[])` / `Uncursed(bytes16[])` (same topic0 in both). Legacy RMN 1.5 emits `Cursed(uint32 indexed,bytes16,uint64)` / `CurseLifted(bytes16)`. Chain subject = `bytes16(uint128(chainSelector))`; global subject = `0x01000000000000000000000000000001`. | `ccip@v1.6.0:EVM/rmn/RMNRemote.sol:15,37-39`; `ccip@96d76175:EVM/rmn/RMN.sol:13,21-22`; `ccip15@v1.5.0:RMN.sol:271-272`; `ccip@96d76175:EVM/offRamp/OffRamp.sol:199` | deployed | high |
| 39 | RMN 2.1.0 `isBlessed(TaggedRoot)` always returns `true` (blessing removed; kept for legacy compatibility). | `ccip@96d76175:EVM/rmn/RMN.sol:124-136` | default-branch only | high |
| 40 | The function selector `getSourceChainConfig(uint64)` (`0xe9d68a8e`) is the same on OffRamp 1.6 and 2.0, but the return tuples differ: `(address,bool,uint64,bool,bytes)` vs `(address,bool,bytes[],address[],address[])`. The OnRamp selector `getDestChainConfig(uint64)` is also shared between versions, with different returns. Callers must branch on `typeAndVersion()`. | selectors computed with `cast sig` from binding ABIs `gobindings/generated/v1_6_0/offramp`, `v2_0_0/offramp`, `v2_0_0/onramp`; `ccip@v1.6.0:EVM/onRamp/OnRamp.sol:403-405` | deployed | high |
| 41 | Chain family selectors: EVM `0x2812d52c`, SVM `0x1e10bdc4`, APTOS `0xac77ffec`, SUI `0xc4e05953`, TVM `0x647e2ba9` (TVM added after v1.6.0). | `ccip@96d76175:EVM/libraries/Internal.sol:11-23`; `ccip@v1.6.4:EVM/libraries/Internal.sol` (TVM present), absent at v1.6.0 | deployed (EVM/SVM/APTOS); others released | high |
| 42 | In 2.0 MessageV1, source-side addresses (onRamp, sender, sourcePool, sourceToken) are `abi.encode`d (32 bytes) for EVM sources. Destination-side addresses (offRamp, receiver, destToken, tokenReceiver) are raw, at the destination's native length (20 for EVM). | `ccip@96d76175:EVM/libraries/MessageV1Codec.sol:114-119` | deployed | high |
| 43 | The 2.0 CommitteeVerifier verifies ECDSA signatures over `keccak256(versionTag(4 bytes) ‖ messageId)`. Proofs are published off-chain at the verifier's `getStorageLocations()` URLs, not on-chain. | `ccip@96d76175:EVM/ccvs/CommitteeVerifier.sol:85-117`; `EVM/ccvs/components/BaseVerifier.sol:103-128`; `chains/evm/CHANGELOG.md` (2.0.0: "It is up to each verifier to publish the proofs") | deployed (CommitteeVerifier 2.0.0 per `docs@45a34b62:v1_2_0/mainnet/verifiers.json`) | high |
| 44 | Contract licences: most EVM contract sources are BUSL-1.1 (610 files, test dirs excluded). 67 are MIT, including `Internal.sol`, `Client.sol`, `MessageV1Codec.sol`, `FinalityCodec.sol`, `ExtraArgsCodec.sol`, `Pool.sol` and most `interfaces/`. 7 are Apache-2.0. 2.0 contracts: BUSL Change Date 2030-04-01. 1.6: Change Date 2028-11-01. | `ccip@96d76175:EVM/LICENSE.md`; SPDX header count; `ccip@v1.6.4:EVM/LICENSE.md` | n/a | high |
| 45 | npm `@chainlink/contracts-ccip` has stable versions 1.5.0, 1.6.0–1.6.4 and 2.0.0 (`latest`). Every version checked (1.5.0, 1.6.0, 1.6.4, 2.0.0) is licensed `BUSL-1.1`. | `https://registry.npmjs.org/@chainlink%2fcontracts-ccip` (accessed 2026-12-10) | released | high |

## 3. Event reference

### 3.1 Message-path events

"idx" = indexed (topics 1..3). All other params are ABI-encoded in `data`, in the order listed. The topic0 values match the Go binding constants.

| Ver | Emitter | Event (canonical signature) | topic0 | Indexed | Notes |
|---|---|---|---|---|---|
| 2.0.0 | OnRamp | `CCIPMessageSent(uint64,address,bytes32,address,uint256,bytes,(address,uint32,uint32,uint256,bytes)[],bytes[])` | `0x371bc2ff0a006f4ef863b1d27a065d4e9f938b6d883eb154572b4aea593b32cc` | destChainSelector, sender, messageId | data = feeToken, tokenAmountBeforeTokenPoolFees, encodedMessage (MessageV1 bytes), receipts, verifierBlobs |
| 2.0.0 | OffRamp | `ExecutionStateChanged(uint64,uint64,bytes32,uint8,bytes)` | `0x8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2` | sourceChainSelector, messageNumber, messageId | data = state, returnData (≤132 bytes) |
| 1.6.x | OnRamp | `CCIPMessageSent(uint64,uint64,((bytes32,uint64,uint64,uint64,uint64),address,bytes,bytes,bytes,address,uint256,uint256,(address,bytes,bytes,uint256,bytes)[]))` | `0x192442a2b2adb6a7948f097023cb6b57d29d3a7a5dd33e6666d33c39cc456f32` | destChainSelector, sequenceNumber | data = EVM2AnyRampMessage (below) |
| 1.6.x | OffRamp | `CommitReportAccepted((uint64,bytes,uint64,uint64,bytes32)[],(uint64,bytes,uint64,uint64,bytes32)[],((address,uint224)[],(uint64,uint224)[]))` | `0xb967c9b9e1b7af9a61ca71ff00e9f5b89ec6f2e268de8dacf12f0de8e51f3e47` | none | blessed roots, unblessed roots, price updates |
| 1.6.x | OffRamp | `ExecutionStateChanged(uint64,uint64,bytes32,bytes32,uint8,bytes,uint256)` | `0x05665fe9ad095383d018353f4cbcba77e84db27dd215081bbf7cdf9ae6fbe48b` | sourceChainSelector, sequenceNumber, messageId | data = messageHash (Merkle leaf), state, returnData, gasUsed |
| 1.6.x | OffRamp | `SkippedAlreadyExecutedMessage(uint64,uint64)` | `0x3b575419319662b2a6f5e2467d84521517a3382b908eb3d557bb3fdb0c50e23c` | none | (sourceChainSelector, sequenceNumber) |
| 1.6.x | OffRamp | `AlreadyAttempted(uint64,uint64)` | `0x3ef2a99c550a751d4b0b261268f05a803dfb049ab43616a1ffb388f61fe65120` | none | DON execution only |
| 1.6.x | OffRamp | `SkippedReportExecution(uint64)` | `0xaab522ed53d887e56ed53dd37398a01aeef6a58e0fa77c2173beb9512d894933` | none | source chain cursed during DON execution |
| 1.6.x | OffRamp | `RootRemoved(bytes32)` | `0x202f1139a3e334b6056064c0e9b19fd07e44a88d8f6e5ded571b24cf8c371f12` | none | declared but never emitted (claim 31) |
| 1.6.x | OffRamp (MultiOCR3Base) | `Transmitted(uint8,bytes32,uint64)` | `0x198d6990ef96613a9026203077e422916918b03ff47f0be6bee7b02d8e139ef0` | ocrPluginType (0=Commit, 1=Execution) | emitted by `commit()` and DON `execute()`, **not** by `manuallyExecute` |
| 1.6.x | NonceManager | `SkippedIncorrectNonce(uint64,uint64,bytes)` | `0x606ff8179e5e3c059b82df931acc496b7b6053e8879042f8267f930e0595f69f` | none | (sourceChainSelector, nonce, sender) |
| 1.5.0 | EVM2EVMOnRamp | `CCIPSendRequested((uint64,address,address,uint64,uint256,bool,uint64,address,uint256,bytes,(address,uint256)[],bytes[],bytes32))` | `0xd0c3c799bf9e2639de44391e7f524d229b2b55f5b1ea94b2bf7da42f7243dddd` | none | data = EVM2EVMMessage |
| 1.5.0 | CommitStore | `ReportAccepted((((address,uint224)[],(uint64,uint224)[]),(uint64,uint64),bytes32))` | `0x291698c01aa71f912280535d88a00d2c59fb63530a3f5d0098560468acb9ebf5` | none | (priceUpdates, interval{min,max}, merkleRoot) |
| 1.5.0 | CommitStore | `RootRemoved(bytes32)` | `0x202f1139a3e334b6056064c0e9b19fd07e44a88d8f6e5ded571b24cf8c371f12` | none | owner `resetUnblessedRoots` |
| 1.5.0 | CommitStore | `Paused(address)` / `Unpaused(address)` | `0x62e78cea01bee320cd4e420270b5ea74000d11b0c9f74754ebdbfc544b05a258` / `0x5db9ee0a495bf2e6ff9c91a7834c1ba4fdd244a5e8aa4e537bd38aeae4b073aa` | none | a paused CommitStore blocks `verify` |
| 1.5.0 | CommitStore / EVM2EVMOffRamp (OCR2) | `Transmitted(bytes32,uint32)` | `0xb04e63db38c49950639fa09d29872f21f5d49d614f3a969d8adf3d4b52e41a62` | none | (configDigest, epoch) |
| 1.5.0 | EVM2EVMOffRamp | `ExecutionStateChanged(uint64,bytes32,uint8,bytes)` | `0xd4f851956a5d67c3997d1c9205045fef79bae2947fdee7e9e2641abc7391ef65` | sequenceNumber, messageId | data = state, returnData |
| 1.5.0 | EVM2EVMOffRamp | `SkippedAlreadyExecutedMessage(uint64)` | `0xe3dd0bec917c965a133ddb2c84874725ee1e2fd8d763c19efa36d6a11cd82b1f` | sequenceNumber | |
| 1.5.0 | EVM2EVMOffRamp | `AlreadyAttempted(uint64)` | `0x67d9ba0f63d427c482c2736300e6d5a34c6691dbcdea8ad35828a1f1ba47e872` | none | |
| 1.5.0 | EVM2EVMOffRamp | `SkippedIncorrectNonce(uint64,address)` | `0xd32ddb11d71e3d63411d37b09f9a8b28664f1cb1338bfd1413c173b0ebf41237` | nonce, sender | |
| 1.5.0 | EVM2EVMOffRamp | `SkippedSenderWithPreviousRampMessageInflight(uint64,address)` | `0xe44a20935573a783dd0d5991c92d7b6a0eb3173566530364db3ec10e9a990b5d` | nonce, sender | |
| all | Router 1.2.0 | `MessageExecuted(bytes32,uint64,address,bytes32)` | `0x9b877de93ea9895756e337442c657f95a34fc68e7eb988bdfa693d5be83016b6` | none | (messageId, sourceChainSelector, offRamp, keccak(ccipReceive calldata)); see claim 37 |

### 3.2 Delay / stall / configuration evidence

| Ver | Emitter | Event (canonical signature) | topic0 | Indexed | What it proves / does not prove |
|---|---|---|---|---|---|
| 1.6.0 RMNRemote, 2.x RMN | RMN | `Cursed(bytes16[])` | `0x1716e663a90a76d3b6c7e5f680673d1b051454c19c627e184c8daf28f3104f74` | none | Lists only **newly** cursed subjects (RMN 2.x skips already-cursed ones, `RMN.sol:56-71`). A curse on `bytes16(uint128(selector))` blocks sends to that chain (OnRamp) and execution from it (OffRamp). The global subject blocks everything. It does not say why. |
| 1.6.0 RMNRemote, 2.x RMN | RMN | `Uncursed(bytes16[])` | `0x0676e709c9cc74fa0519fd78f7c33be0f1b2b0bae0507c724aef7229379c6ba1` | none | Curse lifted. |
| 1.5.0 | RMN (legacy ARM) | `Cursed(uint32,bytes16,uint64)` | `0xcfdbfd8ce9a56b5f7c202c0e102184d24f47ca87121dc165063fc4c290957bde` | configVersion | Vote-weighted curse reached threshold. |
| 1.5.0 | RMN | `CurseLifted(bytes16)` | `0x65d0e78c3625f0956f58610cf0fb157eaf627683258875ef29af2f71d25ac8fd` | none | |
| 1.5.0 | RMN | `TaggedRootBlessed(uint32,(address,bytes32),uint16)` | `0x8257378aa73bf8e4ada848713526584a3dcee0fd3db3beed7397f7a7f5067cc9` | configVersion | 1.5 root (commitStore, root) blessed, so it becomes executable. Some CommitStores may be "perma-blessed" without this event (`PermaBlessedCommitStoreAdded`). |
| 1.5.0 | RMN | `VotedToCurse(uint32,address,bytes16,bytes16,uint8,uint64,bytes28,uint16)` | `0x8137bc8a8d712aaa27bfc6506d5566ac405618bd53f9831b8ca6b6fe5442ee7a` | configVersion, voter | Partial curse vote; not yet a curse. |
| all | ARMProxy 1.0.0 | `ARMSet(address)` | `0xef31f568d741a833c6a9dc85a6e1c65e06fa772740d5dc94d1da21827a4e0cab` | none | Proxy target changed; re-subscribe to the new RMN. |
| all | Router 1.2.0 | `OnRampSet(uint64,address)` | `0x1f7d0ec248b80e5c0dde0ee531c4fc8fdb6ce9a2b3d90f560c74acd6a7202f23` | destChainSelector | `address(0)` disables sends to that destination. The version is identified by calling `typeAndVersion()` on the address. |
| all | Router 1.2.0 | `OffRampAdded(uint64,address)` | `0xa4bdf64ebdf3316320601a081916a75aa144bcef6c4beeb0e9fb1982cacc6b94` | sourceChainSelector | Several OffRamps per source may coexist (migration). |
| all | Router 1.2.0 | `OffRampRemoved(uint64,address)` | `0xa823809efda3ba66c873364eec120fa0923d9fabda73bc97dd5663341e2d9bcb` | sourceChainSelector | A removed OffRamp can no longer deliver to receivers (`routeMessage` reverts `OnlyOffRamp`), so execution through it fails. |
| 1.6.x | OnRamp | `DestChainConfigSet(uint64,uint64,address,bool)` | `0xd5ad72bc37dc7a80a8b9b9df20500046fd7341adb1be2258a540466fdd7dcef5` | destChainSelector | (selector, sequenceNumber, router, allowlistEnabled). `router == 0` pauses the lane. |
| 2.0.0 | OnRamp | `DestChainConfigSet(uint64,uint64,(uint64,address,uint8,bool,uint16,uint16,uint32,address[],address[],address,bytes))` | `0x99415f1fd5d7f97dec3730fd98d0161792f21251c2e963782304b609b288cb26` | destChainSelector | (selector, messageNumber, DestChainConfigArgs). `router == 0` pauses. |
| 1.6.x | OffRamp | `SourceChainConfigSet(uint64,(address,bool,uint64,bool,bytes))` | `0xbd1ab25a0ff0a36a588597ba1af11e30f3f210de8b9e818cc9bbc457c94c8d8c` | sourceChainSelector | (router, isEnabled, minSeqNr, isRMNVerificationDisabled, onRamp). `isEnabled = false` stops commit and execute for that source. |
| 1.6.x | OffRamp | `SourceChainSelectorAdded(uint64)` | `0xf4c1390c70e5c0f491ae1ccbc06f9117cbbadf2767b247b3bc203280f24c0fb9` | none | First configuration of a source. |
| 1.6.x | OffRamp | `DynamicConfigSet((address,uint32,address))` | `0xa1c15688cb2c24508e158f6942b9276c6f3028a85e1af8cf3fff0c3ff3d5fc8d` | none | (feeQuoter, permissionLessExecutionThresholdSeconds, messageInterceptor) |
| 1.6.x | OffRamp | `StaticConfigSet((uint64,uint16,address,address,address))` | `0xb0fa1fb01508c5097c502ad056fd77018870c9be9a86d9e56b6b471862d7c5b7` | none | Constructor only. |
| 1.6.x | OffRamp | `ConfigSet(uint8,bytes32,address[],address[],uint8)` | `0xab8b1b57514019638d7b5ce9c638fe71366fe8e2be1c40a7a80f1733d0e9f547` | none | OCR3 config per plugin type (DON change). |
| 2.0.0 | OffRamp | `SourceChainConfigSet(uint64,(address,uint64,bool,bytes[],address[],address[]))` | `0x72ec11bb832a18492cf3aafef578325a1e9fc7105b5ba447ca94596fec79393e` | sourceChainSelector | (router, sourceChainSelector, isEnabled, onRamps[], defaultCCVs[], laneMandatedCCVs[]) |
| 2.0.0 | OffRamp | `StaticConfigSet((uint64,uint16,address,address,uint32))` | `0x6db4162777b6c980e778bb05a3d9e050f3792b091287ff0d4f3d51bdcd7427db` | none | |
| 2.0.0 | CommitteeVerifier | `SignatureConfigSet(uint64,address[],uint8)` | `0x3780850db9abcff2be2b607bfbc2b86c9c131d50e456bf09dbaf923039ad4b83` | sourceChainSelector | Signer set and threshold per source. An empty set means that source has been removed. |
| 2.0.0 | CommitteeVerifier / TokenPool | `FinalityConfigSet(bytes4)` | `0x307cf716eade81675bea3ccb6917b0f91baa2160056765d9a83d76f819caf06a` | none | Allowed finality modes (FTF opt-in). |
| 2.0.0 | VersionedVerifierResolver | `InboundImplementationUpdated(bytes4,address,address)` | `0x240744c957da89d5c44d43838bbc5553c6ec57314f9e62435f9158c45b4e3413` | none | A destination verifier implementation is swapped. |
| 2.0.0 | VersionedVerifierResolver | `OutboundImplementationUpdated(uint64,address,address)` | `0xc12b226506536cd62f34841a87d2333621e547ff4af0f3b13f3ac204bfb47ab1` | none | |
| 2.0.0 | Executor | `DestChainAdded(uint64,(uint16,bool))` / `DestChainRemoved(uint64)` | `0x57ecbe7fefba319b9178ff7edc65aa2cfc028720fa679055210bf987a037eaf6` / `0xf74668182f6a521d1a362a6bbc8344cac3a467bab207cdabbaf39e503edef6a1` | destChainSelector | Source-chain executor contract only; it does not execute anything on-chain itself. |
| 1.6.x, 2.0.0 | FeeQuoter | `UsdPerUnitGasUpdated(uint64,uint256,uint256)` | `0xdd84a3fa9ef9409f550d54d6affec7e9c480c878c6ab27b78912a03e1b371c6e` | destChain | (selector, value, timestamp). In 1.6 this is written by commit reports. Does not prove anything about any message. |
| 1.6.x, 2.0.0 | FeeQuoter | `UsdPerTokenUpdated(address,uint256,uint256)` | `0x52f50aa6d1a95a4595361ecf953d095f125d442e4673716dede699e049de148a` | token | |
| 1.6.1+, 2.0.0 | TokenPool | `LockedOrBurned(uint64,address,address,uint256)` | `0xf33bc26b4413b0e7f19f1ea739fdf99098c0061f1f87d954b11f5293fad9ae10` | remoteChainSelector | (selector, token, sender, amount). Emitted in the same tx as the send event, but it has no messageId. |
| 1.6.1+, 2.0.0 | TokenPool | `ReleasedOrMinted(uint64,address,address,address,uint256)` | `0xfc5e3a5bddc11d92c2dc20fae6f7d5eb989f056be35239f7de7e86150609abc0` | remoteChainSelector | (selector, token, sender, recipient, amount). Absent when execution fails. |
| 1.6.1+, 2.0.0 | TokenPool | `OutboundRateLimitConsumed(uint64,address,uint256)` | `0xff0133389f9bb82d5b9385826160eaf2328039f6fa950eeb8cf0836da8178944` | remoteChainSelector | Consumption only. A **rejected** transfer reverts (`TokenRateLimitReached` / `TokenMaxCapacityExceeded`), which on the source means no event. |
| 1.6.1+, 2.0.0 | TokenPool | `InboundRateLimitConsumed(uint64,address,uint256)` | `0x50f6fbee3ceedce6b7fd7eaef18244487867e6718aec7208187efb6b7908c14c` | remoteChainSelector | An inbound limit hit makes execution fail. The revert data appears in `ExecutionStateChanged.returnData`. |
| 2.0.0 | TokenPool | `FastFinalityOutboundRateLimitConsumed` / `FastFinalityInboundRateLimitConsumed` `(uint64,address,uint256)` | `0x28d6c52e2b0b7587b0d195539fbe6af984b28791aca4d2cc0844244e38bce29e` / `0xc6735cd4fa2bbe7b203b1682936e6ee61bc1702464bbbd12abb6630229d9a5f9` | remoteChainSelector | FTF buckets. |
| 2.0.0 | TokenPool | `RateLimitConfigured(uint64,bool,(bool,uint128,uint128),(bool,uint128,uint128))` | `0x41f7c8f7cfdad9350aa495e6c54cbbf750a07ab38a9098aed1256e30dd1682bb` | remoteChainSelector | |
| 1.5.0, 1.6.0 | TokenPool | `Locked(address,uint256)` / `Burned(address,uint256)` | `0x9f1ec8c880f76798e7b793325d625e9b60e4082a553c98f42b6cda368dd60008` / `0x696de425f79f4a40bc6d2122ca50507f0efbeabbff86a84871b7196ab8ea8df7` | sender | |
| 1.5.0, 1.6.0 | TokenPool | `Released(address,address,uint256)` / `Minted(address,address,uint256)` | `0x2d87480f50083e2b2759522a8fdda59802650a8055e609a7772cf70c07748f52` / `0x9d228d69b5fdb8d273a2336f8fb8612d039631024ea9bf09c424a9503aa078f0` | sender, recipient | |
| 1.5.0, 1.6.0 | TokenPool / ramps (RateLimiter lib) | `TokensConsumed(uint256)` | `0x1871cdf8010e63f2eb8384381a68dfa7416dc571a5517e66e88b2d2d0c0a690a` | none | Has no chain or token field. In 1.5 the ramps also emit it for the aggregate limiter. |
| all | TokenPool / RateLimiter | `ConfigChanged((bool,uint128,uint128))` | `0x9ea3374b67bf275e6bb9c8ae68f9cae023e1c528b4b27e092f0bb209d3531c19` | none | Present in 1.5/1.6 pool and ramp ABIs. |

### 3.3 Struct layouts (non-indexed data, in ABI order)

**2.0.0 `CCIPMessageSent` data**
```
feeToken                        address
tokenAmountBeforeTokenPoolFees  uint256   // 0 if no token
encodedMessage                  bytes     // MessageV1 wire format (3.4); messageId = keccak256(this)
receipts                        Receipt[] // order: CCVs..., [token pool], executor, network fee (OnRamp.sol:128-133)
  issuer            address   // CCV/executor as the user specified it, or the pool (not the token)
  destGasLimit      uint32
  destBytesOverhead uint32
  feeTokenAmount    uint256
  extraArgs         bytes
verifierBlobs                   bytes[]   // one per CCV; data for off-chain verifiers, not dest proofs
```

**1.6.x `Internal.EVM2AnyRampMessage`** (`ccip@v1.6.0:EVM/libraries/Internal.sol:216-279`)
```
header        (bytes32 messageId, uint64 sourceChainSelector, uint64 destChainSelector, uint64 sequenceNumber, uint64 nonce)
sender        address
data          bytes
receiver      bytes      // dest-family encoding (EVM dest: abi.encode(address), 32 bytes)
extraArgs     bytes      // FeeQuoter-normalised: EVM/Aptos/Sui dest = 0x181dcf10 ‖ abi.encode(GenericExtraArgsV2{uint256 gasLimit, bool allowOutOfOrderExecution}); SVM dest = user's SVMExtraArgsV1 unchanged
feeToken      address
feeTokenAmount uint256
feeValueJuels uint256
tokenAmounts  (address sourcePoolAddress, bytes destTokenAddress, bytes extraData, uint256 amount, bytes destExecData)[]
              // destExecData for EVM dest = abi.encode(uint32 destGasAmount) (FeeQuoter.sol:1191)
```

**1.6.x `Internal.Any2EVMRampMessage`** (Merkle leaf preimage; used in execution reports, not emitted)
```
header        (bytes32 messageId, uint64 sourceChainSelector, uint64 destChainSelector, uint64 sequenceNumber, uint64 nonce)
sender        bytes      // source-family encoding (EVM source: abi.encode(address))
data          bytes
receiver      address
gasLimit      uint256
tokenAmounts  (bytes sourcePoolAddress, address destTokenAddress, uint32 destGasAmount, bytes extraData, uint256 amount)[]
```

**1.6.x `CommitReportAccepted` data**
```
blessedMerkleRoots    MerkleRoot[]
unblessedMerkleRoots  MerkleRoot[]
  sourceChainSelector uint64
  onRampAddress       bytes    // EVM: abi.encode(onRamp), 32 bytes
  minSeqNr            uint64   // inclusive
  maxSeqNr            uint64   // inclusive
  merkleRoot          bytes32
priceUpdates
  tokenPriceUpdates (address sourceToken, uint224 usdPerToken)[]
  gasPriceUpdates   (uint64 destChainSelector, uint224 usdPerUnitGas)[]
```

**1.5.0 `Internal.EVM2EVMMessage`** (`ccip15@v1.5.0:libraries/Internal.sol:96-110`)
```
sourceChainSelector uint64
sender              address
receiver            address
sequenceNumber      uint64
gasLimit            uint256
strict              bool       // deprecated, always false
nonce               uint64     // 0 = out-of-order
feeToken            address
feeTokenAmount      uint256
data                bytes
tokenAmounts        (address token, uint256 amount)[]
sourceTokenData     bytes[]    // each = abi.encode(SourceTokenData{bytes sourcePoolAddress, bytes destTokenAddress, bytes extraData, uint32 destGasAmount})
messageId           bytes32
```

**1.5.0 `CommitStore.CommitReport`**: `(PriceUpdates priceUpdates, (uint64 min, uint64 max) interval, bytes32 merkleRoot)`.

**`MessageExecutionState`** (all versions): `0 UNTOUCHED, 1 IN_PROGRESS, 2 SUCCESS, 3 FAILURE` (`ccip@96d76175:EVM/libraries/Internal.sol:160-165`; identical at v1.6.0 `Internal.sol:201-206` and in 1.5). Events only ever carry 2 or 3.

### 3.4 2.0 MessageV1 wire format (`encodedMessage`)

Verbatim excerpt, `ccip@96d76175:EVM/libraries/MessageV1Codec.sol:370-397`:
```solidity
    return abi.encodePacked(
      abi.encodePacked(
        uint8(1), // version.
        message.sourceChainSelector,
        message.destChainSelector,
        message.messageNumber,
        message.executionGasLimit,
        message.ccipReceiveGasLimit,
        message.finality,
        message.ccvAndExecutorHash
      ),
      abi.encodePacked(
        uint8(message.onRampAddress.length),
        message.onRampAddress,
        uint8(message.offRampAddress.length),
```
The remaining fields follow in order: `offRampAddress`, `uint8 len + sender`, `uint8 len + receiver`, `uint16 len + destBlob`, `uint16 len + tokenTransfer`, `uint16 len + data`. Fixed header (69 bytes; the on-ramp length byte is at offset 69): `u8 version=1 | u64 src | u64 dst | u64 messageNumber | u32 executionGasLimit | u32 ccipReceiveGasLimit | bytes4 finality | bytes32 ccvAndExecutorHash`. The shortest valid message is 79 bytes (`MESSAGE_V1_BASE_SIZE`, `MessageV1Codec.sol:16-19`): the header plus the seven length prefixes. The token transfer (0 or 1 of them) is `u8 version=1 | u256 amount | u8+sourcePool | u8+sourceToken | u8+destToken | u8+tokenReceiver | u16+extraData` (`MessageV1Codec.sol:239-252`). `ccvAndExecutorHash = keccak256(0x14 ‖ ccv_1 … ccv_n ‖ executor)` using 20-byte addresses (`MessageV1Codec.sol:186-214`). The decoder rejects a version other than 1.

## 4. Details

### 4.1 Version map

| Line | Message-path contracts (typeAndVersion) | Where the source lives | Status |
|---|---|---|---|
| 1.5 | `EVM2EVMOnRamp 1.5.0` (one per lane), `CommitStore 1.5.0` (per lane), `EVM2EVMOffRamp 1.5.0` (per lane), `RMN 1.5.0` behind `ARMProxy 1.0.0`, `Router 1.2.0`, `TokenAdminRegistry 1.5.0` | `smartcontractkit/ccip@contracts-ccip/v1.5.0:contracts/src/v0.8/ccip/`; bindings only in chainlink-ccip `gobindings/generated/v1_5_0` | deployed (2 mainnet, 9 testnet lane entries in docs data) |
| 1.6 | `OnRamp 1.6.0`/`1.6.2-dev` (one per source chain), `OffRamp 1.6.0`/`1.6.2-dev` (one per dest chain; commit and exec in one contract via MultiOCR3), `FeeQuoter 1.6.0` → `1.6.3`, `NonceManager 1.6.0`, `RMNRemote 1.6.0`, `RMNHome 1.6.0` / `CCIPHome 1.6.0` (home chain), `Router 1.2.0` | chainlink-ccip tags `contracts-ccip-v1.6.0`…`v1.6.4`, `chains/evm/contracts/` | deployed (88 mainnet lane entries, all involving a non-EVM chain) |
| 1.6 variants | `OnRampOverSuperchainInterop 1.6.2-dev`, `OffRampOverSuperchainInterop 1.6.2-dev`, `OnRampWithMessageTransformer`, `OffRampWithMessageTransformer` | same tags (v1.6.1+) | released; deployment unknown |
| "1.7" | `ExecutorOnRamp 1.7.0-dev` appeared at v1.6.2. `chains/evm/contracts/docs/v1.7-overview.png` exists on main. The design shipped as 2.0. | `ccip@v1.6.2:EVM/onRamp/ExecutorOnRamp.sol:39` | released as -dev; superseded |
| 2.0 | `OnRamp 2.0.0` (one per source chain), `OffRamp 2.0.0` (one per dest chain), `CommitteeVerifier 2.0.0`, `VersionedVerifierResolver 2.0.0`, `Executor 2.0.0`, `CCTPVerifier`/`LombardVerifier 2.0.0`, `FeeQuoter 2.0.0`, `RMN 2.0.0`, `Router 1.2.0` (unchanged) | chainlink-ccip tag `contracts-ccip-v2.0.0` and main | deployed (694 mainnet lane entries; CommitteeVerifier 2.0.0 listed per chain in `verifiers.json`) |
| 2.1 | `RMN 2.1.0`, `CCTPVerifier 2.1.0`, `LombardVerifier 2.1.0`, MultiTokenPool family | main only (+ `v2.1.0-beta.0` tag) | default-branch only |

Layout: `chains/evm/contracts/{onRamp,offRamp,rmn,ccvs,executor,pools,libraries,interfaces,tokenAdminRegistry,applications}` + top-level `Router.sol`, `FeeQuoter.sol`. In the 1.6 tags, `NonceManager.sol`, `ocr/MultiOCR3Base.sol` and `capability/CCIPHome.sol` also exist; they are gone on main. Go bindings for every version are in `chains/evm/gobindings/generated/<v>/`.

### 4.2 Message ID and Merkle construction per version

**2.0**: `messageId = keccak256(encodedMessage)` on both sides. The observer gets `encodedMessage` from the event and can check that `keccak256(encodedMessage) == topics[3]`. There is no Merkle tree. To match the destination, use `ExecutionStateChanged.topics[3]` (messageId) directly.

**1.6**: two different hashes per message.
- *messageId* (source): `Internal._hash(EVM2AnyRampMessage, metaSrc)`, where `metaSrc = keccak256(abi.encode(0x130ac867e79e2789f923760a88743d292acdf7002139a588206e2260f73f7321 /*keccak("EVM2AnyMessageHashV1")*/, srcSel, dstSel, onRampAddress))`, computed with `header.messageId` zeroed.
- *leaf* (destination): `Internal._hash(Any2EVMRampMessage, metaDst)`, where `metaDst = keccak256(abi.encode(0x2425b0b9f9054c76ff151b0a175b18f37a4a4e82013a72e9f15c9caa095ed21f /*keccak("Any2EVMMessageHashV1")*/, srcSel, dstSel, keccak256(onRampBytes)))`. `onRampBytes` is the `bytes onRamp` stored in the OffRamp `SourceChainConfig` (for an EVM source, `abi.encode(address)`).

Verbatim excerpt, `ccip@v1.6.0:EVM/libraries/Internal.sol:112-133`:
```solidity
  function _hash(Any2EVMRampMessage memory original, bytes32 metadataHash) internal pure returns (bytes32) {
    return keccak256(
      abi.encode(
        MerkleMultiProof.LEAF_DOMAIN_SEPARATOR,
        metadataHash,
        keccak256(
          abi.encode(
            original.header.messageId,
            original.receiver,
            original.header.sequenceNumber,
            original.gasLimit,
            original.header.nonce
          )
        ),
        keccak256(original.sender),
        keccak256(original.data),
        keccak256(abi.encode(original.tokenAmounts))
```
The source-side variant (`Internal.sol:135-158`) hashes `abi.encode(sender, sequenceNumber, nonce, feeToken, feeTokenAmount)`, then `keccak(receiver)`, `keccak(data)`, `keccak(abi.encode(tokenAmounts))`, `keccak(extraArgs)`.

To recompute a 1.6 root for EVM→EVM, an observer must convert each `EVM2AnyRampMessage` into an `Any2EVMRampMessage`:
- `sender = abi.encode(sender)`
- `receiver = abi.decode(receiver, (address))`
- `gasLimit =` the gas limit decoded from the normalised `extraArgs`
- per token: `sourcePoolAddress = abi.encode(pool)`, `destTokenAddress = abi.decode(destTokenAddress, (address))`, `destGasAmount = abi.decode(destExecData, (uint32))`, plus `extraData` and `amount`

This mapping is inferred from the struct definitions and FeeQuoter encodings. The authoritative off-chain implementation is the EVM message hasher in the Chainlink node repo, which was not read here (see Open questions). A cheaper path is available: the leaf for an executed message is emitted as `messageHash` in `ExecutionStateChanged`.

**1.5**: `messageId == leaf`. `metadataHash = keccak256(abi.encode(0x8acd72527118c8324937b1a42e02cd246697c3b633f1742f3cae11de233722b3 /*keccak("EVM2EVMMessageHashV2")*/, srcSel, dstSel, onRamp))`. Preimage, `ccip15@v1.5.0:libraries/Internal.sol:161-181`: `keccak256(abi.encode(bytes32(0), metadataHash, keccak256(abi.encode(sender, receiver, sequenceNumber, gasLimit, strict, nonce, feeToken, feeTokenAmount)), keccak256(data), keccak256(abi.encode(tokenAmounts)), keccak256(abi.encode(sourceTokenData))))`. It is fully recomputable from `CCIPSendRequested` plus the OnRamp address.

**Tree (1.5 and 1.6)**: leaves are the per-message hashes for `[minSeqNr..maxSeqNr]` of one source chain, in ascending sequence order with no gaps (`ccip@96d76175:commit/merkleroot/observation.go:868-893`). Each layer pairs adjacent nodes. An odd layer is padded with `0xFFFF…FF`. A parent is `keccak256(0x00…01 ‖ lo ‖ hi)`, where `lo`/`hi` are the two children ordered bytewise. This repeats until one node remains. Verbatim excerpt, `common@c5164e0f:pkg/merklemulti/merkle_multi.go:133-145`:
```go
func computeNextLayer[H hashutil.Hash](hasher hashutil.Hasher[H], layer []H) ([]H, []H) {
	if len(layer) == 1 {
		return layer, layer
	}
	if len(layer)%2 != 0 {
		layer = append(layer, hasher.ZeroHash())
	}
	var nextLayer []H
	for i := 0; i < len(layer); i += 2 {
		nextLayer = append(nextLayer, hasher.HashInternal(layer[i], layer[i+1]))
	}
	return layer, nextLayer
}
```
`HashInternal` sorts the pair and prefixes `0x00..01`; `ZeroHash` = 32 × `0xFF` (`common@c5164e0f:pkg/hashutil/keccak.go:38-54`). On-chain verification uses the same sorted-pair rule (`ccip@v1.6.0:EVM/libraries/MerkleMultiProof.sol:97-105`). The off-chain tree is built in chainlink-common (MIT), not in this repo.

### 4.3 Commit and execution semantics

**1.5**
- Per lane, `CommitStore.transmit` (OCR2) posts one root and an interval `(min,max)` that must start at `getExpectedNextSequenceNumber()`. Prices may also be included (`CommitStore.sol:221-232`).
- `ReportAccepted` is emitted.
- A root is executable only once legacy RMN blesses `TaggedRoot{commitStore, root}` and the CommitStore is not paused. `verify` returns 0 otherwise (`CommitStore.sol:175-182`).
- DON execution goes through `EVM2EVMOffRamp.transmit` (OCR2, `Transmitted` event).
- Manual execution: `manuallyExecute(ExecutionReport, GasLimitOverride[])`, callable by anyone, after `permissionLessExecutionThresholdSeconds` from commit or when the message is in FAILURE (`EVM2EVMOffRamp.sol:231,336-341`).
- Nonces are per sender per lane. `SkippedIncorrectNonce` / `SkippedSenderWithPreviousRampMessageInflight` mark ordered messages that are blocked.

**1.6**
- `OffRamp.commit` (multi-OCR3, signatures required) carries `CommitReport{priceUpdates, blessedMerkleRoots[], unblessedMerkleRoots[], rmnSignatures[]}`.
- One report can hold roots for many source chains. Each root's interval must start exactly at that source's `minSeqNr` (`OffRamp.sol:883-885`). The commit timestamp is stored per `(source, root)` and is readable via `getMerkleRoot(source, root)`.
- Price-only reports are allowed. A stale price-only report reverts.
- DON execution: `execute(bytes32[2], bytes)` emits `Transmitted(1, …)`.
- Manual execution: `manuallyExecute(ExecutionReport[], GasLimitOverride[][])` (selector `0x5e7bb008`). There is no event marking a manual run. An indexer can detect it from the transaction selector, or from the absence of `Transmitted` in the transaction.
- State transitions:
  - DON: UNTOUCHED→SUCCESS or FAILURE only.
  - Manual: UNTOUCHED→SUCCESS or FAILURE (after the threshold), or FAILURE→SUCCESS. Gas overrides cannot be below the original (`OffRamp.sol:300-326`).
- A failed message is retried only by manual execution. The DON emits `AlreadyAttempted` and skips it.
- Ordered messages: an UNTOUCHED message whose nonce is not next is skipped. The NonceManager emits `SkippedIncorrectNonce`. The message stays UNTOUCHED and is picked up again in later rounds.
- `OffRamp.execute` also reverts if the chain is forked (`_whenChainNotForked`, MultiOCR3).

**2.0**
- The source emits `CCIPMessageSent`. Each verifier's `forwardToVerifier` runs synchronously during send. Verifiers attest off-chain: the CommitteeVerifier signs `keccak256(versionTag ‖ messageId)` (`CommitteeVerifier.sol:113-115`).
- Any party calls `OffRamp.execute(encodedMessage, ccvs[], verifierResults[], gasLimitOverride)` (selector `0x3b81ab9b`). `gasLimitOverride` is 0 or ≥ `ccipReceiveGasLimit`.
- The OffRamp checks curse, source enabled, onRamp in the allowed set, offRamp == self, and destChainSelector (`OffRamp.sol:197-224`). It then verifies the CCV quorum and runs releaseOrMint and `ccipReceive`.
- Outcomes:

  | Prior state | Result | Event |
  |---|---|---|
  | UNTOUCHED | success / failure | `ExecutionStateChanged` (SUCCESS / FAILURE) |
  | FAILURE | success | `ExecutionStateChanged(SUCCESS)` |
  | FAILURE | failure again | revert `NoStateProgressMade`, no event |
  | SUCCESS or IN_PROGRESS | any attempt | revert `SkippedAlreadyExecutedMessage` |

- Anyone can force a FAILURE with bad proofs (documented, `OffRamp.sol:166-171,182-187`). So FAILURE is not proof that the message is bad.
- Users can opt out of paid automatic execution with `NO_EXECUTION_TAG` (`0xeba517d2`) as the executor (`Client.sol:28-31`).

**Out-of-order / nonces**
- 1.5 and 1.6: controlled by `allowOutOfOrderExecution` in extraArgs (`GenericExtraArgsV2`, tag `0x181dcf10`). The 1.6 FeeQuoter can force it via `enforceOutOfOrder`.
- 2.0: legacy extraArgs are still accepted (`resolveLegacyArgs`), but ordering is not part of the protocol.

### 4.4 Useful view functions (exact signatures)

| Contract / version | Function | Returns |
|---|---|---|
| Router 1.2.0 | `getOnRamp(uint64 destChainSelector)` | `address` |
| Router 1.2.0 | `getOffRamps()` | `(uint64 sourceChainSelector, address offRamp)[]` |
| Router 1.2.0 | `isOffRamp(uint64,address)`, `isChainSupported(uint64)`, `getArmProxy()`, `typeAndVersion()` | bool / address / string |
| any ramp | `typeAndVersion()` | string; **call first** to choose the ABI (claim 40) |
| OnRamp 2.0.0 | `getExpectedNextMessageNumber(uint64)` | `uint64` |
| OnRamp 2.0.0 | `getDestChainConfig(uint64)` | `(address router,uint64 messageNumber,uint8 addressBytesLength,bool tokenReceiverAllowed,uint16 messageNetworkFeeUSDCents,uint16 tokenNetworkFeeUSDCents,uint32 baseExecutionGasCost,address defaultExecutor,address[] laneMandatedCCVs,address[] defaultCCVs,bytes offRamp)` |
| OnRamp 2.0.0 | `getStaticConfig()` | `(uint64 chainSelector,address rmnRemote,uint32 maxUSDCentsPerMessage,address tokenAdminRegistry)` |
| OnRamp 2.0.0 | `getDynamicConfig()` | `(address feeQuoter,bool reentrancyGuardEntered,address feeAggregator)` |
| OnRamp 2.0.0 | `getAllDestChainConfigs()` | `(uint64[], DestChainConfig[])` |
| OffRamp 2.0.0 | `getExecutionState(bytes32 messageId)` | `uint8` |
| OffRamp 2.0.0 | `getSourceChainConfig(uint64)` | `(address router,bool isEnabled,bytes[] onRamps,address[] defaultCCVs,address[] laneMandatedCCVs)` |
| OffRamp 2.0.0 | `getAllSourceChainConfigs()`, `getStaticConfig()` | — / `(uint64,uint16,address rmnRemote,address,uint32)` |
| OffRamp 2.0.0 | `getCCVsForMessage(bytes encodedMessage)` | `(address[] required,address[] optional,uint8 threshold)` |
| CommitteeVerifier 2.0.0 | `getStorageLocations()` | `string[]` (where attestations are published) |
| OnRamp 1.6.x | `getExpectedNextSequenceNumber(uint64)` | `uint64` |
| OnRamp 1.6.x | `getDestChainConfig(uint64)` | `(uint64 sequenceNumber,bool allowlistEnabled,address router)` |
| OnRamp 1.6.x | `getStaticConfig()` | `(uint64 chainSelector,address rmnRemote,address nonceManager,address tokenAdminRegistry)` |
| OnRamp 1.6.x | `getDynamicConfig()` | `(address feeQuoter,bool,address messageInterceptor,address feeAggregator,address allowlistAdmin)` |
| OnRamp 1.6.1+ | `generateMessageId(EVM2AnyRampMessage)` | `bytes32` (v1.6.1+ only; not in v1.6.0) |
| OffRamp 1.6.x | `getExecutionState(uint64 sourceChainSelector,uint64 sequenceNumber)` | `uint8` |
| OffRamp 1.6.x | `getSourceChainConfig(uint64)` | `(address router,bool isEnabled,uint64 minSeqNr,bool isRMNVerificationDisabled,bytes onRamp)`. `minSeqNr` = next sequence number expected to be committed |
| OffRamp 1.6.x | `getMerkleRoot(uint64 sourceChainSelector,bytes32 root)` | `uint256` commit timestamp (0 = not committed) |
| OffRamp 1.6.x | `getDynamicConfig()` | `(address feeQuoter,uint32 permissionLessExecutionThresholdSeconds,address messageInterceptor)` |
| OffRamp 1.6.x | `getStaticConfig()` | `(uint64 chainSelector,uint16 gasForCallExactCheck,address rmnRemote,address tokenAdminRegistry,address nonceManager)` |
| OffRamp 1.6.x | `getLatestPriceSequenceNumber()`, `latestConfigDetails(uint8)`, `getAllSourceChainConfigs()` | |
| NonceManager 1.6.0 | `getInboundNonce(uint64,bytes sender)`, `getOutboundNonce(uint64,address)` | `uint64` |
| RMNRemote 1.6.0 / RMN 2.x | `isCursed(bytes16)`, `isCursed()`, `getCursedSubjects()` | |
| ARMProxy 1.0.0 | `getARM()` | `address` |
| FeeQuoter 1.6.x | `getDestChainConfig(uint64)` | includes `enforceOutOfOrder`, `chainFamilySelector` |
| EVM2EVMOnRamp 1.5.0 | `getExpectedNextSequenceNumber()`, `getSenderNonce(address)`, `getStaticConfig()`, `getDynamicConfig()` | |
| EVM2EVMOffRamp 1.5.0 | `getExecutionState(uint64)`, `getSenderNonce(address)`, `getStaticConfig()` (incl. commitStore, onRamp), `getDynamicConfig()` (incl. `permissionLessExecutionThresholdSeconds`) | |
| CommitStore 1.5.0 | `getExpectedNextSequenceNumber()`, `getMerkleRoot(bytes32)`, `isBlessed(bytes32)`, `isUnpausedAndNotCursed()`, `paused()` | |
| RMN 1.5.0 | `isCursed()`, `isCursed(bytes16)`, `isBlessed((address,bytes32))` | |
| CCIPHome 1.6.0 (home chain) | `getAllConfigs(uint32 donId,uint8 pluginType)`, `getChainConfig(uint64)` | OCR configs incl. `offchainConfig` bytes |

### 4.5 Off-chain timing (1.6 plugins in this repo)

- **Source finality.** The commit plugin only sees `CCIPMessageSent` logs that the node's contract reader returns at `Confidence(Finalized)` (`pkg/chainaccessor/default_accessor.go:342,429`). This repo does not show whether "finalized" means the finality tag or a fixed depth. 1.6 has no per-message fast-finality option.
- **Batching.** Up to 256 messages per root, the maximum tree size (claim 36). `MaxMerkleRootsPerReport` / `MultipleReportsEnabled` exist for chains like Solana, and only with RMN disabled (`pluginconfig/commit.go:127-146`). RMN signature collection is bounded by `RMNSignaturesTimeout`.
- **Exec plugin.** It reads commit reports from the last `MessageVisibilityInterval` (`execute/internal/cache/commit_report_cache.go:218`). A message older than that is not executed automatically and needs manual execution. Other settings: `RootSnoozeTime` (how often a root is re-checked), `InflightCacheExpiry`, and `BatchGasLimit`. All four are required fields with no code default. Their values live in each DON's OCR `offchainConfig`, posted to CCIPHome on the home chain (Ethereum mainnet per `docs@45a34b62:v1_2_0/mainnet/chains.json`).
- **Commit/exec cadence.** Set by OCR round timing, which is not in this repo. `TransmissionDelayMultiplier` defaults to 30s per oracle rank.
- **2.0.** Off-chain verifier, executor and indexer components are **not** in this repo. `deployment/v2_0_0/offchain/topology.go` only references an `indexer_address`, NOPs and committees. In 2.0, finality is per message (claim 18) and must be accepted by the pool, CCVs, executor and receiver. If the receiver does not accept a requested faster-than-finality mode, execution fails (`chains/evm/CHANGELOG.md` 2.0.0, "Custom Finality").

### 4.6 Non-EVM families (EVM-side observer view)

- **1.6 send** (`CCIPMessageSent`): `receiver` is `bytes` in the destination family's encoding: EVM is `abi.encode(address)` (32 bytes); SVM, Aptos and Sui are 32 bytes; TVM is 36 bytes. `extraArgs` for an SVM destination is the user's `SVMExtraArgsV1` (tag `0x1f3b3aba`) unchanged. For EVM, Aptos and Sui destinations it is re-encoded as `GenericExtraArgsV2` (tag `0x181dcf10`). `destTokenAddress` is `bytes`.
- **1.6 receive** (`ExecutionStateChanged` on an EVM OffRamp): the `messageId` comes from the source family's own hashing. The sender is `bytes` in the source encoding (Solana pubkey 32 bytes). The OffRamp `SourceChainConfig.onRamp` is non-EVM bytes (e.g. the Solana program id).
- **2.0**: the format is family-agnostic (claim 42). `DestChainConfig.addressBytesLength` gives the receiver length. `destBlob` carries family-specific executor args (`SVM_EXECUTOR_ARGS_V1_TAG 0x1a2b3c4d`, `SUI_EXECUTOR_ARGS_V1_TAG 0x5e6f7a8b`, `ExtraArgsCodec.sol:13-15`). On an EVM destination, `receiver` must be exactly 20 bytes or execution reverts `InvalidEVMAddress` (`OffRamp.sol:217-219`).
- **Event shape**: no event changes shape by family. Only the content and length of the `bytes` fields vary.

## 5. Licences

| Artifact | Licence | Evidence | Guidance |
|---|---|---|---|
| Repo root | `LICENSE` is 5 lines. `commit/`, `execute/`, `internal/`, `pkg/` and `spec/` are BUSL-1.1 (Change Date 2027-05-23 → MIT). No licence is stated for other top-level dirs (`pluginconfig/`, `chainconfig/`, `chains/evm/gobindings/`, `deployment/`). | `ccip@96d76175:LICENSE` | Treat unstated dirs as "all rights reserved" until clarified. Do not copy. |
| EVM contracts 2.x | BUSL-1.1, "Cross-Chain Interoperability Protocol v2.0", Change Date 2030-04-01 → MIT. The Additional Use Grant covers client-side libraries/example clients, token pools, and verifiers; it excludes competing protocols. | `ccip@96d76175:EVM/LICENSE.md`, `EVM/v2.0-CCIP-License-grants.md` | Applies to files with a BUSL SPDX header. |
| EVM contracts 1.6 | BUSL-1.1 "v1.6", Change Date 2028-11-01 → MIT. Grant: client-side libraries and token pools. | `ccip@v1.6.4:EVM/LICENSE.md`, `EVM/v1.6-CCIP-License-grants.md` | |
| Per-file SPDX (main, non-test) | 610 BUSL-1.1, 67 MIT, 7 Apache-2.0. MIT includes `libraries/Internal.sol`, `Client.sol`, `MessageV1Codec.sol`, `FinalityCodec.sol`, `ExtraArgsCodec.sol`, `Pool.sol`, and `interfaces/IRouter*.sol`, `IRMN.sol`, `ICrossChainVerifierV1.sol`, `IAny2EVMMessageReceiver.sol`, `IEVM2AnyOnRampClient.sol`, `applications/CCIPReceiver.sol`. BUSL includes `OnRamp.sol`, `OffRamp.sol`, `Router.sol`, `FeeQuoter.sol`, `rmn/*`, `executor/*`, `ccvs/*`, `pools/*`, `libraries/RateLimiter.sol`, and 1.6 `MerkleMultiProof.sol`. | SPDX header survey | MIT files: may be copied with the copyright and MIT notice kept. BUSL files: do not copy code. |
| Legacy 1.5 contracts | BUSL-1.1 headers on ramps, CommitStore, RMN, MerkleMultiProof, OCR2Base; MIT on `Internal.sol`, `IRMN.sol`. | `ccip15@v1.5.0` file headers | Same rule. |
| Generated Go bindings (`chains/evm/gobindings/generated/**`) | No SPDX header; "Code generated - DO NOT EDIT". The directory is not covered by an explicit licence. | file headers; root LICENSE | Do **not** import or vendor. Regenerate ABIs ourselves from the canonical signatures in section 3 (facts), or use the MIT/BUSL ABI only as a reference. |
| npm `@chainlink/contracts-ccip` | `BUSL-1.1` (1.5.0, 1.6.0, 1.6.4, 2.0.0). The package ships `abi/` and `bytecode/`. | npm registry metadata; `ccip@96d76175:chains/evm/package.json:7,17-31` | Can be installed as a **dev/test** dependency to cross-check ABIs (non-production use is allowed by BUSL). Do not ship it inside the product. |
| chainlink-common (merklemulti, hashutil) | MIT, except `capabilities/consensus/ocr3`. | `common@c5164e0f:LICENSE` | May be imported as a Go dependency or copied with the notice. |
| Docs data (`documentation` repo) | Not checked in this task. | — | See Open questions. |

Plain statement:
- **Import as dependency**: chainlink-common (MIT).
- **Copy with attribution (MIT notice)**: the MIT-headed Solidity libraries and interfaces (`Internal.sol`, `MessageV1Codec.sol`, `Client.sol`, `FinalityCodec.sol`, `ExtraArgsCodec.sol`, `IRouter*.sol`, …), and chainlink-common's merklemulti/hashutil.
- **Do not copy**: BUSL-1.1 sources (OnRamp, OffRamp, Router, FeeQuoter, RMN, MerkleMultiProof 1.5/1.6, pools, verifiers, executor, OCR bases), all plugin code under `commit/`, `execute/`, `internal/`, `pkg/` (BUSL), and the unlicensed generated bindings.
- Event signatures, topic hashes and struct field orders are interface facts that we re-derive with `cast`. Whether BUSL restricts writing independent decoders from them is a legal question this research does not settle.

## 6. Open questions

1. Which exact 1.6 bytecode is deployed on each chain? Docs data says "1.6.0" for every 1.6 ramp, but tags v1.6.1+ report `…1.6.2-dev`. Resolve by calling `typeAndVersion()` on each docs-listed address. Event ABIs are identical either way (claim 6), but `generateMessageId` exists only in v1.6.1+.
2. What does `Confidence(Finalized)` resolve to per chain (finality tag vs depth N)? This is configured in the Chainlink node (`chainlink` repo, EVM chain config), not here.
3. Production values of `permissionLessExecutionThresholdSeconds` (readable on-chain per OffRamp), and of `RootSnoozeTime`, `MessageVisibilityInterval`, `InflightCacheExpiry` and `BatchGasLimit` (in CCIPHome OCR `offchainConfig` on the home chain). `CCIPHome.sol:118` says that field is "Protobuf encoded", while `pluginconfig/*.go` uses JSON tags. The actual encoding was not verified.
4. The authoritative EVM→EVM `Any2EVMRampMessage` construction used by the 1.6 commit plugin (the message hasher in the Chainlink node repo) was not read. The mapping in 4.2 is inferred from struct definitions. Verify it against a real committed root before relying on root recomputation.
5. 2.0 off-chain components (committee verifier nodes, executor, indexer, the formats behind `getStorageLocations()`) are outside this repo. Can an observer see a "verified" state before execution, and where? See the separate `chainlink-ccv` research.
6. Does a 2.0 deployment keep a separate RMN contract per chain, or reuse RMNRemote 1.6.0 behind the ARMProxy? Docs `chains.json` mostly lists `armProxy` `1.0.0`, with odd values like `RMNRemote 1.6.0` and `Unknown(3)`. Resolve by reading `OnRamp.getStaticConfig().rmnRemote` and `OffRamp.getStaticConfig().rmnRemote` per chain.
7. During 1.6→2.0 migration, are 1.6 OffRamps kept registered on Routers so that in-flight and failed 1.6 messages can still be manually executed? Check `Router.getOffRamps()` on live chains.
8. The orientation of docs `lanes.json` entries (claim 11) is inferred, not documented.
9. Licence of the `documentation` repo data files, if we plan to ship lane metadata derived from them.
10. The 1.5.1 line: docs data has `v1_5_1` error/event folders, and chainlink-ccip has `gobindings/generated/v1_5_1` (token pools). Whether any deployed 1.5.1 ramps exist was not checked. No 1.5.1 ramp sources were found in this repo.
11. The 2.0 `IAny2EVMMessageReceiverV2` finality/CCV policy checks happen in `_ensureCCVQuorumIsReached` (not fully read). Which revert reasons in `returnData` indicate "receiver refused finality" versus "verifier quorum missing"?

## 7. Summary

1. **What is live.** Per docs data (2026-12-11), mainnet EVM↔EVM lanes run **CCIP 2.0.0** (694 lane entries). 1.6.0 remains on 88 entries, all involving Solana, Aptos or TON. 1.5.0 remains on 1 lane pair (Ethereum↔Cronos zkEVM). History needs all three decoders.
2. **Pick the decoder by version.** Detect it with `typeAndVersion()`: `EVM2EVMOnRamp 1.5.0`, `OnRamp 1.6.0`/`1.6.2-dev`, `OnRamp 2.0.0`. Some view selectors are shared across versions but return different tuples.
3. **Discovery.** Router 1.2.0 is unchanged in every version: `getOnRamp(dest)`, `getOffRamps()`, plus `OnRampSet`, `OffRampAdded` and `OffRampRemoved` events. Several OffRamps per source can coexist. 1.6 and 2.0 have one OnRamp per source chain and one OffRamp per dest chain; 1.5 has one ramp per lane.
4. **2.0 send.** `CCIPMessageSent` (topic0 `0x371bc2ff…`) with idx(dest, sender, messageId). `messageId = keccak256(encodedMessage)`, verifiable from the event alone. Decode the packed MessageV1 for messageNumber, finality, gas, receiver, token and data.
5. **2.0 commit.** There is no commit event and no Merkle root. Verification is off-chain (committee signatures over `keccak(versionTag‖messageId)`), so "committed/verified" is not observable on-chain. The state machine must allow SENT→EXECUTED directly, or take a verified signal from an off-chain source.
6. **2.0 execute.** `ExecutionStateChanged` (topic0 `0x8c324ce1…`) with idx(src, messageNumber, messageId) and data(state, returnData). It has no gasUsed or messageHash. Execution is permissionless at any time. A FAILURE→FAILURE retry and a re-execution both revert with no log. Anyone can cause FAILURE with bad proofs, so FAILURE is retryable and not final.
7. **2.0 ordering.** There is none. `messageNumber` is per (OnRamp, dest), starts at 1, and identifies the message only. It can change across re-orgs under faster-than-finality.
8. **2.0 finality.** Per message, in the `bytes4 finality` field: 0 = finalized, `0x00010000` = safe, `1..65535` = block depth. Delay SLAs must key on this.
9. **1.6 send.** `CCIPMessageSent` (topic0 `0x192442a2…`) with idx(dest, seqNr); messageId is in `message.header`. ID = EVM2Any hash with metadata (EVM2AnyMessageHashV1, src, dst, onRamp). `nonce == 0` means out-of-order.
10. **1.6 commit.** `CommitReportAccepted` (topic0 `0xb967c9b9…`), no indexed fields, multi-source. Each `MerkleRoot{src, onRamp bytes, minSeqNr, maxSeqNr, root}` puts a message in a root when `src` matches and `min ≤ seqNr ≤ max`. Roots are in either a blessed or an unblessed array (a per-source RMN flag). RMN signatures are not logged. The commit timestamp equals the block time; read it back via `getMerkleRoot`.
11. **1.6 execute.** `ExecutionStateChanged` (topic0 `0x05665fe9…`) with idx(src, seqNr, messageId) and data(messageHash = Merkle leaf, state, returnData, gasUsed). Skip and stall signals:
    - `SkippedAlreadyExecutedMessage`, `AlreadyAttempted`, `SkippedReportExecution` (curse)
    - NonceManager `SkippedIncorrectNonce` (ordered message blocked; stays UNTOUCHED)
12. **1.6 manual execution.** Anyone may call it after `permissionLessExecutionThresholdSeconds` (OffRamp `getDynamicConfig`), or immediately if the message is in FAILURE. No distinct event exists: detect it by tx selector `0x5e7bb008`, or by the absence of `Transmitted(1,…)`. The exec plugin ignores messages older than `MessageVisibilityInterval`; those can only be completed by manual execution.
13. **1.5.** `CCIPSendRequested` (no indexed fields) and `ReportAccepted` (one root + `(min,max)` per lane). Execution needs the legacy RMN `TaggedRootBlessed` (or a perma-blessed CommitStore) and an unpaused CommitStore. `ExecutionStateChanged(seq idx, messageId idx, state, returnData)`. messageId == leaf.
14. **Merkle (1.5/1.6).** Leaves in ascending seqNr, no gaps, max 256. Parent = `keccak(0x00..01‖sorted(a,b))`. Pad odd layers with `0xFF..FF`. In 1.6 the leaf ≠ messageId: use `messageHash` from execution events or rebuild Any2EVM (inferred, see Open questions).
15. **Execution state enum** (all versions): 0 UNTOUCHED, 1 IN_PROGRESS, 2 SUCCESS, 3 FAILURE. Only 2 and 3 are logged.
16. **Stall evidence.**
    - Curses: `Cursed(bytes16[])` / `Uncursed(bytes16[])` (1.6 RMNRemote and 2.x RMN, same topic); legacy 1.5 `Cursed(uint32,bytes16,uint64)` / `CurseLifted`. Subject = `bytes16(uint128(selector))`, global = `0x0100…0001`. Find the RMN via `getStaticConfig().rmnRemote`.
    - Lane pause: `DestChainConfigSet` with router = 0, `SourceChainConfigSet` with `isEnabled` = false.
    - Rate limits: pools log consumption only. Rejection is a revert (source) or appears in `returnData` (dest).
17. **Receiver delivery.** Router `MessageExecuted` appears only on a successful `ccipReceive`, not for token-only transfers. Do not use it as the execution signal; use the OffRamp event.
18. **Off-chain timing (1.6).**
    - Commit waits for "Finalized" logs; the meaning is set by node config (unknown here).
    - Roots hold ≤256 messages; gas prices are written about every 1m by default.
    - Exec `RootSnoozeTime` and `MessageVisibilityInterval` have no code default; they live in CCIPHome on Ethereum.
    - 2.0 executor and verifier timing are not in this repo.
19. **Licences.**
    - Import chainlink-common (MIT).
    - Copy MIT-headed CCIP libraries (Internal, MessageV1Codec, Client, FinalityCodec, ExtraArgsCodec) with the notice.
    - Do not copy BUSL contracts or plugins, or the unlicensed gobindings. Derive ABIs ourselves with `cast`.
    - `@chainlink/contracts-ccip` (BUSL) is fine only as a dev/test cross-check.
20. **Schema implications.**
    - Message key = (version family, messageId). Also store (src, dest, onRamp, seq/messageNumber).
    - The 1.6 commit link is (src, root, min, max, commit block/timestamp).
    - Store `messageHash` (1.6) separately from `messageId`.
    - Keep a per-attempt execution table: FAILURE can repeat over time, and SUCCESS may follow FAILURE.
