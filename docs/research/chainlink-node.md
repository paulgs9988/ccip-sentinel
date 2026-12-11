# Chainlink node repository: how CCIP is integrated, configured and deployed

Researcher notes for CCIP Sentinel. Access date for all web fetches: 2026-12-10.
Citation form: `repo@commit:path:line`. Short commits are 8 characters.

## 1. Pinned source

| Item | Value |
|---|---|
| Repository | `smartcontractkit/chainlink` (shallow clone, read-only) |
| Pinned commit | `9280b16ac512b65e1312ae505ae506c7ca589ec9` (branch develop), committer date Thu 2026-12-10 19:15 UTC |
| Release tag inspected | `v2.76.0` (tag object `1a236d48`, commit `2ddbca4ee2cacd5af66c652ef410bbf520e49b99`, commit date Wed 2026-12-02 20:04 UTC; the GitHub release page shows 2026-12-07, which may be the publication date). Fetched with `git fetch --depth 1 origin tag v2.76.0` (also pulled `v2.76.0-beta.0` and `v2.76.0-rc.0`, not used). |
| Diff, pin vs v2.76.0 | For every file cited below, `git diff --stat v2.76.0 HEAD` shows no change except `go.mod` (one line: `chainlink-evm`, see claim 4), `deployment/go.mod` (5 lines) and one deleted line in `core/services/chainlink/application.go`. |
| chainlink-ccip root module | `v0.1.1-solana.0.20260908155618-50f521d70e62`; read at `50f521d70e62609023513b16e42b4b141fa64f0f` via codeload tarball (the local `chainlink-ccip@96d76175` clone is shallow and does not contain this commit, so I did not use it). |
| chainlink-ccip/chains/evm | `v0.0.0-20261001213322-a2d686f610ca`; read at `a2d686f610ca1faf587d8e92c41b247423c4f3c6` via codeload tarball. |
| chainlink-ccv | `v0.16.0`. Not read in depth (only the node's call sites). Local `chainlink-ccv@8aa96bb6` is not the pinned version. |
| chainlink-evm (per-chain defaults, log poller, contract reader) | pinned `v0.3.4-0.20261201224258-2ef87a62072c` at the pin; `v0.3.4-0.20261118192309-cfc3cc2381a2` at v2.76.0. Read via raw.githubusercontent.com/smartcontractkit/chainlink-evm/`<commit>` and codeload tarball at `2ef87a62072c6f764e50adefb4547a221c7b56c1`. All 13 default TOML files I use were fetched at BOTH commits and are byte-identical (`diff -r` clean). |
| chainlink-framework/chains | `v0.0.0-20261009212658-df7dcfcb7a77` (`go.mod:93`); head tracker read at `df7dcfcb7a77`. |

Abbreviations below: `CL` = `chainlink@9280b16a`; `EVM` = `chainlink-evm@2ef87a62`; `FW` = `chainlink-framework@df7dcfcb`; `CCIP` = `chainlink-ccip@50f521d7` (root module); `CCIPE` = `chainlink-ccip@a2d686f6`.

## 2. Claims

Status key: `released` = present at tag v2.76.0 or in a published module version pinned by it; `default-branch only` = only at the pin; `deployed` = nothing in this repo can establish it; `unknown`.

| # | Claim | Evidence | Status | Confidence |
|---|---|---|---|---|
| 1 | The node's root module pins `chainlink-ccip` v0.1.1-solana.0.20260908155618-50f521d70e62, `chainlink-ccip/chains/evm` v0.0.0-20261001213322-a2d686f610ca, `chains/solana` and `chains/solana/gobindings` v0.0.0-20260908155618-50f521d70e62, and `chainlink-ccv` v0.16.0. | `CL:go.mod:80-84` | released | high |
| 2 | The same five versions are pinned at tag v2.76.0. | `chainlink@v2.76.0:go.mod:81-85` | released | high |
| 3 | The separate `deployment` module pins different (slightly newer) ccip versions: `chainlink-ccip` ...20260916222901-720a003dab50, `chains/solana` ...20260922043016-517a12a4220e, plus `chainlink-ccip/deployment` ...20261001213322-a2d686f610ca; `chainlink-ccv` v0.16.0 is only indirect there. | `CL:deployment/go.mod:38-43,437` | released (tag `deployment/go.mod` shows the same ccip lines; only chainlink-evm differs) | high |
| 4 | The only CCIP-relevant `go.mod` delta between tag v2.76.0 and the pin is `chainlink-evm`: `...20261118192309-cfc3cc2381a2` at the tag, `...20261201224258-2ef87a62072c` at the pin. | `chainlink@v2.76.0:go.mod:90` vs `CL:go.mod:89` | released / default-branch only | high |
| 5 | Released nodes run the OCR3 "CCIP 1.6" capability: the application registers `delegates[job.CCIP] = ccip.NewDelegate(...)` from `core/capabilities/ccip`, only when OCR2 is enabled. | `CL:core/services/chainlink/application.go:817,882-893`; `CL:core/capabilities/ccip/delegate.go:71` | released | high |
| 6 | The legacy 1.5 OCR2 plugin code (`core/services/ocr2/plugins/ccip`) is NOT present, at the pin or at v2.76.0. `core/services/ocr2/plugins` contains only `generic`, `llo`, `median`, `promwrapper`, `ring`, `vault` (+ `plugin.go`, `README.md`). Only telemetry type names `ocr2-ccip-commit` / `ocr2-ccip-exec` remain as constants. | `git ls-tree -d v2.76.0 core/services/ocr2/plugins/`; `ls CL:core/services/ocr2/plugins`; `CL:core/services/synchronization/common.go:19-20` | released | high |
| 7 | The CCIP job spec (`CCIPSpec`) carries P2P bootstrappers, capability version/labelled name, per-chain-family OCR key bundle IDs, relay configs (chain reader/writer per family) and a P2P key id. It is a capability-registry-driven job, not a per-lane job. | `CL:core/services/job/models.go:948-985` | released | high |
| 8 | The capability supports non-EVM families in the launcher/oracle creator (Solana, Aptos, TON, Sui packages exist under `core/capabilities/ccip/`). | `ls CL:core/capabilities/ccip` (ccipsolana, ccipaptos, ccipton, ccipsui); `CL:core/capabilities/ccip/delegate.go:329-335` | released | high |
| 9 | A newer verifier-based line (CCV) is wired as two separate job types, `CCVCommitteeVerifier` and `CCVExecutor`, implemented by delegates that import `chainlink-ccv` v0.16.0 (`verifier/pkg/commit`, `integration/pkg/constructors`). A `ccv` CLI sub-command manages CCV chain statuses. | `CL:core/services/job/models.go:43-44,923-934`; `CL:core/services/chainlink/application.go:739-750`; `CL:core/services/ccv/ccvcommitteeverifier/delegate.go:16-19`; `CL:core/cmd/shell_local.go:27-28,303-323` | released (tag go.mod pins ccv v0.16.0; delegate files unchanged vs tag was not separately diffed, only the listed files were) | medium |
| 10 | The node does NOT itself deploy CCV (v2.0) contracts through `deployment/ccip`; there is no `v2_0_0`/`ccv` changeset directory under `deployment/ccip` (the only "1.7" text is a comment). CCIP 2.0 deployment code lives in `chainlink-ccip/deployment/v2_0_0` (and `chainlink-ccv/deployment`), consumed by the node repo as a module. | `ls CL:deployment/ccip/changeset`; `CL:deployment/ccip/changeset/v1_6/cs_chain_contracts.go:1317`; `CCIPE:deployment/v2_0_0/{adapters,changesets,config,mocks,offchain}` (dir listing) | released (module) | medium |
| 11 | The deployment tooling's changesets cover 1.5.1 token pools, 1.6.0 core contracts (`DeployChainContractsChangeset`: "all new CCIP v1.6 or later contracts"), 1.6.1 proxies, 1.6.2 USDC/CCTP, and a 1.5 to 1.6 migration (`InitChainUpgradesChangeset`, `PromoteChainUpgradesChangeset`). The only `v1_5` changesets are RMN and burn-mint ERC20 token variants. | `CL:deployment/ccip/changeset/v1_5`, `v1_5_1`, `v1_6`, `v1_6_1`, `v1_6_2` (dir listings); `CL:deployment/ccip/changeset/v1_6/cs_deploy_chain.go:23-27`; `CL:deployment/ccip/changeset/v1_6/cs_migration_from_v1_5.go:34,43` | released | high |
| 12 | The tooling can LOAD/VIEW 1.5.0 lane contracts (CommitStore, EVM2EVMOnRamp/OffRamp, RMN, PriceRegistry) but only DEPLOYS them in test helpers; 1.5 on/off-ramp state generation is explicitly "not done right now" in one path. | `CL:deployment/ccip/shared/stateview/evm/state.go:167,1158`; `CL:deployment/ccip/shared/types.go:10-17`; `CL:deployment/ccip/changeset/testhelpers/v1_5/test_helpers.go:332` | released | medium |
| 13 | Address storage is the chainlink-deployments-framework `datastore` (address refs keyed by chain selector, contract type, semver version, qualifier) with a legacy AddressBook still written by `SaveExistingContractsChangeset`. | `CL:deployment/ccip/changeset/save_existing.go:25,106-111,138`; `CL:deployment/ccip/shared/datastore_refs.go:1-40`; `CL:deployment/ccip/shared/stateview/state.go:1175` | released | high |
| 14 | No production CCIP contract addresses or address-book/datastore data files are checked into this repo. The only 40-hex literals in non-test, non-generated CCIP code are slot constants, test/sentinel values and one Etherscan URL comment. | `rg 0x[0-9a-f]{40}` over `deployment/ccip`, `core/capabilities/ccip`, `core/scripts/ccip` (non-test, non-bindings); `CL:deployment/ccip/changeset/v1_6_2/cs_deploy_usdc_token_pools.go:31`; `CL:deployment/ccip/changeset/v1_5_1/cs_set_token_transfer_fee_config.go:28` | released | medium (searched with rg, not an exhaustive audit of JSON/YAML; `git ls-files` address-file search returned nothing) |
| 15 | Real networks appear in the repo only as chain-selector constants: `manualexechelpers` carries an approximate per-chain block-time map (Arbitrum/OP/Base 1s, Polygon/BSC 2s, Ethereum/Sepolia/Holesky 12s, Avalanche 3s; default 2s). These are lookback heuristics, not finality data. | `CL:deployment/ccip/manualexechelpers/exec.go:47-84` | released | high |
| 16 | CCIP Go bindings are NOT in this repo for the core contracts: they are imported from `chainlink-ccip/chains/evm/gobindings/generated/v1_0_0, v1_2_0, v1_4_0, v1_5_0, v1_5_1, v1_6_0, v1_6_1, v1_6_2, v1_6_3, v2_0_0`. `v2_0_0` is used in the node only by `core/scripts/ccip/revert-reason/handler/reason.go`. Directory also has v1_6_5, v2_1_0, latest, which the node does not import. | `grep -rhoE` import counts over `CL` (v1_6_0:153, v1_5_0:70, v1_5_1:54, v1_2_0:52, v1_6_3:40, v2_0_0:22, ...); `CCIPE:chains/evm/gobindings/generated/` listing | released | high |
| 17 | A small set of CCIP-adjacent bindings IS in this repo under `deployment/ccip/shared/bindings`: `signer_registry`, `token_governor`, `usd_stablecoin`, `burn_mint_with_external_minter_fast_transfer_token_pool`, `hybrid_with_external_minter_fast_transfer_token_pool`, a hand-written `fast_transfer_token_pool_wrapper.go`, and a Solana `signer_registry_solana`. Headers: only "Code generated - DO NOT EDIT"; no SPDX/licence line. | `CL:deployment/ccip/shared/bindings/signer_registry/signer_registry.go:1-2`; `rg SPDX deployment/ccip/shared/bindings` (no hits) | released | high |
| 18 | Non-CCIP wrappers (capabilities registry, workflow registry, forwarder, aggregator interface) come from `chainlink-evm/gethwrappers/...`; the old `core/gethwrappers` and `core/chains/evm` directories no longer exist in this repo. | `ls CL:core` (no `chains`); `CL:core/capabilities/ccip/configs/evm/contract_reader.go:24-25` | released | high |
| 19 | Per-chain EVM defaults moved to `chainlink-evm` (`pkg/config/toml/defaults/*.toml`, embedded with `//go:embed`), merged over `fallback.toml`; operators can override the whole set with env `CL_CHAIN_DEFAULTS`. The node imports it as `chainlink-evm/pkg/config/toml`. | `CL:core/services/chainlink/config.go:12`; `EVM:pkg/config/toml/defaults.go:17,22,160-195` | released | high |
| 20 | Fallback (any chain without its own file): `FinalityDepth=50`, `FinalityTagEnabled=false`, `SafeDepth=0`, `FinalizedBlockOffset=0`, `LogPollInterval=15s`, `NoNewHeadsThreshold=3m`, `NoNewFinalizedHeadsThreshold=0`, `BlockBackfillDepth=10`, `LogBackfillBatchSize=1000`, `LogKeepBlocksDepth=100000`, `BackupLogPollerBlockDelay=100`, `RPCBlockQueryDelay=1`, `HeadTracker.HistoryDepth=100`, `HeadTracker.MaxAllowedFinalityDepth=10000`, `HeadTracker.SamplingInterval=1s`, `NodePool.FinalizedBlockPollInterval=5s`. | `EVM:pkg/config/toml/defaults/fallback.toml:4-6,9,11,13,17,19-21,73-77,89` | released | high |
| 21 | Finality is computed by the head tracker: if `FinalityTagEnabled` and not bypassed, finalized = the RPC `finalized` block minus `FinalizedBlockOffset` blocks; otherwise finalized = `head - FinalityDepth - FinalizedBlockOffset`; instant finality (no tag, depth 0, offset 0) returns the head itself. | `FW:chains/heads/tracker.go:230-231,496-520` | released | high |
| 22 | The log poller takes `UseFinalityTag` from `FinalityTagEnabled` and ignores `finalityDepth` when the tag is used; "finalized" log queries are served relative to the head tracker's `LatestAndFinalizedBlock`. | `EVM:pkg/chains/legacyevm/chain.go:257`; `EVM:pkg/logpoller/log_poller.go:129-130,1380-1410` | released | high |
| 23 | Reorg handling in the log poller: a reorg shallower than the latest finalized block is resolved by finding the last common ancestor and rewinding. A reorg that would replace a block at or below the finalized height raises `ErrFinalityViolated` ("Reorg greater than finality depth detected", logged Critical), sets a sticky `finalityViolated` flag, `Healthy()` returns the error, and the poller keeps retrying without auto-fixing; the code comment says recovery usually requires manually removing offending logs/blocks from the DB. | `EVM:pkg/logpoller/log_poller.go:155-161,479-483,601-603,1187-1196,1452-1462,1485-1491` | released | high |
| 24 | Head tracker on a reorg beyond finality: a head older than the previously seen finalized head, or a finalized-hash mismatch, sets a `finality violated` health condition and logs Critical ("Got very old block ... may not function correctly without manual intervention"). Backfill also fails if head minus finalized exceeds `MaxAllowedFinalityDepth`. | `FW:chains/heads/tracker.go:198-228,252-266,291-306` | released | high |
| 25 | CCIP source reads (commit plugin: `MsgsBetweenSeqNums`, `LatestMessageTo` on `CCIPMessageSent`) use `query.Confidence(primitives.Finalized)`. Destination `ExecutedMessages` / `CommitReportsGTETimestamp` take a confidence level; the execute plugin queries both `Unconfirmed` and `Finalized` executed messages. | `CCIP:pkg/chainaccessor/default_accessor.go:339,421`; `CCIP:execute/plugin.go:274-275,305,327,333` | released | high |
| 26 | On EVM the CCIP `Finalized` confidence maps to the log poller's finalized block (`evmtypes.Finalized`, i.e. -1), `Unconfirmed` maps to latest. So CCIP observation timing on each chain follows that chain's `FinalityTagEnabled` / `FinalityDepth` / `FinalizedBlockOffset` above, with no per-message override in the 1.6 plugin. | `EVM:pkg/read/chain_reader.go:626-646`; `EVM:pkg/read/event.go:579-584` | released | high (mapping), medium (no per-message override: I found none, did not exhaustively rule out) |
| 27 | Events the 1.6 readers register for log polling: source `OnRamp.CCIPMessageSent`; destination `OffRamp.ExecutionStateChanged` and `OffRamp.CommitReportAccepted`. All polled contracts use 30-day log retention. Other contracts (Router, FeeQuoter, RMNRemote, RMNProxy, NonceManager, CCIPHome, RMNHome, CapabilitiesRegistry, price aggregator) are bound for method reads only in these configs; USDC reader registers CCTP `MessageSent`. | `CL:core/capabilities/ccip/configs/evm/contract_reader.go:39,65-77,111-129,250-260,393-406,424-470` | released | high |
| 28 | The node's contract reader does not register `SkippedAlreadyExecutedMessage`, `RootRemoved`, `SourceChainSelectorAdded`, or token-pool events: an external observer needs its own filters for any of those. | same lines as claim 27 (absence) | released | medium (absence claim) |
| 29 | Commit plugin offchain config has hard-coded code defaults only for: `NewMsgScanBatchSize` and `MaxMerkleTreeSize` = `merklemulti.MaxNumberTreeLeaves`, `MaxReportTransmissionCheckAttempts`=5, `RemoteGasPriceBatchWriteFrequency`=1m, `SignObservationPrefix`="chainlink ccip 1.6 rmn observation", `TransmissionDelayMultiplier`=30s, `InflightPriceCheckRetries`=5, async-observer sync freq 5s / timeout 10s. `RMNEnabled` has no default (zero value false). | `CCIP:pluginconfig/commit.go:17-28,167-200`; `CCIP:pluginconfig/commit.go:71` | released | high |
| 30 | Execute plugin config REQUIRES (no code default; validation fails if zero) `BatchGasLimit`, `InflightCacheExpiry`, `RootSnoozeTime`, `MessageVisibilityInterval`, `MaxCommitReportsToFetch` (this last one defaults to 250). Defaulted: `TransmissionDelayMultiplier`=30s. `MaxReportMessages` and `MaxSingleChainReports` 0 = ignored. | `CCIP:pluginconfig/execute.go:11-14,20-54,76-107` | released | high |
| 31 | The values actually configured by the changeset defaults (what a deployer gets unless overridden): execute `InflightCacheExpiry`=1m, `RootSnoozeTime`=5m, `MessageVisibilityInterval`=8h, `BatchGasLimit`=6,500,000, `MaxCommitReportsToFetch`=250, `TransmissionDelayMultiplier`=15s, `MaxReportMessages`=0, `MaxSingleChainReports`=0. Constant `PermissionLessExecutionThreshold`=1h is a different knob, used only for `MessageVisibilityInterval` in the TEST params (`OcrParamsForTest`). | `CL:deployment/ccip/changeset/globals/config.go:21-31,84-96`; `CL:deployment/ccip/changeset/v1_6/config.go:69-76` | released | high (defaults), low (what mainnet actually uses: unknown, see Open questions) |
| 32 | Commit defaults from the same tooling: `RemoteGasPriceBatchWriteFrequency`=20m (Ethereum override 2h), `TokenPriceBatchWriteFrequency`=2h (Ethereum 12h), `MaxReportTransmissionCheckAttempts`=10, `RMNEnabled`=false, `RMNSignaturesTimeout`=6.9s, `MaxMerkleTreeSize`=`MaxNumberTreeLeaves`, `TransmissionDelayMultiplier`=15s, `InflightPriceCheckRetries`=10, merkle-root async observer enabled (freq 4s, timeout 12s), chain-fee and token-price async observers DISABLED. `MaxMerkleRootsPerReport`, `MaxPricesPerReport`, `MultipleReportsEnabled` unset (0/false). | `CL:deployment/ccip/changeset/globals/config.go:22-23,45-79,98-104` | released | high |
| 33 | The default RMN setting in the tooling is disabled (`RMNEnabled: false`), so by default no RMN blessing is required by the offchain commit plugin config; whether RMN is enabled per production lane is not in this repo. | `CL:deployment/ccip/changeset/globals/config.go:51` | released | high (default), unknown (production) |
| 34 | OCR3 round cadence defaults: commit `DeltaRound`=2s (Ethereum 6s), commit reports are produced every 2 rounds per the file comment; exec `DeltaRound`=2s (Ethereum 5s), "exec produces a report every 3 rounds"; `DeltaProgress`=120s, `DeltaResend`=30s, `DeltaInitial`=20s, `DeltaGrace`=5s, `DeltaStage`=25s (overridden by TransmissionDelayMultiplier), `Rmax`=3, `MaxDurationQuery` 7s commit / 100ms exec, `MaxDurationObservation`=13s. | `CL:deployment/ccip/changeset/globals/ocr3.go:33-50,55-63,68-83,87-94` | released | high |
| 35 | Node-side gas-limit fallbacks when the offchain config omits them: commit report transmit 500,000; exec 6,500,000. | `CL:core/capabilities/ccip/oraclecreator/plugin.go:55-56,675-690` | released | high |
| 36 | CCIP 2.0 / CCV introduces per-message finality as a `bytes4` (bit 16 = wait-for-safe, bits 15..0 = block depth, 0 = wait for finality) held in verifier / pool / executor config; the Go helper lives in chainlink-ccip's deployment module, not in the node repo. | `CCIPE:deployment/finality/finality.go:9-60` | released (module `chainlink-ccip/deployment` pinned in `CL:deployment/go.mod:43`) | medium (read only the Go helper, not the Solidity codec) |
| 37 | Nothing in this repository can establish which contract versions are deployed on which production networks, nor which lanes exist. | claims 14-15 | unknown / not deployed-evidence | high |

## 3. Per-chain finality configuration

Source for every row: `chainlink-evm@2ef87a62:pkg/config/toml/defaults/<file>` merged over `fallback.toml` (identical at `cfc3cc23`, the version pinned at v2.76.0). `(fb)` = inherited from `fallback.toml`. Config names exactly as in TOML. `SafeDepth` is not set in any of these files (fb = 0). `BlockBackfillDepth` (fb 10), `LogKeepBlocksDepth` (fb 100000) and `BackupLogPollerBlockDelay` (fb 100) are not overridden in any of these files.

| Chain (ID) | File : lines | FinalityTagEnabled | FinalityDepth | FinalizedBlockOffset | LogPollInterval | NoNewHeadsThreshold | NoNewFinalizedHeadsThreshold | HeadTracker.HistoryDepth | Other reorg/confirmation settings |
|---|---|---|---|---|---|---|---|---|---|
| Ethereum (1) | `Ethereum_Mainnet.toml:1-6,20-21` | true (:2) | 50 (fb; unused with tag) | 0 (fb) | 15s (fb) | 3m (fb) | 9m (:6) | 100 (fb) | `HeadTracker.PersistenceEnabled=false` (:21) |
| Arbitrum One (42161) | `Arbitrum_Mainnet.toml:1-9,28-29` | true (:4) | 50 (fb; unused) | 0 (fb) | 1s (:6) | 0 = disabled (:8; comment: chain only emits blocks on tx) | 0 (fb) | 100 (fb) | `ChainType=arbitrum` (:3); `OCR.ContractConfirmations=1` (:9); `NodePool.SyncThreshold=10` (:29) |
| Base (8453) | `Base_Mainnet.toml:1-9,26-34` | true (:4) | 200 (:3; unused with tag) | 0 (fb) | 2s (:6) | 40s (:7) | 15m (:9) | 300 (:27) | `ChainType=optimismBedrock`; `MinIncomingConfirmations=1` (:8); `OCR.ContractConfirmations=1` (:34); `PersistenceEnabled=false` (:28) |
| OP Mainnet (10) | `Optimism_Mainnet.toml:1-9,26-34` | true (:4) | 200 (:3; unused with tag) | 0 (fb) | 2s (:6) | 40s (:7) | 13m (:9) | 300 (:27) | same as Base |
| Polygon PoS (137) | `Polygon_Mainnet.toml:1-14,34-36` | false (:6; comment "Multiple instances of finality tag being violated in past") | 500 (:4; comment: reorgs "several hundred blocks deep") | 0 (fb) | 1s (:8) | 30s (:10) | 6m (:14) | 2000 (:36) | `MinIncomingConfirmations=5` (:9); `RPCBlockQueryDelay=10` (:12) |
| Avalanche C-Chain (43114) | `Avalanche_Mainnet.toml:1-11,21-22` | true (:3) | 10 (:2; unused with tag) | 2 (:10) | 3s (:5) | 30s (:7) | 1m (:11) | 100 (fb) | `MinIncomingConfirmations=1` (:6); `OCR.ContractConfirmations=1` (:8); `RPCBlockQueryDelay=2` (:9); `PersistenceEnabled=false` (:22) |
| BNB Smart Chain (56) | `BSC_Mainnet.toml:1-11,22-29` | true (:5) | 50 (fb; unused with tag) | 2 (:10) | 3s (:7) | 30s (:8) | 45s (:11) | 100 (fb) | `RPCBlockQueryDelay=2` (:9); file comment says ~3s blocks, Clique-style finality after (N/2)+1 blocks with 21 validators (:1-3) |
| Ethereum Sepolia (11155111) | `Ethereum_Sepolia.toml:1-2,14-15` | true (:2) | 50 (fb; unused) | 0 (fb) | 15s (fb) | 3m (fb) | 0 = disabled (fb) | 100 (fb) | `PersistenceEnabled=false` (:15) |
| Arbitrum Sepolia (421614) | `Arbitrum_Sepolia.toml:1-7,26-27` | true (:3) | 50 (fb; unused) | 0 (fb) | 1s (:7) | 0 = disabled (:5) | 0 (fb) | 100 (fb) | `ChainType=arbitrum`; `OCR.ContractConfirmations=1` (:6); `SyncThreshold=10` (:27) |
| Base Sepolia (84532) | `Base_Sepolia.toml:1-9,26-34` | true (:4) | 200 (:3; unused with tag) | 0 (fb) | 2s (:6) | 40s (:7) | 12m (:9) | 300 (:27) | same as Base |
| OP Sepolia (11155420) | `Optimism_Sepolia.toml:1-9,26-34` | true (:4) | 200 (:3; unused with tag) | 0 (fb) | 2s (:6) | 40s (:7) | 15m (:9) | 300 (:27) | same as Base |
| Avalanche Fuji (43113) | `Avalanche_Fuji.toml:1-11,20-21` | true (:3) | 10 (:2; unused with tag) | 2 (:10) | 3s (:5) | 30s (:7) | 1m (:11) | 100 (fb) | same as Avalanche mainnet |

"Unused with tag" means: when `FinalityTagEnabled=true` (and `FinalityTagBypass=false`, fb), `FW:chains/heads/tracker.go:496-509` and `EVM:pkg/logpoller/log_poller.go:129-130` do not use `FinalityDepth` to compute finalized. `FinalityDepth` is still used by the head tracker for a "much lower than highest seen head" metric/guard (`FW:chains/heads/tracker.go:29,332-335`). `NoNewFinalizedHeadsThreshold` is a liveness alert on the finalized head, not a finality parameter.

How the node treats finality and reorgs (three sentences): the head tracker derives a "latest finalized" head either from the RPC `finalized` tag (minus `FinalizedBlockOffset`) when `FinalityTagEnabled` is true, or as `head - FinalityDepth - FinalizedBlockOffset` otherwise (Polygon is the only listed chain on depth, 500), and the log poller treats everything above that block as unfinalized, storing blocks and rewinding to the last common ancestor on any reorg shallower than finalized. CCIP plugins then read source messages and destination reports at the `Finalized` confidence level, which on EVM is exactly that finalized block, so first observation of a message by the offchain plugin is gated by each chain's tag or depth. A reorg that rewrites blocks at or below the finalized height is treated as a finality violation: the poller and head tracker log Critical, mark themselves unhealthy, and stop making progress on that range until an operator repairs the DB, rather than silently re-indexing.

## 4. Details

### 4.1 Pinned CCIP module versions (`CL:go.mod:80-84`)
```
github.com/smartcontractkit/chainlink-ccip v0.1.1-solana.0.20260908155618-50f521d70e62
github.com/smartcontractkit/chainlink-ccip/chains/evm v0.0.0-20261001213322-a2d686f610ca
github.com/smartcontractkit/chainlink-ccip/chains/solana v0.0.0-20260908155618-50f521d70e62
github.com/smartcontractkit/chainlink-ccip/chains/solana/gobindings v0.0.0-20260908155618-50f521d70e62
github.com/smartcontractkit/chainlink-ccv v0.16.0
```

### 4.2 Head tracker finality (`FW:chains/heads/tracker.go:496-520`, abridged)
```go
if t.config.FinalityTagEnabled() && !finalityTagBypass {
    latestFinalized, err := t.client.LatestFinalizedBlock(ctx)
    ...
    if t.config.FinalizedBlockOffset() == 0 { return latestFinalized, nil }
    finalizedBlockNumber := max(latestFinalized.BlockNumber()-int64(t.config.FinalizedBlockOffset()), 0)
    return t.getHeadAtHeight(ctx, latestFinalized.BlockHash(), finalizedBlockNumber)
}
if t.instantFinality() { return currentHead, nil }
finalizedBlockNumber := max(currentHead.BlockNumber()-int64(t.config.FinalityDepth())-int64(t.config.FinalizedBlockOffset()), 0)
```

### 4.3 Log poller reorg beyond finality (`EVM:pkg/logpoller/log_poller.go:1485-1491`)
```go
if ourParent.BlockNumber <= dbLatestFinalizedBlockNumber {
    lp.lggr.Criticalw("Reorg greater than finality depth detected", "finalityTag", lp.useFinalityTag, ...)
    return nil, fmt.Errorf("%w: finalized block with hash %s is not parent of canonical block at height %d, ...", commontypes.ErrFinalityViolated, ...)
}
```

### 4.4 CCIP source read confidence (`CCIP:pkg/chainaccessor/default_accessor.go:332-340`)
```go
Key: consts.EventNameCCIPMessageSent,
Expressions: []query.Expression{
    query.Comparator(consts.EventAttributeDestChain, ...),
    query.Comparator(consts.EventAttributeSequenceNumber, ...),
    query.Confidence(primitives.Finalized),
},
```

### 4.5 Confidence mapping on EVM (`EVM:pkg/read/chain_reader.go:627-632`)
```go
mappings := map[primitives.ConfidenceLevel]evmtypes.Confirmations{
    primitives.Unconfirmed: evmtypes.Unconfirmed,
    primitives.Finalized:   evmtypes.Finalized,
}
```
(Chain-reader definitions may override via `ConfidenceConfirmations`, `EVM:pkg/config/types.go:107-109`; the CCIP configs in `contract_reader.go` set none.)

### 4.6 Execute offchain config (`CCIP:pluginconfig/execute.go:24-33,93-103`)
```go
InflightCacheExpiry commonconfig.Duration `json:"inflightCacheExpiry"`   // "If a reorg occurs and invalidates the execution, the messages become available again after expiry."
RootSnoozeTime commonconfig.Duration `json:"rootSnoozeTime"`            // "interval at which we check roots for executable messages"
MessageVisibilityInterval commonconfig.Duration `json:"messageVisibilityInterval"`
// Validate(): each of BatchGasLimit, InflightCacheExpiry, RootSnoozeTime, MessageVisibilityInterval == 0 -> "... not set"
```

### 4.7 Changeset defaults (`CL:deployment/ccip/changeset/globals/config.go:21-31,84-96`)
```go
PermissionLessExecutionThreshold  = 1 * time.Hour
RemoteGasPriceBatchWriteFrequency = 20 * time.Minute
TokenPriceBatchWriteFrequency     = 2 * time.Hour
BatchGasLimit               = 6_500_000
InflightCacheExpiry         = 1 * time.Minute
RootSnoozeTime              = 5 * time.Minute
TransmissionDelayMultiplier = 15 * time.Second
MaxCommitReportsToFetch     = 250
// DefaultExecuteOffChainCfg: MessageVisibilityInterval: 8 * time.Hour
```

### 4.8 Registered events (`CL:core/capabilities/ccip/configs/evm/contract_reader.go:70-73,255-257`)
```go
// DestReaderConfig / OffRamp
GenericEventNames: []string{ ExecutionStateChanged, CommitReportAccepted }
// SourceReaderConfig / OnRamp
GenericEventNames: []string{ consts.EventNameCCIPMessageSent }
// every ContractPollingFilter: Retention = DefaultCCIPLogsRetention = 30 * 24 * time.Hour (:39)
```

### 4.9 Contract versions the tooling names (`CL:deployment/ccip/shared/types.go:10-17`)
```go
// Legacy
CommitStore   ContractType = "CommitStore"
PriceRegistry ContractType = "PriceRegistry"
RMN           ContractType = "RMN"
// Legacy v1.5 datastore aliases (same bindings as OnRamp/OffRamp @ v1.5.0; matches on-chain typeAndVersion).
EVM2EVMOnRamp  ContractType = "EVM2EVMOnRamp"
EVM2EVMOffRamp ContractType = "EVM2EVMOffRamp"
```

## 5. Licences

- `chainlink` root `LICENSE` (`CL:LICENSE:5-18`): MIT by default; Business Source License 1.1 with Change Date May 23, 2027 and Change License MIT for `/contracts/src/v0.8/ccip`, `/core/gethwrappers/ccip`, `/core/services/ocr2/plugins/ccip` and `/core/capabilities/ccip`. Consequence: `core/capabilities/ccip` (the 1.6 integration) is BSL 1.1; `deployment/ccip/**` is NOT named in that list and so falls under "everything else = MIT" by the text of the file. Source files carry no per-file licence header that I saw (`core/capabilities/ccip` Go files have no SPDX/BSL line). Whether the Change Date or text has been amended for 2.0 is unknown.
- `chainlink-ccip` root `LICENSE` (5 lines, identical at `50f521d7` and `a2d686f6`): BSL 1.1, Change Date May 23, 2027, Change License MIT, for `commit`, `execute`, `internal`, `pkg`, `spec` only. It says nothing about `pluginconfig`, `chainconfig`, `chains/evm/gobindings`, `deployment`. `chains/evm/contracts/LICENSE.md` is a separate BSL 1.1 notice for "Cross-Chain Interoperability Protocol v2.0" (Change Date April 1, 2030, Change License MIT, additional use grant in `v2.0-CCIP-License-grants.md`), and the sampled `.sol` files carry `SPDX-License-Identifier: BUSL-1.1`. The generated Go bindings (`chains/evm/gobindings/generated/**`) carry only "Code generated - DO NOT EDIT" and no SPDX/licence line (checked `v1_6_0/onramp/onramp.go`).
- `chainlink-evm` `LICENSE` (193 lines): MIT, plus LGPL-3.0 for `./pkg/bindings/abigen` only. Wrappers in `gethwrappers/` are covered by the MIT default (no per-file header checked).
- `chainlink-ccv` `LICENSE` (local clone `8aa96bb6`, not the pinned `v0.16.0`): MIT default; BSL 1.1 (Change Date Jan 1, 2030, Change License MIT) for aggregator, indexer, protocol, common, deployment, build, verifier, executor, pricer.
- Not legal advice. Anyone redistributing code (as opposed to reading public chain data) should read the license texts directly; CCIP Sentinel as designed consumes only public RPC data and may keep its own ABIs.

## 6. Open questions

1. Real production data: nothing here names where the address book / datastore for mainnet lives. The tooling references the chainlink-deployments-framework datastore format only. Likely locations (a private Chainlink Labs deployments repo, and the public CCIP directory on docs.chain.link) are NOT referenced in this repo and are not verified by me.
2. Production values of the execute/commit offchain config (MessageVisibilityInterval is 8h in changeset defaults but 1h in test params; RootSnoozeTime, InflightCacheExpiry, RMN enablement per lane). These are posted on-chain in `CCIPHome` as the plugin offchain config and can be read via RPC; the repo only gives defaults.
3. Whether v2.76.0 operators run on these defaults, overrides via `CL_CHAIN_DEFAULTS` or explicit `[[EVM]]` TOML (cannot be known from the repo).
4. Binary release content: `v2.76.0` tag `go.mod` was read; I did not verify published docker images or that the tag is what Chainlink announced as the 2026-12-07 release (tag commit date is 2026-12-02).
5. The CCV (v2.0) verifier/executor behaviour in `chainlink-ccv@v0.16.0` (finality handling, per-message finality flag semantics, chain status/finalized height) was not read; only the node's call sites and one deployment helper (`finality.go`) were. The local `chainlink-ccv` clone is at a different commit.
6. Whether any chain-specific override for CCIP exists outside the defaults I read (for example `FinalizedBlockOffset` set by operators; `ConfidenceConfirmations` in relay configs supplied by the job spec's `relayConfigs` at runtime). The chain reader configs in the repo set none, but job-spec relay configs are runtime data.
7. Other EVM chains CCIP supports (Optimism-stack chains, zk-rollups, etc.) were out of scope; defaults for them are in the same directory (113 TOML files in `EVM:pkg/config/toml/defaults`).
8. Real finality wall-clock values (for example how long Ethereum's `finalized` tag lags head) are chain protocol facts not established by this repo; take those from chain documentation or measure them.
9. Claim 28 is an absence claim from two reader configs; other code paths (for example the execute plugin's own readers in chainlink-ccip) might poll additional events.
10. `chainlink-ccip` root module and `chains/evm` module are different commits (`50f521d7` vs `a2d686f6`); I read plugin code at the former and bindings/deployment at the latter, per the pins, but did not diff the plugin code between them.

## 7. Summary

- Node = CCIP 1.6 only. Legacy 1.5 OCR2 plugins (`core/services/ocr2/plugins/ccip`) are gone at the pin and at v2.76.0. The 1.6 OCR3 capability lives in `core/capabilities/ccip` (BSL 1.1). A separate verifier/executor job pair exists for the newer CCV line (chainlink-ccv v0.16.0). [claims 5-9]
- Pinned: chainlink-ccip root `50f521d70e62`, chains/evm `a2d686f610ca`, ccv v0.16.0; identical at pin and v2.76.0. Only chainlink-evm differs, and its per-chain defaults are byte-identical across the two. [1-4]
- Deployed evidence: none in repo. No production addresses, address-book or datastore data checked in; only the datastore schema (chain selector + type + semver + qualifier) and test sentinels. Production data must come from RPC (CCIPHome, Router, OnRamp/OffRamp registries) or the public CCIP directory. [13-14, 37]
- Contract versions tooling knows: 1.5.x (load/view, migration to 1.6 only), 1.5.1 pools, 1.6.0 core, 1.6.1/1.6.2 pools, FeeQuoter 1.6.x (v1_6_3 bindings); 2.0 bindings (`v2_0_0`) are imported but 2.0 deployment lives in chainlink-ccip/deployment. [10-12, 16]
- Events the node reads: source `OnRamp.CCIPMessageSent`; destination `OffRamp.CommitReportAccepted` and `ExecutionStateChanged` (+ method reads). Sentinel's core event set matches; plan extra filters for anything beyond these (for example `SkippedAlreadyExecutedMessage`, `RootRemoved`). [27-28]
- Finality is the dominant timing input. The commit plugin reads `CCIPMessageSent` at `Finalized` confidence = log poller finalized block = RPC `finalized` tag (minus `FinalizedBlockOffset`) where `FinalityTagEnabled`, else head minus `FinalityDepth`. A message is invisible to the DON until its source block is finalized. [25-26]
- Per chain (see section 3): tag-based finalization on Ethereum, Arbitrum, Base, OP, Avalanche, BSC and their testnets (offset 2 on Avalanche/Fuji/BSC); depth-based on Polygon only (FinalityDepth 500, HistoryDepth 2000). Fallback if absent: depth 50, tag off. [19-21, section 3]
- Sentinel policy hint: use the same rule per chain (RPC `finalized` tag where the node uses it, depth 500 for Polygon) and treat finality-violating reorgs as an alert state, because the node itself stops and demands manual repair there. [23-24]
- LogPollInterval: Eth 15s (fb), Arbitrum 1s, Base/OP 2s, Polygon 1s, Avalanche/BSC 3s. NoNewFinalizedHeadsThreshold (liveness of finalized head): Eth 9m, Base 15m/12m(Sepolia), OP 13m/15m(Sepolia), Polygon 6m, Avalanche 1m, BSC 45s, Arbitrum disabled. These make sensible "chain stalled" thresholds. [section 3]
- Offchain cadence defaults (deployer defaults, not proof of production): commit `DeltaRound` 2s (Eth 6s), report roughly every 2 rounds; exec `DeltaRound` 2s (Eth 5s), roughly every 3 rounds; `DeltaProgress` 120s. Gas price batch write 20m (Eth 2h), token price 2h (Eth 12h). Exec `RootSnoozeTime` 5m, `InflightCacheExpiry` 1m, `MessageVisibilityInterval` 8h (tests use 1h), `MaxCommitReportsToFetch` 250. RMN default off. [29-34]
- Practical consequences for expectations: after source finality, expect commit within a few OCR rounds (seconds to tens of seconds) unless `MaxMerkleRootsPerReport` or RMN is set on the lane; execute can lag by up to `RootSnoozeTime` (5m) when an exec attempt fails or a root is revisited; messages older than `MessageVisibilityInterval` are no longer picked up by the DON (manual execution path, `manualexechelpers`). These are inferences from defaults; verify per lane via on-chain `CCIPHome` offchain config. [30-31]
- Bindings: core CCIP Go bindings are imported from chainlink-ccip (`chains/evm/gobindings/generated/vX_Y_Z`); few are in-repo (`deployment/ccip/shared/bindings`). Generated files carry no licence header. Licences: chainlink core/capabilities/ccip = BSL 1.1 (change to MIT 2027-05-23); chainlink-ccip commit/execute/internal/pkg = BSL 1.1; v2.0 contracts BSL with change date 2030-04-01; chainlink-evm = MIT. Sentinel should not vendor this code; use own ABIs of the public events. [16-17, section 5]
- Biggest open risks: production per-lane config (MessageVisibilityInterval, RootSnoozeTime, RMN, per-message finality in CCIP 2.0) is on-chain and must be read at runtime; CCV (2.0) behaviour was not analysed here. [open questions 2, 5]
