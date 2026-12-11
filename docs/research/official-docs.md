# Official CCIP documentation, public data and public RPC probe

Researcher pass for CCIP Sentinel. Scope: official Chainlink CCIP docs and directory data, public APIs and their terms, and a light probe of keyless public RPC endpoints. All times UTC. Every claim is tagged `deployed` (directory data or the chain shows it), `documented` (official docs state it) or `unknown`.

**Headline finding: every lane between the candidate chains is on CCIP 2.0.0, not 1.5/1.6.** CCIP 2.0 has no on-chain commit step on the destination (no CommitStore, no `CommitReportsAccepted`). Verification happens offchain (Committee Verifier, Aggregator, Indexer), and the destination chain sees only `OffRamp.execute` → `ExecutionStateChanged`. The lifecycle "sent → source finality → committed on destination → executed" only fits 1.x lanes. See sections 4 and 5.

## 1. Sources

| Source | Pin / URL | Accessed |
|---|---|---|
| Official docs repo (sparse clone) | `smartcontractkit/documentation@45a34b6229d645b366e2bd3dc1d7ec4b4d49d2c4` | 2026-12-11 |
| Directory data | `documentation@45a34b62:src/config/data/ccip/v1_2_0/{mainnet,testnet}/{chains,lanes,verifiers,decom}.json` | 2026-12-11 |
| Docs repo LICENSE (fetched, outside the sparse set) | `https://raw.githubusercontent.com/smartcontractkit/documentation/45a34b6229d645b366e2bd3dc1d7ec4b4d49d2c4/LICENSE` | 2026-12-11 |
| Chain selector registry | `smartcontractkit/chain-selectors@2b14d81c19142f1a771f0541112686faf2a16c5e` | 2026-12-11 |
| CCIP Tools hub (API, SDK, CLI) | https://docs.chain.link/ccip/tools/ , https://docs.chain.link/ccip/tools/api/ , https://docs.chain.link/ccip/tools/llms.txt (it says "Generated: 2026-12-04") , https://docs.chain.link/ccip/tools/api/schemas/message | 2026-12-11 |
| CCIP API (one keyless GET for verification) | `https://api.ccip.chain.link/v2/messages/0x4b0673f53745f165b437973a98591e76f32b5e62cb8e8afb4055ebad156e09d1` | 2026-12-11T02:5xZ |
| CCIP Explorer (landing page only, footer links) | https://ccip.chain.link/ (redirects to /mainnet) | 2026-12-11 |
| Chainlink Foundation Terms of Service v6.0, "Effective August 18th 2026" (linked from chain.link/terms and from the CCIP Explorer footer) | https://chain.link/terms → https://vault.pactsafe.io/s/e8308c3d-97af-4f76-8e65-6072d90342ea/legal.html | 2026-12-11 |
| Brand assets page | https://chain.link/brand-assets | 2026-12-11 |
| Public RPC probe | endpoints in section 7 | 2026-12-11T02:45:41Z to 02:53:20Z, plus follow-ups to 03:00Z |

Citation format: `documentation@45a34b62:path:line`, `chain-selectors@2b14d81c:path:line`. Docs paths below are relative to `src/content/ccip/` unless they start with `src/`.

## 2. Claims

| # | Claim | Evidence | Status | Confidence |
|---|---|---|---|---|
| 1 | The chain selectors for all 12 candidate chains in the docs directory data match the chain-selectors registry exactly. | Section 3 table; `chain-selectors@2b14d81c:selectors.yml` lines 731, 941, 925, 735, 783, 949, 763, 389, 331, 315, 393, 252 | deployed | high |
| 2 | Every directed lane among the 7 candidate mainnets (42 lanes) and the 5 candidate testnets (20 lanes) lists OnRamp 2.0.0 and OffRamp 2.0.0. | `jq` over `v1_2_0/{mainnet,testnet}/lanes.json`; section 4 | deployed | high |
| 3 | In CCIP 1.6+/2.0 directory data, `lanes[A][B]` lists chain A's single OnRamp (A→B) and chain A's single OffRamp (B→A); both addresses live on chain A and repeat for every B. | Same address across all destinations of A; Ethereum Router `getOnRamp(arbitrum)` and `getOnRamp(optimism)` both return `0xc3423F3F…`; `typeAndVersion` of the OffRamp listed under `lanes["mainnet"]` answers on the Ethereum RPC | deployed | high |
| 4 | Across the whole mainnet directory, 694 of 784 directed lane entries are on 2.0.0, 88 on 1.6.0 and 2 on 1.5.0; no lane lists 1.5.1 or 1.6.x other than 1.6.0. | `jq` over `src/config/data/ccip/v1_2_0/mainnet/lanes.json` | deployed | high |
| 5 | Across the testnet directory, 360 of 440 entries are on 2.0.0, 71 on 1.6.0 and 9 on 1.5.0. | `jq` over `testnet/lanes.json` | deployed | high |
| 6 | On-chain `typeAndVersion()` returns "OnRamp 2.0.0", "OffRamp 2.0.0", "Router 1.2.0", "ARMProxy 1.0.0" for the Ethereum addresses in the directory; the same holds for Arbitrum and Sepolia. | `cast call … typeAndVersion()` on publicnode / arb1 RPC, 2026-12-11T02:45Z | deployed | high |
| 7 | The Ethereum Router still lists legacy OffRamps (EVM2EVMOffRamp 1.2.0 and 1.5.0, and OffRamp 1.6.0) for candidate source chains alongside the 2.0.0 OffRamp. | `Router.getOffRamps()` on Ethereum; `typeAndVersion` of `0xeFC4a18a…` (1.2.0) and `0xdf615eF8…` (1.5.0) | deployed | high |
| 8 | CCIP 2.0 messages emit `CCIPMessageSent(uint64 indexed destChainSelector, address indexed sender, bytes32 indexed messageId, …)` with topic0 `0x371bc2ff0a006f4ef863b1d27a065d4e9f938b6d883eb154572b4aea593b32cc`. | `v2/evm/api-reference/v2.0.0/events.mdx:40-49`, `onramp.mdx:319-325` (Receipt struct); `cast keccak` of the signature; every OnRamp log seen in the probe has this topic0 | deployed | high |
| 9 | CCIP 2.0 destination events are `ExecutionStateChanged(uint64 indexed sourceChainSelector, uint64 indexed messageNumber, bytes32 indexed messageId, MessageExecutionState state, bytes returnData)` on the OffRamp and `MessageExecuted` on the Router; there is no commit event. | `v2/evm/api-reference/v2.0.0/events.mdx:16-27, 63-84`; `v2/concepts/message-lifecycle.mdx:17-22` | documented | high |
| 10 | In CCIP 2.0, verification is offchain: Committee Verifier nodes sign, an Aggregator assembles quorum, an Indexer collects attestations, then anyone may call `OffRamp.execute`. | `v2/concepts/message-lifecycle.mdx:17-22, 132-170, 176-182` | documented | high |
| 11 | CCIP 2.0 waits for full source-chain finality by default; Faster-Than-Finality (FTF) is opt-in at every layer. | `v2/concepts/execution-latency/finality-by-chain.mdx:152`; `v2/concepts/execution-latency/ftf.mdx:28-42` | documented | high |
| 12 | The `WAIT_FOR_SAFE_FLAG` finality mode is reserved and "not yet an activated choice". | `v2/concepts/execution-latency/ftf-dapps.mdx:57-63` | documented | high |
| 13 | Documented time to finality: Ethereum ~12.8 min, Arbitrum 17 min, Base 18 min, OP Mainnet 20 min, Polygon 17 min with block depth 500, Avalanche < 1 s, BNB Chain 5 s. | `v2/concepts/execution-latency/finality-by-chain.mdx:30,32,33,38,49,76,79` | documented | high |
| 14 | The older v1 page gives Ethereum as 15 minutes (not ~12.8). | `v1/ccip-execution-latency.mdx:143` | documented | high |
| 15 | No official finality value is documented for any candidate testnet. | Neither finality table lists testnets | unknown | high |
| 16 | The CCIP 2.0 default executor retries a FAILURE within a configured window, "currently 8h". | `v2/concepts/message-lifecycle.mdx:191` | documented | high |
| 17 | The v1 Smart Execution time window is "currently 8 hours"; after it a message is eligible for manual execution and, on 1.x ordered lanes, later messages wait. | `v1/concepts/manual-execution.mdx:82` | documented | high |
| 18 | Any account may manually execute a CCIP 2.0 message; it needs the encoded message, the required CCV attestations and destination gas. | `v2/concepts/manual-execution.mdx:23, 335-337` | documented | high |
| 19 | A CCIP 2.0 message needs manual execution from `UNTOUCHED` (no executor, CCV not in Indexer, executor retry window expired) or `FAILURE` (execution reverted). | `v2/concepts/manual-execution.mdx:45-61` | documented | high |
| 20 | `MessageExecutionState` is UNTOUCHED=0, IN_PROGRESS=1, SUCCESS=2, FAILURE=3; SUCCESS is final, FAILURE is retryable, and a failed retry reverts with `NoStateProgressMade`. | `v2/concepts/manual-execution.mdx:65-74`; `v2/concepts/message-lifecycle.mdx:280-284` | documented | high |
| 21 | An official public REST CCIP API exists at `https://api.ccip.chain.link/v2`; most endpoints need no key; intent endpoints "may require an x-api-key". | https://docs.chain.link/ccip/tools/api/ (Authentication section); one keyless GET returned HTTP 200 | documented | high |
| 22 | The API message `status` values are SENT, SOURCE_FINALIZED (1.x only), COMMITTED (1.x), BLESSED (1.x), UNCONFIRMED (1.x to TON), VERIFYING (2.0+), VERIFIED (2.0+), SUCCESS, FAILED. | https://docs.chain.link/ccip/tools/api/schemas/message | documented | high |
| 23 | The API documents no numeric rate limit; it only says "Please be mindful of rate limits". | https://docs.chain.link/ccip/tools/api/ ; `tools/llms.txt` has no rate-limit numbers | documented | medium |
| 24 | The Chainlink Foundation ToS forbids "any robot, spider, crawler, scraper, or other automated means or interface not provided by us" to access the Website or Services or to extract data. | ToS v6.0 section quoted in section 6 | documented | high |
| 25 | The same ToS forbids using the Website or Services "to develop, commercialize, license, or sell any product … that could, directly or indirectly, compete with the Services". | ToS v6.0, section quoted in section 6 | documented | high |
| 26 | The docs repo is MIT-licensed, "Copyright (c) 2026 SmartContract Chainlink Limited SEZC". | Docs repo LICENSE at 45a34b62 (fetched) | documented | high |
| 27 | chain-selectors is MIT-licensed ("Copyright (c) 2023 SmartContract"), Go module `github.com/smartcontractkit/chain-selectors`. | `chain-selectors@2b14d81c:LICENSE:1-3`, `go.mod:1` | documented | high |
| 28 | The Foundation's Trademark Guidelines allow descriptive use of marks only "when necessary to describe the subject matter" and forbid use implying affiliation or endorsement without written permission. | ToS v6.0, Trademark Guidelines section | documented | high |
| 29 | Directory data has no lane-level aggregate rate limit for candidate lanes; rate limits appear only per token under `supportedTokens[*].rateLimiterConfig.{in,out}`. | `jq` over `lanes.json` (`rateLimiterConfig` is null on all 62 candidate lanes); `src/config/data/ccip/types.ts:19-31` | deployed | high |
| 30 | Ethereum `finalized` trailed `latest` by 74 blocks / 888 s at 2026-12-11T02:45Z; Polygon PoS `finalized` trailed by 1 block on publicnode. | Probe, section 7 | deployed | high (point-in-time) |
| 31 | `eth_getLogs` is unusable without a key on bsc-dataseed (even 10 blocks), mainnet.base.org (429), arbitrum-one publicnode (403 "Archive requests require a personal token"), 1rpc.io (50-block cap), Avalanche official RPCs (100-block cap) and drpc free (100-block cap). | Probe, section 7 | deployed | high (point-in-time) |
| 32 | Ethereum→Arbitrum message `0x4b0673f5…` had API `deliveryTime` 915000 ms (15.25 min) with `finalityType` FINALIZED. | CCIP API response, 2026-12-11 | deployed | high (single sample) |

## 3. Chains

Directory data: `documentation@45a34b62:src/config/data/ccip/v1_2_0/mainnet/chains.json` (M) and `…/testnet/chains.json` (T); the line given is the start of the chain's block. Registry: `chain-selectors@2b14d81c:selectors.yml` (CS). The docs repo's own copy, `src/config/data/ccip/selectors.yml` (DS), matches too. Router and ARMProxy show `version` 1.2.0 / 1.0.0 in the data on every candidate chain. The data has no fee quoter for any candidate chain (`feeQuoter` appears on only one chain per environment), so the FeeQuoter column was read on-chain from `OnRamp.getDynamicConfig()` (status `deployed`). The CCV column comes from `verifiers.json`.

### Mainnets

| Chain (id) | Directory key (M line) | Selector (CS line / DS line) | Router 1.2.0 | ARMProxy (RMN) 1.0.0 | TokenAdminRegistry 1.5.0 | RegistryModule 1.6.0 | TokenPoolFactory | FeeQuoter 2.0.0 (on-chain) |
|---|---|---|---|---|---|---|---|---|
| Ethereum (1) | `mainnet` (1147) | 5009297550715157269 (731 / 639) | 0x80226fc0Ee2b096224EeAc085Bb9a8cba1146f7D | 0x411dE17f12D1A34ecC7F45f49844626267c75e81 | 0xb22764f98dD05c789929716D677382Df22C05Cb6 | 0x4855174E9479E211337832E109E7721d43A4CA64 | 0x3d8E30F9d31316C2870d93FAc6bDBF5deE23A274 (2.0.0) | 0x93669Cf8EabE869687544De34B453063fb23Bb69 |
| Arbitrum One (42161) | `ethereum-mainnet-arbitrum-1` (571) | 4949039107694359620 (941 / 847) | 0x141fa059441E0ca23ce184B6A78bafD2A517DdE8 | 0xC311a21e6fEf769344EB1515588B9d535662a145 | 0x39AE1032cF4B334a1Ed41cdD0833bdD7c7E7751E | 0x1f1df9f7fc939E71819F766978d8F900B816761b | 0x5c4b24A9c8B840399611f707bAaF1B1343054dE9 (2.0.0) | 0x0CD18bCDC13DB7465b2Ff5728Ca045aDeC1D182f |
| Base (8453) | `ethereum-mainnet-base-1` (595) | 15971525489660198786 (925 / 831) | 0x881e3A65B4d4a04dD529061dd0071cf975F58bCD | 0xC842c69d54F83170C42C4d556B4F6B2ca53Dd3E8 | 0x6f6C373d09C07425BaAE72317863d7F6bb731e37 | 0xAFEd606Bd2CAb6983fC6F10167c98aaC2173D77f | 0x8cE19F73e85a68490e08c89b510215Ca71B0F2B8 (2.0.0) | 0x0352750e6e37e3af39E314D26EB75b950eB3Cb62 |
| OP Mainnet (10) | `ethereum-mainnet-optimism-1` (739) | 3734403246176062136 (735 / 643) | 0x3206695CaE29952f4b0c22a169725a865bc8Ce0f | 0x55b3FCa23EdDd28b1f5B4a3C7975f63EFd2d06CE | 0x657c42abE4CD8aa731Aec322f871B5b90cf6274F | 0xAFEd606Bd2CAb6983fC6F10167c98aaC2173D77f | 0x22c728125dba77774260B9c4968608513CD19112 (2.0.0) | 0x8550D589fC38f3DB8eB9c8C6dcB55Ae49949D773 |
| Polygon PoS (137) | `matic-mainnet` (1175) | 4051577828743386545 (783 / 695) | 0x849c5ED5a80F5B408Dd4969b78c2C8fdf0565Bfe | 0xf1ceAa46D8d13Cac9fC38aaEF3d3d14754C5A9c2 | 0x00F027eA6D0fb03256A15E9182B2B9227A4931d8 | 0xc751E86208F0F8aF2d5CD0e29716cA7AD98B5eF5 | 0x170dC4442624D564D357B9F8f2B0f67e6308ef3e (2.0.0) | 0x03D19033AdA17750D5BC2d8E325337D0748F9FEF |
| Avalanche C (43114) | `avalanche-mainnet` (165) | 6433500567565415381 (949 / 855) | 0xF4c7E640EdA248ef95972845a62bdC74237805dB | 0xcBD48A8eB077381c3c4Eb36b402d7283aB2b11Bc | 0xc8df5D618c6a59Cc6A311E96a39450381001464F | 0x76Aa17dCda9E8529149E76e9ffaE4aD1C4AD701B | 0x172f94f347c6762C9bf21ABb90eA6683CB90fc96 (2.0.0) | 0x2e8E3519f9554C278E79F2Ae17E0530587b42827 |
| BNB Smart Chain (56) | `bsc-mainnet` (357) | 11344663589394136015 (763 / 671) | 0x34B03Cb9086d7D758AC55af71584F81A598759FE | 0x9e09697842194f77d315E0907F1Bda77922e8f84 | 0x736Fd8660c443547a85e4Eaf70A49C1b7Bb008fc | 0x47Db76c9c97F4bcFd54D8872FDb848Cab696092d | 0xa0c6066147a30348102A582D8D2513fEdB8B0a91 (2.0.0) | 0x6CC42281f209C3E24D5316B3b9Ee981B943e708A |

Ethereum also lists `ccipHome` 0x76a443768A5e3B8d1AED0105FC250877841Deb40 (1.6.0). The registry uses different names from the directory keys: `ethereum-mainnet`, `polygon-mainnet`, `binance_smart_chain-mainnet`.

Mainnet CCVs (`mainnet/verifiers.json`; lines: mainnet 502, arb 226, base 241, op 313, matic 523, avax 62, bsc 143):
- Chainlink Committee Verifier (default, committee, 2.0.0) `0x2CaAfd3B4Cf606220580c885Bd2B448FB93dC03b` on all 7. On-chain `typeAndVersion` = "VersionedVerifierResolver 2.0.0" (Ethereum).
- CCTP verifier `0xBfD2109d3ff5b6f09281BDb52ca6b56D7Bb1ff12` on all except BSC.
- Lombard verifier `0xd314336866369adf98EDC14F95Ed05eD87CC74A8` on Ethereum, Base, Avalanche, BSC.

### Testnets

| Chain (id) | Directory key (T line) | Selector (CS line / DS line) | Router 1.2.0 | ARMProxy 1.0.0 | TokenAdminRegistry 1.5.0 | RegistryModule 1.6.0 | TokenPoolFactory | FeeQuoter (on-chain) |
|---|---|---|---|---|---|---|---|---|
| Sepolia (11155111) | `ethereum-testnet-sepolia` (471) | 16015286601757825753 (389 / 366) | 0x0BF3dE8c5D3e8A2B34D2BEeB17ABfCeBaf363A59 | 0xba3f6251de62dED61Ff98590cB2fDf6871FbB991 | 0x95F29FEE11c5C55d26cCcf1DB6772DE953B37B82 | 0xa3c796d480638d7476792230da1E2ADa86e031b0 | 0x2067C0444F9dc58cFB33B095279A28886562f169 (1.5.1) | 0x8632C3025FAFdD85A299211FD5838b5fBE2df816 |
| Arbitrum Sepolia (421614) | `ethereum-testnet-sepolia-arbitrum-1` (523) | 3478487238524512106 (331 / 310) | 0x2a9C5afB0d0e4BAb2BCdaE109EC4b0c4Be15a165 | 0x9527E2d01A3064ef6b50c1Da1C0cC523803BCFF2 | 0x8126bE56454B628a88C17849B9ED99dd5a11Bd2f | 0xaD417c0611dBD225471D31F056b8B6beC1CBC153 | 0xFc28e82F5D0780CF6074D5331Ca34859F92e6E54 (1.5.1) | 0xEb4591Fdb4523432D97cbd842E45048d2Bcb6186 |
| Base Sepolia (84532) | `ethereum-testnet-sepolia-base-1` (547) | 10344971235874465080 (315 / 294) | 0xD3b06cEbF099CE7DA4AcCf578aaebFDBd6e88a93 | 0x99360767a4705f68CcCb9533195B761648d6d807 | 0x736D0bBb318c1B27Ff686cd19804094E66250e17 | 0x176ae8C6C11DD2c031B924CE1A0A43188035f3f6 | 0x28E1D991F537b06e46027a86295e3FD2647aE139 (2.0.0) | 0x892AF4440ce5637f8eee142b45f52b4946fc841F |
| OP Sepolia (11155420) | `ethereum-testnet-sepolia-optimism-1` (691) | 5224473277236331295 (393 / 370) | 0x114A20A10b43D4115e5aeef7345a1A71d2a60C57 | 0xb40A3109075965cc09E93719e33E748abf680dAe | 0x1d702b1FA12F347f0921C722f9D9166F00DEB67A | 0x6AfeDdaE519bA02985B4DD027b3f22298e1D828D | 0x9a854F6E0f219EA67acAef591AfB7DE3A5725956 (2.0.0) | 0x0372Eec1c0579A1a8ACaFf4e995c38F0fb75ef75 |
| Avalanche Fuji (43113) | `avalanche-fuji-testnet` (141) | 14767482510784806043 (252 / 235) | 0xF694E193200268f9a4868e4Aa017A0118C9a8177 | 0xAc8CFc3762a979628334a0E4C1026244498E821b | 0xA92053a4a3922084d992fD2835bdBa4caC6877e6 | 0xefa93f3312840683893DbdeB3d53359b2d948F50 | 0x4d6C00fAC5F049d09B2ee11EaCa28Df1D4134F30 (2.0.0) | 0x20a66995d09c7ff7383f2270344073D15CB65E99 |

Sepolia also lists `ccipHome` 0xb35E0c8382d8F02D250D04DD8bf3bb3f91e900e8 (1.6.0). The registry name for Fuji is `avalanche-testnet-fuji`. Testnet Committee Verifier `0x8f3ee3c77D2B27c32306a89D367654F959Db223D` is on all 5 (`testnet/verifiers.json` lines: sepolia 200, arbsep 236, basesep 257, opsep 323, fuji 56). CCTP `0xE57C834a…` is on all 5. Lombard `0xB55bCa19…` is on Sepolia, Base Sepolia and Fuji. A "Succinct" zk verifier is on Sepolia (`0x901873c2…`) and Arbitrum Sepolia (`0x54Be0408…`).

## 4. Lanes and deployed versions

### Semantics of the lane data (deployed, high)
`LanesConfig = { [sourceChain]: { [destinationChain]: LaneConfig } }` (`src/config/data/ccip/types.ts:19-35,126-128`). For 1.6/2.0, `lanes[A][B].onRamp` is A's OnRamp (A→B) and `lanes[A][B].offRamp` is **A's** OffRamp, which receives B→A. Both addresses repeat for every B. Evidence: the OffRamp listed under `lanes["mainnet"][*]` (0x408428bc…) answers `typeAndVersion` = "OffRamp 2.0.0" on the Ethereum RPC, and the Ethereum Router `getOffRamps()` maps every candidate source selector to it. The same layout holds for the 1.5.0 entries: `lanes.mainnet["cronos-zkevm-mainnet"]` = OnRamp 0x8b858ED2… ("EVM2EVMOnRamp 1.5.0") and OffRamp 0xcdcA3F3a… ("EVM2EVMOffRamp 1.5.0"), both on Ethereum.

So for a lane A→B, Sentinel reads `CCIPMessageSent` from `lanes[A][B].onRamp` on A, and `ExecutionStateChanged` from `lanes[B][A].offRamp` on B.

### Mainnet: one OnRamp and one OffRamp per chain serve all candidate lanes (all 2.0.0)

| Chain | OnRamp 2.0.0 (on this chain) | OffRamp 2.0.0 (on this chain) | `enforceOutOfOrder` | lanes.json line of `lanes[chain]` |
|---|---|---|---|---|
| Ethereum | 0xc3423F3FB30857D9C14717b119884b1B63d250b7 | 0x408428bca0e24A25ac8baAc1b70f64AF257717c3 | false | 28338 |
| Arbitrum One | 0x7B73923E101950eFe098C2Eca74C8320b2813f48 | 0xD4ad79ed3372460F1e63Feb8fC41C3b757198C6e | absent | 10444 |
| Base | 0xF75bf16b03aaE98677926F0987F195A2153996B9 | 0x16E577f1724AE2598F9b43a52C19E6f67eE13808 | absent | 14992 |
| OP Mainnet | 0xcBfaAbCb95358817d2FE859f1ca223Cf83FaE199 | 0x4Ef20b2071ecc7653d5Ba12e758383d1542cFD90 | false | 23785 |
| Polygon PoS | 0x7b8C563e2b29c2D194Bc8D18092684420aa47bBE | 0xbb1E3552baDC3498638D20D0b6903aFc432c7253 | absent | 39380 |
| Avalanche C | 0xa556c22b7F73A15963813a9a0fDBA50f44fe5cf9 | 0x65D04D8dA1405b50d3508aaF94e1B6F5f1A3895C | absent | 955 |
| BSC | 0x84a0797B31Ac0d3E1D06157663dd4b18cFFdA188 | 0x4914044f8d787bd5DC7528f00775D850dC54477e | absent | 6043 |

All 42 directed pairs among these 7 chains exist in the data. Line of each pair entry (`documentation@45a34b62:src/config/data/ccip/v1_2_0/mainnet/lanes.json`):
avax→bsc 1100, avax→arb 1280, avax→base 1572, avax→op 2166, avax→eth 2406, avax→polygon 2950; bsc→avax 6124, bsc→arb 6554, bsc→base 6902, bsc→op 7560, bsc→eth 7818, bsc→polygon 8908; arb→avax 10501, arb→bsc 10915, arb→base 11283, arb→op 12307, arb→eth 12789, arb→polygon 14005; base→avax 15105, base→bsc 15867, base→arb 16349, base→op 17387, base→eth 17937, base→polygon 19349; op→avax 23797, op→bsc 23894, op→arb 23946, op→base 24225, op→eth 24703, op→polygon 25080; eth→avax 28683, eth→bsc 29697, eth→arb 31032, eth→base 32249, eth→op 34455, eth→polygon 35951; polygon→avax 39401, polygon→bsc 39603, polygon→arb 39849, polygon→base 40071, polygon→op 40485, polygon→eth 40711.

Supported tokens per pair (count of `supportedTokens` keys; each token carries `rateLimiterConfig.in/out` with `capacity`, `isEnabled`, `rate`): eth↔base 100, eth↔arb 86, eth↔bsc 77, arb↔base 53, eth↔avax 38, bsc↔base 31, eth↔polygon 28, eth↔op 26, bsc↔arb 24, avax↔base 22, base↔polygon 23, avax↔arb 20, base↔op 20, arb↔op 19, bsc↔polygon 16, arb↔polygon 15, avax↔bsc 12, avax↔polygon 10, avax↔op 6, op↔polygon 6, bsc↔op 2. The counts are symmetric per pair. No candidate lane has a lane-level `rateLimiterConfig`, and there is no `commitStore` field anywhere in the data (2.0 has none).

### Testnet (all 20 candidate pairs, all 2.0.0)

| Chain | OnRamp 2.0.0 | OffRamp 2.0.0 | `enforceOutOfOrder` | line |
|---|---|---|---|---|
| Sepolia | 0x8dcf17f298c881A547D91ca4aA3C2AD7568C6777 | 0xc6A246A9AcdAaE651708706494720F79C3E5d0A1 | absent | 2167 |
| Arbitrum Sepolia | 0x6B9a7cF69F90Ae2659bfe3069fba5Aa308A48cC4 | 0xC93218EB7B778bC0c13E5296140C8E4Fa1C440DA | false | 4313 |
| Base Sepolia | 0xA33b221A8427739c76f631a995ca60544bEdD632 | 0xa137536A3BFd81aD6f090981268b8C2818451d41 | false | 5120 |
| OP Sepolia | 0x34D8928CdB7701cBCb828FAA76Ab9CEF33E0443a | 0x120aa504c443Aa02AC14BEFd7191f0afD7E31530 | absent | 6276 |
| Avalanche Fuji | 0x8DBCd8BBbF832c65b4a1A927eD88B92A47bd06E4 | 0xA4dbEa3d88311EdC1D76Faa6342A39fe4D5102Be | absent | 501 |

Pair lines (`…/testnet/lanes.json`): fuji→sep 556, fuji→arbsep 624, fuji→basesep 678, fuji→opsep 772; sep→fuji 2338, sep→arbsep 2762, sep→basesep 2830, sep→opsep 3068; arbsep→fuji 4379, arbsep→sep 4461, arbsep→basesep 4541, arbsep→opsep 4634; basesep→fuji 5170, basesep→sep 5291, basesep→arbsep 5374, basesep→opsep 5508; opsep→fuji 6303, opsep→sep 6383, opsep→arbsep 6437, opsep→basesep 6491. Supported tokens per pair: 3 to 5.

### Version census across the whole directory (deployed, high)

| | Directed lane entries: 2.0.0 | 1.6.0 | 1.5.1 | 1.5.0 | Distinct OnRamp contracts (2.0.0 / 1.6.0 / 1.5.0) |
|---|---|---|---|---|---|
| Mainnet (784 entries, 77 chains) | 694 (88.5%) | 88 | 0 | 2 | 58 / 24 / 2 |
| Testnet (440 entries, 65 chains) | 360 (81.8%) | 71 | 0 | 9 | 55 / 22 / 9 |

- Mainnet 1.6.0 lanes are mostly to and from non-EVM families: Solana 30 entries, Aptos 14, TON 2, plus single entries on many chains. On candidate chains the 1.6.0 lanes are only those to Aptos, Solana and TON. Example: Ethereum OnRamp `0x913814782144864e523C3FdB78E3ca25D2c2aeCa` → "OnRamp 1.6.0" and OffRamp `0x26d3681DfC9E4c8C79cfbf461adec8A21d5d73C5` → "OffRamp 1.6.0" on-chain.
- The only mainnet 1.5.0 lanes are Ethereum ↔ Cronos zkEVM.
- The data labels versions only as 1.5.0, 1.6.0 and 2.0.0. The docs repo also carries error/event references for 1.6.1–1.6.3 (`src/config/data/ccip/errors/v1_6_1..v1_6_3`), so a "1.6.0" label may cover patch versions. Unknown; check `typeAndVersion` per contract.
- `decom.json` lists decommissioned chains (for example Blast, Kroma, Polygon zkEVM). None is a candidate.

### On-chain confirmations (`typeAndVersion()`, 2026-12-11T02:45Z)
| Address | Chain | Result |
|---|---|---|
| 0x80226fc0…6f7D | Ethereum | Router 1.2.0 |
| 0xc3423F3F…50b7 | Ethereum | OnRamp 2.0.0 |
| 0x408428bc…17c3 | Ethereum | OffRamp 2.0.0 |
| 0x411dE17f…5e81 | Ethereum | ARMProxy 1.0.0 |
| 0x93669Cf8…Bb69 | Ethereum | FeeQuoter 2.0.0 |
| 0x8b858ED2…17ec / 0xcdcA3F3a…D7e4 | Ethereum | EVM2EVMOnRamp 1.5.0 / EVM2EVMOffRamp 1.5.0 |
| 0x141fa059…DdE8 / 0x7B73923E…3f48 / 0xD4ad79ed…8C6e | Arbitrum | Router 1.2.0 / OnRamp 2.0.0 / OffRamp 2.0.0 |
| 0x0BF3dE8c…3A59 / 0x8dcf17f2…6777 / 0xc6A246A9…d0A1 | Sepolia | Router 1.2.0 / OnRamp 2.0.0 / OffRamp 2.0.0 |

Router checks: Ethereum `getOnRamp(4949039107694359620)` and `getOnRamp(3734403246176062136)` both return 0xc3423F3F…; Sepolia `getOnRamp(3478487238524512106)` returns 0x8dcf17f2…. Ethereum OnRamp `getStaticConfig()` = (5009297550715157269, rmnRemote 0x411dE17f… [the ARMProxy], maxUSDCentsPerMessage 1000000, TokenAdminRegistry 0xb22764f9…).

Ethereum `Router.getOffRamps()` still holds, for each candidate source, an EVM2EVMOffRamp 1.2.0, an EVM2EVMOffRamp 1.5.0 (for example Arbitrum: 0xeFC4a18a… 1.2.0, 0xdf615eF8… 1.5.0) and, for Arbitrum and Base, the 1.6.0 OffRamp 0x26d3681D…, next to the 2.0.0 OffRamp. Legacy ramps are still authorized, so older 1.x messages can still execute. The architect should decide whether Sentinel indexes legacy ramps.

## 5. Finality and timing as documented

### Source-chain finality per candidate chain

| Chain | CCIP 2.0 page: method / time (`v2/concepts/execution-latency/finality-by-chain.mdx`) | v1 page (`v1/ccip-execution-latency.mdx`) | Observed `latest − finalized` (section 7) |
|---|---|---|---|
| Ethereum | "Finality tag" / "~12.8 minutes" (line 49) | Finality tag / "15 minutes" (143) | 74–76 blocks, 888–912 s |
| Arbitrum | "Finality tag" / "17 minutes" (30) | same (128) | ~3,800 blocks, 1,105–1,121 s |
| Base | "Finality tag" / "18 minutes" (33) | same (131) | ~5,000 blocks, ~1,007–1,022 s (blocks ≈ 0.2 s) |
| OP Mainnet | "Finality tag" / "20 minutes" (76) | "OP" Finality tag / 20 minutes (156) | ~515 blocks, 1,026–1,042 s |
| Polygon PoS | "Block depth (500 blocks)" / "17 minutes" (79) | same (157) | finality tag gap 1 block on publicnode, 474 blocks on 1rpc (inconsistent) |
| Avalanche | "Finality tag" / "&lt; 1 second" (32) | same (130) | 3–5 blocks, 3–6 s |
| BNB Chain | "Finality tag" / "5 seconds" (38) | "BNB" same (135) | −2 blocks (load-balancer skew) |
| Testnets (all 5) | not listed | not listed | Sepolia 65 blk / 864 s; Arb Sepolia ~3,100 blk / ~990 s; Base Sepolia ~5,100–7,100 blk / 1,024–1,429 s; OP Sepolia 543–759 blk / 1,086–1,518 s; Fuji 4 blk / 5–7 s |

Quoted context: "By default, CCIP 2.0 waits for full source-chain finality before validating messages, producing attestations, and executing messages on the destination chain. … Faster-Than-Finality is opt-in." (finality-by-chain.mdx:152). The table caveat: "The values below can change as supported blockchains and protocol implementations evolve." (line 20). Block depth: "When a finality tag isn't usable, CCIP instead waits for a sufficient number of successive blocks" (line 160).

Implication: for Polygon, Sentinel should model the documented CCIP policy (500-block depth, about 17 min), not the chain's own `finalized` tag. The tag was 1 block behind head on one endpoint.

### Faster-Than-Finality (FTF): status `documented`
- Opt-in at every layer: sender `requestedFinalityConfig` in `ExtraArgsV3`, token pool, every CCV, executor, and receiver `allowedFinalityConfig`; "All layers default to full finality (`WAIT_FOR_FINALITY_FLAG`)" (`v2/concepts/execution-latency/ftf.mdx:32-40`).
- "Legacy (V1) pools and receivers cannot opt into FTF" (ftf.mdx:30).
- Encoding: lower 16 bits are a block depth (1–65,535), `0` means full finality. `WAIT_FOR_SAFE_FLAG` (`0x00010000`) "is for _future protocol use, not yet an activated choice_" (`ftf-dapps.mdx:56-63`).
- If any layer rejects the mode, the send reverts or the OffRamp records FAILURE (ftf.mdx:42). A finality-mismatched message stays in FAILURE and every retry reverts `NoStateProgressMade` until the receiver config changes; "Waiting for the source chain to fully finalize does not unstick the message" (ftf-dapps.mdx:289).
- USDC via CCTP has its own FTF path; Circle's fast-transfer fee can make the delivered amount smaller than the amount sent (ftf-dapps.mdx:234-268).
- The API exposes `finality` and `finalityType` per message (seen: `finality: 0`, `finalityType: "FINALIZED"`). Sentinel should key its lateness thresholds on this field: an FTF message has a different expected latency.

### Message stages
**CCIP 2.0** (`v2/concepts/message-lifecycle.mdx:17-22`): "1. Send … 2. Verify: offchain attestation 3. Index … 4. Execute". On-chain observable: `CCIPMessageSent` on the source OnRamp, then `ExecutionStateChanged` on the destination OffRamp (and `MessageExecuted` on the destination Router). Verify and Index produce **no on-chain events**. Each lane has a monotonic `messageNumber` starting at 1 (lifecycle:100). `messageId = keccak256(encodedMessage)`.

**CCIP 1.x** (v1 execution-latency and manual-execution pages): source send → Committing DON waits for finality → Merkle root committed on the destination → blessed by RMN → Executing DON executes (`v1/concepts/manual-execution.mdx:39-44`).

**Explorer / API status names** (https://docs.chain.link/ccip/tools/api/schemas/message, accessed 2026-12-11): `SENT`, `SOURCE_FINALIZED` ("lane version 1.x only"), `COMMITTED` (1.x), `BLESSED` (1.x), `UNCONFIRMED` (1.x ANY to TON), `VERIFYING` (2.0+), `VERIFIED` (2.0+), `SUCCESS`, `FAILED` ("Message execution failed but can be manually retried"). The search filter collapses these to `PENDING` / `SUCCESS` / `FAILED`. The Explorer shows "Ready for manual execution" and a "Trigger Manual Execution" action (`v2/concepts/manual-execution.mdx:178`).

### End-to-end latency guidance
- No fixed end-to-end SLA is documented. The docs say latency "depends largely on the source chain's time to finality" (finality-by-chain.mdx:152). The v1 page lists finality, congestion and gas price as the factors (`v1/ccip-execution-latency.mdx:28-32`).
- The official latency source is the API endpoint `GET /lanes/latency`: "the NTILE-trimmed median message delivery latency … The top decile of slowest observations is excluded", in milliseconds, with an optional `numOfBlocks` ("Defaults to 0, which means full chain finality") (tools/llms.txt, `GET /lanes/latency`).
- One sample (deployed): Ethereum→Arbitrum message `0x4b0673f5…` sent 2026-12-10T20:55:35Z, executed 21:10:50Z on Arbitrum (tx `0x701b2817…`), API `deliveryTime` 915000 ms. That is roughly Ethereum's ~12.8 min finality plus about 2.5 min.

### Manual execution, windows, who may trigger
- 2.0: "Manual execution means that any account can execute a CCIP message on the destination chain. No special role or permission is required" (`v2/concepts/manual-execution.mdx:23`). Eligible states are `UNTOUCHED` (no executor chosen, required CCV not in Indexer, "Executor retry window expired") and `FAILURE` (lines 47-61). The default executor "retries on FAILURE within a configured window (currently 8h)" (`message-lifecycle.mdx:191`). Ordering: "`execute` does not enforce sender ordering" (manual-execution.mdx:339-341). Chainlink does not reimburse manual-execution gas (line 351).
- 1.x: "after the Smart Execution time window expires (currently 8 hours) … subsequent messages must wait for the first message to be processed to maintain the default sequence" (`v1/concepts/manual-execution.mdx:82`). "any EOA can manually execute a CCIP message that is eligible" (line 76).
- API: `GET /v2/messages/{id}` returns `readyForManualExecution`, "a convenience field that can be `false` even when a message is recoverable by direct execution" (manual-execution.mdx:88). `GET /v2/messages/{id}/execution-inputs` returns `encodedMessage`, `verifierAddresses`, `ccvData`, `verificationComplete` (lines 151-162).

### Execution failure
- "Any revert from `verifyMessage` fails the entire `executeSingleMessage` call. No tokens are released and the receiver is not called. The message ends in the FAILURE execution state, which is retryable." (`message-lifecycle.mdx:262`). The same applies to a `ccipReceive` revert (line 278).
- "A transaction receipt with status `1` can still record `FAILURE` inside the OffRamp. … to see an earlier failure followed by a later success, inspect `ExecutionStateChanged` events on the destination OffRamp." (`manual-execution.mdx:268`). So Sentinel must decode `state` from the event, not from the receipt status.

### Rate limits and service limits
- Token rate limits are token buckets (`capacity`, `rate`, `isEnabled`), outbound on the source pool and inbound on the destination pool. v2 pools add optional fast-finality buckets (`v2/evm/concepts/cross-chain-token/rate-limits/overview.mdx:41-76`). A transfer over the available capacity "is rejected until the bucket refills". Inbound limits should be about 5–10% above outbound (line 70). On execution, a rate-limit hit surfaces as `TokenHandlingError` (manual-execution.mdx:262).
- EVM service limits (2.0): data ≤ 32 KB, 1 token per message, token pool execution gas 90,000, message execution gas 15M on every candidate destination (`v2/evm/service-limits.mdx:22-44`).

## 6. Public APIs, tools and terms

| Tool | What is documented | Key? | Source |
|---|---|---|---|
| CCIP API v2 `https://api.ccip.chain.link/v2` | 16 REST endpoints, including `GET /messages/{id}`, `GET /messages` (filters: sender, receiver, chains, `status`, `sentAfter/Before`, ready-for-manual-exec, cursor pagination), `GET /messages/{id}/execution-inputs`, `GET /lanes`, `GET /lanes/latency`, verifiers, chains, tokens, analytics, intents. Page lists "License MIT". v1 marked "Deprecated". | "Most CCIP API endpoints are publicly accessible and do not require authentication. However, Intent-related endpoints may require an x-api-key header … Please be mindful of rate limits". No numeric limits documented. | https://docs.chain.link/ccip/tools/api/ , tools/llms.txt |
| CCIP SDK `@chainlink/ccip-sdk` v1.18.1 (TypeScript; EVM, Solana, Aptos, Sui, TON, Canton) | status, lane latency, manual exec; uses the CCIP API | no | https://docs.chain.link/ccip/tools/sdk/ ; source https://github.com/smartcontractkit/ccip-tools-ts |
| CCIP CLI `@chainlink/ccip-cli` v1.18.1 | `show <msgId or txHash>`, `laneLatency`, `manualExec` | no (needs your RPCs) | https://docs.chain.link/ccip/tools/cli/ ; `v2/concepts/manual-execution.mdx:92-111` |
| CCIP Explorer https://ccip.chain.link | "web interface for tracking the status of cross-chain messages"; search by Message ID; network and lane status | n/a (web UI) | `v2/tools-resources/ccip-explorer.mdx:12-19` |
| Aggregator / Indexer read APIs | Architecture says Aggregator "Results are publicly readable" (`v2/concepts/architecture/overview.mdx:248`). Indexer URLs appear in the data only for Canton (`https://indexer-1.ccip.chain.link`, `-2`; `mainnet/chains.json:394-397`). No public endpoint or schema is documented for EVM consumers. | unknown | — |

API probe (one request, 2026-12-11): `GET /v2/messages/0x4b0673f5…` returned HTTP 200 without a key. The response has fields `status`, `version` ("2.0.0"), `sequenceNumber`, `onramp`, `offramp`, `sendTimestamp`, `receiptTimestamp`, `deliveryTime`, `finality`, `finalityType`, `executor{address,status}`, `verifiers.items[]`, `readyForManualExecution` and others, plus an `x-request-id` header. No rate-limit headers were seen.

### Terms of use: operative sentences (Chainlink Foundation Terms of Service, Version 6.0, "Effective August 18th 2026"; linked as "Terms" from the ccip.chain.link footer and chain.link)
- Scope: the Terms "govern your use of our site located at chain.link and all associated sites (the 'Website') and our Services". "Services" includes "documentation, content, tools and services, including … APIs … software development kits … and information, documentation, reference contracts, code". "you" "includes any automated systems, software agents, bots or similar tools acting on your behalf".
- Prohibited, (viii): "use any robot, spider, crawler, scraper, or other automated means or interface not provided by us, to access the Website or Services or to extract data".
- Prohibited, (vi): "use the Website or Services for benchmarking or competitive analysis with respect to competitive or related products or services, or to develop, commercialize, license, or sell any product, service or technology that could, directly or indirectly, compete with the Services".
- Prohibited, (v): any use that could "overburden, or impair the functioning of the Website, Services or the Chainlink Network".
- Elsewhere the user agrees they "will not copy, replicate, or create derivative works of the Services or any component thereof".

Reading for Sentinel (not legal advice):
- Scraping the Explorer web UI is clearly excluded.
- The CCIP API is an interface "provided by us", so keyless programmatic calls are arguably within (viii). But clause (vi) (benchmarking or competing products) could be read to cover an observability service that measures CCIP latency. Treat the API as **optional cross-checking at low volume, not a data source the product depends on**, and get a legal read before shipping any API-backed feature.
- On-chain data read over third-party public RPCs and the MIT-licensed docs repo and chain-selectors data are outside the ToS's Services and are safe to rely on.
- Rely on (documented): the directory data (MIT), the chain-selectors registry (MIT), contract ABIs and event signatures from the v2.0.0 API reference, and on-chain state.
- Undocumented or unsafe to rely on: Aggregator and Indexer endpoints for EVM (no public contract), Explorer internal endpoints, numeric API rate limits, and the `ccip.chain.link/nops` page data.

## 7. Public RPC probe results

Probe window **2026-12-11T02:45:41Z – 02:53:20Z** (follow-up classification calls until about 03:00Z). Method: one request per call, 1.5 s pauses, User-Agent `rpc-probe/0.1`, no keys. Log probes used the chain's 2.0.0 OnRamp address over `[latest−N+1, latest]`. Batch = a 2-call JSON-RPC array (`eth_blockNumber`, `eth_chainId`). Gap = `latest − finalized` (blocks / seconds), measured from separate calls, so load-balanced endpoints can skew it.

| Chain | Endpoint | blockNumber | finalized | safe | latest−finalized | getLogs 1k | getLogs 10k | batch | Classification |
|---|---|---|---|---|---|---|---|---|---|
| Ethereum | ethereum-rpc.publicnode.com | ok | ok | ok | 74 / 888 s | ok (39 logs) | ok (952 logs; 7,200-block query also ok) | ok | **usable** |
| Ethereum | eth.drpc.org (no official Ethereum endpoint exists) | ok | ok | ok | 76 / 912 s | FAIL "ranges over 100 blocks are not supported on free plan" | same | ok | range limit (100) |
| Ethereum | 1rpc.io/eth | ok | ok (stale) | ok | 298 / 3,588 s | FAIL "eth_getLogs is limited to 0 - 50 blocks range" | same | ok | range limit (50); finalized appears cached |
| Ethereum | cloudflare-eth.com | FAIL -32046 "Cannot fulfill request" | FAIL | FAIL | — | — | — | FAIL | endpoint not serving |
| Ethereum | eth.llamarpc.com | HTTP 525 | — | — | — | — | — | — | endpoint down (TLS error at CDN) |
| Arbitrum One | arb1.arbitrum.io/rpc (official) | ok | ok | ok | 3,819 / 1,105 s | ok (0) | ok (2); 50,000-block queries ok | ok | **usable** |
| Arbitrum One | arbitrum-one-rpc.publicnode.com | ok | ok | ok | 3,869 / 1,121 s | FAIL 403 "Archive requests require a personal token" (also at 100 blocks) | same | ok | getLogs blocked without token |
| Base | mainnet.base.org (official) | ok | ok | ok | 5,033 / 1,007 s | FAIL 429 -32011 "request limit reached" (also at 100 blocks) | same | ok | getLogs rate-limited (persistent) |
| Base | base-rpc.publicnode.com | ok | ok | ok | 5,108 / 1,022 s | ok (0) | ok (2); 5×10k chunks ok | ok | **usable** |
| OP Mainnet | mainnet.optimism.io (official) | ok | ok | ok | 513 / 1,026 s | ok (2) | ok (5) | ok | **usable** |
| OP Mainnet | optimism-rpc.publicnode.com | ok | ok | ok | 521 / 1,042 s | ok (2) | FAIL 403 "Archive requests require a personal token" (8,000 ok) | ok | history-depth limit between 8k and 10k blocks |
| Polygon PoS | polygon-rpc.com (official) | FAIL 401 "API key disabled, reason: tenant disabled" | FAIL | FAIL | — | — | — | FAIL | no longer keyless |
| Polygon PoS | polygon-bor-rpc.publicnode.com | ok | ok | FAIL "safe block not found" | **1 / 1 s** | ok (0) | ok (6) | ok | **usable**; `safe` unsupported |
| Polygon PoS | 1rpc.io/matic | ok | ok | FAIL "safe block not found" | 474 / 711 s | FAIL 50-block cap | same | ok | range limit (50) |
| Avalanche C | api.avax.network (official) | ok | ok | ok | 3 / 3 s | FAIL "exceeds the maximum of 100 blocks" | same | ok | range limit (100) |
| Avalanche C | avalanche-c-chain-rpc.publicnode.com | ok | ok | ok | 5 / 6 s | ok (0) | ok (1) | ok | **usable** |
| BSC | bsc-dataseed.bnbchain.org (official) | ok | ok | ok | −2 (skew) | FAIL -32005 "limit exceeded" (also at 10 and 100 blocks) | same | ok | getLogs disabled |
| BSC | bsc-rpc.publicnode.com | ok | ok | ok | −2 (skew) | ok (0) | ok (7) | ok | **usable** |
| Sepolia | ethereum-sepolia-rpc.publicnode.com | ok | ok | ok | 65 / 864 s | ok (6) | ok (87) | ok | **usable** |
| Sepolia | sepolia.gateway.tenderly.co | ok | ok | ok | 81 / 1,056 s | ok (6) | ok (87) | ok | **usable** |
| Sepolia | sepolia.drpc.org | FAIL "chain is not available on free plan" | — | — | — | — | — | FAIL | not keyless |
| Sepolia | 1rpc.io/sepolia | ok | ok (stale) | ok | 142 / 1,836 s | FAIL 50-block cap | same | ok | range limit (50) |
| Arbitrum Sepolia | sepolia-rollup.arbitrum.io/rpc (official) | ok | ok | ok | 3,084 / 987 s | ok (0) | ok (0); 50k chunks ok | ok | **usable** |
| Arbitrum Sepolia | arbitrum-sepolia-rpc.publicnode.com | ok | ok | ok | 3,134 / 1,003 s | ok (0) | ok (0) | ok | **usable** |
| Base Sepolia | sepolia.base.org (official) | ok | ok | ok | 7,145 / 1,429 s | FAIL 413 "eth_getLogs is limited to a 200 range" | same | ok | range limit (200) |
| Base Sepolia | base-sepolia-rpc.publicnode.com | ok | ok | ok | 5,122 / 1,024 s | ok (0) | ok (0) | ok | **usable** |
| OP Sepolia | sepolia.optimism.io (official) | ok | ok | ok | 759 / 1,518 s | ok (0) | ok (0) | ok | **usable** |
| OP Sepolia | optimism-sepolia-rpc.publicnode.com | ok | ok | ok | 543 / 1,086 s | ok (0) | ok (0) | ok | **usable** |
| Avalanche Fuji | api.avax-test.network (official) | ok | ok | ok | 4 / 7 s | FAIL 100-block cap | same | ok | range limit (100) |
| Avalanche Fuji | avalanche-fuji-c-chain-rpc.publicnode.com | ok | ok | ok | 4 / 5 s | ok (0) | ok (0) | ok | **usable** |

Notes:
- No endpoint returned a rate-limit error on `eth_blockNumber` or block calls during the probe.
- The Base mainnet official 429 hit only `eth_getLogs`, even at 100 blocks, so it is a method-level throttle, not a range limit.
- On BSC, `finalized` and `safe` were above `latest` because successive calls hit different backends behind the load balancer. Read tags in one batch or tolerate skew.
- Observed block times: Base and Base Sepolia about 0.2 s; Arbitrum about 0.25–0.3 s; BSC about 0.45 s; Avalanche about 1 s; Polygon about 1.5 s; OP about 2 s; Ethereum and Sepolia about 12–13 s. Block-count windows for log scans therefore differ by about 60× between chains.
- publicnode's 403 "Archive requests…" appears at different depths per chain: Arbitrum fails even at head, OP between 8k and 10k blocks, Base fine at 50k. Treat it as a history-depth limit, not a rate limit.

## 8. Lanes with traffic and sample transactions

Method: `eth_getLogs` on the source 2.0.0 OnRamp filtered to topic0 `0x371bc2ff…`. Destinations are decoded from topic1 (`destChainSelector`) and messageIds from topic3. Window ending about 2026-12-11T02:47–02:58Z. Counts are for the window shown, not exact per-day rates.

| Lane | Window (blocks, span) | Messages | Endpoint |
|---|---|---|---|
| Ethereum → BSC | 26596882–26604081 (86,688 s ≈ 24.1 h) | 324 | ethereum publicnode |
| Ethereum → Base | same | 60 | same |
| Ethereum → Arbitrum | same | 31 | same |
| Ethereum → OP | same | 24 | same |
| Arbitrum → Ethereum | 531879816–532229815 (96,393 s ≈ 26.8 h) | 94 | arb1 official |
| BSC → Ethereum | 138605358–138645357 (18,005 s ≈ 5.0 h) | 31 | bsc publicnode |
| Base → Ethereum | 68784870–68834869 (10,000 s ≈ 2.8 h) | 3 | base publicnode |
| OP → Ethereum | 160629296–160679295 (99,998 s ≈ 27.8 h) | 9 | OP official |
| Polygon → BSC | 98794594–98834593 (60,000 s) | 8 | polygon publicnode |
| Avalanche → Ethereum | 102768360–102808359 (41,652 s) | 3 | avax publicnode |
| Sepolia → Base Sepolia | 12305757–12312956 (92,544 s ≈ 25.7 h) | 12 | sepolia publicnode |
| Sepolia → Fuji | same | 6 | same |
| Fuji → Sepolia | 62385788–62445787 (90,643 s ≈ 25.2 h) | 4 | fuji publicnode |
| Arbitrum Sepolia → Sepolia | 300,000 blocks (93,366 s) | 1 | arb-sepolia official |
| Base Sepolia, OP Sepolia → candidates | — | 0–1 | — |

### Recommended fixture lanes and samples (source tx hash, block, messageId)

**Mainnet A: Ethereum → BSC** (OnRamp 0xc3423F3F…, dest selector 11344663589394136015)
- 26604057 `0x677510f7d6e5d4dc6039d742a03e8ef18f0e465ccb4e61ee4d7db9f759732b9b` msg `0x4f2c9732869e43ba0dc2f5f6c29f6a7d79b234cdce4ac181993b74c01262ef60`
- 26603940 `0xe605b757ed7f4c1ca1e5a65a894cde0bd20efa411f79373df5bb0cdc8e24c1fb` msg `0x22f82e7b4ff2cd0f127442341c98d9b442f36750f9d5c4b003de8c814fbe11a4`
- 26603897 `0x7b15cc3d14a994694e160be2de47214a989b29749862db2109c49aa94154a9e6` msg `0x216f5eb276dc53c608e1c212c55f8d72fd0ad195936138269a587cad7080b8f5`
- 26603688 `0xf5b477f37a837f383267e5310b50effe1edc2b0a6836632fefe64fa0d7b83acf` msg `0x5e0a30e6d1d57eab50810d688df5196a4aae7e740ddcf27175f606f154d6e12f`
- 26603561 `0xa37a982863f24dbb0c5ac58b31d83fa600a568806a7d3e6259af8a12ee99a154` msg `0x8f6a0738584e365f5aa468fc0762e9150d08c0c61e2f540660026748f64cbe9a`

**Mainnet B: Arbitrum → Ethereum** (OnRamp 0x7B73923E…, dest 5009297550715157269)
- 532225268 `0xcbba9b1b8ccf1eaf679b1fa5ef90c68e33d65d8f78a999a4eeae11818f12c098` msg `0xa9ab5998f7fa5c7fb66289c90d3245f7bfd35bc54034b83b8a41362f0ddf37c6`
- 532219829 `0xffe32aed6752c42365cce95933775bb361ad7b0841a4b61aca10ea4986012ba2` msg `0x6487931608b41c0f2bcd09736c5a2ad5373d3ad58da3aa426e1165a80ab6d6c9`
- 532219287 `0x5ee2d87b89ef91f37af577c7a08e452e6aa1895d88a7c1dfee2dbb681bc97e5b` msg `0x7238aff1accb5aad8a33cd199fb7a9be9422e4711fbc6b899ece062b14d35f71`
- 532217639 `0xe5d08aba7a662c6ac91bcac7bf4d60fe7289ccb21676b41b173ac84cb0004b1a` msg `0x88df953eacc75fb15e2628bdf16fd4cc16c3bf5f181e2314a10451a7cabeb50a`
- 532204904 `0xf5dc03dfb989e6604f742d90947e6a62806aab5f5734b2dbeddcdc6b9042aacb` msg `0x0a8e99eb7fa09132c745614ecb9d94fe9925ad1a6a1d6eb1f8fda8e8e9bcd11e`

**Mainnet C: BSC → Ethereum** (OnRamp 0x84a0797B…, dest 5009297550715157269)
- 138639591 `0x4b42ac9c37ce5e84647bb962d51cb120c63354d7d354e748949329203a97e3d5` msg `0xf69d414b02416cc5a4bd0de0106ef0ca5ababd8b329ecd1459d568725ff1d96b`
- 138639468 `0x8187649990b956602e43f629ebdfbd232f426799fc22086eafd18c8adbe5bcfe` msg `0xbca18d759130deacfae4ed6b13de35b1448f049bf9db1fe7f94d6d4964a5c723`
- 138635675 `0x432028717e9e5f51b3cd9179c2b010b88b6cba9f0de54e856ab6fd583d5f5ab2` msg `0x773a12038c002b0e9174daf32facfc07e36c37673dc67c7ae506453d8c169768`
- 138633865 `0x5cca789812462f8087b26eca80fb293436c8dc6ef8f01ef3d507b89a0d9356c8` msg `0x3877223335c84294e08c722d83e1f4501069497d7213996d7d1d47002fb6a52d`
- 138633303 `0x77be678209eb10be7f3878f605ddbd1a2b14003e25a2217e01ebefa2bd322810` msg `0x96b62bd51aa0fed545305191f8b4188b8f9f558b702d52949975a455a5a41c17`

Extra mainnet sample with known outcome (API: SUCCESS, deliveryTime 915 s): **Ethereum → Arbitrum** block 26602329, tx `0x9618a5edf20fa9172bc3941b8d1cfba8aa7d5a631662a58a00aaafc302544ed8`, msg `0x4b0673f53745f165b437973a98591e76f32b5e62cb8e8afb4055ebad156e09d1`, sequenceNumber 2188, destination exec tx `0x701b2817557fbe85361efc1321bcc8ace2a1a2c2f765b8daf04cfa2537fe218e` at Arbitrum block 532159865. Other Ethereum→Arbitrum sends: 26603941 `0xff38df9d667170e25c894296376e7bc689cc58262eb3eb2bdc2e935dfa5dddcd`; 26603827 `0x67137ef2d6440b870cb83d8f55ef74cfe49fabfca3f85f12e65c319c1e40418b`; 26603203 `0xad28586eb1e5754d6c20d89e2d0896f053a38bd5a69eced03e0355fe3043fca6`.

**Testnet A: Sepolia → Base Sepolia** (OnRamp 0x8dcf17f2…, dest 10344971235874465080)
- 12312318 `0x2ddf19a31a3b676f10458250e960fcb920544d3dc060293c13acf09bc8b88e49` msg `0x3c6eb067f066c7b5a203dcc49b68c88f24a658e5716f3bd2dcdad5ddf695cbdd`
- 12312307 `0x4cac86343b9f3429bb2c37cc60e6ee39c8ad77243f2ed8fb731ef6e99abe3f3c` msg `0x2e2b57b9e46f3d3fba3bcf7de6307e3918b6aa02508fd47257e4ae576d11d6f1`
- 12312291 `0x5d99cd9065de1216ac546e0d01875ebf8ac338088fb0243321b3e5e74c18172a` msg `0x43f45acb68bf94b87482306a99f14916714a65206f36384eb1812cfeabddf916`
- 12312282 `0x683494fd7ce5a1ebdfdfc434a0995e02c418b1b2132d46f5e22ea02d01d11a93` msg `0x4965f47cd7cf99b3b05c27038f2059838215f33c319c917c6a94139dd970a4b4`
- 12311589 `0x73f8b90d15dce79236732cbcc84361b7234d7269815acde130bf2616c4ece5ad` msg `0x3997c4769d3eda9afd6dcb22cb6c2839dda63de09a427a156b9b39a054071f15`

**Testnet B: Sepolia → Avalanche Fuji** (dest 14767482510784806043)
- 12311482 `0x3b662cbe4e76d2be708de9f2379ffac5b42b33a5faa28ce7887811360f8c47d6` msg `0xfc760a551c1c984c19a180952849cafc03e553c2d10dc212bdfd6381c1b4521b`
- 12307678 `0x014c343f6020850634ab577c90d5ad87550c8e9679992089b911af613c2f34a8` msg `0x0e15bea6f1edafbde96a88bd0821189337cadad22589a3610de81d29bf396ac3`
- 12306265 `0x2cbe577614371b71fa04a362f473d505a2035d65599f4a892999593cb267aed0` msg `0x80f63526f904118550ea3d742143628b1d4161ba180b55377590f9200d491097`
- 12306209 `0xd580c950516c669607a136ca171b8ae5d4daaea971b0af100ca98cee7d2009a5` msg `0x62ad1ffdc05ac25a2f348a2e22448754321ed132f6f870eb18d9d372f1986abc`
- 12306093 `0xf0fc31ac5915437e1d922f6b2cc206eb0db7ce0d7961ba6bfcc4dda5bf70157f` msg `0x454a31cf654eefcff756258dd029a41552daa14ccb8a8bdc1385d0f23f05d19f`

Reverse direction for completeness, **Fuji → Sepolia** (OnRamp 0x8DBCd8BB…): 62427505 `0x480b18f363c05be3d5b5f3d4e23bd56fab9153cd1c2b42c7111d695986c6e054`; 62387435 `0x9f22f995438ba2a37eaaff3882a7e4e7f64504a2e47a47111ca3164fce8c9ea2`; 62387145 `0x6886627afcf506d94ceae8a92ec8f979e41c0fd3f5920fe2dbcd4d233636b561`; 62386814 `0x4668ba57c8713c0d9c5f8b35dfe36c68c9eb44aa68a996033a2d47fdfe6d5143`.

Only the Ethereum→Arbitrum sample's execution outcome was checked (through the API). The other samples' destination outcomes have not been checked.

## 9. Licences, attribution, trademark

- **Docs repo** (includes the directory JSON): MIT, "Copyright (c) 2026 SmartContract Chainlink Limited SEZC" (LICENSE at 45a34b62, fetched). The MIT condition: the copyright and permission notice "shall be included in all copies or substantial portions of the Software".
- **chain-selectors**: MIT, "Copyright (c) 2023 SmartContract" (`chain-selectors@2b14d81c:LICENSE:1-3`). Go module `github.com/smartcontractkit/chain-selectors` (`go.mod:1`, `go 1.21`), with the same MIT licence.
- **CCIP API spec**: the docs page states "License MIT" for the API (this likely refers to the OpenAPI document). The ToS still governs use of the service.
- **Attribution**: whether a handful of addresses and selectors (facts) counts as a "substantial portion" is a legal question (unknown). Low-cost safe practice: if Sentinel vendors or regenerates the JSON or YAML, ship both MIT notices in a `THIRD_PARTY_NOTICES` file and cite the source commit. If it uses the Go module, Go module licence tooling already carries the notice.
- **Trademark** (ToS v6.0, Trademark Guidelines; brand-assets page points there):
  - "You may also indicate the relationship of your products and services to the Foundation's mission and activities by using an accurate descriptive term in connection with your product or service. You may not use the Foundation's name and logo as a trademark for your products or services or in a manner that may cause confusion".
  - The guidelines prohibit, without prior written permission, using a Mark "in a manner that is likely to directly or indirectly imply either an affiliation with or an endorsement by the Foundation", "Using the Chainlink logo or any Foundation logo in your materials", "Using a mark similar enough to a Mark", and "Using the Foundation name or Marks as the visual focal point".
  - "descriptive uses … may be used only when necessary to describe the subject matter". Permission requests go to legal@chain.link.
  - Implication: a name like "CCIP Sentinel" puts "CCIP" in the product name. Whether "CCIP" is a registered Foundation mark is unknown. A README line such as "an independent monitor for Chainlink CCIP; not affiliated with or endorsed by Chainlink" fits the descriptive-use carve-out. Use no logos. "Chainlink" should not appear in the product name itself.

## 10. Open questions

1. Is there a public, documented read API for the Aggregator or Indexer on EVM lanes? The architecture says results are "publicly readable", but no URL or schema is published for EVM. Without it, Sentinel cannot independently observe the 2.0 "Verify" stage; it can only infer it.
2. Since 2.0 has no on-chain commit, what should Sentinel's "committed" stage become? Options: drop it; map it to API `VERIFIED` (subject to ToS); or infer it as "source finalized and not yet executed".
3. When did each candidate lane cut over from 1.6.0 (or 1.5.x) to 2.0.0? Historical backfill would need legacy ABIs (`EVM2EVMOnRamp` 1.5, `OnRamp` 1.6 plus `CommitReportAccepted`). Router `OnRampSet` logs would answer this. Not probed (large range).
4. Are "1.6.0" labels in the data exact, or do they cover 1.6.1–1.6.3 deployments? Check `typeAndVersion` per 1.6 contract if Sentinel supports 1.6 lanes.
5. Polygon: the docs say CCIP uses a 500-block depth (about 17 min), but the publicnode `finalized` tag was 1 block behind head while 1rpc showed 474 blocks. Which signal does CCIP 2.0's Committee Verifier actually use today? Documented: block depth 500.
6. No documented finality time exists for the candidate testnets. Thresholds there must be empirical.
7. The CCIP API has no numeric rate limits and no explicit automated-use policy beyond the ToS. Is the ToS clause (vi) on "competitive" products meant to cover independent monitors? This needs a legal or Chainlink answer before any API dependency.
8. Is "CCIP" a registered trademark of the Chainlink Foundation? Not checked against a trademark register.
9. The traffic figures are one snapshot. Base and OP mainnet lanes to candidates carried few messages (3–9 per window). Re-measure before choosing fixture lanes for alerting tests.
10. The destination execution outcome was confirmed only for the Ethereum→Arbitrum sample. The fixture pass should confirm each sample on the destination OffRamp (`ExecutionStateChanged`, topic0 `0x8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2` by `cast keccak` of the documented signature; this hash was not seen in logs).

## 11. Summary

1. All 42 mainnet and 20 testnet lanes among the candidate chains are on **CCIP 2.0.0** (OnRamp and OffRamp). Across the directory: mainnet 694/784 lanes on 2.0.0, 88 on 1.6.0 (mostly to non-EVM chains), 2 on 1.5.0; testnet 360/440, 71, 9.
2. Confirmed on-chain with `typeAndVersion` on Ethereum, Arbitrum and Sepolia (OnRamp/OffRamp 2.0.0, Router 1.2.0, ARMProxy 1.0.0, FeeQuoter 2.0.0).
3. **2.0 has no on-chain commit stage.** The chain shows only `CCIPMessageSent` (OnRamp, topic0 0x371bc2ff…) and `ExecutionStateChanged` (OffRamp, topic0 0x8c324ce1… by keccak of the documented signature; not yet seen in logs) plus Router `MessageExecuted`.
4. Verify and Index happen offchain (Committee Verifier of 16 operators → Aggregator → Indexer). There is no documented public EVM endpoint for them, so the "committed" state must be redefined.
5. Each 2.0 chain has one OnRamp and one OffRamp for all lanes. `lanes[A][B]` = A's OnRamp (A→B) plus A's OffRamp (B→A). Index A→B from `lanes[A][B].onRamp` on A and `lanes[B][A].offRamp` on B.
6. Chain selectors for all 12 chains match the chain-selectors registry. Full per-chain contract tables are in section 3.
7. The Ethereum Router still authorizes legacy 1.2.0, 1.5.0 and 1.6.0 OffRamps. Decide whether to index 1.x for backfill and in-flight messages; it needs 1.x ABIs and commit events.
8. Documented CCIP finality (default, full finality): Ethereum ~12.8 min (v1 page says 15), Arbitrum 17 min, Base 18 min, OP 20 min, Polygon 500-block depth / 17 min, Avalanche <1 s, BNB 5 s. Testnets are not documented.
9. FTF is opt-in at every layer. `WAIT_FOR_SAFE_FLAG` is not active. Per-message `finality` / `finalityType` must drive lateness thresholds.
10. Observed `latest − finalized` agrees with the docs: Ethereum 888 s, Arbitrum ~1,110 s, Base ~1,010 s, OP ~1,030 s, Avalanche ~5 s. On Polygon the `finalized` tag was 1 block behind head, so use CCIP's 500-depth rule, not the tag.
11. One sample: Ethereum→Arbitrum delivered in 915 s (finality plus about 2.5 min). The official latency figure is API `GET /lanes/latency`, a trimmed median in ms.
12. Manual execution: anyone may execute. A message is eligible when UNTOUCHED (no executor, CCV missing from Indexer, executor retry window of "currently 8h" expired) or FAILURE.
13. 2.0 has no ordering block. In 1.x, the 8 h Smart Execution window expiry blocks later messages on ordered lanes. Receipt status 1 can still mean FAILURE, so decode `state`.
14. The CCIP API (`api.ccip.chain.link/v2`) is official, mostly keyless and MIT-labelled. Statuses: SENT, SOURCE_FINALIZED, COMMITTED, BLESSED (1.x); VERIFYING, VERIFIED (2.0); SUCCESS, FAILED. No numeric rate limits are published.
15. The Chainlink Foundation ToS v6.0 forbids automated means "not provided by us" (no Explorer scraping) and use "to develop … any product … that could … compete with the Services". Use the API only for optional low-volume cross-checks, pending legal review.
16. Safe to rely on: on-chain data, the MIT directory JSON (docs repo, © 2026 SmartContract Chainlink Limited SEZC) and the MIT chain-selectors registry (Go module `github.com/smartcontractkit/chain-selectors`, © 2023 SmartContract). Ship both notices.
17. Trademark: descriptive use only, no logos, no implied affiliation. Add a "not affiliated with or endorsed by Chainlink" line; keep "Chainlink" out of the product name. Whether "CCIP" is a registered mark is unknown.
18. Usable keyless RPCs with `eth_getLogs` of at least 10k blocks: publicnode for Ethereum, Base, Polygon, Avalanche, BSC, Sepolia, Arbitrum Sepolia, Base Sepolia, OP Sepolia and Fuji; plus official Arbitrum, OP, Arbitrum Sepolia and OP Sepolia, and Tenderly Sepolia.
19. Broken or limited RPCs: polygon-rpc.com needs a key now; bsc-dataseed has getLogs disabled; mainnet.base.org returns 429 on getLogs; publicnode Arbitrum requires a token for getLogs; Avalanche official and drpc cap at 100 blocks, 1rpc at 50, Base Sepolia official at 200; cloudflare-eth and llamarpc were down.
20. Block times differ by about 60× (Base 0.2 s to Ethereum 12 s), so size scan windows per chain by time, not block count. BSC tags show load-balancer skew, so batch tag reads.
21. Busy fixture lanes: Ethereum→BSC (324 messages in 24 h), Arbitrum→Ethereum (94 in 27 h), BSC→Ethereum (31 in 5 h), Ethereum→Base (60 in 24 h). Testnet: Sepolia→Base Sepolia (12 in 26 h), Sepolia→Fuji (6 in 26 h). Five tx hashes per lane are in section 8.
22. Biggest open items: a public verify-stage signal for 2.0, the 1.x→2.0 cutover dates, the ToS reading for monitors, and testnet finality.
