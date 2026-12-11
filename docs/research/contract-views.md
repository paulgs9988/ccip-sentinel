# Contract views, curses and lane configuration: what can be read over JSON-RPC

Scope: the view functions, events and revert behaviour that an outside observer needs in order to discover the CCIP
contracts of a chain, to tell whether a lane is enabled or cursed, and to know what a curse looks like on chain. It
complements [chainlink-ccip.md](chainlink-ccip.md); where the two overlap they agree (its view-function table and
curse event rows were compared with the source for this note and no difference was found).

Everything here was read from the pinned clones on 2026-12-11 (see [SOURCES.md](SOURCES.md)). Nothing in this note was
read from a live chain: which contract sits behind a given proxy, and what a deployed contract answers, are facts the
service reads for itself at run time.

Citation shorthand:

- `ccip@v1.6.0:` = chainlink-ccip at tag `contracts-ccip-v1.6.0` (`e9476e9`); likewise `v1.6.1` (`bbab060`), `v1.6.2`
  (`0e3e0fc`), `v1.6.3` (`279b542`), `v1.6.4` (`bccdd15`) and `v2.0.0` (`c2c125c`). `ccip@main:` = `96d7617`.
- `C/` = `chains/evm/contracts/`, `D/` = `chains/evm/deployment/`, `G/` = `chains/evm/gobindings/generated/`.
- `ccv@main:` = chainlink-ccv `8aa96bb`; `node@develop:` = chainlink `9280b16`; `docs@main:` = documentation `45a34b6`.

Both protocol lines use the same paths under `C/`: the 1.6 sources exist only at the `v1.6.x` tags and the 2.0 sources
at the `v2.0.0` tag and on `main`. The tag in a citation is what says which version is meant.

Function selectors and event topics were computed locally (`cast sig`, `cast sig-event`) from the signatures read in the
Solidity, and agree with the ABIs in the generated bindings under `G/`.

Status values: **source** = read in released source; **inferred** = reasoning from what was read; **unknown** = could
not be established offline.

## 1. Router 1.2.0

`ccip@v2.0.0:C/Router.sol`, identical on `main`; the 1.6 tags carry the same ABI.

| Claim | Evidence | Status |
|---|---|---|
| `typeAndVersion()` (`0x181f5a77`) returns the string `"Router 1.2.0"`. | `:48` | source |
| `getOnRamp(uint64 destChainSelector) returns (address)`, selector `0xa8d87a3b`. For a destination without a lane it returns the zero address and does not revert. | `:215-218`; `:249` "We permit zero address as way to disable egress." | source |
| `getOffRamps() returns (OffRamp[])`, selector `0xa40e69c7`, where `struct OffRamp { uint64 sourceChainSelector; address offRamp; }`; ABI type `(uint64,address)[]`. | `:221`, `:43-46` | source |
| One source selector can have several OffRamps at once. | `:62-64` (a set of selector and address pairs) | source |
| `isOffRamp(uint64,address) returns (bool)`, selector `0x83826b2b`; `isChainSupported(uint64) returns (bool)`, selector `0xa48a9058`, is `s_onRamps[selector] != address(0)`. | `:233-236`, `:105-108` | source |
| `getArmProxy() returns (address)`, selector `0x5246492f`; the address is an immutable set at construction. | `:210-211`, `:73`, `:54` | source |
| The Router itself checks only the global curse, in `ccipSend` and `routeMessage`: `if (IRMN(i_armProxy).isCursed()) revert BadARMSignal();` (`BadARMSignal()` = `0xc1483715`). | `:305`, `:115`, `:165` | source |
| Lane events: `OnRampSet(uint64 indexed destChainSelector, address onRamp)` topic0 `0x1f7d0ec248b80e5c0dde0ee531c4fc8fdb6ce9a2b3d90f560c74acd6a7202f23`; `OffRampAdded(uint64 indexed sourceChainSelector, address offRamp)` `0xa4bdf64ebdf3316320601a081916a75aa144bcef6c4beeb0e9fb1982cacc6b94`; `OffRampRemoved(uint64 indexed sourceChainSelector, address offRamp)` `0xa823809efda3ba66c873364eec120fa0923d9fabda73bc97dd5663341e2d9bcb`. | `:33-35` | source |

## 2. `typeAndVersion()` strings of ramps

| Contract | String | Evidence | Status |
|---|---|---|---|
| OnRamp, tag v1.6.0 | `"OnRamp 1.6.0"` | `ccip@v1.6.0:C/onRamp/OnRamp.sol:109` | source |
| OffRamp, tag v1.6.0 | `"OffRamp 1.6.0"` | `ccip@v1.6.0:C/offRamp/OffRamp.sol:149` | source |
| OnRamp, tags v1.6.1 to v1.6.4 | `"OnRamp 1.6.2-dev"` | `ccip@v1.6.1:C/onRamp/OnRamp.sol:149`; `:146` at v1.6.2 to v1.6.4 | source |
| OffRamp, tags v1.6.1 to v1.6.4 | `"OffRamp 1.6.2-dev"` | `ccip@v1.6.1:C/offRamp/OffRamp.sol:214`; `:213` at v1.6.2 to v1.6.4 | source |
| OnRamp, tag v2.0.0 and `main` | `"OnRamp 2.0.0"` | `ccip@v2.0.0:C/onRamp/OnRamp.sol:149` | source |
| OffRamp, tag v2.0.0 and `main` | `"OffRamp 2.0.0"` | `ccip@v2.0.0:C/offRamp/OffRamp.sol:99` | source |

- No ramp source says 1.6.1, 1.6.3 or 1.6.4: four release tags carry `1.6.2-dev`. The official directory data label
  such lanes `"1.6.0"` (a bare version without a type, never with a suffix; `docs@main:src/config/data/ccip/types.ts:19-31`),
  so the directory's label is not the on-chain string.
- Other ramp types that exist in the clone: `"OnRampOverSuperchainInterop 1.6.2-dev"` and
  `"OffRampOverSuperchainInterop 1.6.2-dev"` (tags v1.6.1 to v1.6.4); `"ExecutorOnRamp 1.7.0-dev"`, `"CCVProxy
  1.7.0-dev"`, `"CCVAggregator 1.7.0-dev"` (tag v1.6.2 only). Legacy strings, seen only inside binding bytecode under
  `G/v1_2_0` and `G/v1_5_0`: `EVM2EVMOnRamp`, `EVM2EVMOffRamp` and `CommitStore`, each with `1.2.0` and with `1.5.0`.
- Parsing `<Type> <major>.<minor>.<patch>[-suffix]` is safe for every ramp string above, and it is how upstream parses
  them (`ccip@main:D/utils/common.go:27,38`; `node@develop:core/utils/typeandversion/type_and_version.go:16-21`). It is
  not safe for every contract: token pools at tags v1.6.3 and v1.6.4 report `"BurnMintTokenPool 1.6.x-dev"`
  (`ccip@v1.6.4:C/pools/BurnMintTokenPool.sol:17`).
- Directory counts (computed by script from `docs@main:src/config/data/ccip/v1_2_0/`): mainnet has 784 lane entries
  (694 `2.0.0`, 88 `1.6.0`, 2 `1.5.0`); testnet has 440 (360, 71, 9).

## 3. Ramp view functions

`getDestChainConfig`, `getSourceChainConfig`, `getStaticConfig`, `getDynamicConfig` and `getAllSourceChainConfigs` keep
their selectors across 1.6 and 2.0 while the return layout changes, and `getStaticConfig` also differs between OnRamp
and OffRamp. A caller must decode by `typeAndVersion()`. In both lines `rmnRemote` is the second field of an OnRamp's
static configuration and the third of an OffRamp's.

### 3.1 OnRamp 2.0.0 (`ccip@v2.0.0:C/onRamp/OnRamp.sol`)

| Function | Selector | Returns | Evidence |
|---|---|---|---|
| `getDestChainConfig(uint64)` | `0x6def4ce7` | struct `(address router, uint64 messageNumber, uint8 addressBytesLength, bool tokenReceiverAllowed, uint16 messageNetworkFeeUSDCents, uint16 tokenNetworkFeeUSDCents, uint32 baseExecutionGasCost, address defaultExecutor, address[] laneMandatedCCVs, address[] defaultCCVs, bytes offRamp)`; a zero struct, not a revert, for a destination never configured | `:674-677`, `:95-109` |
| `getStaticConfig()` | `0x06285c69` | `(uint64 chainSelector, address rmnRemote, uint32 maxUSDCentsPerMessage, address tokenAdminRegistry)` | `:583`, `:79-84` |
| `getDynamicConfig()` | `0x7437ff9f` | `(address feeQuoter, bool reentrancyGuardEntered, address feeAggregator)` | `:594`, `:88-92` |
| `getAllDestChainConfigs()` | `0x89933a51` | `(uint64[], DestChainConfig[])` | `:683` |
| `getExpectedNextMessageNumber(uint64)` | `0xe8d80861` | `uint64`; 1 when never configured | `:195` |

Enabled on the source side when `router != address(0)`: `:227` "Router address may be zero intentionally to pause, which
should stop all messages."; `:932-933` reverts `DestinationChainNotSupported`. Two more gates exist outside the OnRamp:
the FeeQuoter's own `isEnabled` per destination (`ccip@v2.0.0:C/FeeQuoter.sol:312`) and `Router.getOnRamp(dest)` naming
this OnRamp.

### 3.2 OffRamp 2.0.0 (`ccip@v2.0.0:C/offRamp/OffRamp.sol`)

| Function | Selector | Returns | Evidence |
|---|---|---|---|
| `getSourceChainConfig(uint64)` | `0xe9d68a8e` | struct `(address router, bool isEnabled, bytes[] onRamps, address[] defaultCCVs, address[] laneMandatedCCVs)`; zero struct when never configured | `:878-881`, `:78-84` |
| `getAllSourceChainConfigs()` | `0x5215505b` | `(uint64[] sourceChainSelectors, SourceChainConfig[] sourceChainConfigs)` | `:887-890` |
| `getStaticConfig()` | `0x06285c69` | `(uint64 localChainSelector, uint16 gasForCallExactCheck, address rmnRemote, address tokenAdminRegistry, uint32 maxGasBufferToUpdateState)` | `:865`, `:69-75` |
| `getExecutionState(bytes32 messageId)` | `0x49d8033e` | `uint8`: 0 UNTOUCHED, 1 IN_PROGRESS, 2 SUCCESS, 3 FAILURE; 0 for an unknown id | `:172-174`; `ccip@v2.0.0:C/libraries/Internal.sol:160-165` |

There is no `getDynamicConfig` on the 2.0 OffRamp. Enabled on the destination side when `isEnabled` is true (`:202-203`
reverts `SourceChainNotEnabled`) and the message's OnRamp is in `onRamps` (`:205-206` reverts `InvalidOnRamp`); an empty
`onRamps` list therefore disables the lane as well (`:934-935`). `onRamps` is a list: during an OnRamp upgrade an old
and a new OnRamp of one source chain are both allowed (`ccip@main:deployment/v2_0_0/changesets/upgrade_onramp.go:62-64`).

### 3.3 OnRamp 1.6 (`ccip@v1.6.0:C/onRamp/OnRamp.sol`)

| Function | Selector | Returns | Evidence |
|---|---|---|---|
| `getDestChainConfig(uint64)` | `0x6def4ce7` | three plain values `(uint64 sequenceNumber, bool allowlistEnabled, address router)`, 96 bytes, not a struct; `(0, false, 0x0)` when never configured | `:403-411` |
| `getStaticConfig()` | `0x06285c69` | `(uint64 chainSelector, address rmnRemote, address nonceManager, address tokenAdminRegistry)` | `:322`, `:64-69` |
| `getDynamicConfig()` | `0x7437ff9f` | `(address feeQuoter, bool reentrancyGuardEntered, address messageInterceptor, address feeAggregator, address allowlistAdmin)` | `:333`, `:73-79` |
| `getExpectedNextSequenceNumber(uint64)` | `0x9041be3d` | `uint64`: the last sequence number plus one, so 1 when never configured | `:154-156` |

1.6 has no getter that lists all destinations. Enabled when `router != address(0)` (`:184-185`), with the same FeeQuoter
gate (`ccip@v1.6.0:C/FeeQuoter.sol:563`) and, when `allowlistEnabled` is true, a sender allowlist.

### 3.4 OffRamp 1.6 (`ccip@v1.6.0:C/offRamp/OffRamp.sol`)

| Function | Selector | Returns | Evidence |
|---|---|---|---|
| `getSourceChainConfig(uint64)` | `0xe9d68a8e` | struct `(address router, bool isEnabled, uint64 minSeqNr, bool isRMNVerificationDisabled, bytes onRamp)`; zero struct when never configured; `minSeqNr` becomes 1 at first configuration | `:978-980`, `:107-113`, `:1025` |
| `getAllSourceChainConfigs()` | `0x5215505b` | `(uint64[], SourceChainConfig[])` | `:986` |
| `getStaticConfig()` | `0x06285c69` | `(uint64 chainSelector, uint16 gasForCallExactCheck, address rmnRemote, address tokenAdminRegistry, address nonceManager)` | `:959`, `:98-104` |
| `getDynamicConfig()` | `0x7437ff9f` | `(address feeQuoter, uint32 permissionLessExecutionThresholdSeconds, address messageInterceptor)` | `:971`, `:127-131` |
| `getExecutionState(uint64 sourceChainSelector, uint64 sequenceNumber)` | `0x5e36480c` | the same enum as 2.0 | `:227-230`; `ccip@v1.6.0:C/libraries/Internal.sol:201-206` |
| `getMerkleRoot(uint64 sourceChainSelector, bytes32 root)` | `0xccd37ba3` | `uint256`: the commit timestamp; `:906` "If the root was never committed 0 will be returned." | `:910` |
| `getLatestPriceSequenceNumber()` | `0x3f4b04aa` | `uint64` | `:901` |

Enabled when `isEnabled` is true (`:1082-1083` reverts `SourceChainNotEnabled`), enforced on commit (`:871`) and on
execution. Tag v1.6.4 has the same getters, structs and curse logic at shifted lines.

## 4. The curse

### 4.1 The RMN contracts

| Claim | Evidence | Status |
|---|---|---|
| RMNRemote 1.6.0 (`typeAndVersion` `"RMNRemote 1.6.0"`, byte-identical at tags v1.6.1 to v1.6.4): `GLOBAL_CURSE_SUBJECT = 0x01000000000000000000000000000001`; `getCursedSubjects() returns (bytes16[])` (`0xd881e092`); `isCursed() returns (bool)` (`0x397796f7`) is true exactly when the global subject is cursed; `isCursed(bytes16 subject) returns (bool)` (`0x2cbc26bb`) is true when that subject or the global subject is cursed. | `ccip@v1.6.0:C/rmn/RMNRemote.sol:15,68,247,252-258,262-270` | source |
| RMN 2.0.0 (`"RMN 2.0.0"`; `main` says `"RMN 2.1.0"`) has the same constant, the same three functions with the same logic, and the same two events. `main` has no `RMNRemote.sol`. | `ccip@v2.0.0:C/rmn/RMN.sol:13,24,99,104,114-122,21-22`; `ccip@main:C/rmn/RMN.sol:24` | source |
| Events, neither with indexed parameters: `Cursed(bytes16[] subjects)` topic0 `0x1716e663a90a76d3b6c7e5f680673d1b051454c19c627e184c8daf28f3104f74`; `Uncursed(bytes16[] subjects)` `0x0676e709c9cc74fa0519fd78f7c33be0f1b2b0bae0507c724aef7229379c6ba1`. | `ccip@v1.6.0:C/rmn/RMNRemote.sol:38-39` | source |
| The subject of a chain is `bytes16(uint128(chainSelector))`: eight zero bytes followed by the selector, big-endian. Selector 5009297550715157269 (`0x45849994fc9c7b15`) gives `0x000000000000000045849994fc9c7b15`. In call data a `bytes16` occupies the left half of its 32-byte word. | `ccip@v2.0.0:C/interfaces/IRMN.sol:15`; `ccip@v1.6.0:C/interfaces/IRMNRemote.sol:34`; `ccip@main:deployment/fastcurse/common.go:45` | source |
| Every subject in a `Cursed` log is newly cursed. RMNRemote 1.6.0 reverts `AlreadyCursed` on a repeat; RMN 2.x skips repeats, emits only the new subjects and emits nothing when none is new, so a successful `curse` transaction can leave no log. | `ccip@v1.6.0:C/rmn/RMNRemote.sol:216`; `ccip@v2.0.0:C/rmn/RMN.sol:66,71` | source |

### 4.2 The proxy

| Claim | Evidence | Status |
|---|---|---|
| The proxy is `contract RMNProxy` with `typeAndVersion` `"ARMProxy 1.0.0"`, byte-identical at every tag and on `main`. | `ccip@v2.0.0:C/rmn/RMNProxy.sol:13,19` | source |
| Any call it does not declare is forwarded by its fallback with a plain `call` (not `delegatecall`) to the current implementation, and the result or the revert is passed back. It reverts with empty data when the implementation has no code. It declares only `getARM`, `setARM`, `typeAndVersion` and the owner functions, so both `isCursed` overloads and `getCursedSubjects` reach the implementation. | `:48-62` | source |
| `getARM() returns (address)` (`0x2e90aa21`) names the implementation. `setARM(address)` (`0x458fec3b`, owner only) changes it and emits `ARMSet(address arm)`, topic0 `0xef31f568d741a833c6a9dc85a6e1c65e06fa772740d5dc94d1da21827a4e0cab`, not indexed; the constructor calls it too, so the event also fires at deployment. | `:42`, `:32-38`, `:16` | source |
| Curse state and the `Cursed` and `Uncursed` logs belong to the implementation's address, never to the proxy's. | follows from the use of `call` | inferred |

### 4.3 Who checks which curse, and what an observer sees

All four ramps name the address they ask `rmnRemote` in their static configuration and ask it about the subject of the
remote chain; the error is `CursedByRMN(uint64)` (`0xfdbd6a72`).

| Where | Behaviour under a curse | Evidence | Status |
|---|---|---|---|
| OnRamp 1.6, sending | The check is in `getFee`, which `Router.ccipSend` calls first: the send reverts, and so does a plain fee quote. No event. | `ccip@v1.6.0:C/onRamp/OnRamp.sol:508`; `ccip@v2.0.0:C/Router.sol:125,136` | source |
| OffRamp 1.6, commit | `_commitRoot` reverts, so the whole commit transaction reverts. A commit report with price updates and no roots is not checked. | `ccip@v1.6.0:C/offRamp/OffRamp.sol:867-869` | source |
| OffRamp 1.6, execution by the DON | Does not revert: `emit SkippedReportExecution(sourceChainSelector); return;`. The transaction succeeds, that source's report is skipped and no `ExecutionStateChanged` is emitted for it. `SkippedReportExecution(uint64)` is not indexed; topic0 `0xaab522ed53d887e56ed53dd37398a01aeef6a58e0fa77c2173beb9512d894933`. | `:378-386`, `:94` | source |
| OffRamp 1.6, manual execution | Reverts. | `:381` | source |
| OnRamp 2.0, sending | The first check of `forwardFromRouter` reverts. `getFee` has no curse check. No event. | `ccip@v2.0.0:C/onRamp/OnRamp.sol:212-214` | source |
| OffRamp 2.0, execution | `execute` reverts. There is no skip event, and 2.0 has no commit step. | `ccip@v2.0.0:C/offRamp/OffRamp.sol:199-201` | source |
| 2.0 verifiers and token pools | Hold their own RMN reference and make their own checks. | `ccip@v2.0.0:C/ccvs/components/BaseVerifier.sol:307`; `C/ccvs/CommitteeVerifier.sol:75,90`; `C/pools/TokenPool.sol:422,479` | source |

So a cursed 1.6 lane shows three different things (reverted commits, successful executions with a skip event and no
state change, reverted manual executions), and a cursed 2.0 lane shows only reverted transactions, which leave no logs.
On 2.0 a curse is visible only through the RMN's own `Cursed` log or its view functions.

### 4.4 Which address to ask

| Claim | Evidence | Status |
|---|---|---|
| Deployment tooling sets a ramp's `rmnRemote` to the RMN proxy, in both lines. | `ccip@main:D/v2_0_0/sequences/deploy_chain_contracts.go:411,431`; `D/v1_6_0/sequences/deploy_chain_contracts.go:256,279`; `node@develop:deployment/ccip/sequence/evm/v1_6/seq_deploy_chain.go:286,306` | source |
| That is not guaranteed: tooling exists for 2.0 OnRamps whose `rmnRemote` is not the proxy. | `ccip@main:D/v2_0_0/adapters/upgrade_onramp.go:67-69` | source |
| Chainlink's own 2.0 off-chain code takes the address from the ramp: "the RMN Remote address is derived from each OnRamp's on-chain static config, which is authoritative", and then reads `GetCursedSubjects`. | `ccv@main:pkg/chainaccess/registry.go:99-100`; `ccv@main:integration/pkg/rmnremotereader/rmn_reader.go:24` | source |
| Behind one proxy the implementation can be RMN 1.5.0, RMNRemote 1.6.0, RMN 2.0.0 or RMN 2.1.0, and it changes over time: new chains get RMN 2.1.0, older ones are migrated by deploying a new RMN and calling `setARM`. Upstream's own check is `getARM()` followed by `typeAndVersion()` on the result. | `ccip@main:D/v2_0_0/changesets/rmn_deploy_and_activate.go:225,246,251,257`; `D/v2_0_0/sequences/rmn.go:150`; `D/v2_0_0/sequences/deploy_chain_contracts.go:188-189`; `D/utils/rmn.go:59` | source |
| Legacy RMN 1.5.0 has `isCursed(bytes16)` and `isCursed()` with the same selectors and return type, but no `getCursedSubjects()`. Its events differ: `Cursed(uint32 indexed configVersion, bytes16 subject, uint64 blockTimestamp)` topic0 `0xcfdbfd8ce9a56b5f7c202c0e102184d24f47ca87121dc165063fc4c290957bde`; `CurseLifted(bytes16 subject)` `0x65d0e78c3625f0956f58610cf0fb157eaf627683258875ef29af2f71d25ac8fd`. | ABI in `ccip@main:G/v1_5_0/rmn_contract/rmn_contract.go:73` | source (binding only; the 1.5 Solidity is in no clone) |
| On RMN 1.5.0 `isCursed(bytes16 s)` follows the same rule (the subject or the global subject), while `isCursed()` is also true for a second constant, `0x01000000000000000000000000000000`. RMNRemote 1.6.0 and RMN 2.x do not check that constant. | disassembly of the binding's bytecode; `ccip@main:chains/evm/CHANGELOG.md:228` "Remove legacy curse check from RMNRemote isCursed() method" | inferred from bytecode |
| An older ARM ABI has `isCursed()` only. Behind a proxy that still pointed at such a contract `isCursed(bytes16)` would revert. | `docs@main:src/features/abi/arm.json` (the file does not state its contract version) | inferred |
| In the directory data the `armProxy` entry is not always an EVM proxy: non-EVM chains carry other versions (`"RMNRemote 1.6.0"` on Aptos, `"1.6.0"` on TON, `"2.0.0"` on Canton, `"Unknown(3)"` on Solana); the 73 EVM mainnet entries say `"1.0.0"`. | `docs@main:src/config/data/ccip/v1_2_0/mainnet/chains.json` | source |

What this means for a reader that calls `isCursed(bytes16)` at `Router.getArmProxy()` and nothing else:

1. The call can revert with empty data: no code behind the proxy, or an implementation without that selector.
2. It may ask a different contract from the one a ramp enforces (`getStaticConfig().rmnRemote`).
3. `true` does not mean that this lane in particular is cursed: it is true for every subject under a global curse.
   `isCursed()` or `getCursedSubjects()` tells the two apart.
4. On RMN 1.5.0 `false` does not mean that sends go through: the Router's gate is `isCursed()`, which there covers a
   second constant.
5. `getCursedSubjects()` does not exist on RMN 1.5.0, so a reader that prefers it needs the fallback.
6. A change of implementation shows only as `ARMSet` on the proxy. After a migration the curses are applied again on
   the new implementation and appear as new `Cursed` logs there.

## 5. Lane configuration events

| Contract | Event | topic0 | Evidence |
|---|---|---|---|
| OnRamp 2.0.0 | `DestChainConfigSet(uint64 indexed destChainSelector, uint64 messageNumber, DestChainConfigArgs config)` = `DestChainConfigSet(uint64,uint64,(uint64,address,uint8,bool,uint16,uint16,uint32,address[],address[],address,bytes))` | `0x99415f1fd5d7f97dec3730fd98d0161792f21251c2e963782304b609b288cb26` | `ccip@v2.0.0:C/onRamp/OnRamp.sol:58,114-126` |
| OnRamp 2.0.0 | `ConfigSet((uint64,address,uint32,address),(address,bool,address))` | `0x0a7df5db91fe3762aa97fa5fb05e9c7adfb1fb97fa4c95ec9cfc0d755e6ef85c` | `:57` |
| OffRamp 2.0.0 | `SourceChainConfigSet(uint64 indexed sourceChainSelector, SourceChainConfigArgs sourceConfig)` = `SourceChainConfigSet(uint64,(address,uint64,bool,bytes[],address[],address[]))` | `0x72ec11bb832a18492cf3aafef578325a1e9fc7105b5ba447ca94596fec79393e` | `ccip@v2.0.0:C/offRamp/OffRamp.sol:65,89-96` |
| OffRamp 2.0.0 | `StaticConfigSet((uint64,uint16,address,address,uint32))` | `0x6db4162777b6c980e778bb05a3d9e050f3792b091287ff0d4f3d51bdcd7427db` | `:57` |
| OnRamp 1.6 | `DestChainConfigSet(uint64 indexed destChainSelector, uint64 sequenceNumber, IRouter router, bool allowlistEnabled)` | `0xd5ad72bc37dc7a80a8b9b9df20500046fd7341adb1be2258a540466fdd7dcef5` | `ccip@v1.6.0:C/onRamp/OnRamp.sol:49-51` |
| OnRamp 1.6 | `ConfigSet((uint64,address,address,address),(address,bool,address,address,address))` | `0xc7372d2d886367d7bb1b0e0708a5436f2c91d6963de210eb2dc1ec2ecd6d21f1` | `:48` |
| OffRamp 1.6 | `SourceChainConfigSet(uint64 indexed sourceChainSelector, SourceChainConfig sourceConfig)` = `SourceChainConfigSet(uint64,(address,bool,uint64,bool,bytes))` | `0xbd1ab25a0ff0a36a588597ba1af11e30f3f210de8b9e818cc9bbc457c94c8d8c` | `ccip@v1.6.0:C/offRamp/OffRamp.sol:85` |
| OffRamp 1.6 | `SourceChainSelectorAdded(uint64 sourceChainSelector)` (not indexed; first configuration only) | `0xf4c1390c70e5c0f491ae1ccbc06f9117cbbadf2767b247b3bc203280f24c0fb9` | `:84`, `:1024-1026` |
| OffRamp 1.6 | `StaticConfigSet((uint64,uint16,address,address,address))`; `DynamicConfigSet((address,uint32,address))` | `0xb0fa1fb01508c5097c502ad056fd77018870c9be9a86d9e56b6b471862d7c5b7`; `0xa1c15688cb2c24508e158f6942b9276c6f3028a85e1af8cf3fff0c3ff3d5fc8d` | `:73-74` |

- The 2.0 events carry the `Args` structs, whose field order differs from the structs the getters return.
- 2.0 has no `SourceChainSelectorAdded` and no `DynamicConfigSet`.
- Lane state also changes without any of these events: the Router emits its own (section 1); in 1.6 an allowlist
  update changes `allowlistEnabled` without a `DestChainConfigSet` (`ccip@v1.6.0:C/onRamp/OnRamp.sol:449`), and every
  commit advances `minSeqNr` without a `SourceChainConfigSet` (`ccip@v1.6.0:C/offRamp/OffRamp.sol:895`). A reader that
  wants the current state reads the getters; the events are at best a hint that something changed.

## 6. Not established

- Anything on a live chain: which RMN sits behind each proxy, each ramp's actual `rmnRemote`, the `typeAndVersion()`
  strings of deployed ramps, whether any lane is cursed.
- The legacy 1.5 Solidity (RMN 1.5.0, EVM2EVMOnRamp, EVM2EVMOffRamp, CommitStore) is in none of the clones; the 1.5
  facts above come from binding ABIs and bytecode. The name of the second curse constant is not in the clones.
- Which contract version `src/features/abi/arm.json` describes, and whether any live proxy still points at one.
- What 2.0 OnRamps that have not been upgraded use as `rmnRemote`; the tooling only tests that it is not the proxy.
- Any 2.1 tag: the clone holds only the v1.6.x and v2.0.0 release tags, so RMN 2.1.0 was read on `main` only.
- How the DON behaves under a 1.6 curse (for example whether it keeps submitting reports that are skipped) is
  off-chain behaviour and was not examined.

## Digest

- Discover a chain's ramps from its Router: `getOnRamp(selector)` per destination (zero address means no lane) and
  `getOffRamps()` for all sources (several OffRamps per source are possible). Classify each ramp by `typeAndVersion()`,
  parsed as type, major and minor; a 1.6 ramp may report `1.6.0` or `1.6.2-dev`.
- The configuration getters share selectors across versions and return different layouts. Decode by version.
- "Enabled" is `router != 0` on an OnRamp; `isEnabled` on an OffRamp, and on 2.0 also a non-empty `onRamps` list.
- Ask the address the ramp enforces (`getStaticConfig().rmnRemote`), not only `Router.getArmProxy()`. Use
  `isCursed(bytes16 subject)` for the lane and `isCursed()` to tell a global curse apart; expect a revert when the
  implementation behind a proxy is old or missing, and report that as unknown, not as "not cursed".
- A 2.0 curse leaves no trace in ramp logs. A 1.6 curse leaves `SkippedReportExecution` on the destination.
