# chainlink-local research: sending and executing CCIP messages on local chains

Researcher: protocol research pass for CCIP Sentinel. Access date for all URLs and registry lookups: 2026-12-10.

## 1. Pinned source

| Item | Value |
|---|---|
| Repo | `chainlink-local` (shallow clone, read-only) |
| Commit | `af2b3da7e84e141695389739bb137680d0942d1c` (2026-10-07, "Merge pull request #76 from smartcontractkit/develop") |
| Tag at this commit | `v0.3.1` (`git tag --points-at HEAD` prints `v0.3.1`). So everything read at this commit is `released`. |
| Neighbour | `chainlink-ccip@96d7617558db40884820cda4641d3ff4f5de5417` (default branch, 2026-12-10). Its tag `contracts-ccip-v2.0.0` = `c2c125c27f056db2e98d21501922b6eff5750f36` exists in the clone and is what chainlink-local pins (`foundry.lock`, `CHANGELOG.md` 0.3.0-beta). |
| npm | `@chainlink/local` dist-tags `latest=0.3.1`, `beta=0.3.0-beta.0` (registry.npmjs.org, 2026-12-10); `@chainlink/contracts-ccip` `latest=2.0.0`, `beta=2.1.0-beta.0`. |

Citation forms: `CL:` = `chainlink-local@af2b3da7:`, `CC:` = `chainlink-ccip@96d76175:chains/evm/contracts/` (HEAD), `CC@2.0.0:` = same path at tag `contracts-ccip-v2.0.0`. `CC` paths I diffed against the tag are noted; for those the status is `released` (in `@chainlink/contracts-ccip@2.0.0`). Where HEAD differs from the tag I say so.

Method limits: I read source and ran `cast sig-event`, `cast keccak`, `git show/diff` (read-only), and two throwaway `anvil 1.5.1` processes on localhost ports (killed afterwards) to probe RPC method support. I did not build or run chainlink-local, its tests, or any CCIP deployment. `lib/*` submodules in the chainlink-local clone are empty, so I could not read the pinned dependency tree there; I used the neighbour clone and its `contracts-ccip-v2.0.0` tag instead. The 1.6.0 OffRamp source is not a file in the neighbour tree (only 2.x Solidity is), but it is embedded as solc standard-json in `chains/evm/gobindings/generated/v1_6_0/offramp/offramp_metadata.go`; I extracted it to a scratch file and cite it as `OffRamp1.6.0(embedded):<line>`, with line numbers in the extracted source.

## 2. Claims

Status: `released` = present at `v0.3.1` (or at contracts-ccip 2.0.0 for CC rows); `default-branch only`; `unknown`.

### 2.1 How it works

| # | Claim | Evidence | Status | Confidence |
|---|---|---|---|---|
| 1 | The npm package is `@chainlink/local`, version 0.3.1, licence field `MIT`, Node `>=22`; latest published 2026-10-07. | `CL:package.json:2-5,13-14`; npm registry `https://registry.npmjs.org/@chainlink%2Flocal/0.3.1` (2026-12-10) | released | high |
| 2 | Two Solidity entry points exist: `CCIPLocalSimulator` (one local chain) and `CCIPLocalSimulatorFork` (forked networks). | `CL:src/ccip/CCIPLocalSimulator.sol:22-53`; `CL:src/ccip/CCIPLocalSimulatorFork.sol:112-114` | released | high |
| 3 | `CCIPLocalSimulator`'s constructor deploys WETH9, a LINK token, two `BurnMintERC677Helper` tokens (CCIP-BnM, CCIP-LnM) and one `CCIPLocalRouter`. | `CL:src/ccip/CCIPLocalSimulator.sol:46-58` (`new WETH9()` at 49, `new CCIPLocalRouter()` at 53) | released | high |
| 4 | `configuration()` returns the same router address as both "source" and "destination" router, with one hard-coded chain selector `16015286601757825753` (the Ethereum Sepolia selector, per the comment in the router). | `CL:src/ccip/CCIPLocalSimulator.sol:22,110,162-170`; `CL:src/ccip/CCIPLocalRouter.sol:52-53` | released | high |
| 5 | Local delivery is synchronous: `ccipSend` builds an `Any2EVMMessage`, transfers tokens sender to receiver, calls `receiver.ccipReceive` via `CallWithExactGas` inside the same transaction, and reverts `ReceiverError` if the receiver fails. | `CL:src/ccip/CCIPLocalRouter.sol:96-145` (route at 139-142; `_routeMessage` 68-90); README says "delivers messages synchronously inside `ccipSend`" `CL:README.md:235-236` | released | high |
| 6 | `CCIPLocalSimulator` and `CCIPLocalRouter` contain no Foundry cheatcode calls (`vm.` has zero matches) and no `forge-std` import, so they are ordinary contracts that can be deployed to any EVM node. I did not compile or deploy them. | `rg "vm\." CL:src/ccip/CCIPLocalSimulator.sol CL:src/ccip/CCIPLocalRouter.sol CL:src/ccip/Register.sol` returns nothing; imports at `CCIPLocalSimulator.sol:4-13`, `CCIPLocalRouter.sol:4-17` | released | high (compile/deploy untested: Open question 1) |
| 7 | `CCIPLocalSimulatorFork` is declared `contract CCIPLocalSimulatorFork is Test` ("Works with Foundry only") and depends on forge-std cheatcodes: `vm.recordLogs`, `vm.getRecordedLogs`, `vm.selectFork`, `vm.startPrank`, `vm.etch`, `vm.makePersistent`. | `CL:src/ccip/CCIPLocalSimulatorFork.sol:4,113-114,227,233,238,463,509,517,524,670,695,861,1006` | released | high |
| 8 | Fork-mode flow: (1) the test calls the real source Router `ccipSend` on a forked network; (2) the test calls `switchChainAndRouteMessage(destForkId)`; (3) the simulator reads `vm.getRecordedLogs()`, classifies each log by topic0 into pre-1.6 / 1.6 / 2.0, (4) confirms the log emitter is the source router's OnRamp for that destination (`getOnRamp`), (5) finds the destination OffRamp via the destination router `getOffRamps()` plus `typeAndVersion()` matching, (6) selects the destination fork and executes. | `CL:src/ccip/CCIPLocalSimulatorFork.sol:260-266,460-475,483-540,1131-1180,1319-1362,1383-1403` | released | high |
| 9 | Fork mode only works where real CCIP contracts exist on the fork: lookup goes through the `Register` table of real router addresses (`getNetworkDetails(block.chainid).routerAddress`) and the router's `getOnRamp`/`getOffRamps`. An unknown chain id returns an all-zero struct unless `setNetworkDetails` is called. | `CL:src/ccip/Register.sol:34-43,64-76`; `CL:src/ccip/CCIPLocalSimulatorFork.sol:283-292,1366-1372`; `CL:CHANGELOG.md` ("`getNetworkDetails` returns an all-zero struct for them") | released | high |
| 10 | The simulator reads logs from the test's own recorder, not from a node: the source-side log capture is `vm.recordLogs()` in the constructor and `vm.getRecordedLogs()` at route time, so only logs from calls made after construction inside the same forge process are seen. | `CL:src/ccip/CCIPLocalSimulatorFork.sol:227,463` | released | high |
| 11 | Pre-1.6 and 1.6 delivery: the simulator pranks as the OffRamp (`vm.startPrank(offRamp)`) and calls `executeSingleMessage` directly on it. `executeSingleMessage` itself requires `msg.sender == address(this)` (`CanOnlySelfCall`). | `CL:...Fork.sol:669-672,694-697`; `CL:src/ccip/adapters/CCIPForkAdapterV1dot6.sol:52-55`; `CL:src/ccip/adapters/CCIPForkAdapterPreV1dot6.sol:39-42`; `OffRamp1.6.0(embedded):584-589`; `CC:offRamp/OffRamp.sol:136` for 2.0 | released | high |
| 12 | 1.6 `executeSingleMessage` does not write the OffRamp's execution-state bitmap, does not check nonce ordering or curse status, does not verify a Merkle proof, and does not emit `ExecutionStateChanged`; all of those live in `_executeSingleReport` (lines 370-535) and its callers (`execute`, `manuallyExecute`). Therefore a 1.6 message "delivered" by the simulator leaves the destination OffRamp's state UNTOUCHED and emits no `ExecutionStateChanged`. | `OffRamp1.6.0(embedded):370-376,440-505,525,584-650`; state writes only at `:500,503` (inside `_executeSingleReport`) | released (1.6.0 source; later 1.6.x not read) | high for 1.6.0; unknown for pre-1.6 (1.5 source not embedded; see Open question 4) |
| 13 | CCIP 2.0 delivery (default `V2VerificationMode.OFFRAMP_DERIVED`): the simulator calls the real destination OffRamp's permissionless `execute(encodedMessage, ccvs, verifierResults, 0)` from the simulator's own address (no executor identity). `ccvs` come from `getCCVsForMessage`. | `CL:...Fork.sol:241,297-313,765-777`; `CC:offRamp/OffRamp.sol:188-262` | released | high |
| 14 | In CCIP 2.0 fork mode, CCV verification is faked by changing destination chain state: for each selected CCV that is an owner-configurable `VersionedVerifierResolver`, the simulator `vm.startPrank(resolverOwner)` and registers a no-op verifier under the 4-byte version `0x464f524b` ("FORK"), then passes that version as the verifier result. | `CL:...Fork.sol:201,923-1012,1029-1037`; JS equivalent `CL:scripts/CCIPLocalSimulatorFork.js:19-21,578-603` | released | high |
| 15 | The OffRamp 2.0 `execute` records `FAILURE` without reverting on first failed attempt; the simulator treats a message as delivered only if `getExecutionState(messageId)==SUCCESS`, and in strict mode (default) reverts with `CCIPLocalSimulatorFork__MessageExecutionFailed`. | `CL:...Fork.sol:157-160,194-195,242,768-777,827-832`; `CC:offRamp/OffRamp.sol:235-262` | released | high |
| 16 | Delivery in fork mode is not in the same transaction as the send. It is a second call (`switchChainAndRouteMessage`) the test makes after the send, executed on a different fork inside the forge process. | `CL:README.md:180-196`; `CL:...Fork.sol:260-266` | released | high |
| 17 | The Hardhat 3 JS helper (`scripts/CCIPLocalSimulatorFork.js`) is JSON-RPC based rather than cheatcode based: it needs a `connection` with `ethers` (hardhat-ethers) and `connection.provider.request`, and uses the methods `hardhat_impersonateAccount`, `hardhat_setBalance`, `hardhat_setCode`. It still requires real CCIP contracts (router, OnRamp, OffRamp) on the target chain. | `CL:scripts/CCIPLocalSimulatorFork.js:1-12,114-127,249-300,578-627`; `CL:src` n/a | released | high |
| 18 | `anvil 1.5.1` answers `hardhat_impersonateAccount`, `hardhat_setBalance` and `hardhat_setCode` with `result:null` (accepted). It also has `anvil_reorg`, `anvil_rollback`, `evm_snapshot`/`evm_revert` (params not exercised). | Probe on a local `anvil 1.5.1-stable` (commit b0a9dd9c), 2026-12-10, JSON-RPC calls; reorg/rollback methods returned parameter errors, not "method not found" | n/a (tool fact) | high for the three hardhat_* methods; medium for reorg/rollback semantics (not exercised) |
| 19 | There is no code at the forge-std cheatcode address `0x7109709ECfa91a80626fF3989D68f67F5b1DD12D` on `anvil`; the address is the last 20 bytes of `keccak256("hevm cheat code")`. A Solidity contract that calls `vm.*` therefore cannot work on anvil. | `cast code 0x7109...D12D` on anvil 1.5.1 returned `0x`; `cast keccak "hevm cheat code"` = `0x885cb692...7109709ecfa91a80626ff3989d68f67f5b1dd12d` | n/a (tool fact) | high |
| 20 | Upstream tests for fork mode need external RPC endpoints (`ETHEREUM_SEPOLIA_RPC_URL`, `ARBITRUM_SEPOLIA_RPC_URL`, mainnet variants) and call `vm.createSelectFork`/`vm.createFork`. There is no test in the repo that targets a long-running local node. | `CL:test/e2e/ccip/PingPongFork.t.sol:21-24`; `CL:test/e2e/ccip/CCIPv2Fork.t.sol:38-39`; `rg -i anvil` finds only `CL:README.md:5` (marketing sentence) | released | high |

### 2.2 What is emitted, and how close to real CCIP

| # | Claim | Evidence | Status | Confidence |
|---|---|---|---|---|
| 21 | Local mode emits exactly two simulator-specific events, both from `CCIPLocalRouter`: `MsgExecuted(bool,bytes,uint256)` and `MessageExecuted(bytes32,uint64,address,bytes32)`. `CCIPLocalSimulator` emits none. No OnRamp or OffRamp event of any version is emitted. | `CL:src/ccip/CCIPLocalRouter.sol:47-48,85,88`; `rg "emit " CL:src/ccip/CCIPLocalSimulator.sol` returns nothing | released | high |
| 22 | `MessageExecuted(bytes32 messageId,uint64 sourceChainSelector,address offRamp,bytes32 calldataHash)` is the same signature, same topic0 (`0x9b877de9...16b6`), as the real `Router.MessageExecuted`. In local mode the `offRamp` field is `msg.sender` of `ccipSend` (the sending app), not an OffRamp. | `CC:Router.sol:36,177`; `CL:src/ccip/CCIPLocalRouter.sol:47,88`; `cast sig-event` | released | high |
| 23 | `MsgExecuted` is a test-only event that "does not exist on real deployments". | `CL:src/ccip/CCIPLocalRouter.sol:84-85` | released | high |
| 24 | A token-only local transfer (empty data and gas limit 0, or the receiver is an EOA/does not support `IAny2EVMMessageReceiver`) returns before either event is emitted, so it leaves no CCIP-shaped log at all. | `CL:src/ccip/CCIPLocalRouter.sol:68-76,147-151` | released | high |
| 25 | Local `messageId` is `keccak256(abi.encode(++s_nonce, msg.sender, destinationChainSelector, message))`; the source says it is "not calculated ... in the same way as the real message ID". Real CCIP 2.0 id is `keccak256(encodedMessage)`. | `CL:src/ccip/CCIPLocalRouter.sol:92-95,123`; `CC:onRamp/OnRamp.sol:328-329` | released | high |
| 26 | Local mode has no sequence/message number, no OnRamp, no OffRamp, no commit, no Merkle root, no RMN, no rate limits, no token pool; the router's `getOnRamp` returns `address(1234567890)`, `isOffRamp` always true, `getFee` returns a settable constant (default 0). | `CL:src/ccip/CCIPLocalRouter.sol:253-285,55,259-261`; `CL:README.md:235-248` | released | high |
| 27 | Local mode applies some CCIP 2.0 rules at send time (single finality mode, one token max, no zero amount, `tokenReceiver` rejected, receiver CCV config validated) but does not verify CCVs. | `CL:src/ccip/CCIPLocalRouter.sol:19-27,115-133,167-197`; `CL:README.md:235-241` | released | high |
| 28 | Fork mode: `CCIPLocalSimulatorFork` itself emits no events (only `console2.log`). All events come from the real contracts on the forked chain. | `rg "^\s*emit " CL:src/ccip/CCIPLocalSimulatorFork.sol` returns nothing | released | high |
| 29 | Fork mode source-side events are the real OnRamp events of the lane's version: 2.0 `CCIPMessageSent(uint64,address,bytes32,address,uint256,bytes,(address,uint32,uint32,uint256,bytes)[],bytes[])` topic0 `0x371bc2ff0a006f4ef863b1d27a065d4e9f938b6d883eb154572b4aea593b32cc`; 1.6 `CCIPMessageSent(uint64,uint64,<EVM2AnyRampMessage>)` topic0 `0x192442a2...6f32`; pre-1.6 `CCIPSendRequested(<EVM2EVMMessage>)` topic0 `0xd0c3c799...dddd`. Topic0s match the generated bindings of the real contracts. | `CL:src/ccip/adapters/CCIPForkAdapterV2.sol:55-64`, `...V1dot6.sol:21-25`, `...PreV1dot6.sol:15`; `chainlink-ccip@96d76175:chains/evm/gobindings/generated/v2_0_0/onramp/onramp.go:1334`, `.../v1_6_0/onramp/onramp.go:1790`, `.../v1_2_0/evm_2_evm_onramp/evm_2_evm_onramp.go:2167` (and v1_5_0 `:2273`); `CC@2.0.0:onRamp/OnRamp.sol:59-68` | released | high |
| 30 | Fork mode CCIP 2.0 destination: the real OffRamp emits `ExecutionStateChanged(uint64 indexed sourceChainSelector,uint64 indexed messageNumber,bytes32 indexed messageId,uint8 state,bytes returnData)`, topic0 `0x8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2`, and the real Router emits `MessageExecuted`. | `CC@2.0.0:offRamp/OffRamp.sol:58-64`; `CC:offRamp/OffRamp.sol:260`; `chainlink-ccip@96d76175:chains/evm/gobindings/generated/v2_0_0/offramp/offramp.go:1128-1130`; `CC:Router.sol:177` | released | high |
| 31 | Fork mode 1.6 destination: only the Router `MessageExecuted` (plus receiver and token events) is emitted. The 1.6 `ExecutionStateChanged(uint64,uint64,bytes32,bytes32,uint8,bytes,uint256)` (topic0 `0x05665fe9...be48b`) and `CommitReportAccepted` (topic0 `0xb967c9b9...3e47`) are never emitted by the simulator path, per claim 12. | `OffRamp1.6.0(embedded):73-81,86-90,525,807-856`; `chainlink-ccip@96d76175:chains/evm/gobindings/generated/v1_6_0/offramp/offramp.go:2428-2430,2441` | released | high |
| 32 | CCIP 2.0 has no commit step and no Merkle root: no `commit` function and no `CommitReportAccepted` exist in the 2.0 contracts tree. Verification is by CCVs; the default Chainlink CCV is `CommitteeVerifier` (ECDSA signatures from a configured signer set). | `rg -l "CommitReportAccepted\|function commit" CC` returns nothing; `CC:ccvs/CommitteeVerifier.sol:85-119` | released | high |
| 33 | In 2.0 the only "RMN" logic on the execute path is a curse check (`isCursed(bytes16(chainSelector))`) in `OffRamp.execute` and in `CommitteeVerifier.verifyMessage`; the shipped `RMN` contract is a curse registry (`typeAndVersion` "RMN 2.0.0" at the tag, "RMN 2.1.0" at HEAD). | `CC:offRamp/OffRamp.sol:199-201`; `CC:ccvs/CommitteeVerifier.sol:90`; `CC@2.0.0:rmn/RMN.sol:24,104-114`; HEAD `CC:rmn/RMN.sol` (adds compatibility functions) | released (curse logic); HEAD RMN 2.1.0 `default-branch only` | high |

### 2.3 Versions and packaging

| # | Claim | Evidence | Status | Confidence |
|---|---|---|---|---|
| 34 | 0.3.0 and 0.3.1 depend on `@chainlink/contracts-ccip` 2.0.0 and `@chainlink/contracts` 1.5.0; 0.3.1 is "Docs update. No code changes." relative to 0.3.0. | `CL:CHANGELOG.md:9-20,22-30`; `CL:package.json:47-52`; npm registry 0.3.1 `dependencies` (2026-12-10) | released | high |
| 35 | v0.3.x fork routing covers three eras: pre-1.6 (`EVM2EVMOnRamp`), 1.6, and 2.0 (CCV based), detected by event topic0. Hardhat 2 is dropped (stay on 0.2.x). | `CL:CHANGELOG.md:22-45`; `CL:...Fork.sol:1383-1403` | released | high |
| 36 | v0.3.x breaking changes that matter here: 2.0 finality is a `bytes4` `FinalityCodec` config; default `V2VerificationMode` is `OFFRAMP_DERIVED`; strict routing by default; fork mode needs `evm_version = "cancun"` or later and Foundry >= 1.5.1; local mode now follows 2.0 OnRamp/OffRamp rules and local messageIds are unique per send. | `CL:CHANGELOG.md:36-68,105-170` | released | high |
| 37 | Compile settings: `solc = '0.8.24'`, `evm_version = 'cancun'`, default `src = 'src'`; the package pragma floors are `^0.8.19` (simulators) and `^0.8.20` (router). The neighbour's own profile is `solc_version = '0.8.26'`, `evm_version = 'paris'`, optimizer, `bytecode_hash = none`. | `CL:foundry.toml:1-6`; `CL:src/ccip/CCIPLocalSimulator.sol:2`; `CL:src/ccip/CCIPLocalRouter.sol:2`; `chainlink-ccip@96d76175:chains/evm/foundry.toml:1-14` | released | high |
| 38 | Foundry install paths: git submodule (`forge install smartcontractkit/chainlink-local@v0.3.0`, remapping `@chainlink/local/=lib/chainlink-local/`), soldeer, or npm. The npm route needs explicit remappings in the consumer's `remappings.txt`: `@chainlink/local/=node_modules/@chainlink/local/`, `@chainlink/contracts-ccip/=node_modules/@chainlink/contracts-ccip/`, `@chainlink/contracts/=node_modules/@chainlink/contracts/`, `@openzeppelin/contracts@4.8.3/=node_modules/@openzeppelin/contracts-4.8.3/`, `@openzeppelin/contracts@5.3.0/=node_modules/@openzeppelin/contracts-5.3.0/`, `forge-std/=node_modules/forge-std/src/`. | `CL:README.md:17-36,83-95`; `CL:remappings-npm.txt:1-6` | released | high |
| 39 | The runtime npm `dependencies` are `forge-std` (git `github:foundry-rs/forge-std#v1.9.4`, so `npm install` needs GitHub access), `@chainlink/contracts` 1.5.0, `@chainlink/contracts-ccip` 2.0.0, and two OpenZeppelin aliases (4.8.3, 5.3.0). Optional peers: `hardhat ^3.1.10`, `@nomicfoundation/hardhat-ethers ^4.0.5`, `ethers ^6.17.0`. | `CL:package.json:46-72`; npm registry 0.3.1 (2026-12-10); `CL:CHANGELOG.md` (0.3.0-beta "Dependencies" paragraph) | released | high |
| 40 | The `@chainlink/contracts-ccip` 2.0.0 npm package ships `contracts/**/*.sol` except tests, but it does ship `contracts/test/mocks/**` and `contracts/test/helpers/**` (so `MockVerifier`, `MockCCIPRouter`, `OffRampHelper`, `OnRampHelper` are in the tarball); `engines.node >=24`; licence field `BUSL-1.1`. | `CC:../package.json:5-27` (`chains/evm/package.json`); npm registry `@chainlink/contracts-ccip` licence `BUSL-1.1` (2026-12-10) | released | medium (file list read from the repo manifest, tarball not downloaded) |

### 2.4 Real-contract options (b): what executing a real CCIP 2.0 message needs

| # | Claim | Evidence | Status | Confidence |
|---|---|---|---|---|
| 41 | Real 2.0 `OffRamp.execute` is permissionless (anyone may call it) and requires: source chain enabled, onRamp hash allow-listed, `offRampAddress` in the message equal to this OffRamp, `destChainSelector` equal to local selector, `ccvs.length==verifierResults.length`, a non-cursed source, and message not already SUCCESS/IN_PROGRESS. | `CC:offRamp/OffRamp.sol:179-262` (comment 180-187 on permissionlessness; checks 198-245) | released | high |
| 42 | `CommitteeVerifier.verifyMessage` accepts `verifierResults = versionTag(4 bytes) ‖ uint16 sigLen ‖ sigs`; each sig is 64 bytes (`r‖s`), `v` is fixed to 27, signatures must be ordered by ascending signer address, signers must be in the per-source-chain set, count >= threshold, and the signed hash is `keccak256(versionTag ‖ messageId)`. A signature with `v==28` is flipped with `s' = n - s`. The validator also rejects any signature if the chain id differs from the one cached at deployment (`ForkedChain`). | `CC:ccvs/CommitteeVerifier.sol:85-119`; `CC:ccvs/components/SignatureQuorumValidator.sol:41,62-100`; recipe `CC:test/ccvs/CommitteeVerifier/CommitteeVerifierSetup.t.sol:119-133`; `CC@2.0.0` shows `SignatureQuorumValidator.sol` and the body of `verifyMessage` unchanged (only a `virtual` keyword added at HEAD) | released | high |
| 43 | Signer sets and threshold are set by the verifier owner (`applySignatureConfigs`), so a test deployment can use test keys. | `CC:ccvs/components/SignatureQuorumValidator.sol:131` (function); owner gating not read in full | released | medium |
| 44 | Upstream scaffolding exists but is Foundry-in-process (`vm.etch`, `vm.mockCall`, `makeAddr`, `deal`): `test/e2e/e2e.t.sol` deploys OnRamp, Router, OffRamp (`OffRampHelper`), `CommitteeVerifier` + `VersionedVerifierResolver` + `Proxy` on source and uses `MockVerifier` on the destination "to bypass the signature requirement"; RMN is a `vm.etch`ed fake with `vm.mockCall`. So the end-to-end test does not exercise real CommitteeVerifier signing; only the unit tests do. | `CC:test/e2e/e2e.t.sol:73-110,135-205`; `CC:test/BaseTest.t.sol:55-59`; `CC:test/mocks/MockVerifier.sol:1-60` | released (files present at tag) | high |
| 45 | The neighbour repo also ships (a) Go deployment operations for the 2.0 contracts (`chains/evm/deployment/v2_0_0/{operations,sequences,changesets,testsetup,testadapter}`) and (b) a Docker dev environment (`devenv`: two anvil chains, a Solana validator, a job distributor, a 4-node Chainlink node set; `env-anvil.toml` declares chain ids 1337/2337, `ghcr.io/foundry-rs/foundry:latest`). I read only the README and TOML; I did not run them. Whether they run without private images or credentials is unknown. | `chainlink-ccip@96d76175:devenv/README.md:12-20`; `devenv/env-anvil.toml:1-14`; tag has `devenv/env-anvil.toml` and `chains/evm/deployment/v2_0_0/operations` | released (present at tag) | medium (contents unverified beyond README) |
| 46 | 1.6 real execution needs much more: `commit` requires OCR3 signatures from an F+1 signer set (`isSignatureVerificationEnabled`), RMN `verify` for blessed roots (or `isRMNVerificationDisabled` per source chain), a committed Merkle root and a proof at `execute`; `manuallyExecute` still needs a committed root. 1.6 Solidity sources are not in the neighbour tree (embedded in gobindings and `bytecode/`). | `OffRamp1.6.0(embedded):807-870,334-345,277-300,440-475`; `ocr3` (embedded `contracts/ocr/MultiOCR3Base.sol:131-170,231-330`) | released (1.6.0) | medium |
| 47 | The chainlink-local changelog states 2.0 (CCV-based) is "the protocol version live testnet and mainnet lanes run today". This is the repo's assertion, not independently verified here. | `CL:CHANGELOG.md:88-90` | released (repo statement) | low |

## 3. Event reference

All topic0 values were computed with `cast sig-event` (Foundry 1.5.1) and cross-checked against the generated Go bindings of the real contracts where noted.

### 3.1 Local mode (`CCIPLocalSimulator` + `CCIPLocalRouter`, one chain)

| Event | Canonical signature | topic0 | Emitter | Same as real? |
|---|---|---|---|---|
| `MessageExecuted` | `MessageExecuted(bytes32,uint64,address,bytes32)` | `0x9b877de93ea9895756e337442c657f95a34fc68e7eb988bdfa693d5be83016b6` | `CCIPLocalRouter` | Signature identical to real `Router.MessageExecuted` (`CC:Router.sol:36`). Semantics differ: `sourceChainSelector` is the hard-coded Sepolia selector; `offRamp` field is the app that called `ccipSend`. Not emitted for token-only transfers. |
| `MsgExecuted` | `MsgExecuted(bool,bytes,uint256)` | `0xa8b0355886b5b7a28bb97e4f0a24feb172618407402721c4012d8b7c6433102f` | `CCIPLocalRouter` | Simulator-only. |
| (none) | no `CCIPMessageSent`, `CCIPSendRequested`, `ExecutionStateChanged`, `CommitReportAccepted` | | | |

Plus ordinary ERC20/WETH9 events (`Transfer`, etc.) from the tokens the simulator deploys.

### 3.2 Fork mode (real contracts on the forked chain; the simulator emits nothing)

| Event | Canonical signature | topic0 | Emitter | When |
|---|---|---|---|---|
| 2.0 `CCIPMessageSent` | `CCIPMessageSent(uint64,address,bytes32,address,uint256,bytes,(address,uint32,uint32,uint256,bytes)[],bytes[])` (first three indexed: `destChainSelector`, `sender`, `messageId`) | `0x371bc2ff0a006f4ef863b1d27a065d4e9f938b6d883eb154572b4aea593b32cc` | real source OnRamp | at `ccipSend`; `messageId = keccak256(encodedMessage)` |
| 1.6 `CCIPMessageSent` | `CCIPMessageSent(uint64,uint64,((bytes32,uint64,uint64,uint64,uint64),address,bytes,bytes,bytes,address,uint256,uint256,(address,bytes,bytes,uint256,bytes)[]))` (`destChainSelector`, `sequenceNumber` indexed) | `0x192442a2b2adb6a7948f097023cb6b57d29d3a7a5dd33e6666d33c39cc456f32` | real 1.6 OnRamp | at `ccipSend` |
| pre-1.6 `CCIPSendRequested` | `CCIPSendRequested((uint64,address,address,uint64,uint256,bool,uint64,address,uint256,bytes,(address,uint256)[],bytes[],bytes32))` | `0xd0c3c799bf9e2639de44391e7f524d229b2b55f5b1ea94b2bf7da42f7243dddd` | real `EVM2EVMOnRamp` | at `ccipSend` |
| 2.0 `ExecutionStateChanged` | `ExecutionStateChanged(uint64,uint64,bytes32,uint8,bytes)` (first three indexed: `sourceChainSelector`, `messageNumber`, `messageId`) | `0x8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2` | real destination OffRamp | emitted by `OffRamp.execute` on SUCCESS or FAILURE |
| `MessageExecuted` | as 3.1 | `0x9b877de9...16b6` | real destination Router | when a receiver is called |
| 1.6 `ExecutionStateChanged` | `ExecutionStateChanged(uint64,uint64,bytes32,bytes32,uint8,bytes,uint256)` | `0x05665fe9ad095383d018353f4cbcba77e84db27dd215081bbf7cdf9ae6fbe48b` | real 1.6 OffRamp | NOT emitted by the simulator path (claim 12) |
| 1.6 `CommitReportAccepted` | per `OffRamp1.6.0(embedded):86-90` | `0xb967c9b9e1b7af9a61ca71ff00e9f5b89ec6f2e268de8dacf12f0de8e51f3e47` | real 1.6 OffRamp | NOT emitted (no commit step) |
| 2.0 `StaticConfigSet`, `SourceChainConfigSet` | n/a | | | only if the test changes config (`setLaneDefaultCCVs` calls `applySourceChainConfigUpdates`, `CL:...Fork.sol:352-374`) |

ABI identity: in fork mode the events are the real contracts' events by construction (real version in use on the forked network: 2.0 lanes at `contracts-ccip` 2.0.0, 1.6, or 1.5/1.2). In local mode only `MessageExecuted` is identical to a real event (CCIP 2.0.0 Router). Important for a harness: these "events" in fork mode only exist in the forge process's EVM (claims 7, 10, 16); nothing is mined into an external node.

## 4. What the simulator does not model

Each item: what real CCIP does, what the simulator does, evidence.

| Aspect | Local mode | Fork mode | Evidence |
|---|---|---|---|
| Source and destination are different chains | No: one router, one chain, destination selector ignored, source selector hard-coded | Yes (two forks), but forks live inside one forge process | `CCIPLocalRouter.sol:52-53,93-94`; `...Fork.sol:260-266` |
| OnRamp / OffRamp contracts | None | Real ones are used | claims 26, 8 |
| DON / OCR3 / commit reports / Merkle root | None | 1.6: skipped (direct `executeSingleMessage`); 2.0: has no commit step by design | claims 12, 32 |
| RMN blessing and curse | None | 1.6: curse check and RMN verify skipped. 2.0: `isCursed` still checked by the real `execute` | claims 12, 33 |
| CCV verification (2.0) | Receiver CCV config validated only | Faked: resolver is re-pointed to a no-op verifier by pranking the resolver owner (default mode); `STRICT` mode would use real attestations, which do not exist on a fork | claim 14; `...Fork.sol:122-131`; `README.md:228-229` |
| Source finality waiting | Finality field validated but nothing waits | Nothing waits: routing is a test-controlled call; no `block.number`/confirmation logic in the simulator | `rg "block.number\|confirmations" CL:src/ccip/CCIPLocalSimulatorFork.sol` finds only a comment about `vm.rollFork` (line 983); `README.md:239-240` |
| Reorgs | None | None; the simulator tracks `s_processedMessages` per messageId, so a re-sent identical message after a revert is treated as processed (unknown if intended) | `...Fork.sol:189,332-334,357-359` |
| Execution failure states and retries | A failing receiver reverts the whole `ccipSend` (`ReceiverError`); no FAILURE state exists | Strict (default): revert. Non-strict: recorded in simulator storage `FAILED`, not in an `ExecutionStateChanged` for 1.6. 2.0: the real OffRamp records FAILURE and supports retry; the simulator retries only when the test calls route again | `CCIPLocalRouter.sol:139-142`; `...Fork.sol:157-160,288-296,768-777`; `CC:offRamp/OffRamp.sol:235-262` |
| Manual execution | `NO_EXECUTION_ADDRESS` messages are executed immediately | 2.0: queued by default (`RESPECT_NO_EXEC`) and run by `executePendingV2Message`; 1.6 manual execution window not modelled | `README.md:246`; `...Fork.sol:247,1047-1067,438-455` |
| Nonces and out-of-order execution | None (a counter only for unique ids); `allowOutOfOrderExecution` is not read | 1.6: nonce check lives in `_executeSingleReport` and is bypassed; 2.0 has `messageNumber` assigned by the real OnRamp | `CCIPLocalRouter.sol:55-57,223-229`; `OffRamp1.6.0(embedded):477-483`; `CC:onRamp/OnRamp.sol:242` |
| Sequence / message numbers | None | Real (OnRamp counters) | `CC:onRamp/OnRamp.sol:242` |
| Message id derivation | Fake (nonce + sender + dest + message) | Real | claim 25 |
| Fees and pricing | One constant (default 0), native or fee token transfer to the router | Real fee computation by real FeeQuoter, if the test pays it | `CCIPLocalRouter.sol:106-112,254-261` |
| Token pools, rate limits, pool CCVs | None: tokens go sender to receiver by `transferFrom` | Real pools used by real OnRamp/OffRamp (2.0 and 1.6 `executeSingleMessage`) | `CCIPLocalRouter.sol:135-137`; `README.md:241-243`; `OffRamp1.6.0(embedded):592-602` |
| Lane gas-limit caps | Only a `uint32` check | Real FeeQuoter | `CCIPLocalRouter.sol:235-241`; `README.md:244-245` |
| Time-based behaviour (permissionless execution threshold, expiry) | None | None modelled by the simulator; real contracts apply `block.timestamp` of the fork | no references in simulator sources |
| Execution by an executor identity | n/a | 2.0 `execute` is called by the simulator contract address; 1.6 call is made as the OffRamp itself | `...Fork.sol:670,695,768` |

## 5. Harness options (question 4)

### 5.0 Does either mode serve a black-box harness?

- `CCIPLocalSimulator`: the contracts are cheatcode-free (claim 6), so they can in principle be deployed to a long-running node. But they model one chain, a synchronous in-transaction delivery, and emit only `MessageExecuted`/`MsgExecuted`.
- `CCIPLocalSimulatorFork`: in-process only. It is a forge-std `Test` contract built on `vm.recordLogs`, `vm.selectFork`, `vm.startPrank`, `vm.etch`, `vm.makePersistent` (claims 7, 10, 19). Those calls go to the cheatcode address that has no code on anvil. Its forks (`vm.createSelectFork`) are internal to the forge process. A separate indexer process polling JSON-RPC nodes cannot see them.
- JS helper: speaks JSON-RPC, and the three `hardhat_*` methods it needs are accepted by anvil 1.5.1 (claims 17, 18), but it needs `connection.ethers` and real CCIP contracts deployed on the target chain. Whether it works unmodified against an anvil URL through a custom `connection` shim is untested (Open question 2).

### 5.1 Option (a): deploy chainlink-local's mock contracts to anvil with a script

| | |
|---|---|
| What it is | Deploy `CCIPLocalSimulator` (which deploys router, tokens) or only `CCIPLocalRouter` on each anvil; app contracts call `ccipSend`. |
| Would prove | The indexer can decode a real-ABI `Router.MessageExecuted` log from a live JSON-RPC node, including with forced anvil reorgs of that log; token-transfer log handling next to it. |
| Would not prove | Anything about cross-chain lifecycle: no source `CCIPMessageSent`, no destination `ExecutionStateChanged`, no commit, one chain only (source selector hard-coded), same-tx delivery, fake messageId, no sequence number, token-only transfers emit nothing. Two anvils would be two unconnected single-chain simulators. |
| Licence | `CCIPLocalRouter.sol` is MIT; `CCIPLocalSimulator.sol` is BUSL-1.1 (Section 6). |

### 5.2 Option (b): deploy the real CCIP contracts to anvil and play the off-chain roles with test keys

Per-era requirements (from the sources cited in Section 2.4):

- CCIP 2.0 (contracts-ccip 2.0.0): deploy Router, OnRamp, OffRamp, FeeQuoter, TokenAdminRegistry, an RMN (the real `RMN` contract is only a curse registry), a CCV on source (`CommitteeVerifier` behind a `VersionedVerifierResolver`, possibly behind a `Proxy`), a CCV on destination, a default executor, fee token and lane config on both ends. Then:
  - Source: any account calls `Router.ccipSend`; the real OnRamp emits the real `CCIPMessageSent` (2.0 topic0 `0x371bc2ff...`).
  - Destination: the harness takes `encodedMessage` from the log, computes `messageId = keccak256(encodedMessage)`, signs `keccak256(versionTag ‖ messageId)` with the threshold of test signer keys (ordered by ascending address, `v` normalised to 27 by `s' = n - s`), builds `verifierResults = versionTag ‖ uint16(len) ‖ sigs`, and calls `OffRamp.execute(encodedMessage, [ccv], [verifierResults], 0)` from any account. The OffRamp emits the real `ExecutionStateChanged` on SUCCESS or FAILURE. No OCR3 report, no Merkle root, no RMN signature is involved (claims 32, 33, 41, 42).
  - Forced FAILURE and retry are real behaviour of the OffRamp (claim 15), reachable with a reverting receiver, a gas limit too low, or bad verifier results.
  - Existing scaffolding: `chains/evm/contracts/test/e2e/e2e.t.sol` (deployment recipe and event expectations), `test/BaseTest.t.sol`/`RouterFixture.t.sol`/`onRamp/OnRamp/OnRampSetup.t.sol` (setup base contracts), `test/ccvs/CommitteeVerifier/CommitteeVerifierSetup.t.sol` (`_signWithV27`), `test/helpers/OffRampHelper.sol`. All use cheatcodes and mocks (`vm.etch` RMN, `MockVerifier` on destination), so they must be turned into a plain deploy script; they are reusable as a recipe, not as a library (claim 44). The Go deployment operations and the `devenv` in the neighbour repo may offer a ready deployment path, unverified (claim 45).
- CCIP 1.6: requires OCR3 configuration for the commit and exec plugins (oracle signer/transmitter addresses, F), RMN signatures (or `isRMNVerificationDisabled` on the source config), a committed Merkle root, a Merkle proof at execute, plus NonceManager, FeeQuoter, etc. (claim 46). The Solidity sources are not in the neighbour tree; only embedded sources and bytecode. Much more work; only worthwhile if Sentinel must index 1.6 `CommitReportAccepted`.

| | |
|---|---|
| Would prove | Sentinel decodes the real-ABI events from real contracts: `CCIPMessageSent`, `ExecutionStateChanged` (SUCCESS, FAILURE, retry-to-SUCCESS), `MessageExecuted`; message-number/messageId handling; source/destination correlation across two real JSON-RPC nodes; reorg handling on both nodes with forced anvil reorgs; ordering races (execution seen before send is finalised, and so on). |
| Would not prove | That the real DON, commit or RMN would behave this way (2.0 has no commit; CCV attestations are test-signed, not Chainlink-signed); production finality timing; production configuration (CCV sets, executors); fees equal to production values (fees are config-driven). |
| Licence | BUSL-1.1 for OnRamp/OffRamp/Router/FeeQuoter/CommitteeVerifier/RMN (Section 6). |
| Cost / risk | Highest build effort; deploy-script and chain-config correctness are on us; contract version drifts from the neighbour HEAD (HEAD != 2.0.0 tag for RMN, BaseVerifier, CommitteeVerifier `virtual`); our chain ids must be consistent because `SignatureQuorumValidator` caches the chain id at deployment (`ForkedChain`). |

### 5.3 Option (c): minimal emitter contracts with ABI-identical events

| | |
|---|---|
| What it is | Tiny contracts that `emit` `CCIPMessageSent` (on chain A) and `ExecutionStateChanged` (on chain B), with caller-supplied fields, on two anvils. Event declarations (and the `Receipt` struct) are copied or generated from the real ABI so topic0 matches the table in 3.2. |
| Would prove | The indexer's log decoding for the declared events, its state machine (sent, source-finalised, executed or failed), correlation by `messageId`, and every ordering or reorg edge case on demand: duplicate logs, FAILURE then SUCCESS, execution before finality, orphaned logs, with forced reorgs. Full control of timing. |
| Would not prove | Anything about real contracts: that `messageId` equals `keccak256(encodedMessage)` (the emitter would have to compute it, or the test would be circular), that real field contents and encodings are what the decoder expects (`encodedMessage` format `MessageV1Codec`), or that emitter-side invariants (message number monotonic, OffRamp state transitions) hold. |
| Licence | Event signatures live in BUSL files (`OnRamp.sol`, `OffRamp.sol`); `MessageV1Codec`, `Client`, `Internal` are MIT. See Open question 6 on copying declarations. |

Combination note (factual): (c) and (b) are complementary. (c) covers failure and ordering permutations cheaply; (b) is the only option that shows our decoder against bytes produced by the real contracts. (a) adds little beyond one `MessageExecuted` decode check.

## 6. Licences

### 6.1 chainlink-local

| Item | Licence | Evidence |
|---|---|---|
| Repo-level (`LICENSE`) | MIT by default; BUSL-1.1 (Change Date 2027-05-23, Change License MIT) for the four files "src/ccip/BurnMintERC677Helper.sol", "src/ccip/CCIPLocalSimulator.sol", "src/ccip/CCIPLocalSimulatorFork.sol", "src/ccip/Register.sol". | `CL:LICENSE:5-34` |
| npm manifest | `"license": "MIT"` | `CL:package.json:4` |
| SPDX `BUSL-1.1` | `BurnMintERC677Helper.sol`, `CCIPLocalSimulator.sol`, `CCIPLocalSimulatorFork.sol`, `Register.sol`, `RegisterData.sol`, `adapters/CCIPForkAdapter{V1dot6,PreV1dot6,V2,Types}.sol`, `adapters/MessageV1CodecDecoder.sol` | `rg SPDX CL:src/ccip` |
| SPDX `MIT` | `CCIPLocalRouter.sol`; everything under `src/test/ccip/*` (Ping, Pong, BasicMessageSender/Receiver, CCVNoOpVerifier, ...); data-feeds and data-streams mocks | `rg SPDX CL:src` |
| `UNLICENSED` | `src/shared/LinkToken.sol` | `CL:src/shared/LinkToken.sol:1` |
| No SPDX line | `src/shared/WETH9.sol` carries a GPL-3.0-or-later header text (Dapphub 2015-2017) and is deployed by `CCIPLocalSimulator` | `CL:src/shared/WETH9.sol:1-16` |

Observation: the SPDX headers mark `RegisterData.sol` and the five `adapters/*` files BUSL-1.1, but `LICENSE` lists only four files as BUSL; `LICENSE` is silent on the adapters and `RegisterData.sol`. Also, the `LICENSE` text states the Change Date and Change License but does not reproduce the BUSL 1.1 text or an Additional Use Grant; I did not find one in the repo. So what the BUSL parameters permit for these four files comes from the standard BUSL 1.1 terms (below, from the neighbour repo's copy), not from chainlink-local itself.

Files we would most likely import/deploy: `CCIPLocalRouter.sol` (MIT); `CCIPLocalSimulator.sol` (BUSL-1.1) which also pulls `WETH9` (GPL header) and `LinkToken` (UNLICENSED); fork simulator and adapters (BUSL-1.1, and not usable outside forge anyway).

### 6.2 chainlink-ccip contracts (option b)

| Item | Licence | Evidence |
|---|---|---|
| Parameters (`contracts/LICENSE.md`) | BUSL 1.1; Licensor SmartContract Chainlink Limited SEZC; Licensed Work "Cross-Chain Interoperability Protocol v2.0"; Change Date April 1, 2030; Change License MIT. Same parameters at tag `contracts-ccip-v2.0.0`. | `CC:LICENSE.md:1-20`; `git show contracts-ccip-v2.0.0:chains/evm/contracts/LICENSE.md` |
| Repo root `LICENSE` | Separate parameters for non-contract directories: BUSL 1.1, Change Date May 23, 2027 (applies to `commit`, `execute`, `internal`, `pkg`, `spec` dirs). Not the contracts. | `chainlink-ccip@96d76175:LICENSE:5-8` |
| SPDX counts, non-test `.sol` under `chains/evm/contracts` | BUSL-1.1: 55; MIT: 49; Apache-2.0: 3 | `grep -rh SPDX` |
| BUSL files we would deploy | `onRamp/OnRamp.sol`, `offRamp/OffRamp.sol`, `Router.sol`, `FeeQuoter.sol`, `tokenAdminRegistry/TokenAdminRegistry.sol`, `ccvs/CommitteeVerifier.sol`, `ccvs/components/*`, `ccvs/VersionedVerifierResolver.sol`, `rmn/RMN.sol`, `executor/Executor.sol`, `Proxy.sol`, `interfaces/ICrossChainVerifierResolver.sol`; test base and helpers (`test/BaseTest.t.sol`, `RouterFixture.t.sol`, `test/helpers/OffRampHelper.sol`, `e2e.t.sol`) | head of each file |
| MIT files | `libraries/{Client,Internal,MessageV1Codec,ExtraArgsCodec,FinalityCodec}.sol`, `interfaces/{IRouterClient,IRouter,IAny2EVMMessageReceiver(V2),ICrossChainVerifierV1,IRMN}.sol`, `applications/CCIPReceiver.sol`, `test/mocks/{MockVerifier,MockRouter}.sol` | head of each file |

Quoted grant and restriction text (BUSL 1.1, `contracts/LICENSE.md`):

- Grant: "The Licensor hereby grants you the right to copy, modify, create derivative works, redistribute, and make non-production use of the Licensed Work. The Licensor may make an Additional Use Grant, above, permitting limited production use."
- Compliance: "All copies of the original and modified Licensed Work, and derivative works of the Licensed Work, are subject to this License." and "You must conspicuously display this License on each original or modified copy of the Licensed Work."
- Conversion: "Effective on the Change Date, or the fourth anniversary of the first publicly available distribution of a specific version of the Licensed Work under this License, whichever comes first, the Licensor hereby grants you rights under the terms of the Change License, and the rights granted in the paragraph above terminate." (Change Date: April 1, 2030.)
- Additional Use Grant (`v2.0-CCIP-License-grants.md`): production use only "solely for purposes of" (1) importing client-side libraries or example clients, (2) token pool contracts, (3) committee verifier components. It "does not permit production use of the Licensed Work (or any component thereof) to create, operate, or offer a cross-chain messaging protocol or service that competes with" CCIP.

Factual reading for our use (not legal advice; Open question 6): compiling and deploying these contracts to local anvil nodes for tests is "non-production use". Copying the source into our repo is a right the licence grants ("copy, modify, ... redistribute"), but each copy stays under BUSL-1.1 and must display the licence; it would not become MIT or whatever the rest of Sentinel is licensed under until the Change Date. The npm manifest for `@chainlink/contracts-ccip` also declares `BUSL-1.1`. For chainlink-local's BUSL files, which take effect through the LICENSE parameters only, the Change Date is 2027-05-23 (about five months after today, 2026-12-10), after which the Change License is MIT.

## 7. Open questions

1. Do `CCIPLocalSimulator` and `CCIPLocalRouter` compile (solc 0.8.24, cancun, remappings from `remappings-npm.txt`) and deploy to anvil with `forge create`/`forge script`, and is the deployment gas within the default block limit? I did not build (barred). Contracts are cheatcode-free (claim 6) but not run.
2. Does `scripts/CCIPLocalSimulatorFork.js` run against a plain anvil URL if the caller supplies a `{ethers, provider}` shim? The three `hardhat_*` methods are accepted by anvil 1.5.1 (claim 18), but the helper is only tested upstream with Hardhat 3 fork connections (`CL:test/e2e/ccip/CCIPLocalSimulatorForkHelper.test.js`, not read).
3. For the 2.0 execute path against a locally deployed (non-forked) stack: does `_pointResolverAtSyntheticVerifier`'s approach (set code `0x00` at a deterministic address, then impersonate the resolver owner) work with our own deployed `VersionedVerifierResolver`? Untested. Not needed if we sign for real (claim 42).
4. Pre-1.6 (`EVM2EVMOffRamp` 1.2/1.5): I did not read the source. I assume `executeSingleMessage` bypasses `_execute`/Merkle proof the same way as 1.6 and therefore emits no `ExecutionStateChanged`. Unverified.
5. Is the neighbour clone's `contracts-ccip-v2.0.0` tag identical to what npm `@chainlink/contracts-ccip@2.0.0` ships? I did not download the tarball (claim 40 is medium). Differences between the tag and HEAD exist (RMN 2.1.0, `virtual` modifiers, `SuccinctZKVerifier`).
6. Licensing questions we cannot settle from the repos: (a) whether BUSL files copied into a test directory of an open-source repo (under a different licence) are acceptable; (b) whether copying event declarations from BUSL files into emitter contracts (option c) is a derivative work; (c) chainlink-local's `LICENSE` omits the adapters and `RegisterData.sol` from its BUSL list while their SPDX headers say BUSL-1.1; (d) `WETH9.sol` GPL-3.0-or-later header and `LinkToken.sol` `UNLICENSED` inside an MIT/BUSL package. Needs counsel or maintainers.
7. Behavioural caveat I could not test: re-sending a byte-identical message after a revert (`vm.revertTo`) is treated as already processed by the simulator's `s_processedMessages` (stored in a persistent contract). Relevant only if reorg tests were run inside forge.
8. The `devenv` and Go deployment code (claim 45): do they run offline, on this macOS machine, without private images? Not tried; would answer whether a full-stack local CCIP exists as an option (d) with a real DON.
9. The anvil reorg methods (`anvil_reorg`, `anvil_rollback`) exist in 1.5.1 but their exact parameter shapes and the log-removal behaviour seen over `eth_getLogs`/`eth_subscribe` were not exercised; they are the Sentinel harness's concern, not chainlink-local's.
10. The statement that CCIP 2.0 is what live mainnet lanes run today (claim 47) is the repo's; not verified against on-chain state or Chainlink docs.

## 8. Summary

1. `chainlink-local@af2b3da7` is tag v0.3.1 (npm `@chainlink/local@0.3.1`, MIT manifest). Pins `@chainlink/contracts-ccip` 2.0.0 (CCIP 2.0, CCV-based), solc 0.8.24, cancun.
2. Local mode (`CCIPLocalSimulator`): ONE chain, one mock router, in-tx synchronous delivery. It emits only `MessageExecuted(bytes32,uint64,address,bytes32)` (same topic0 as the real Router, `0x9b877de9...16b6`) and a test-only `MsgExecuted`. No OnRamp/OffRamp, no `CCIPMessageSent`, no `ExecutionStateChanged`, fake messageId, no sequence numbers.
3. Fork mode (`CCIPLocalSimulatorFork`) is a forge-std `Test` contract: it needs `vm.recordLogs/selectFork/startPrank/etch`. It works only inside `forge test` (or Hardhat 3 Solidity tests) against forks of REAL networks. It cannot run against two long-running anvils and its forks are invisible to an external indexer.
4. In fork mode events come from the real contracts (2.0 `CCIPMessageSent` `0x371bc2ff...`, `ExecutionStateChanged` `0x8c324ce1...`; 1.6 `0x192442a2...`; pre-1.6 `0xd0c3c799...`); the simulator emits nothing. Topic0s match the real Go bindings.
5. Fork 1.6/pre-1.6 "delivery" pranks as the OffRamp and calls `executeSingleMessage` directly: no commit, no Merkle proof, no RMN, no OCR3, no nonce, no `ExecutionStateChanged`, no state write on the OffRamp (verified for 1.6.0).
6. Fork 2.0 delivery calls the real permissionless `OffRamp.execute` and fakes CCV verification by re-pointing the CCV resolver to a no-op verifier via owner prank. Delivery is a second, test-triggered call, not same-tx.
7. CCIP 2.0 has NO commit step and NO Merkle root. Execution needs only CCV attestations; RMN is only a curse check. Our lifecycle model must not assume "committed" for 2.0 lanes (only 1.6 has `CommitReportAccepted` `0xb967c9b9...`).
8. Not modelled by either mode: DON/commit/OCR3, RMN blessing, finality waiting, reorgs, retry flows (beyond what real OffRamp does), manual-execution window (1.6), nonces/ordering, real fees (local), pools and rate limits (local), cross-chain separation (local).
9. Option (a) (deploy mocks to anvil): feasible in principle (cheatcode-free, untested), but proves only one `MessageExecuted` decode. Not a lifecycle harness.
10. Option (b) (real 2.0 contracts on two anvils, our own test keys): feasible and the only way to show real-contract bytes. We play: sender (`ccipSend`), CCV signers (ECDSA over `keccak256(versionTag ‖ messageId)`, v=27, sorted by signer address, threshold from `CommitteeVerifier` config), executor (`OffRamp.execute`). No OCR3/RMN signing. 1.6 would need OCR3 + RMN + Merkle: much heavier.
11. Upstream scaffolding (`chainlink-ccip` `test/e2e/e2e.t.sol`, `BaseTest`, `OnRampSetup`, `CommitteeVerifierSetup._signWithV27`) is a recipe, not a library: Foundry-in-process with `vm.etch`/`mockCall`; e2e uses `MockVerifier` on dest. Go deployment ops and a Docker `devenv` (2 anvils + 4 nodes) exist upstream; unverified.
12. Option (c) (minimal emitters, ABI-copied): cheapest, full control of ordering, failure, retry, reorg; proves decoder and state machine only, not that real contracts produce those bytes.
13. Suggested split (decision is yours): (c) for edge-case permutations, (b) for a small number of real-contract end-to-end scenarios; claim only "decodes real contract events from a local 2.0 deployment", never "validated against live CCIP".
14. anvil 1.5.1 accepts `hardhat_impersonateAccount`, `hardhat_setBalance`, `hardhat_setCode`; `anvil_reorg`/`anvil_rollback` exist (shapes untested). Cheatcode address has no code on anvil.
15. Licences: chainlink-local is MIT except 4 BUSL files (Change Date 2027-05-23 to MIT); SPDX also marks RegisterData and adapters BUSL, which LICENSE omits. `CCIPLocalRouter.sol` is MIT.
16. chainlink-ccip 2.0 contracts (OnRamp, OffRamp, Router, FeeQuoter, CommitteeVerifier, RMN) are BUSL-1.1, Change Date 2030-04-01 to MIT. Grant: copy, modify, redistribute and NON-PRODUCTION use; copies stay under BUSL with the licence displayed. Local test deployment is non-production; our repo cannot relicense those copies. `Client`, `Internal`, `MessageV1Codec`, interfaces are MIT.
17. Neighbour HEAD differs from the 2.0.0 tag (RMN 2.1.0, `virtual`, new verifiers); events I cite are unchanged. Pin to `contracts-ccip-v2.0.0` for option (b).
18. Open before building: compile/deploy of the mock router untested; pre-1.6 behaviour unread; licence copying questions need counsel; devenv/Go deployment unrun. Full list in Section 7.
