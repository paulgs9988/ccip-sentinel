# Send and execution semantics: what the events mean, and when a message is ready

Scope: the meaning of each field of the events the service decodes, which outcomes of an execution leave an event and
which leave nothing, when a message may be executed again, and the rule by which CCIP's own off-chain components
decide that a message has waited long enough on its source chain. It complements
[chainlink-ccip.md](chainlink-ccip.md) and [chainlink-ccv.md](chainlink-ccv.md), and corrects them in the places listed
in section 6.

Everything here was read from the pinned clones on 2026-12-11 (see [SOURCES.md](SOURCES.md)) or computed from the golden
fixtures in `fixtures/golden/`. Nothing was read from a live chain.

Citation shorthand:

- `ccip@v2.0.0:` = chainlink-ccip at tag `contracts-ccip-v2.0.0` (`c2c125c`); `ccip@v1.6.0:` = tag
  `contracts-ccip-v1.6.0` (`e9476e9`); `ccip@main:` = `96d7617`. `C/` = `chains/evm/contracts/`.
- `ccv@main:` = chainlink-ccv `8aa96bb`.
- Line numbers are those of `git show <commit>:<path>`.

For the files cited, `main` differs from the 2.0.0 tag as follows: OnRamp and OffRamp in formatting only;
MessageV1Codec, FinalityCodec, Internal, Router, FeeQuoter, Executor and TokenPool are identical; RMN and the token
verifiers are 2.1.0 on `main`. Tag v1.6.4 (OffRamp `1.6.2-dev`) has the same execution and commit logic as v1.6.0.

Status values: **source** = read in released source; **fixture** = computed from the golden fixtures; **inferred** =
reasoning from what was read.

## 1. `CCIPMessageSent` (2.0)

| Claim | Evidence | Status |
|---|---|---|
| The indexed `sender` and the sender packed into `encodedMessage` are the same value: both come from the `originalSender` argument of `forwardFromRouter`, which only the lane's Router can supply and which cannot be zero; the Router passes its own `msg.sender`. | `ccip@v2.0.0:C/onRamp/OnRamp.sol:206-211,226,228,249,353`; `C/Router.sol:151` | source |
| Chainlink's verifier discards a log in which the two differ, as a violated invariant. | `ccv@main:integration/pkg/accessors/evm/evm_source_reader.go:483-486` | source |
| In all three 2.0 send fixtures the packed sender is 32 bytes (a left-padded address) and equals `topics[2]`. | `fixtures/golden/v2_0/ccip_message_sent/` | fixture |
| The sender is the caller of `Router.ccipSend`. It can be a contract, and it can differ from the signer of the transaction (in fixture `base-1` it does, and the transaction's recipient is not the Router). | as above | inferred |
| `feeToken` is the fee token as the OnRamp received it. For payment in the native coin the Router first replaces the zero address with the wrapped native token, so the event never carries the zero address. Every receipt's `feeTokenAmount` is in the smallest unit of this token. | `ccip@v2.0.0:C/onRamp/OnRamp.sol:141,355`; `C/Router.sol:120-123,131-132` | source |
| `tokenAmountBeforeTokenPoolFees` is the amount of the single transferred token as the sender requested it, or 0 when no token is sent; a message carries at most one token. The amount inside the packed message is what the pool reports for the destination: the input less the pool's fee for V2 pools, unchanged for V1 pools. | `ccip@v2.0.0:C/onRamp/OnRamp.sol:263,356,740-742,756-758,775`; `C/pools/TokenPool.sol:293-295` | source |
| `messageId` is `keccak256(encodedMessage)`, over exactly the bytes the event carries. The OffRamp recomputes it from the `encodedMessage` it is given and uses it as its state key and as the event topic. | `ccip@v2.0.0:C/onRamp/OnRamp.sol:328-329,357`; `C/offRamp/OffRamp.sol:228,230,260` | source |
| The hash of `encodedMessage` equals `topics[3]` in all three send fixtures, and the three 2.0 execution fixtures carry the same three ids. | `fixtures/golden/v2_0/` | fixture |

### 1.1 Receipts

| Claim | Evidence | Status |
|---|---|---|
| `struct Receipt { address issuer; uint32 destGasLimit; uint32 destBytesOverhead; uint256 feeTokenAmount; bytes extraArgs; }`, in that ABI order. | `ccip@v2.0.0:C/onRamp/OnRamp.sol:134-146` | source |
| Order of the array: one receipt per verifier, in the order of the merged list (those the sender or the lane default named, then those the lane mandates, then those the pool requires); then the token pool, if a token is sent; then the executor; then the network fee. | `:129-133,289,403-404,969-973,988` | source |
| Issuers: a verifier receipt names the address the sender or the lane named (the resolver, not the implementation behind it); the pool receipt names the pool, not the token; the executor receipt names the executor; the network-fee receipt names the caller of the OnRamp, that is the Router, as a label and not as a payee. | `:992-993,1002,1020-1022,1068-1073,1130` | source |
| The OnRamp's fee is the sum of `feeTokenAmount` over all receipts, and `getFee` returns that sum. | `:964-966,1086-1100` | source |
| The sum is a lower bound on what the sender paid, not always the amount. For an ERC-20 fee token the Router pulls exactly the quoted fee. For the native coin it takes the whole `msg.value`, whatever its size, and the OnRamp only requires that the computed fee does not exceed what was provided. | `ccip@v2.0.0:C/Router.sol:129,136-137`; `C/onRamp/OnRamp.sol:290-298` | source |
| Receipt sums in the fixtures: 362173897402483 (`ethereum-1`, 4 receipts), 442040847337029 (`base-1`, 3), 3667519025254910 (`bsc-1`, 4). Order and issuers agree with the code; the verifier receipt's fee is 0 in all three. | `fixtures/golden/v2_0/ccip_message_sent/` | fixture |
| `executionGasLimit` in the packed message is not the sum of the receipts' `destGasLimit`: a per-byte gas charge is added. | `ccip@v2.0.0:C/FeeQuoter.sol:314`; the three fixtures fit `sum + bytes x factor` | source, fixture |

### 1.2 The message number

| Claim | Evidence | Status |
|---|---|---|
| `messageNumber` is assigned by pre-incrementing a `uint64` counter that the OnRamp keeps per destination selector. The first message is 1, and reconfiguring the lane does not reset it. On one canonical chain it rises by exactly one per successful send, without gaps or repeats. | `ccip@v2.0.0:C/onRamp/OnRamp.sol:96-99,195-199,242`; `C/invariants/MESSAGE_LIFECYCLE_INVARIANTS.md:5-8` | source |
| After a reorganisation a message can receive a different number; uniqueness is promised only for sends older than finality. | `ccip@v2.0.0:C/libraries/MessageV1Codec.sol:128-131` | source |
| A replacement OnRamp starts again at 1, and an OffRamp accepts a list of OnRamps per source, so `(source selector, message number)` does not identify a message on the destination. The message id does. | `ccip@v2.0.0:C/offRamp/OffRamp.sol:93` | inferred |

## 2. `ExecutionStateChanged` (2.0)

| Claim | Evidence | Status |
|---|---|---|
| States: 0 UNTOUCHED, 1 IN_PROGRESS, 2 SUCCESS, 3 FAILURE. The event is emitted in one place and only with SUCCESS or FAILURE. | `ccip@v2.0.0:C/libraries/Internal.sol:160-165`; `C/offRamp/OffRamp.sol:255-260` | source |
| `execute(bytes,address[],bytes[],uint32)` has no access control: anyone may execute, and anyone may retry a FAILURE at any time. There is no separate manual entry point and no waiting period. | `ccip@v2.0.0:C/offRamp/OffRamp.sol:182-193,235-238`; `C/invariants/MESSAGE_LIFECYCLE_INVARIANTS.md:40` | source |
| A FAILURE event is possible only from UNTOUCHED. A retry of a FAILURE that fails again reverts with `NoStateProgressMade(bytes32,bytes)` (`0x10afb5b6`) and leaves no log. A retry that succeeds emits SUCCESS. A message therefore has at most one FAILURE event and at most one SUCCESS event on one canonical chain. | `:244-260,248-253`; test `C/test/offRamp/OffRamp/OffRamp.execute.t.sol:245-262` | source |
| Executing a message that is already SUCCESS reverts with `SkippedAlreadyExecutedMessage(bytes32,uint64,uint64)` (`0x5e570e51`), no log. | `:235-238`; test `:468-490` | source |
| The default executor does not send over an existing honest attempt and treats an honest failed attempt as final. | `ccv@main:executor/pkg/executor/cl_executor.go:304-310` | source |

Outcomes of a first attempt:

| Cause | What is on chain | Evidence |
|---|---|---|
| The receiver reverts | FAILURE event (`ReceiverError`) | `ccip@v2.0.0:C/offRamp/OffRamp.sol:401-402,244-260` |
| Token release or mint fails | FAILURE event (`TokenHandlingError` or `NotACompatiblePool`) | `:796-836,357-361` |
| The inner call or the receiver runs out of gas | FAILURE event | tests `C/test/offRamp/OffRamp/OffRamp.execute.t.sol:233-243,293-328` |
| Verification fails (a required verifier is missing, the optional quorum is not reached, a verifier rejects) | FAILURE event, because verification runs inside the same inner call | `:338-352,653-655,671-673,345-347` |
| The receiver does not allow the finality the message requested | FAILURE event on the destination; the send itself succeeded | `ccip@v2.0.0:C/onRamp/OnRamp.sol:568-571`; `C/offRamp/OffRamp.sol:721-722` |
| The lane or the chain is cursed | revert `CursedByRMN`, no log | `:199-201` |
| Too little gas at entry | revert `InsufficientGasToCompleteTx`, no log | `:275-278` |
| Source not enabled, OnRamp not allowed, wrong OffRamp or destination selector, mismatched verifier arrays, gas override below the message's limit | revert, no log | `:202-224` |

`returnData` is the return data of the OffRamp's own inner call, cut to 132 bytes (`MAX_RET_BYTES`,
`ccip@v2.0.0:C/libraries/Internal.sol:29-31`; `C/offRamp/OffRamp.sol:272-293`). On SUCCESS it is empty (all three
fixtures). On FAILURE it is an error of the OffRamp, most often `ReceiverError(bytes)` (`0x0a8d6e8c`) wrapping the
receiver's revert data, or `TokenHandlingError(address,bytes)` (`0x9fe2f95a`); the Router has already cut the receiver's
own data to 132 bytes (`ccip@v2.0.0:C/Router.sol:159,173-175`). By ABI layout only the first 64 bytes of the receiver's
revert data survive inside `ReceiverError` and only 32 inside `TokenHandlingError` (inferred). It is expected to be
empty when the inner call simply ran out of gas (inferred).

### 2.1 Nothing marks a message as verified before execution

Looked for and not found at the 2.0.0 tag: any event or state on the OffRamp other than the two configuration events
and `ExecutionStateChanged` (`ccip@v2.0.0:C/offRamp/OffRamp.sol:57-65`; state is written only in `execute`, `:242,258`);
any event of the CommitteeVerifier beyond configuration (`verifyMessage` is a `view`,
`ccip@v2.0.0:C/ccvs/CommitteeVerifier.sol:85-89`); the same for the resolver and the CCTP and Lombard verifiers. The
three real execution receipts in `fixtures/golden/observations/receipt_logs.json` contain no log from a verifier
contract. On the off-chain side the aggregator is a gRPC service with PostgreSQL storage and the indexer polls it;
neither holds a chain client (`ccv@main:aggregator/pkg/handlers/write_commit_verifier_node_result.go:67-69`;
`ccv@main:indexer/pkg/discovery/README.md:11-19`). The executor fetches verifier results from the indexer and submits
them as calldata of `execute` (`ccv@main:executor/pkg/executor/cl_executor.go:337,380-384`).

On the source side `CCIPMessageSent` is the only log that carries the message id or the message number. Token pool
events (`LockedOrBurned`, `OutboundRateLimitConsumed`, `FastFinalityOutboundRateLimitConsumed`,
`ccip@v2.0.0:C/pools/TokenPool.sol:64,78,82`) carry neither.

On `main` only, and not in 2.0.0: a development verifier (`SuccinctZKVerifier 0.0.1-dev`) emits
`BlockHashProven(uint64 indexed sourceChainSelector, uint256 indexed blockNumber, bytes32 blockHash)` when a source
block hash is proven on the destination. It is per block, not per message.

## 3. Source-chain readiness (2.0)

The rule Chainlink's verifier applies before it signs is `Finality.IsMessageReady(msgBlock, latest, latestSafe,
latestFinalized)` (`ccv@main:protocol/finality.go:98-120`):

| Requested finality | Ready when |
|---|---|
| `0x00000000` (finalized) | `msgBlock <= latestFinalized` |
| `0x00010000` (safe) | `msgBlock <= latestSafe`; when no safe block is available (`latestSafe == 0`), the finalized rule |
| a depth `N` in the low 16 bits, no flag bits | `msgBlock <= latest` and `latest - msgBlock >= N`, or `msgBlock <= latestFinalized`, whichever holds first |
| unknown flag bits | the finalized rule |

- The three block numbers are read once per poll from the source reader and passed to the rule
  (`ccv@main:verifier/pkg/sourcereader/service.go:468,481,985-991,1274`). The verifier has no finality rule of its own:
  "finalized" is whatever the operator's chain configuration reports, a finality tag or a configured depth
  (`ccv@main:pkg/chainaccess/interfaces.go:17-33`; `ccv@main:integration/pkg/accessors/evmconfig/config.go:43-45`).
- A message whose sequence number was touched by a reorganisation must reach full finality whatever it requested
  (`ccv@main:verifier/pkg/sourcereader/service.go:1261-1272`).
- Before signing, the verifier also requires that the lane is not cursed or disabled, that the block's hash is still
  the one seen at discovery, and that no finality violation was detected
  (`ccv@main:verifier/pkg/sourcereader/admission.go:20-38`; `service.go:895-936,981-983,1116,1212-1232`). No extra time
  or block margin is configurable (`ccv@main:verifier/pkg/vtypes/types.go:49-60`).
- No code was found that withdraws a verification already published when a reorganisation happens afterwards.
- On a detected finality violation the verifier disables the source chain until an operator resets it
  (`ccv@main:verifier/pkg/sourcereader/finality_checker.go:186-226`; `service.go:1291-1314,1364-1377`).

What may be requested is limited on chain, per contract and not per lane (`ccip@v2.0.0:C/libraries/FinalityCodec.sol:68-122`):
0 is always allowed; a flag needs the same flag in the allowed value; a depth needs a non-zero allowed depth and must be
at least that depth, so the allowed depth is a minimum number of confirmations; a request names one mode only. A
request that a verifier, the executor or a pool does not allow makes the send revert
(`InvalidRequestedFinality(bytes4,bytes4)`, `0xdf63778f`). A request that the receiver does not allow passes on the
source and fails on the destination.

Consequence for an observer: readiness computed from the message's finality field and the chain's head, safe and
finalized blocks is the same rule, applied to the observer's own view of those blocks. The moment at which a particular
verifier considered the message ready depends on that verifier's provider, polling and configuration, and is not
visible. A computed readiness time is an estimate of the earliest moment, not an observation of CCIP's own.

## 4. Execution and commit in 1.6

Line numbers refer to `ccip@v1.6.0:C/offRamp/OffRamp.sol`.

| Claim | Evidence | Status |
|---|---|---|
| `ExecutionStateChanged` is emitted only with SUCCESS (2) or FAILURE (3). A failed first attempt by the DON does emit FAILURE. | `:519-537,546-564` | source |
| `messageHash` in the event is the Merkle leaf (`Internal._hash(message, metaDataHash)`), not the message id; the metadata hash covers the source selector, the destination selector and the OnRamp. | `:399-406,424,531`; `ccip@v1.6.0:C/libraries/Internal.sol:112-133` | source |
| In the three 1.6 execution fixtures the message hash differs from the message id, and for sequence number 9803 it equals the single-message root in `v1_6/commit_report_accepted/ethereum-2.json`. | `fixtures/golden/v1_6/` | fixture |
| `manuallyExecute` has no access check. Per message it requires that the state is FAILURE, or that `block.timestamp - timestampCommitted > permissionLessExecutionThresholdSeconds` (strictly greater), where `timestampCommitted` is the block timestamp stored when the message's root was committed; otherwise it reverts `ManualExecutionNotYetEnabled`. The threshold is in the OffRamp's dynamic configuration. | `:279-284,429,456-464,896,129` | source |
| By state: SUCCESS and IN_PROGRESS never run again. UNTOUCHED: the DON once, or anyone after the threshold. FAILURE: only manually, by anyone, at once; the DON skips it. A manual retry of a FAILURE that fails reverts (`ExecutionError`) and leaves no event. | `:438-477,507-517`; `ccip@v1.6.0:C/ocr/MultiOCR3Base.sol:271-282` | source |
| Skip events, none with indexed parameters: `SkippedReportExecution(uint64 sourceChainSelector)` topic0 `0xaab522ed53d887e56ed53dd37398a01aeef6a58e0fa77c2173beb9512d894933` (DON execution while the source is cursed; the whole report is skipped); `AlreadyAttempted(uint64 sourceChainSelector, uint64 sequenceNumber)` `0x3ef2a99c550a751d4b0b261268f05a803dfb049ab43616a1ffb388f61fe65120` (DON execution of a message in FAILURE); `SkippedAlreadyExecutedMessage(uint64 sourceChainSelector, uint64 sequenceNumber)` `0x3b575419319662b2a6f5e2467d84521517a3382b908eb3d557bb3fdb0c50e23c` (any execution, DON or manual, of a message that is SUCCESS or IN_PROGRESS). | `:86-87,94,378-386,438-454,470-476` | source |
| `RootRemoved(bytes32)` is declared and never emitted in v1.6.0 to v1.6.4. | `:93`; search of non-test Solidity at each tag | source |
| Blessed roots are those covered by RMN signatures checked in the commit transaction; unblessed roots belong to sources whose configuration disables RMN verification. Both are stored and executed in the same way. A root is never committed twice (`RootAlreadyCommitted`). | `:819-822,860-861,873-877,890-893,895-896,919-927` | source |
| Ranges of one source do not overlap and leave no gaps: a root's `minSeqNr` must equal the source's next expected number, and the next expected number becomes `maxSeqNr + 1`. The counter starts at 1. | `:883-885,895,1024-1034` | source |
| A `CommitReportAccepted` can carry no roots at all (price updates only). Three of the four commit fixtures do. | `:824-842`; `fixtures/golden/v1_6/commit_report_accepted/` | source, fixture |

## 5. Not established

- How the head tracker that Chainlink nodes use derives "latest", "safe" and "finalized", including the arithmetic of
  depth mode: it lives in modules that are in none of the clones.
- `CallWithExactGas.sol` is in no clone; the 132-byte cut at the Router is cited from the Router and its test.
- The amount actually paid in the fixture transactions, and whether it was paid in the native coin: the fixtures hold
  no transaction value and no token transfer logs.
- Production values: allowed-finality settings, `permissionLessExecutionThresholdSeconds`, operators' finality depth.
- The events of Circle's and Lombard's own contracts, to which the token verifiers pass the message id.

## 6. Corrections to the other notes

1. chainlink-ccip.md ties the 1.6 `SkippedAlreadyExecutedMessage` to DON execution. A manual execution of an already
   executed message emits it too and does not revert.
2. chainlink-ccv.md says source-finality readiness can be computed from the finality field and the chain heads. That is
   the rule, but the verifier also forces full finality after a reorganisation, uses its operator's own notion of
   "finalized", and applies curse, disablement and block-hash checks. A computed time is an estimate (section 3).
3. The sum of the receipts can be less than what the sender paid; the last receipt's issuer is the Router and is not a
   payee (1.1).
4. `feeToken` is the wrapped native token for native payments, never the zero address; the indexed `sender` is the
   Router's caller and can differ from the transaction's signer (section 1).
5. chainlink-ccip.md describes one OnRamp per source chain for 2.0. The 2.0 OffRamp stores a list of allowed OnRamps
   per source and the counter lives in each OnRamp, so executions are keyed by message id, not by source and message
   number (1.2).
6. The 2.0 outcome table in chainlink-ccip.md lists only results that depend on the stored state. A curse, a
   configuration mismatch, mismatched array lengths, a low gas override or too little gas revert without a log even
   for an untouched message (section 2).
7. `returnData` is the OffRamp's wrapping error cut to 132 bytes, not the receiver's raw revert data (section 2).

## Digest

- A 2.0 message has at most one FAILURE and one SUCCESS event. A failed retry reverts and is invisible; so are
  executions blocked by a curse or by configuration. "No event" never means "nobody tried".
- Anyone may execute or retry a 2.0 message at any time. In 1.6, a FAILURE may be retried manually by anyone at once,
  and an untouched message only after `permissionLessExecutionThresholdSeconds` have passed since its root was
  committed, which needs the commit time and the OffRamp's dynamic configuration.
- Readiness is: finalized; or safe (finalized when the chain has no safe block); or `head - block >= N` or finalized,
  whichever comes first. It is an estimate of the earliest moment at which CCIP may act.
- Key executions by message id. `(source, sequence number)` is unique only per OnRamp, and only below finality.
- The fee is the sum of the receipts, in the fee token, as a lower bound on what was paid.
- The 1.6 `messageHash` is the Merkle leaf, not the message id. A 1.6 commit report can carry no roots.
