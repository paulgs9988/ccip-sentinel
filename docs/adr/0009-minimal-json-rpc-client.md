# 0009. A minimal JSON-RPC client instead of go-ethereum
Status: Accepted · Date: 2026-12-10

## Context

The service reads chains and never writes to them (`docs/spec/ARCHITECTURE.md` §1; bare section numbers below refer to
that file). Its whole chain interface is `core.ChainClient` (`internal/core/chain.go`): six read methods
(`HeaderByNumber`, `HeaderByTag`, `HeadersByNumbers`, `Logs`, `TransactionByHash`, `Call`) that map onto five JSON-RPC
methods: `eth_getBlockByNumber`, `eth_getLogs`, `eth_getTransactionByHash`, `eth_call` and `eth_chainId` (§5 table).
Of a block header it decodes four fields: `number`, `hash`, `parentHash`, `timestamp` (§5, `core.Header`).

The pool needs things a general-purpose client does not give directly: batching of `eth_getLogs` with the anchor
header in one HTTP request (§5.1), classification of every failure into `core.ErrorKind` from HTTP status, JSON-RPC code
and message text (§5.2), a response size limit, and rewriting of transport errors so that provider URLs never leak
(§5.2 "Secrecy").

The chains in scope are not uniform. They include Arbitrum (chain type `arbitrum`), Base and OP (`optimismBedrock`),
Polygon, Avalanche and BSC (`docs/research/chainlink-node.md` §3), and later possibly others. `core.Header` is
"deliberately small: full header schemas differ between EVM chains, and decoding fields we do not use would make the
client fail on chains that omit or rename them" (`internal/core/types.go`).

## Decision

`internal/rpc` contains its own JSON-RPC 2.0 client over `net/http`: request and batch encoding, response decoding into
`core` types, hex quantity and data decoding, and the error classification of ADR 0008. It decodes only the fields
listed above for headers, and for logs and transactions only the fields of `core.Log` and `core.Transaction`.

ABI decoding for the handful of events the service indexes lives with the protocol code (`internal/ccip/`, §3) and is
written by hand from the published event signatures. On CCIP 2.0 lanes these are `CCIPMessageSent` on the source
OnRamp and `ExecutionStateChanged` on the destination OffRamp, plus `MessageExecuted` on the Router
(`docs/research/official-docs.md` §2 claims 8 and 9, §5 "Message stages"). Decoders are tested against real logs
captured from public chains, not only against encodings produced by the same code.

`core` depends only on the standard library and pgx types (§3). go-ethereum is denied for the whole module by the
linter's `depguard` rule `forbidden-dependencies` (`.golangci.yml`).

## Alternatives considered

**go-ethereum (`ethclient`, `core/types`, `accounts/abi`).** It would provide the client and ABI decoding in a few
lines. It lost on three points:

- Licence. The go-ethereum library packages are LGPL-3.0. Linking them into a statically built Go binary brings
  obligations that the project would rather not carry for a dependency of which it uses a small part.
- Size. It pulls in a large dependency tree (cryptography, trie, p2p-adjacent packages) for five RPC methods, which
  widens the surface the vulnerability scan (§15 `make security`) must keep clean.
- Header decoding. Its header type marks many fields as required when decoding JSON and fails the whole response when
  a chain omits or renames one. A chain whose header differs from Ethereum's then cannot be read at all, although the
  service needs none of the differing fields. `ethclient` also offers no hook for the batching and error
  classification above, so a custom layer would be needed anyway.

**A lighter third-party Ethereum client library.** Same trade without the licence issue in some cases, but each
candidate brings its own header model and error types, which would have to be wrapped to the same extent as writing
the client.

## Consequences

Better:

- The client decodes exactly what the service uses, so a chain-specific header extension cannot break it.
- Error classification, batching, size limits and URL secrecy are built in rather than wrapped around a library.
- The dependency tree and licence picture stay small.

Worse:

- The project owns hex decoding of quantities and data, JSON-RPC batch handling (including endpoints that do not
  support batches, §5.1 point 1), and ABI decoding for its events. Bugs that a mature library has already fixed can
  reappear here.
- Adding an event means writing and testing its decoder by hand.

Must now be true:

- Each decoder has tests against logs captured from real chains, kept as golden fixtures (`fixtures/golden/`).
- If 1.x lanes are indexed for history, their events (`EVM2EVMOnRamp` 1.5, `OnRamp` 1.6, `CommitReportAccepted`) need
  their own hand-written decoders (`docs/research/official-docs.md` §10 question 3).
- The test JSON-RPC server (`internal/testkit/rpcserver`, §14) exercises batches, missing batch support, malformed JSON
  and truncated bodies, since no library absorbs those cases.
