# Research sources

Every protocol claim in this repository traces back to one of the sources below, at the commit listed. The upstream
repositories were shallow-cloned on 2026-12-10 and read locally; citations in the research notes have the form
`repo@commit:path:line`.

"Latest release" is the newest tag on the repository's GitHub releases page on the access date. A default-branch commit
is not evidence that the code at that commit runs in production; each research note marks its claims as `deployed`,
`released`, `default-branch only` or `unknown`.

| Repository | Branch | Commit | Latest release | Note |
|---|---|---|---|---|
| [smartcontractkit/chainlink-ccv](https://github.com/smartcontractkit/chainlink-ccv) | `main` | `8aa96bb6ceefbf0ef0dccb58e26daa5c86cc2b0c` | `v0.24.0` (2026-11-30) | Off-chain services of CCIP 2.0. See [chainlink-ccv.md](chainlink-ccv.md). |
| [smartcontractkit/chainlink-ccip](https://github.com/smartcontractkit/chainlink-ccip) | `main` | `96d7617558db40884820cda4641d3ff4f5de5417` | GitHub releases carry Solana artifacts only; EVM contract versions are identified by `typeAndVersion` | Contracts and the 1.6 off-chain plugins. See [chainlink-ccip.md](chainlink-ccip.md). |
| [smartcontractkit/chainlink](https://github.com/smartcontractkit/chainlink) | `develop` | `9280b16ac512b65e1312ae505ae506c7ca589ec9` | `v2.76.0` (tag commit `2ddbca4ee2cacd5af66c652ef410bbf520e49b99`) | The node. See [chainlink-node.md](chainlink-node.md). |
| [smartcontractkit/chainlink-local](https://github.com/smartcontractkit/chainlink-local) | `main` | `af2b3da7e84e141695389739bb137680d0942d1c` | `v0.3.1` (2026-10-07) | Local simulator. See [chainlink-local.md](chainlink-local.md). |
| [smartcontractkit/chain-selectors](https://github.com/smartcontractkit/chain-selectors) | `main` | `2b14d81c19142f1a771f0541112686faf2a16c5e` | n/a | Chain selector registry (MIT). |
| [smartcontractkit/documentation](https://github.com/smartcontractkit/documentation) | `main` | `45a34b6229d645b366e2bd3dc1d7ec4b4d49d2c4` | n/a | Official documentation and CCIP directory data (MIT); only `src/config/data/ccip` and `src/content/ccip` were read. See [official-docs.md](official-docs.md). |

## Research notes

| Note | Subject |
|---|---|
| [chainlink-ccip.md](chainlink-ccip.md) | Contracts and events by version, message formats and message IDs, commit and execution flow, what leaves on-chain evidence |
| [chainlink-ccv.md](chainlink-ccv.md) | What CCIP 2.0 verification is, its on-chain footprint, and evidence of its production status |
| [chainlink-node.md](chainlink-node.md) | How the node integrates CCIP: log polling, finality configuration per chain, off-chain timing parameters |
| [chainlink-local.md](chainlink-local.md) | What the local simulator models and what it does not; options for a local test harness |
| [official-docs.md](official-docs.md) | Supported lanes and versions, selectors and addresses, documented finality, public APIs and their terms, public RPC behaviour, sample transactions |
| [contract-views.md](contract-views.md) | View functions for contract discovery and lane status, curse checks by version and what a curse leaves on chain, lane configuration events |
| [message-semantics.md](message-semantics.md) | Meaning of the send and execution event fields, which execution outcomes leave an event, retry and manual-execution rules, the source-chain readiness rule |

## Reproducing a citation

```sh
git clone https://github.com/smartcontractkit/chainlink-ccip
git -C chainlink-ccip checkout 96d7617558db40884820cda4641d3ff4f5de5417
sed -n '<line>p' chainlink-ccip/<path>
```

On-chain facts (contract versions, event logs, block tags) were read over public JSON-RPC endpoints on 2026-12-10 and
2026-12-11 (UTC). Each note records the endpoint and the time of the read next to the claim.
