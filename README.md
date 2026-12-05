<p align="center">
  <img src="./kava-logo.svg" width="300">
</p>

<div align="center">

[![version](https://img.shields.io/github/tag/kava-labs/kava.svg)](https://github.com/kava-labs/kava/releases/latest)
[![CircleCI](https://circleci.com/gh/Kava-Labs/kava/tree/master.svg?style=shield)](https://circleci.com/gh/Kava-Labs/kava/tree/master)
[![Go Report Card](https://goreportcard.com/badge/github.com/kava-labs/kava)](https://goreportcard.com/report/github.com/kava-labs/kava)
[![API Reference](https://godoc.org/github.com/Kava-Labs/kava?status.svg)](https://godoc.org/github.com/Kava-Labs/kava)
[![GitHub](https://img.shields.io/github/license/kava-labs/kava.svg)](https://github.com/Kava-Labs/kava/blob/master/LICENSE.md)
[![Twitter Follow](https://img.shields.io/twitter/follow/KAVA_CHAIN.svg?label=Follow&style=social)](https://twitter.com/KAVA_CHAIN)
[![Discord Chat](https://img.shields.io/discord/704389840614981673.svg)](https://discord.com/invite/kQzh3Uv)

</div>

<div align="center">

### [Telegram](https://t.me/kavalabs) | [Medium](https://medium.com/kava-labs) | [Discord](https://discord.gg/JJYnuCx)

</div>

Reference implementation of Kava, a blockchain for cross-chain DeFi. Built using the [cosmos-sdk](https://github.com/cosmos/cosmos-sdk).

## Mainnet

The current recommended version of the software for mainnet is [v0.24.1](https://github.com/Kava-Labs/kava/releases/tag/v0.24.1). The master branch of this repository often contains considerable development work since the last mainnet release and is __not__ runnable on mainnet.

### Installation and Setup
For detailed instructions see [the Kava docs](https://docs.kava.io/docs/participate/validator-node).

```bash
git checkout v0.24.1
make install
```

End-to-end tests of Kava use a tool for generating networks with different configurations: [kvtool](https://github.com/Kava-Labs/kvtool).
This is included as a git submodule at [`tests/e2e/kvtool`](tests/e2e/kvtool/).
When first cloning the repository, if you intend to run the e2e integration tests, you must also
clone the submodules:
```bash
git clone --recurse-submodules https://github.com/Kava-Labs/kava.git
```

Or, if you have already cloned the repo: `git submodule update --init`

## Historical block replay

This build targets Kava mainnet heights 5,597,000 through 7,637,999. It is based on `nd-v0.24.x-iavl-v1`, the v0.24 build for the IAVL v1 layout of current Kava archives, with IAVL v1.2.0-kava.2 as the reader. Use a stopped archive with the block store, ABCI state database and IAVL v1 application database under the node home's `data` directory. For RocksDB, build with `-tags rocksdb` against RocksDB 8.10 or later, which reads `format_version=6` tables.

```sh
kava replay-block 5597000 5597001 --home /path/to/archive
kava replay-serve --home /path/to/archive --listen 127.0.0.1:8545
```

The CLI writes one JSON result per block. The HTTP method `trace_debankBlock` accepts a height, block hash or `latest`, and optionally `"onlyblockfile"` or `"onlystatediff"`. Both commands require the parent state, committed application state and ABCI responses at the requested height, and the successor header. The v0.24 upgrade adds no stores; its handler runs in the upgrade block.

For parallel backfill, call `trace_debankBlockSegment` with a hex height and an object such as `{"id":"worker-1","start":5597000,"end":5597015}`. Use a distinct ID for each concurrent range and send heights in order within that range. Empty blocks and blocks containing only supported native messages can use authenticated archive state and recorded ABCI results. The upgrade block and blocks containing EVM or unknown messages use full execution. The regular RPC and CLI execute every block.

The shared IAVL node cache and the RocksDB application block cache default to 8192 and 12288 MiB. Set `--replay-node-cache-mib` and `--replay-block-cache-mib` to size them for the host.

## Testnet

For further information on joining the testnet, head over to the [testnet repo](https://github.com/Kava-Labs/kava-testnets).

## Docs

Kava protocol and client documentation can be found in the [Kava docs](https://docs.kava.io).

If you have technical questions or concerns, ask a developer or community member in the [Kava discord](https://discord.com/invite/kQzh3Uv).

## Security

If you find a security issue, please report it to security [at] kava.io. Depending on the verification and severity, a bug bounty may be available.

## License

Copyright © Kava Labs, Inc. All rights reserved.

Licensed under the [Apache v2 License](LICENSE.md).
