<p align="center">
  <img src="./kava-logo.svg" width="300">
</p>
<h3 align="center">DeFi for Crypto.</h3>

<div align="center">

[![version](https://img.shields.io/github/tag/kava-labs/kava.svg)](https://github.com/kava-labs/kava/releases/latest)
[![CircleCI](https://circleci.com/gh/Kava-Labs/kava/tree/master.svg?style=shield)](https://circleci.com/gh/Kava-Labs/kava/tree/master)
[![Go Report Card](https://goreportcard.com/badge/github.com/kava-labs/kava)](https://goreportcard.com/report/github.com/kava-labs/kava)
[![API Reference](https://godoc.org/github.com/Kava-Labs/kava?status.svg)](https://godoc.org/github.com/Kava-Labs/kava)
[![GitHub](https://img.shields.io/github/license/kava-labs/kava.svg)](https://github.com/Kava-Labs/kava/blob/master/LICENSE.md)
[![Twitter Follow](https://img.shields.io/twitter/follow/kava_platform.svg?label=Follow&style=social)](https://twitter.com/kava_platform)
[![Discord Chat](https://img.shields.io/discord/704389840614981673.svg)](https://discord.com/invite/kQzh3Uv)

</div>

<div align="center">

### [Telegram](https://t.me/kavalabs) | [Medium](https://medium.com/kava-labs) | [Discord](https://discord.gg/JJYnuCx)

</div>

Reference implementation of Kava, a blockchain for cross-chain DeFi. Built using the [cosmos-sdk](https://github.com/cosmos/cosmos-sdk).

## Mainnet

The current recommended version of the software for mainnet is [v0.16.1](https://github.com/Kava-Labs/kava/releases/tag/v0.16.1). The master branch of this repository often contains considerable development work since the last mainnet release and is __not__ runnable on mainnet.

### Installation

```bash
git checkout v0.16.1
make install
```

### Upgrade

The scheduled mainnet upgrade to `kava-9` took place on January 19th, 2022 at 14:00 UTC. The current version of Kava for `kava-9` is [__v0.16.0__](https://github.com/Kava-Labs/kava/releases/tag/v0.16.0).

The canonical genesis file can be found [here](https://github.com/Kava-Labs/launch/tree/master/kava-9)

The canonical genesis file hash is

```
jq -S -c -M '' genesis.json | shasum -a 256
5c688df5ae6cba9c9e5a9bab045eb367dd54ce9b7f5fab78cf3e636cf2e2b793  -

```

## Historical block replay

This build targets Kava mainnet heights 1 through 974,569. It is based on `nd-v0.17.x-iavl-v1`, the v0.17 build for the IAVL v1 layout of current Kava archives, with IAVL v1.0.0 as the reader. Use a stopped archive with the block store, ABCI state database and IAVL v1 application database under the node home's `data` directory. For RocksDB, build with `-tags rocksdb` against RocksDB 8.10 or later, which reads `format_version=6` tables.

```sh
kava replay-block 1 2 --home /path/to/archive
kava replay-serve --home /path/to/archive --listen 127.0.0.1:8545
```

The CLI writes one JSON result per block. The HTTP method `trace_debankBlock` accepts a height, block hash or `latest`, and optionally `"onlyblockfile"` or `"onlystatediff"`. Both commands require the parent state, committed application state and ABCI responses at the requested height, and the successor header.

Height 1 has no parent. Its execution runs `InitChain` from the `kava_2222-10` genesis file, read from `config/genesis.json` under the node home or from `--genesis`, and the state diff lists every account committed at height 1. `onlystatediff` reads the committed state and does not need the genesis file. The BlockFile contains the block's own transactions only, without synthetic genesis balance records.

For parallel backfill, call `trace_debankBlockSegment` with a hex height and an object such as `{"id":"worker-1","start":1,"end":16}`. Use a distinct ID for each concurrent range and send heights in order within that range. Empty blocks and blocks containing only supported native messages can use authenticated archive state and recorded ABCI results. Height 1 and blocks containing EVM or unknown messages use full execution. The regular RPC and CLI execute every block.

The shared IAVL node cache and the RocksDB application block cache default to 8192 and 12288 MiB. Set `--replay-node-cache-mib` and `--replay-block-cache-mib` to size them for the host.

## Testnet

For further information on joining the testnet, head over to the [testnet repo](https://github.com/Kava-Labs/kava-testnets).

## Docs

Kava protocol and client documentation can be found in the [Kava docs](https://docs.kava.io).

If you have technical questions or concerns, ask a developer or community member in the [Kava discord](https://discord.com/invite/kQzh3Uv).

## License

Copyright © Kava Labs, Inc. All rights reserved.

Licensed under the [Apache v2 License](LICENSE.md).
