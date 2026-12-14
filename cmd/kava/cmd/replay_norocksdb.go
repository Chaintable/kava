//go:build !rocksdb

package cmd

import (
	"fmt"

	cmtdb "github.com/cometbft/cometbft-db"
	dbm "github.com/tendermint/tm-db"
)

func openReplayRocksDB(path string, cacheBytes uint64, tunePointReads bool) (dbm.DB, error) {
	return nil, fmt.Errorf("%s requires a kava build with -tags rocksdb", path)
}

func openReplayCometRocksDB(path string) (cmtdb.DB, error) {
	return nil, fmt.Errorf("%s requires a kava build with -tags rocksdb", path)
}
