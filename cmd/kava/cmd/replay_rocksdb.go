//go:build rocksdb

package cmd

import (
	"path/filepath"

	cmtdb "github.com/cometbft/cometbft-db"
	"github.com/linxGnu/grocksdb"
	dbm "github.com/tendermint/tm-db"
)

func openReplayRocksDB(path string, cacheBytes uint64, tunePointReads bool) (dbm.DB, error) {
	options := grocksdb.NewDefaultOptions()
	defer options.Destroy()
	options.SetMaxOpenFiles(256)
	if tunePointReads && filepath.Base(path) == "application.db" {
		table := grocksdb.NewDefaultBlockBasedTableOptions()
		defer table.Destroy()
		if cacheBytes != 0 {
			cache := grocksdb.NewLRUCache(cacheBytes)
			defer cache.Destroy()
			table.SetBlockCache(cache)
		}
		table.SetFilterPolicy(grocksdb.NewRibbonFilterPolicy(10))
		// The archive has far more tables than 256. Keep index and filter
		// blocks in the bounded cache so opened tables can stay open.
		table.SetCacheIndexAndFilterBlocks(true)
		options.SetBlockBasedTableFactory(table)
		options.SetMaxOpenFiles(1 << 18)
	}
	raw, err := grocksdb.OpenDbForReadOnly(options, path, false)
	if err != nil {
		return nil, err
	}
	return dbm.NewRocksDBWithRawDB(raw, grocksdb.NewDefaultReadOptions(), grocksdb.NewDefaultWriteOptions(), grocksdb.NewDefaultWriteOptions()), nil
}

func openReplayCometRocksDB(path string) (cmtdb.DB, error) {
	options := grocksdb.NewDefaultOptions()
	defer options.Destroy()
	options.SetMaxOpenFiles(256)
	raw, err := grocksdb.OpenDbForReadOnly(options, path, false)
	if err != nil {
		return nil, err
	}
	return cmtdb.NewRocksDBWithRawDB(raw, grocksdb.NewDefaultReadOptions(), grocksdb.NewDefaultWriteOptions(), grocksdb.NewDefaultWriteOptions()), nil
}
