//go:build rocksdb

package cmd

import (
	"path/filepath"

	dbm "github.com/cometbft/cometbft-db"
	"github.com/linxGnu/grocksdb"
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
		options.SetBlockBasedTableFactory(table)
	}
	raw, err := grocksdb.OpenDbForReadOnly(options, path, false)
	if err != nil {
		return nil, err
	}
	return dbm.NewRocksDBWithRawDB(raw, grocksdb.NewDefaultReadOptions(), grocksdb.NewDefaultWriteOptions(), grocksdb.NewDefaultWriteOptions()), nil
}
