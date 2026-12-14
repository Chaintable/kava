package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	cmtdb "github.com/cometbft/cometbft-db"
	"github.com/cosmos/cosmos-sdk/client/flags"
	"github.com/ethereum/go-ethereum/common/hexutil"
	gethrpc "github.com/ethereum/go-ethereum/rpc"
	"github.com/spf13/cobra"
	"github.com/syndtr/goleveldb/leveldb/opt"
	dbm "github.com/tendermint/tm-db"
	rpctypes "github.com/tharsis/ethermint/rpc/ethereum/types"

	"github.com/kava-labs/kava/app"
	"github.com/kava-labs/kava/app/params"
)

// The offline commands bypass the node's config pre-run, which initializes
// missing files in --home. The archive can be mounted read-only.
func withReplayArchive(cmd *cobra.Command, encoding params.EncodingConfig, run func(*app.ReplayArchive) error) (err error) {
	home, err := cmd.Flags().GetString(flags.FlagHome)
	if err != nil {
		return err
	}
	scratch, err := os.MkdirTemp("", "kava-replay-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(scratch)
	var closers []interface{ Close() error }
	defer func() {
		for _, db := range closers {
			err = errors.Join(err, db.Close())
		}
	}()
	blockMiB, err := cmd.Flags().GetUint32("replay-block-cache-mib")
	if err != nil {
		return err
	}
	nodeMiB, err := cmd.Flags().GetInt("replay-node-cache-mib")
	if err != nil {
		return err
	}
	// Tendermint 0.34.31-kava reads through cometbft-db; the v0.45 SDK through tm-db.
	var comet []cmtdb.DB
	var appDB dbm.DB
	var openScanDB func() (dbm.DB, error)
	dir := filepath.Join(home, "data")
	for _, name := range []string{"blockstore", "state", "application"} {
		path := filepath.Join(dir, name+".db")
		if _, err := os.Stat(filepath.Join(path, "CURRENT")); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		options, err := filepath.Glob(filepath.Join(path, "OPTIONS-*"))
		if err != nil {
			return err
		}
		rocks := len(options) > 0
		if name == "application" {
			if rocks {
				appDB, err = openReplayRocksDB(path, uint64(blockMiB)<<20, true)
				openScanDB = func() (dbm.DB, error) { return openReplayRocksDB(path, 0, false) }
			} else {
				appDB, err = dbm.NewGoLevelDBWithOpts(name, dir, &opt.Options{ReadOnly: true, ErrorIfMissing: true})
			}
			if err == nil {
				closers = append(closers, appDB)
			}
		} else {
			var db cmtdb.DB
			if rocks {
				db, err = openReplayCometRocksDB(path)
			} else {
				db, err = cmtdb.NewGoLevelDBWithOpts(name, dir, &opt.Options{ReadOnly: true, ErrorIfMissing: true})
			}
			if err == nil {
				comet = append(comet, db)
				closers = append(closers, db)
			}
		}
		if err != nil {
			return fmt.Errorf("open %s read-only: %w", path, err)
		}
	}
	if nodeMiB != 0 {
		nodes, err := newReplayNodeCache(appDB, nodeMiB)
		if err != nil {
			return err
		}
		defer nodes.cache.Reset()
		appDB = nodes
	}
	archive := app.NewReplayArchive(comet[0], comet[1], appDB, scratch, encoding)
	archive.SetVestingScanSource(openScanDB)
	genesis, err := cmd.Flags().GetString("genesis")
	if err != nil {
		return err
	}
	if genesis == "" {
		genesis = filepath.Join(home, "config", "genesis.json")
	}
	archive.SetGenesisFile(genesis)
	return run(archive)
}

func replayFlags(cmd *cobra.Command) *cobra.Command {
	cmd.Flags().Uint32("replay-block-cache-mib", 12288, "RocksDB block cache for the read-only application database in MiB (0 uses the library default)")
	cmd.Flags().Int("replay-node-cache-mib", 8192, "Shared encoded IAVL node cache in MiB (0 disables it)")
	cmd.Flags().String("genesis", "", "Kava 10 genesis file, read only to execute height 1 (default HOME/config/genesis.json)")
	return cmd
}

func newReplayCmd(encoding params.EncodingConfig) *cobra.Command {
	return replayFlags(&cobra.Command{
		Use:               "replay-block HEIGHT [END]",
		Short:             "Replay an inclusive range from a stopped Kava v0.17 archive, emitting one writer result per line",
		Args:              cobra.RangeArgs(1, 2),
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, args []string) error {
			first, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil {
				return err
			}
			last := first
			if len(args) == 2 {
				last, err = strconv.ParseInt(args[1], 10, 64)
				if err != nil {
					return err
				}
			}
			if first < app.ReplayFirstHeight || last < first {
				return fmt.Errorf("invalid v0.17 range %d..%d", first, last)
			}
			return withReplayArchive(cmd, encoding, func(r *app.ReplayArchive) error {
				if last > r.LastHeight() {
					return fmt.Errorf("requested end %d exceeds verified archive range ending at %d", last, r.LastHeight())
				}
				out := json.NewEncoder(cmd.OutOrStdout())
				for h := first; h <= last; h++ {
					n := rpctypes.BlockNumber(h)
					result, err := r.Replay(cmd.Context(), rpctypes.BlockNumberOrHash{BlockNumber: &n})
					if err != nil {
						return fmt.Errorf("block %d: %w", h, err)
					}
					if err := out.Encode(result); err != nil {
						return err
					}
				}
				return nil
			})
		},
	})
}

type replayTraceAPI struct{ archive *app.ReplayArchive }

func projection(out *rpctypes.DebankOutPutJs, mode app.ReplayMode, err error) (interface{}, error) {
	if err != nil {
		return nil, err
	}
	switch mode {
	case app.OnlyBlockFile:
		return map[string]interface{}{"mode": mode, "block_file": out.BlockFile, "header": out.Header, "validation_hash": out.ValidationHash}, nil
	case app.OnlyStateDiff:
		return map[string]interface{}{"mode": mode, "number": out.Header.Number, "hash": out.Header.Hash, "parent_hash": out.Header.ParentHash, "state_root": out.Header.StateRoot, "state_diff": out.StateDiff, "storage_contracts": out.BlockFile.StorageContracts}, nil
	default:
		return out, nil
	}
}

func (s replayTraceAPI) DebankBlock(ctx context.Context, height rpctypes.BlockNumberOrHash, mode *app.ReplayMode) (interface{}, error) {
	var m app.ReplayMode
	if mode != nil {
		m = *mode
	}
	out, err := s.archive.ReplayMode(ctx, height, m)
	return projection(out, m, err)
}

func (s replayTraceAPI) DebankBlockSegment(ctx context.Context, height rpctypes.BlockNumberOrHash, segment app.ReplaySegment) (interface{}, error) {
	out, err := s.archive.ReplaySegment(ctx, height, segment)
	return projection(out, segment.Mode, err)
}

type replayEthAPI struct{ archive *app.ReplayArchive }

func (s replayEthAPI) BlockNumber() hexutil.Uint64 { return hexutil.Uint64(s.archive.LastHeight()) }
func (s replayEthAPI) ChainId() hexutil.Uint64     { return 2222 }

func newReplayServeCmd(encoding params.EncodingConfig) *cobra.Command {
	var listen string
	cmd := &cobra.Command{
		Use:               "replay-serve",
		Short:             "Serve trace_debankBlock from a stopped Kava v0.17 archive",
		Args:              cobra.NoArgs,
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return withReplayArchive(cmd, encoding, func(r *app.ReplayArchive) error {
				if r.LastHeight() < app.ReplayFirstHeight {
					return fmt.Errorf("archive ends before Kava v0.17")
				}
				rpc := gethrpc.NewServer()
				defer rpc.Stop()
				if err := rpc.RegisterName("trace", replayTraceAPI{r}); err != nil {
					return err
				}
				if err := rpc.RegisterName("eth", replayEthAPI{r}); err != nil {
					return err
				}
				listener, err := net.Listen("tcp", listen)
				if err != nil {
					return err
				}
				server := &http.Server{Handler: rpc, ReadHeaderTimeout: 10 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
				done := make(chan error, 1)
				go func() { done <- server.Serve(listener) }()
				select {
				case err := <-done:
					stop()
					return errors.Join(err, server.Shutdown(context.Background()))
				case <-ctx.Done():
					// Drain handlers before closing their database handles.
					return server.Shutdown(context.Background())
				}
			})
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:8545", "HTTP JSON-RPC listen address")
	return replayFlags(cmd)
}
