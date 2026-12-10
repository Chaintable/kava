package app

import (
	"context"
	"errors"
	"os"

	dbm "github.com/cometbft/cometbft-db"
	"github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/store"
	"github.com/evmos/ethermint/rpc/namespaces/ethereum/trace"
	rpctypes "github.com/evmos/ethermint/rpc/types"

	"github.com/kava-labs/kava/app/params"
)

// liveReplayWorkers bounds concurrent block replays beside consensus.
const liveReplayWorkers = 4

// EnableBlockReplay makes trace_debankBlock replay whole blocks on the node's
// committed state. Replays run on private App instances over a write overlay,
// so the consensus App and its stores are never touched.
func (app *App) EnableBlockReplay(db dbm.DB, encoding params.EncodingConfig) {
	app.blockReplay = &ReplayArchive{
		db:       db,
		encoding: encoding,
		workers:  make(chan struct{}, liveReplayWorkers),
		sessions: make(map[string]*replaySession),
	}
}

// BlockExecutor completes the replay with the stores Comet opened. It returns
// nil when block replay is disabled.
func (app *App) BlockExecutor(blocks *store.BlockStore, stateDB dbm.DB) (trace.BlockExecutor, error) {
	r := app.blockReplay
	if r == nil {
		return nil, nil
	}
	if blocks == nil || stateDB == nil {
		return nil, errors.New("block replay needs the node's block and state stores")
	}
	scratch, err := os.MkdirTemp("", "kava-replay-")
	if err != nil {
		return nil, err
	}
	r.blocks, r.state, r.scratch = blocks, state.NewStore(replayCometDB{stateDB}, state.StoreOptions{}), scratch
	return r, nil
}

// DebankBlock implements trace.BlockExecutor.
func (r *ReplayArchive) DebankBlock(ctx context.Context, id rpctypes.BlockNumberOrHash) (*rpctypes.DebankOutPutJs, error) {
	return r.Replay(ctx, id)
}
