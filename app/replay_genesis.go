package app

import (
	"bytes"
	"context"
	"fmt"

	"github.com/cosmos/cosmos-sdk/store/cachemulti"
	"github.com/cosmos/cosmos-sdk/store/dbadapter"
	storetypes "github.com/cosmos/cosmos-sdk/store/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	abci "github.com/tendermint/tendermint/abci/types"
	tmproto "github.com/tendermint/tendermint/proto/tendermint/types"
	tmtypes "github.com/tendermint/tendermint/types"
	dbm "github.com/tendermint/tm-db"
	dtypes "github.com/tharsis/ethermint/debank/types"
	rpctypes "github.com/tharsis/ethermint/rpc/ethereum/types"
)

// SetGenesisFile names the genesis document used to execute the first block.
// Configure it before serving requests.
func (r *ReplayArchive) SetGenesisFile(path string) { r.genesis = path }

// executeFirst replays H1. It has no parent block or committed parent state:
// InitChain supplies the state it runs on, and every record committed at H1 is
// new. The H2 header authenticates the result and thereby the genesis file.
func (r *ReplayArchive) executeFirst(ctx context.Context, lane *replayLane, block *tmtypes.Block, next *tmtypes.Header, gasLimit int64) (*rpctypes.DebankOutPutJs, error) {
	h := block.Height
	if block.ChainID != ReplayChainID || next.ChainID != block.ChainID || next.Height != h+1 ||
		!block.LastBlockID.IsZero() || block.LastCommit.Size() != 0 || !bytes.Equal(next.LastBlockID.Hash, block.Hash()) {
		return nil, fmt.Errorf("broken Kava header chain at %d", h)
	}
	if err := block.ValidateBasic(); err != nil {
		return nil, fmt.Errorf("invalid block %d: %w", h, err)
	}
	var a *App
	var file *dtypes.BlockFile
	var header *dtypes.Header
	var after sdk.Context
	if lane.mode == OnlyStateDiff {
		info, err := archiveCommitInfo(r.db, h, next.AppHash)
		if err != nil {
			return nil, err
		}
		if a, _, err = r.newApp(newOverlayDB(r.db)); err != nil {
			return nil, err
		}
		if err := a.LoadHeight(h); err != nil {
			return nil, fmt.Errorf("open replay state %d: %w", h, err)
		}
		if id := a.LastCommitID(); id.Version != h || !bytes.Equal(id.Hash, info.Hash()) {
			return nil, fmt.Errorf("replay state AppHash mismatch at %d", h)
		}
		after = a.NewUncachedContext(false, *block.Header.ToProto())
		a.evmKeeper.WithChainID(after)
		file, header = &dtypes.BlockFile{}, replayDiffHeader(block)
	} else {
		var messages *replayMsgServer
		var err error
		if a, messages, err = r.initChain(); err != nil {
			return nil, err
		}
		observed := make([][]*signedCall, len(block.Txs))
		results, err := r.executeBlock(ctx, a, messages, block, next, nil, observed)
		if err != nil {
			return nil, err
		}
		after = a.NewUncachedContext(false, *block.Header.ToProto())
		file, header, err = a.replayBlockFile(block, results, observed, r.encoding.TxConfig.TxDecoder(), gasLimit, after)
		if err != nil {
			return nil, fmt.Errorf("blockfile %d: %w", h, err)
		}
	}
	// The writer used the empty trie root as the parent root of H1.
	before := sdk.NewContext(a.emptyReplayView(), tmproto.Header{
		ChainID: ReplayChainID, Height: h - 1, Time: block.Time, AppHash: ethtypes.EmptyRootHash.Bytes(),
	}, false, a.Logger())
	// Every account is a change at H1, so the diff also fills the schedule.
	var schedule vestingSchedule
	if lane.mode != OnlyBlockFile {
		schedule = vestingSchedule{}
	}
	out, err := r.output(ctx, lane.mode, a, before, after, &storetypes.CommitInfo{}, next.AppHash, schedule, file, header)
	if err != nil {
		return nil, err
	}
	// H2 opens the archived H1 state instead of keeping the genesis App in memory.
	*lane = replayLane{mode: lane.mode, end: lane.end, header: &block.Header, schedule: schedule, parent: common.BytesToHash(block.Hash())}
	return out, nil
}

// initChain sends the request Comet's handshake builds from the genesis file to
// an App on an empty database.
func (r *ReplayArchive) initChain() (*App, *replayMsgServer, error) {
	doc, err := tmtypes.GenesisDocFromFile(r.genesis)
	if err != nil {
		return nil, nil, fmt.Errorf("height 1 needs the genesis file: %w", err)
	}
	if doc.ChainID != ReplayChainID || doc.InitialHeight != ReplayFirstHeight {
		return nil, nil, fmt.Errorf("genesis file is for %s at %d", doc.ChainID, doc.InitialHeight)
	}
	a, messages, err := r.newApp(dbm.NewMemDB())
	if err != nil {
		return nil, nil, err
	}
	if err := a.LoadLatestVersion(); err != nil {
		return nil, nil, err
	}
	vals := make([]*tmtypes.Validator, len(doc.Validators))
	for i, val := range doc.Validators {
		vals[i] = tmtypes.NewValidator(val.PubKey, val.Power)
	}
	a.InitChain(abci.RequestInitChain{
		Time:            doc.GenesisTime,
		ChainId:         doc.ChainID,
		InitialHeight:   doc.InitialHeight,
		ConsensusParams: tmtypes.TM2PB.ConsensusParams(doc.ConsensusParams),
		Validators:      tmtypes.TM2PB.ValidatorUpdates(tmtypes.NewValidatorSet(vals)),
		AppStateBytes:   doc.AppState,
	})
	return a, messages, nil
}

func (a *App) emptyReplayView() sdk.CacheMultiStore {
	stores := make(map[storetypes.StoreKey]storetypes.CacheWrapper, len(a.keys))
	for _, key := range a.keys {
		stores[key] = dbadapter.Store{DB: dbm.NewMemDB()}
	}
	return cachemulti.NewStore(dbm.NewMemDB(), stores, nil, nil, nil)
}
