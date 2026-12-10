package app

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	dbm "github.com/cometbft/cometbft-db"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/libs/log"
	tmstate "github.com/cometbft/cometbft/proto/tendermint/state"
	"github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/store"
	tmtypes "github.com/cometbft/cometbft/types"
	"github.com/cosmos/cosmos-sdk/baseapp"
	"github.com/cosmos/cosmos-sdk/crypto/keys/secp256k1"
	sdk "github.com/cosmos/cosmos-sdk/types"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
	slashtypes "github.com/cosmos/cosmos-sdk/x/slashing/types"
	rpctypes "github.com/evmos/ethermint/rpc/types"
	evmtypes "github.com/evmos/ethermint/x/evm/types"
	"github.com/stretchr/testify/require"
)

// The node keeps committing to the shared database while trace_debankBlock
// replays earlier heights through the node's own block store.
func TestBlockReplayWhileCommitting(t *testing.T) {
	SetSDKConfig()
	dir := t.TempDir()
	open := func(name string) dbm.DB {
		db, err := dbm.NewGoLevelDB(name, dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	appDB, blockDB, stateDB := open("application"), open("blockstore"), open("state")
	encoding := MakeEncodingConfig()
	node := NewApp(log.NewNopLogger(), appDB, t.TempDir(), nil, encoding, DefaultOptions, baseapp.SetChainID(ReplayChainID))
	bs := store.NewBlockStore(blockDB)

	disabled, err := node.BlockExecutor(bs, stateDB)
	require.NoError(t, err)
	require.Nil(t, disabled)
	node.EnableBlockReplay(appDB, encoding)
	executor, err := node.BlockExecutor(bs, stateDB)
	require.NoError(t, err)

	val := tmtypes.NewValidator(ed25519.GenPrivKey().PubKey(), 1)
	vals := tmtypes.NewValidatorSet([]*tmtypes.Validator{val})
	key := secp256k1.GenPrivKey()
	owner := sdk.AccAddress(key.PubKey().Address())
	first := int64(ReplayFirstHeight + 10)
	gen := genesisStateWithValSet(&TestApp{App: *node}, NewDefaultGenesisState(), vals,
		[]authtypes.GenesisAccount{authtypes.NewBaseAccount(owner, key.PubKey(), 0, 0)},
		banktypes.Balance{Address: owner.String(), Coins: sdk.NewCoins(sdk.NewInt64Coin("ukava", 10_000_000))})
	slash := slashtypes.DefaultGenesisState()
	consAddr := sdk.ConsAddress(val.Address).String()
	slash.SigningInfos = []slashtypes.SigningInfo{{Address: consAddr, ValidatorSigningInfo: slashtypes.ValidatorSigningInfo{Address: consAddr, StartHeight: first}}}
	gen[slashtypes.ModuleName] = encoding.Marshaler.MustMarshalJSON(slash)
	var ethGen evmtypes.GenesisState
	encoding.Marshaler.MustUnmarshalJSON(gen[evmtypes.ModuleName], &ethGen)
	ethGen.Params.EvmDenom = "akava"
	gen[evmtypes.ModuleName] = encoding.Marshaler.MustMarshalJSON(&ethGen)
	genJSON, err := json.Marshal(gen)
	require.NoError(t, err)
	cons := tmtypes.DefaultConsensusParams()
	params := cons.ToProto()
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	node.InitChain(abci.RequestInitChain{Time: start, ChainId: ReplayChainID, InitialHeight: first, ConsensusParams: &params, AppStateBytes: genJSON})

	sm := state.NewStore(stateDB, state.StoreOptions{})
	var prev tmtypes.BlockID
	var appHash, resultsHash []byte
	height := first
	commitBlock := func() {
		commit := &tmtypes.Commit{Height: height - 1, BlockID: prev, Signatures: []tmtypes.CommitSig{tmtypes.NewCommitSigAbsent()}}
		block := tmtypes.MakeBlock(height, nil, commit, nil)
		at := start.Add(time.Duration(height-first) * 6 * time.Second)
		block.Header.Populate(block.Version, ReplayChainID, at, prev, vals.Hash(), vals.Hash(), cons.Hash(), appHash, resultsHash, val.Address)
		votes := []abci.VoteInfo{{Validator: tmtypes.TM2PB.Validator(val)}}
		if height == first {
			votes = nil
		}
		res := &tmstate.ABCIResponses{}
		begin := node.BeginBlock(abci.RequestBeginBlock{Hash: block.Hash(), Header: *block.Header.ToProto(), LastCommitInfo: abci.CommitInfo{Votes: votes}})
		res.BeginBlock = &begin
		end := node.EndBlock(abci.RequestEndBlock{Height: height})
		res.EndBlock = &end
		appHash = node.Commit().Data
		resultsHash = state.ABCIResponsesResultsHash(res)
		require.NoError(t, sm.SaveABCIResponses(height, res))
		parts, err := block.MakePartSet(tmtypes.BlockPartSizeBytes)
		require.NoError(t, err)
		bs.SaveBlock(block, parts, commit)
		require.NoError(t, sm.Bootstrap(state.State{ChainID: ReplayChainID, InitialHeight: first, LastBlockHeight: height - 1, Validators: vals, NextValidators: vals, LastValidators: vals, LastHeightValidatorsChanged: first, LastHeightConsensusParamsChanged: first, ConsensusParams: *cons}))
		prev = tmtypes.BlockID{Hash: block.Hash(), PartSetHeader: parts.Header()}
		height++
	}
	replayAt := func(e interface {
		DebankBlock(context.Context, rpctypes.BlockNumberOrHash) (*rpctypes.DebankOutPutJs, error)
	}, h int64) string {
		n := rpctypes.BlockNumber(h)
		out, err := e.DebankBlock(context.Background(), rpctypes.BlockNumberOrHash{BlockNumber: &n})
		require.NoError(t, err, "height %d", h)
		require.Equal(t, h, out.Header.Number.ToInt().Int64())
		out.BlockFile.Block.ProcessStartTimestamp = 0 // wall clock of the request
		raw, err := json.Marshal(out)
		require.NoError(t, err)
		return string(raw)
	}

	for range 3 {
		commitBlock()
	}
	// The last committed block has no successor header yet.
	n := rpctypes.BlockNumber(height - 1)
	_, err = executor.DebankBlock(context.Background(), rpctypes.BlockNumberOrHash{BlockNumber: &n})
	require.ErrorContains(t, err, "outside available")

	const more = 20
	live := make(map[int64]string)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range more {
			commitBlock()
		}
	}()
	for h := first + 1; h < first+3+more-1; h++ {
		for bs.Height() < h+1 {
			time.Sleep(time.Millisecond)
		}
		live[h] = replayAt(executor, h)
	}
	wg.Wait()

	// A fresh executor on the finished chain must give the same bytes.
	fresh := new(App)
	fresh.EnableBlockReplay(appDB, encoding)
	again, err := fresh.BlockExecutor(bs, stateDB)
	require.NoError(t, err)
	for h := first + 1; h < first+3+more-1; h++ {
		require.Equal(t, live[h], replayAt(again, h), "height %d", h)
	}
}
