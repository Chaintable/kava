package app

import (
	"context"
	"encoding/json"
	"math/big"
	"path/filepath"
	"testing"
	"time"

	cmtdb "github.com/cometbft/cometbft-db"
	"github.com/cosmos/cosmos-sdk/crypto/keys/secp256k1"
	sdk "github.com/cosmos/cosmos-sdk/types"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	vesttypes "github.com/cosmos/cosmos-sdk/x/auth/vesting/types"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
	slashtypes "github.com/cosmos/cosmos-sdk/x/slashing/types"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/stretchr/testify/require"
	abci "github.com/tendermint/tendermint/abci/types"
	"github.com/tendermint/tendermint/crypto/ed25519"
	"github.com/tendermint/tendermint/libs/log"
	tmstate "github.com/tendermint/tendermint/proto/tendermint/state"
	"github.com/tendermint/tendermint/state"
	"github.com/tendermint/tendermint/store"
	tmtypes "github.com/tendermint/tendermint/types"
	dbm "github.com/tendermint/tm-db"
	rpctypes "github.com/tharsis/ethermint/rpc/ethereum/types"
	evmtypes "github.com/tharsis/ethermint/x/evm/types"
)

// Replay a chain from its genesis file: H1 runs on InitChain state, an account
// unlocks in the empty H2, and H3 selfdestructs one of two contracts that share
// their bytecode.
func TestReplayFromGenesis(t *testing.T) {
	SetSDKConfig()
	encoding := MakeEncodingConfig()
	appDB, blockDB, stateDB := dbm.NewMemDB(), cmtdb.NewMemDB(), cmtdb.NewMemDB()
	canonical := NewApp(log.NewNopLogger(), appDB, t.TempDir(), nil, encoding, DefaultOptions)
	val := tmtypes.NewValidator(ed25519.GenPrivKey().PubKey(), 1)
	vals := tmtypes.NewValidatorSet([]*tmtypes.Validator{val})
	genesisTime := time.Unix(1653498000, 0).UTC()

	owner := sdk.AccAddress(secp256k1.GenPrivKey().PubKey().Address())
	locked := common.HexToAddress("0xabcd")
	ethKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(ethKey.PublicKey)
	coins := sdk.NewCoins(sdk.NewInt64Coin("ukava", 5))
	gen := genesisStateWithValSet(&TestApp{App: *canonical}, NewDefaultGenesisState(), vals,
		[]authtypes.GenesisAccount{
			authtypes.NewBaseAccount(owner, nil, 0, 7),
			vesttypes.NewDelayedVestingAccount(authtypes.NewBaseAccountWithAddress(locked.Bytes()), coins, genesisTime.Unix()+6),
			authtypes.NewBaseAccountWithAddress(sender.Bytes()),
		},
		banktypes.Balance{Address: owner.String(), Coins: coins},
		banktypes.Balance{Address: sdk.AccAddress(locked.Bytes()).String(), Coins: coins},
		banktypes.Balance{Address: sdk.AccAddress(sender.Bytes()).String(), Coins: sdk.NewCoins(sdk.NewInt64Coin("ukava", 1_000_000_000))})
	slash := slashtypes.DefaultGenesisState()
	consAddr := sdk.ConsAddress(val.Address).String()
	slash.SigningInfos = []slashtypes.SigningInfo{{Address: consAddr, ValidatorSigningInfo: slashtypes.ValidatorSigningInfo{Address: consAddr}}}
	gen[slashtypes.ModuleName] = encoding.Marshaler.MustMarshalJSON(slash)
	var ethGen evmtypes.GenesisState
	encoding.Marshaler.MustUnmarshalJSON(gen[evmtypes.ModuleName], &ethGen)
	ethGen.Params.EvmDenom = "akava"
	forks := &ethGen.Params.ChainConfig
	forks.LondonBlock, forks.ArrowGlacierBlock, forks.MergeForkBlock = nil, nil, nil
	gen[evmtypes.ModuleName] = encoding.Marshaler.MustMarshalJSON(&ethGen)
	appState, err := json.Marshal(gen)
	require.NoError(t, err)
	cons := tmtypes.DefaultConsensusParams()
	cons.Block.MaxGas = 20_000_000
	doc := tmtypes.GenesisDoc{
		GenesisTime: genesisTime, ChainID: ReplayChainID, InitialHeight: 1, ConsensusParams: cons, AppState: appState,
		Validators: []tmtypes.GenesisValidator{{Address: val.Address, PubKey: val.PubKey, Power: val.VotingPower}},
	}
	genesisFile := filepath.Join(t.TempDir(), "genesis.json")
	require.NoError(t, doc.SaveAs(genesisFile))

	// Build the reference archive by calling ABCI directly with tracing disabled.
	appHash := canonical.InitChain(abci.RequestInitChain{
		Time: genesisTime, ChainId: ReplayChainID, InitialHeight: 1, ConsensusParams: tmtypes.TM2PB.ConsensusParams(cons),
		Validators: tmtypes.TM2PB.ValidatorUpdates(vals), AppStateBytes: appState,
	}).AppHash
	bs := store.NewBlockStore(blockDB)
	sm := state.NewStore(stateDB, state.StoreOptions{})
	var prev tmtypes.BlockID
	var resultsHash []byte
	commitBlock := func(height int64, txs ...tmtypes.Tx) *tmtypes.Block {
		commit := tmtypes.NewCommit(0, 0, tmtypes.BlockID{}, nil)
		var votes []abci.VoteInfo
		if height > 1 {
			commit = tmtypes.NewCommit(height-1, 0, prev, []tmtypes.CommitSig{tmtypes.NewCommitSigAbsent()})
			votes = []abci.VoteInfo{{Validator: tmtypes.TM2PB.Validator(val)}}
		}
		block := tmtypes.MakeBlock(height, txs, commit, nil)
		at := genesisTime.Add(time.Duration(height-1) * 6 * time.Second)
		block.Header.Populate(block.Version, ReplayChainID, at, prev, vals.Hash(), vals.Hash(), tmtypes.HashConsensusParams(*cons), appHash, resultsHash, val.Address)
		begin := canonical.BeginBlock(abci.RequestBeginBlock{Hash: block.Hash(), Header: *block.Header.ToProto(), LastCommitInfo: abci.LastCommitInfo{Votes: votes}})
		res := &tmstate.ABCIResponses{BeginBlock: &begin}
		for _, raw := range txs {
			delivered := canonical.DeliverTx(abci.RequestDeliverTx{Tx: raw})
			require.Zero(t, delivered.Code, delivered.Log)
			res.DeliverTxs = append(res.DeliverTxs, &delivered)
		}
		end := canonical.EndBlock(abci.RequestEndBlock{Height: height})
		res.EndBlock = &end
		appHash = canonical.Commit().Data
		resultsHash = state.ABCIResponsesResultsHash(res)
		require.NoError(t, sm.SaveABCIResponses(height, res))
		parts := block.MakePartSet(tmtypes.BlockPartSizeBytes)
		bs.SaveBlock(block, parts, commit)
		require.NoError(t, sm.Bootstrap(state.State{ChainID: ReplayChainID, InitialHeight: 1, LastBlockHeight: height - 1, Validators: vals, NextValidators: vals, LastValidators: vals, LastHeightValidatorsChanged: height, LastHeightConsensusParamsChanged: height, ConsensusParams: *cons}))
		prev = tmtypes.BlockID{Hash: block.Hash(), PartSetHeader: parts.Header()}
		return block
	}
	signEth := func(nonce uint64, to *common.Address, input []byte) tmtypes.Tx {
		signed, err := ethtypes.SignTx(ethtypes.NewTx(&ethtypes.LegacyTx{Nonce: nonce, GasPrice: big.NewInt(2_000_000_000), Gas: 200_000, To: to, Data: input}),
			ethtypes.LatestSignerForChainID(big.NewInt(2222)), ethKey)
		require.NoError(t, err)
		var msg evmtypes.MsgEthereumTx
		require.NoError(t, msg.FromEthereumTx(signed))
		built, err := msg.BuildTx(encoding.TxConfig.NewTxBuilder(), "akava")
		require.NoError(t, err)
		raw, err := encoding.TxConfig.TxEncoder()(built)
		require.NoError(t, err)
		return raw
	}

	first := commitBlock(1)
	type account struct {
		balance string
		nonce   uint64
	}
	want := map[common.Hash]account{}
	ctx := canonical.NewUncachedContext(false, *first.Header.ToProto())
	canonical.accountKeeper.IterateAccounts(ctx, func(acc authtypes.AccountI) bool {
		addr := common.BytesToAddress(acc.GetAddress())
		want[crypto.Keccak256Hash(addr.Bytes())] = account{canonical.evmKeeper.GetBalance(ctx, addr).String(), acc.GetSequence()}
		return false
	})
	commitBlock(2)
	// Both constructors return CALLER SELFDESTRUCT.
	creation, runtime := common.FromHex("0x6133ff6000526002601ef3"), common.FromHex("0x33ff")
	survivor, destroyed := crypto.CreateAddress(sender, 0), crypto.CreateAddress(sender, 1)
	commitBlock(3, signEth(0, nil, creation), signEth(1, nil, creation), signEth(2, &destroyed, nil))
	commitBlock(4)

	newArchive := func(genesis string) *ReplayArchive {
		r := NewReplayArchive(blockDB, stateDB, appDB, t.TempDir(), encoding)
		r.SetGenesisFile(genesis)
		return r
	}
	replay := newArchive(genesisFile)
	at := func(r *ReplayArchive, h int64, mode ReplayMode) (*rpctypes.DebankOutPutJs, error) {
		n := rpctypes.BlockNumber(h)
		return r.ReplayMode(context.Background(), rpctypes.BlockNumberOrHash{BlockNumber: &n}, mode)
	}
	decode := func(out *rpctypes.DebankOutPutJs) (diff replayWireDiff) {
		require.NoError(t, rlp.DecodeBytes(out.StateDiff, &diff))
		return diff
	}

	h1, err := at(replay, 1, "")
	require.NoError(t, err)
	require.Empty(t, h1.BlockFile.Txs)
	require.Equal(t, common.Hash{}, h1.Header.ParentHash)
	diff := decode(h1)
	require.Equal(t, common.BytesToHash(first.AppHash), diff.Hash)
	require.Equal(t, ethtypes.EmptyRootHash, diff.ParentHash)
	got := map[common.Hash]account{}
	for _, acc := range diff.NewAccounts {
		got[acc.Address] = account{acc.Balance.String(), acc.Nonce}
	}
	require.Equal(t, want, got)
	require.Equal(t, account{"5000000000000", 7}, got[crypto.Keccak256Hash(owner)])
	lockedHash := crypto.Keccak256Hash(locked.Bytes())
	require.Equal(t, account{"0", 0}, got[lockedHash])

	// The schedule built at H1 and one scanned from the archive both unlock at H2.
	h2, err := at(replay, 2, "")
	require.NoError(t, err)
	cold, err := at(newArchive(""), 2, "")
	require.NoError(t, err)
	require.Equal(t, cold.StateDiff, h2.StateDiff)
	var unlocked string
	for _, acc := range decode(h2).NewAccounts {
		if acc.Address == lockedHash {
			unlocked = acc.Balance.String()
		}
	}
	require.Equal(t, "5000000000000", unlocked)

	h3, err := at(replay, 3, "")
	require.NoError(t, err)
	diff = decode(h3)
	require.Empty(t, diff.NewCodes)
	var found bool
	for _, acc := range diff.NewAccounts {
		require.NotEqual(t, crypto.Keccak256Hash(destroyed.Bytes()), acc.Address)
		if acc.Address == crypto.Keccak256Hash(survivor.Bytes()) {
			require.Equal(t, crypto.Keccak256Hash(runtime), acc.CodeHash)
			found = true
		}
	}
	require.True(t, found)

	// Only the execution of H1 reads the genesis file.
	only, err := at(newArchive(""), 1, OnlyStateDiff)
	require.NoError(t, err)
	require.Equal(t, h1.StateDiff, only.StateDiff)
	require.Equal(t, h1.Header.Hash, only.Header.Hash)
	require.Equal(t, h1.Header.ParentHash, only.Header.ParentHash)
	require.Equal(t, h1.Header.StateRoot, only.Header.StateRoot)
	trace, err := at(replay, 1, OnlyBlockFile)
	require.NoError(t, err)
	require.Equal(t, h1.ValidationHash, trace.ValidationHash)
	_, err = at(newArchive(""), 1, "")
	require.ErrorContains(t, err, "genesis file")
	doc.GenesisTime = genesisTime.Add(-time.Second)
	doc.AppState = []byte(`{}`)
	wrong := filepath.Join(t.TempDir(), "genesis.json")
	require.NoError(t, doc.SaveAs(wrong))
	_, err = at(newArchive(wrong), 1, "")
	require.Error(t, err)
}
