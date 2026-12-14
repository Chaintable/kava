package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	cmtdb "github.com/cometbft/cometbft-db"
	"github.com/cosmos/cosmos-sdk/client/tx"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	cryptocodec "github.com/cosmos/cosmos-sdk/crypto/codec"
	"github.com/cosmos/cosmos-sdk/crypto/keys/secp256k1"
	"github.com/cosmos/cosmos-sdk/store/rootmulti"
	storetypes "github.com/cosmos/cosmos-sdk/store/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/tx/signing"
	authsigning "github.com/cosmos/cosmos-sdk/x/auth/signing"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	vesttypes "github.com/cosmos/cosmos-sdk/x/auth/vesting/types"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
	slashtypes "github.com/cosmos/cosmos-sdk/x/slashing/types"
	stakingtypes "github.com/cosmos/cosmos-sdk/x/staking/types"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/stretchr/testify/require"
	abci "github.com/tendermint/tendermint/abci/types"
	"github.com/tendermint/tendermint/crypto/ed25519"
	"github.com/tendermint/tendermint/libs/log"
	tmstate "github.com/tendermint/tendermint/proto/tendermint/state"
	tmproto "github.com/tendermint/tendermint/proto/tendermint/types"
	"github.com/tendermint/tendermint/state"
	"github.com/tendermint/tendermint/store"
	tmtypes "github.com/tendermint/tendermint/types"
	dbm "github.com/tendermint/tm-db"
	dtypes "github.com/tharsis/ethermint/debank/types"
	rpctypes "github.com/tharsis/ethermint/rpc/ethereum/types"
	evmtypes "github.com/tharsis/ethermint/x/evm/types"

	utiltypes "github.com/kava-labs/kava/x/evmutil/types"
)

// Decode the public six-field RLP format independently of the writer. Its
// pinned uint256 version implements RLP encoding only.
type replayWireDiff struct {
	Hash, ParentHash common.Hash
	NewAccounts      []struct {
		Address  common.Hash
		Balance  *big.Int
		Nonce    uint64
		CodeHash common.Hash
	}
	DeletedAccounts []common.Hash
	StorageDiff     []struct {
		Address common.Hash
		Values  []struct {
			Index common.Hash
			Value *big.Int
		}
	}
	NewCodes []dtypes.NewCode
}

// The four KV values and timestamps are from rpc.data.kava.io at
// H23294355/H23294356. Only this account's projection is a mainnet fixture.
func TestReplayArchive(t *testing.T) {
	SetSDKConfig()
	var f struct {
		Address                      common.Address
		ParentTime, BlockTime        time.Time
		ParentBalance, BlockBalance  string
		Auth, Ukava, Xrpb, Remainder []byte
	}
	raw, err := os.ReadFile("testdata/replay_vesting.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &f))
	// Place the synthetic archive across the end of the v0.19 segment.
	const parentHeight = replayLastHeight - 8
	dir := t.TempDir()
	open := func(name string) dbm.DB {
		db, err := dbm.NewGoLevelDB(name, dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	openComet := func(name string) cmtdb.DB {
		db, err := cmtdb.NewGoLevelDB(name, dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	appDB, blockDB, stateDB := open("application"), openComet("blockstore"), openComet("state")
	encoding := MakeEncodingConfig()
	canonical := NewApp(log.NewNopLogger(), appDB, t.TempDir(), nil, encoding, DefaultOptions)
	val := tmtypes.NewValidator(ed25519.GenPrivKey().PubKey(), 1)
	vals := tmtypes.NewValidatorSet([]*tmtypes.Validator{val})
	replay := NewReplayArchive(blockDB, stateDB, appDB, t.TempDir(), encoding)
	var locked authtypes.GenesisAccount
	require.NoError(t, encoding.Marshaler.UnmarshalInterface(f.Auth, &locked))
	key := secp256k1.GenPrivKey()
	owner := sdk.AccAddress(key.PubKey().Address())
	ethKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(ethKey.PublicKey)
	// A nonzero nonce at the future CREATE address makes geth reject the
	// creation before it emits a root frame.
	collision := crypto.CreateAddress(sender, 4)
	accs := []authtypes.GenesisAccount{
		authtypes.NewBaseAccount(owner, key.PubKey(), 0, 0),
		locked,
		authtypes.NewBaseAccountWithAddress(sender.Bytes()),
		authtypes.NewBaseAccount(collision.Bytes(), nil, 0, 1),
	}
	const pairDenom = "erc20/one"
	ukava, ok := sdk.NewIntFromString(string(f.Ukava))
	require.True(t, ok)
	xrpb, ok := sdk.NewIntFromString(string(f.Xrpb))
	require.True(t, ok)
	gen := genesisStateWithValSet(&TestApp{App: *canonical}, NewDefaultGenesisState(), vals, accs,
		banktypes.Balance{Address: owner.String(), Coins: sdk.NewCoins(sdk.NewInt64Coin("ukava", 10_000_000), sdk.NewInt64Coin(pairDenom, 100))},
		banktypes.Balance{Address: sdk.AccAddress(sender.Bytes()).String(), Coins: sdk.NewCoins(sdk.NewInt64Coin("ukava", 1_000_000_000))},
		banktypes.Balance{Address: authtypes.NewModuleAddress(utiltypes.ModuleName).String(), Coins: sdk.NewCoins(sdk.NewInt64Coin("ukava", 1))},
		banktypes.Balance{Address: locked.GetAddress().String(), Coins: sdk.NewCoins(sdk.NewCoin("ukava", ukava), sdk.NewCoin("xrpb", xrpb))})
	slash := slashtypes.DefaultGenesisState()
	consAddr := sdk.ConsAddress(val.Address).String()
	slash.SigningInfos = []slashtypes.SigningInfo{{Address: consAddr, ValidatorSigningInfo: slashtypes.ValidatorSigningInfo{Address: consAddr, StartHeight: parentHeight}}}
	gen[slashtypes.ModuleName] = encoding.Marshaler.MustMarshalJSON(slash)
	var ethGen evmtypes.GenesisState
	encoding.Marshaler.MustUnmarshalJSON(gen[evmtypes.ModuleName], &ethGen)
	ethGen.Params.EvmDenom = "akava"
	gen[evmtypes.ModuleName] = encoding.Marshaler.MustMarshalJSON(&ethGen)
	ug := utiltypes.DefaultGenesisState()
	var rem utiltypes.Account
	require.NoError(t, rem.Unmarshal(f.Remainder))
	ug.Accounts = []utiltypes.Account{rem}
	gen[utiltypes.ModuleName] = encoding.Marshaler.MustMarshalJSON(ug)
	genJSON, err := json.Marshal(gen)
	require.NoError(t, err)
	cons := tmtypes.DefaultConsensusParams()
	cons.Block.MaxGas = 6_012_345
	params := *cons
	canonical.InitChain(abci.RequestInitChain{Time: f.ParentTime, ChainId: ReplayChainID, InitialHeight: parentHeight, ConsensusParams: &abci.ConsensusParams{Block: &abci.BlockParams{MaxBytes: params.Block.MaxBytes, MaxGas: params.Block.MaxGas}, Evidence: &params.Evidence, Validator: &params.Validator, Version: &params.Version}, AppStateBytes: genJSON})
	// v0.19 converts coins of an existing ERC20 held by the module account.
	// Deploy it in the parent block, whose committed state the replay loads.
	setup := canonical.NewContext(false, tmproto.Header{ChainID: ReplayChainID, Height: parentHeight, Time: f.ParentTime, ProposerAddress: val.Address})
	canonical.accountKeeper.GetModuleAccount(setup, utiltypes.ModuleName)
	token, err := canonical.evmutilKeeper.DeployTestMintableERC20Contract(setup, "one", "ONE", 6)
	require.NoError(t, err)
	require.NoError(t, canonical.evmutilKeeper.MintERC20(setup, token, utiltypes.NewInternalEVMAddress(utiltypes.ModuleEVMAddress), big.NewInt(1_000)))
	canonical.evmutilKeeper.SetParams(setup, utiltypes.NewParams(utiltypes.NewConversionPairs(utiltypes.NewConversionPair(token, pairDenom))))

	// Build the reference archive by calling ABCI directly with tracing disabled.
	bs := store.NewBlockStore(blockDB)
	sm := state.NewStore(stateDB, state.StoreOptions{})
	var prev tmtypes.BlockID
	var appHash, resultsHash []byte
	height := parentHeight
	commitBlock := func(at time.Time, transactions ...tmtypes.Tx) *tmtypes.Block {
		commit := &tmtypes.Commit{Height: height - 1, BlockID: prev, Signatures: []tmtypes.CommitSig{tmtypes.NewCommitSigAbsent()}}
		block := tmtypes.MakeBlock(height, transactions, commit, nil)
		block.Header.Populate(block.Version, ReplayChainID, at, prev, vals.Hash(), vals.Hash(), tmtypes.HashConsensusParams(*cons), appHash, resultsHash, val.Address)
		res := &tmstate.ABCIResponses{}
		votes := []abci.VoteInfo{{Validator: tmtypes.TM2PB.Validator(val)}}
		if height == parentHeight {
			votes = nil
		}
		begin := canonical.BeginBlock(abci.RequestBeginBlock{Hash: block.Hash(), Header: *block.Header.ToProto(), LastCommitInfo: abci.LastCommitInfo{Votes: votes}})
		res.BeginBlock = &begin
		for _, raw := range transactions {
			delivered := canonical.DeliverTx(abci.RequestDeliverTx{Tx: raw})
			res.DeliverTxs = append(res.DeliverTxs, &delivered)
		}
		end := canonical.EndBlock(abci.RequestEndBlock{Height: height})
		res.EndBlock = &end
		appHash = canonical.Commit().Data
		resultsHash = state.ABCIResponsesResultsHash(res)
		require.NoError(t, sm.SaveABCIResponses(height, res))
		parts := block.MakePartSet(tmtypes.BlockPartSizeBytes)
		bs.SaveBlock(block, parts, commit)
		// The replay request uses the H-1 validators and consensus params at H.
		require.NoError(t, sm.Bootstrap(state.State{ChainID: ReplayChainID, InitialHeight: parentHeight, LastBlockHeight: height - 1, Validators: vals, NextValidators: vals, LastValidators: vals, LastHeightValidatorsChanged: height, LastHeightConsensusParamsChanged: height, ConsensusParams: *cons}))
		prev = tmtypes.BlockID{Hash: block.Hash(), PartSetHeader: parts.Header()}
		height++
		return block
	}
	parent := commitBlock(f.ParentTime)
	before := canonical.NewUncachedContext(false, *parent.Header.ToProto())
	record, _, err := canonical.replayAccount(before, f.Address)
	require.NoError(t, err)
	require.Equal(t, f.ParentBalance, record.Balance.ToBig().String())
	t.Run("invalid archived EVM denomination", func(t *testing.T) {
		for _, denom := range []string{"", "ukava"} {
			ctx, _ := before.CacheContext()
			// Subspace.Set skips the parameter validator, as an archived value would.
			space, ok := canonical.paramsKeeper.GetSubspace(evmtypes.ModuleName)
			require.True(t, ok)
			space.Set(ctx, evmtypes.ParamStoreKeyEVMDenom, denom)
			err := canonical.validateReplayDenom(ctx)
			require.ErrorContains(t, err, "EVM balance denomination")
		}
	})
	t.Run("underfunded non-ukava vesting lock", func(t *testing.T) {
		ctx, _ := before.CacheContext()
		addr := locked.GetAddress()
		canonical.accountKeeper.SetAccount(ctx, vesttypes.NewDelayedVestingAccount(
			authtypes.NewBaseAccountWithAddress(addr), sdk.NewCoins(sdk.NewInt64Coin("xrpb", 1)), f.BlockTime.Unix()))
		ctx.KVStore(canonical.keys[banktypes.StoreKey]).Delete(banktypes.CreatePrefixedAccountStoreKey(addr, []byte("xrpb")))
		got, _, err := canonical.replayAccount(ctx, f.Address)
		require.NoError(t, err)
		require.Equal(t, rem.Balance.BigInt(), got.Balance.ToBig())
		require.Equal(t, canonical.evmKeeper.GetBalance(ctx, f.Address), got.Balance.ToBig())
	})

	convert := func(amount int64) *utiltypes.MsgConvertCoinToERC20 {
		msg := utiltypes.NewMsgConvertCoinToERC20(owner.String(), sender.Hex(), sdk.NewInt64Coin(pairDenom, amount))
		return &msg
	}
	signNative := func(sequence uint64, msgs ...sdk.Msg) tmtypes.Tx {
		builder := encoding.TxConfig.NewTxBuilder()
		require.NoError(t, builder.SetMsgs(msgs...))
		builder.SetGasLimit(4_000_000)
		builder.SetFeeAmount(sdk.NewCoins(sdk.NewInt64Coin("ukava", 2)))
		mode := signing.SignMode_SIGN_MODE_DIRECT
		sig := signing.SignatureV2{PubKey: key.PubKey(), Sequence: sequence, Data: &signing.SingleSignatureData{SignMode: mode}}
		require.NoError(t, builder.SetSignatures(sig))
		num := canonical.accountKeeper.GetAccount(before, owner).GetAccountNumber()
		sig, err := tx.SignWithPrivKey(mode, authsigning.SignerData{ChainID: ReplayChainID, AccountNumber: num, Sequence: sequence}, builder, key, encoding.TxConfig, sequence)
		require.NoError(t, err)
		require.NoError(t, builder.SetSignatures(sig))
		raw, err := encoding.TxConfig.TxEncoder()(builder.GetTx())
		require.NoError(t, err)
		return raw
	}
	signEth := func(n uint64, to *common.Address, input []byte) tmtypes.Tx {
		etx := ethtypes.NewTx(&ethtypes.LegacyTx{Nonce: n, GasPrice: big.NewInt(2_000_000_000), Gas: 200_000, To: to, Value: big.NewInt(7), Data: input})
		signed, err := ethtypes.SignTx(etx, ethtypes.LatestSignerForChainID(big.NewInt(2222)), ethKey)
		require.NoError(t, err)
		var msg evmtypes.MsgEthereumTx
		require.NoError(t, msg.FromEthereumTx(signed))
		built, err := msg.BuildTx(encoding.TxConfig.NewTxBuilder(), "akava")
		require.NoError(t, err)
		raw, err := encoding.TxConfig.TxEncoder()(built)
		require.NoError(t, err)
		return raw
	}
	empty := commitBlock(f.BlockTime)
	// Pack both Ethereum messages into a single Cosmos transaction. Their
	// message positions and charged gas must remain independent.
	var ethMsgs []sdk.Msg
	builder := encoding.TxConfig.NewTxBuilder()
	var fees sdk.Coins
	for _, raw := range []tmtypes.Tx{signEth(0, &f.Address, nil), signEth(1, nil, common.FromHex("0x60006000a060006000fd"))} {
		inner, err := encoding.TxConfig.TxDecoder()(raw)
		require.NoError(t, err)
		ethMsgs = append(ethMsgs, inner.GetMsgs()...)
		fees = fees.Add(inner.(sdk.FeeTx).GetFee()...)
		builder, err = encoding.TxConfig.WrapTxBuilder(inner)
		require.NoError(t, err)
	}
	require.NoError(t, builder.SetMsgs(ethMsgs...))
	builder.SetGasLimit(400000)
	builder.SetFeeAmount(fees)
	batch, err := encoding.TxConfig.TxEncoder()(builder.GetTx())
	require.NoError(t, err)
	mixed := commitBlock(f.BlockTime.Add(6*time.Second), signNative(0, convert(5)), batch)
	native := commitBlock(f.BlockTime.Add(12*time.Second), signNative(1, convert(3)))
	failed := commitBlock(f.BlockTime.Add(18*time.Second), signNative(2, convert(2), convert(1_000_000)))
	// Deploy a contract that initializes slot zero to one, then clears it and emits LOG0 on call.
	contract := crypto.CreateAddress(sender, 2)
	deploy := commitBlock(f.BlockTime.Add(24*time.Second), signEth(2, nil, common.FromHex("0x6001600055600b6011600039600b6000f3600060005560006000a000")))
	clear := commitBlock(f.BlockTime.Add(30*time.Second), signEth(3, &contract, nil), signEth(4, nil, []byte{0x00}))
	mixedResults, err := sm.LoadABCIResponses(mixed.Height)
	require.NoError(t, err)
	require.Zero(t, mixedResults.DeliverTxs[0].Code, mixedResults.DeliverTxs[0].Log)
	require.Zero(t, mixedResults.DeliverTxs[1].Code, mixedResults.DeliverTxs[1].Log)
	var msgData sdk.TxMsgData
	require.NoError(t, msgData.Unmarshal(mixedResults.DeliverTxs[1].Data))
	require.Len(t, msgData.Data, 2)
	var transfer evmtypes.MsgEthereumTxResponse
	require.NoError(t, transfer.Unmarshal(msgData.Data[0].Data))
	gasPerTransfer := int64(transfer.GasUsed)
	require.Positive(t, gasPerTransfer)
	var transfers []tmtypes.Tx
	for n := int64(0); n < cons.Block.MaxGas/gasPerTransfer+3; n++ {
		transfers = append(transfers, signEth(uint64(n+5), &contract, nil))
	}
	full := commitBlock(f.BlockTime.Add(36*time.Second), transfers...)
	// The constructor writes slot zero, emits LOG0, and returns runtime code.
	constructor := common.FromHex("0x600160005560006000a0600a6016600039600a6000f3602a60005260206000f3")
	ctx := canonical.NewUncachedContext(false, *full.Header.ToProto())
	firstNonce := canonical.accountKeeper.GetAccount(ctx, sender.Bytes()).GetSequence()
	creations := make([]tmtypes.Tx, len(transfers))
	for i := range creations {
		creations[i] = signEth(firstNonce+uint64(i), nil, constructor)
	}
	deployments := commitBlock(f.BlockTime.Add(42*time.Second), creations...)
	successor := commitBlock(f.BlockTime.Add(48 * time.Second))
	commitBlock(f.BlockTime.Add(54 * time.Second))
	// Reopen the block-store height cache after the archive is frozen.
	replay.blocks = store.NewBlockStore(blockDB)
	require.Equal(t, replayLastHeight, replay.LastHeight())
	successorHash := common.BytesToHash(successor.Hash())
	_, err = replay.Replay(context.Background(), rpctypes.BlockNumberOrHash{BlockHash: &successorHash})
	require.ErrorContains(t, err, "outside available Kava v0.19 range")
	frozen := canonical.LastCommitID()
	at := func(block *tmtypes.Block) (*dtypes.BlockFile, *replayWireDiff) {
		hash := common.BytesToHash(block.Hash())
		v, err := replay.Replay(context.Background(), rpctypes.BlockNumberOrHash{BlockHash: &hash})
		require.NoError(t, err)
		var d replayWireDiff
		require.NoError(t, rlp.DecodeBytes(v.StateDiff, &d))
		require.Equal(t, common.BytesToHash(block.AppHash), d.Hash)
		return v.BlockFile, &d
	}
	t.Run("archive projection matches full execution", func(t *testing.T) {
		require.True(t, replay.archiveOnlyBlock(empty))
		require.True(t, replay.archiveOnlyBlock(native))
		require.True(t, replay.archiveOnlyBlock(failed))
		require.False(t, replay.archiveOnlyBlock(mixed))
		require.False(t, replay.archiveOnlyBlock(&tmtypes.Block{Data: tmtypes.Data{Txs: tmtypes.Txs{tmtypes.Tx{0xff}}}}))
		segment := ReplaySegment{ID: "archive-equivalence", Start: empty.Height, End: deployments.Height}
		for h := segment.Start; h <= segment.End; h++ {
			n := rpctypes.BlockNumber(h)
			id := rpctypes.BlockNumberOrHash{BlockNumber: &n}
			want, err := replay.Replay(context.Background(), id)
			require.NoError(t, err)
			got, err := replay.ReplaySegment(context.Background(), id, segment)
			require.NoError(t, err)
			got.BlockFile.Block.ProcessStartTimestamp = want.BlockFile.Block.ProcessStartTimestamp
			require.Equal(t, want, got, "height %d", h)
			traceSeg, diffSeg := segment, segment
			traceSeg.ID, traceSeg.Mode = "trace-only", OnlyBlockFile
			diffSeg.ID, diffSeg.Mode = "diff-only", OnlyStateDiff
			trace, err := replay.ReplaySegment(context.Background(), id, traceSeg)
			require.NoError(t, err)
			diff, err := replay.ReplaySegment(context.Background(), id, diffSeg)
			require.NoError(t, err)
			require.Empty(t, trace.StateDiff)
			require.Equal(t, want.StateDiff, diff.StateDiff)
			require.Equal(t, trace.Header.Hash, diff.Header.Hash)
			require.Equal(t, trace.Header.StateRoot, diff.Header.StateRoot)
			addresses := append(trace.BlockFile.StorageContracts, diff.BlockFile.StorageContracts...)
			slices.Sort(addresses)
			trace.BlockFile.StorageContracts = append([]string{}, slices.Compact(addresses)...)
			trace.BlockFile.Block.ProcessStartTimestamp = want.BlockFile.Block.ProcessStartTimestamp
			require.Equal(t, want.BlockFile, trace.BlockFile)
			require.Equal(t, want.ValidationHash, trace.ValidationHash)
		}
	})
	t.Run("concurrent segments", func(t *testing.T) {
		var group sync.WaitGroup
		for i, first := range []int64{empty.Height, mixed.Height} {
			group.Add(1)
			go func(i int, first int64) {
				defer group.Done()
				segment := ReplaySegment{ID: fmt.Sprint(i), Start: first, End: first + 2}
				for h := first; h <= segment.End; h++ {
					n := rpctypes.BlockNumber(h)
					id := rpctypes.BlockNumberOrHash{BlockNumber: &n}
					result, err := replay.ReplaySegment(context.Background(), id, segment)
					if err != nil {
						t.Error(err)
						return
					}
					reference, err := replay.Replay(context.Background(), id)
					if err != nil {
						t.Error(err)
						return
					}
					if !bytes.Equal(reference.StateDiff, result.StateDiff) || reference.ValidationHash != result.ValidationHash {
						t.Errorf("different output at %d", h)
						return
					}
				}
			}(i, first)
		}
		group.Wait()
	})
	t.Run("segment retry and order", func(t *testing.T) {
		ctx := context.Background()
		segment := ReplaySegment{ID: "retry", Start: empty.Height, End: empty.Height + 2}
		call := func(h int64) (*rpctypes.DebankOutPutJs, error) {
			n := rpctypes.BlockNumber(h)
			return replay.ReplaySegment(ctx, rpctypes.BlockNumberOrHash{BlockNumber: &n}, segment)
		}
		first, err := call(segment.Start)
		require.NoError(t, err)
		_, err = call(segment.End)
		require.ErrorContains(t, err, "unexpected request")
		retry, err := call(segment.Start)
		require.NoError(t, err)
		require.Equal(t, first.StateDiff, retry.StateDiff)
		require.Equal(t, first.ValidationHash, retry.ValidationHash)
		_, err = call(segment.Start + 1)
		require.NoError(t, err)
		_, err = call(segment.End)
		require.NoError(t, err)
		require.Empty(t, replay.sessions)
	})
	t.Run("hot App after a CommitInfo without mem_capability", func(t *testing.T) {
		ctx := context.Background()
		n := rpctypes.BlockNumber(clear.Height)
		want, err := replay.Replay(ctx, rpctypes.BlockNumberOrHash{BlockNumber: &n})
		require.NoError(t, err)
		key := []byte(fmt.Sprintf("s/%d", deploy.Height))
		raw, err := appDB.Get(key)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, appDB.Set(key, raw)) })
		var info storetypes.CommitInfo
		require.NoError(t, info.Unmarshal(raw))
		stores := len(info.StoreInfos)
		info.StoreInfos = slices.DeleteFunc(info.StoreInfos, func(s storetypes.StoreInfo) bool { return s.Name == "mem_capability" })
		require.Len(t, info.StoreInfos, stores-1)
		stripped, err := info.Marshal()
		require.NoError(t, err)
		require.NoError(t, appDB.Set(key, stripped))
		// deploy commits in process, so clear continues on a hot App.
		for _, mode := range []ReplayMode{"", OnlyBlockFile} {
			segment := ReplaySegment{ID: "hot-" + string(mode), Mode: mode, Start: deploy.Height, End: clear.Height}
			var got *rpctypes.DebankOutPutJs
			for h := segment.Start; h <= segment.End; h++ {
				n := rpctypes.BlockNumber(h)
				got, err = replay.ReplaySegment(ctx, rpctypes.BlockNumberOrHash{BlockNumber: &n}, segment)
				require.NoError(t, err, "mode %q height %d", mode, h)
			}
			require.Equal(t, want.Header, got.Header)
			require.Equal(t, want.ValidationHash, got.ValidationHash)
			if mode == "" {
				require.Equal(t, want.StateDiff, got.StateDiff)
			}
		}
	})
	checkReplayArchiveFaults(t, replay, blockDB, stateDB, empty.Height, f.Address)
	file, diff := at(empty)
	require.Empty(t, file.Txs)
	require.Equal(t, common.BytesToHash(parent.AppHash), diff.ParentHash)
	checkAddr := crypto.Keccak256Hash(f.Address.Bytes())
	var found bool
	for _, r := range diff.NewAccounts {
		if r.Address == checkAddr {
			require.Equal(t, f.BlockBalance, r.Balance.String())
			found = true
		}
	}
	require.True(t, found, "unlock across an empty block")
	file, diff = at(mixed)
	require.Len(t, file.Txs, 2)
	require.True(t, file.Txs[0].Status)
	require.False(t, file.Txs[1].Status)
	require.NotEmpty(t, file.Traces)
	require.NotEmpty(t, file.ErrorTraces)
	require.Len(t, file.ErrorEvents, 1)
	tokenHash := crypto.Keccak256Hash(token.Bytes())
	writesToken := func(diff *replayWireDiff) bool {
		for _, group := range diff.StorageDiff {
			if group.Address == tokenHash {
				return true
			}
		}
		return false
	}
	require.True(t, writesToken(diff))
	file, again := at(native)
	require.Empty(t, file.Txs)
	require.True(t, writesToken(again))
	require.Empty(t, again.NewCodes)
	file, reverted := at(failed)
	require.Empty(t, file.Txs)
	require.Empty(t, reverted.StorageDiff)
	ownerHash := crypto.Keccak256Hash(owner)
	found = false
	for _, r := range reverted.NewAccounts {
		if r.Address == ownerHash {
			require.Equal(t, uint64(3), r.Nonce)
			found = true
		}
	}
	require.True(t, found, "failed Cosmos transaction kept ante sequence")
	_, created := at(deploy)
	file, cleared := at(clear)
	earlyFailure, err := sm.LoadABCIResponses(clear.Height)
	require.NoError(t, err)
	require.Zero(t, earlyFailure.DeliverTxs[1].Code)
	var rejectedData sdk.TxMsgData
	require.NoError(t, rejectedData.Unmarshal(earlyFailure.DeliverTxs[1].Data))
	require.Len(t, rejectedData.Data, 1)
	var rejected evmtypes.MsgEthereumTxResponse
	require.NoError(t, rejected.Unmarshal(rejectedData.Data[0].Data))
	require.Equal(t, vm.ErrContractAddressCollision.Error(), rejected.VmError)
	require.Len(t, file.Txs, 2)
	require.False(t, file.Txs[1].Status)
	require.Equal(t, rejected.GasUsed, file.Txs[1].GasUsed.Uint64())
	require.Empty(t, file.ErrorTraces)
	require.Empty(t, file.ErrorEvents)
	slotHash := crypto.Keccak256Hash(make([]byte, 32))
	addressHash := crypto.Keccak256Hash(contract.Bytes())
	valueAt := func(diff *replayWireDiff) *big.Int {
		for _, group := range diff.StorageDiff {
			if group.Address == addressHash {
				for _, v := range group.Values {
					if v.Index == slotHash {
						return v.Value
					}
				}
			}
		}
		return nil
	}
	require.Equal(t, big.NewInt(1), valueAt(created))
	require.NotNil(t, valueAt(cleared))
	require.Zero(t, valueAt(cleared).Sign())
	file, _ = at(full)
	actual, err := sm.LoadABCIResponses(full.Height)
	require.NoError(t, err)
	var listed int
	var rolledBack, neverRan bool
	for i, res := range actual.DeliverTxs {
		if replayExceedsBlockGas(res) {
			rolledBack = true
			require.False(t, file.Txs[i].Status)
			require.Equal(t, big.NewInt(200000), file.Txs[i].GasUsed)
		}
		if !replaySuccessOrExceedsBlockGas(res) {
			neverRan = true
			continue
		}
		listed++
	}
	require.True(t, rolledBack)
	require.True(t, neverRan)
	require.Len(t, file.Txs, listed)
	require.NotEmpty(t, file.ErrorTraces)
	require.Len(t, file.ErrorEvents, 1)
	t.Run("executed block OOG requires tracer", func(t *testing.T) { checkReplayMissingOOGTrace(t, replay, full, val) })
	blockFile, changes := at(deployments)
	t.Run("deployment rolled back by block gas", func(t *testing.T) {
		require.NotEmpty(t, blockFile.Txs)
		failedTx := blockFile.Txs[len(blockFile.Txs)-1]
		require.False(t, failedTx.Status)
		require.Len(t, blockFile.ErrorTraces, 1)
		root := blockFile.ErrorTraces[0]
		require.Equal(t, failedTx.ID, root.TxID)
		require.Equal(t, "create", root.CallCreateType)
		require.Equal(t, "exceeds block gas limit", root.Error)
		require.Equal(t, common.Address{}.Hex(), root.To)
		require.Equal(t, "0x", root.Output.String())
		require.Len(t, blockFile.ErrorEvents, 1)
		require.NotEmpty(t, blockFile.Traces)
		require.Equal(t, "0x602a60005260206000f3", blockFile.Traces[0].Output.String())

		committed := crypto.CreateAddress(sender, firstNonce)
		discarded := crypto.CreateAddress(sender, failedTx.Nonce.Uint64())
		require.Contains(t, blockFile.StorageContracts, strings.ToLower(committed.Hex()))
		require.NotContains(t, blockFile.StorageContracts, strings.ToLower(discarded.Hex()))
		discardedHash := crypto.Keccak256Hash(discarded.Bytes())
		for _, entry := range changes.NewAccounts {
			require.NotEqual(t, discardedHash, entry.Address)
		}
		for _, entry := range changes.StorageDiff {
			require.NotEqual(t, discardedHash, entry.Address)
		}
	})
	_, retry := at(empty)
	require.Equal(t, common.BytesToHash(parent.AppHash), retry.ParentHash)
	require.Equal(t, frozen, canonical.LastCommitID())
	bad := *native.Header.ToProto()
	bad.AppHash = bytes.Repeat([]byte{0xff}, 32)
	next, err := tmtypes.HeaderFromProto(&bad)
	require.NoError(t, err)
	_, err = replay.execute(context.Background(), &replayLane{}, mixed, &empty.Header, &next, vals, cons.Block.MaxGas, false)
	require.Error(t, err)
}

func TestReplayRejectsMissingIAVLVersion(t *testing.T) {
	db := dbm.NewMemDB()
	tree := openReplayTree(db, authtypes.StoreKey)
	addr := common.HexToAddress("0xabcd")
	_, err := tree.Set(authtypes.AddressStoreKey(addr.Bytes()), []byte{1})
	require.NoError(t, err)
	save := func() storetypes.CommitID {
		hash, h, err := tree.SaveVersion()
		require.NoError(t, err)
		return storetypes.CommitID{Version: h, Hash: hash}
	}
	parent := save()
	current := save()
	changes := replayChanges{addresses: map[common.Address]struct{}{}}
	require.NoError(t, readStoreChanges(db, authtypes.StoreKey, 2, parent, current, &changes))
	require.Empty(t, changes.addresses)
	require.Error(t, readStoreChanges(db, authtypes.StoreKey, 3, current, storetypes.CommitID{Version: 3}, &changes))
	// An unchanged version refers to the previous root, so IAVL keeps that root
	// until a later version replaces it.
	_, err = tree.Set(authtypes.AddressStoreKey(addr.Bytes()), []byte{2})
	require.NoError(t, err)
	changed := save()
	require.NoError(t, tree.DeleteVersionsTo(2))
	require.ErrorContains(t, readStoreChanges(db, authtypes.StoreKey, 3, current, changed, &changes), "root 2")
}

// The same DB contains the pre-upgrade parent and the already committed new
// store. Loading version zero of a new IAVL store from that DB would read its
// latest tree, leaking future data into the upgrade handler.
func TestReplayUpgradeStores(t *testing.T) {
	db := dbm.NewMemDB()
	opts := DefaultOptions
	opts.SkipLoadLatest = true
	diff := NewApp(log.NewNopLogger(), newOverlayDB(db), t.TempDir(), nil, MakeEncodingConfig(), opts)
	opts.replayUpgrade = true
	replay := NewApp(log.NewNopLogger(), newOverlayDB(db), t.TempDir(), nil, MakeEncodingConfig(), opts)
	logger := log.NewNopLogger()
	parent := rootmulti.NewStore(db, logger)
	archive := rootmulti.NewStore(db, logger)
	upgrades := v19StoreUpgrades()
	for name, key := range replay.keys {
		if !upgrades.IsAdded(name) {
			parent.MountStoreWithDB(key, storetypes.StoreTypeIAVL, nil)
		}
		archive.MountStoreWithDB(key, storetypes.StoreTypeIAVL, nil)
	}
	for _, name := range upgrades.Deleted {
		parent.MountStoreWithDB(storetypes.NewKVStoreKey(name), storetypes.StoreTypeIAVL, nil)
	}
	// SDK v0.45 includes memory stores in CommitInfo with an empty CommitID.
	for _, key := range replay.memKeys {
		parent.MountStoreWithDB(key, storetypes.StoreTypeMemory, nil)
		archive.MountStoreWithDB(key, storetypes.StoreTypeMemory, nil)
	}
	require.NoError(t, parent.LoadLatestVersion())
	require.NoError(t, parent.SetInitialVersion(ReplayFirstHeight-1))
	marker := []byte("marker")
	parent.GetKVStore(replay.keys[authtypes.StoreKey]).Set(marker, []byte("before"))
	prev := parent.Commit()
	require.NoError(t, archive.LoadLatestVersionAndUpgrade(&upgrades))
	archive.GetKVStore(replay.keys[authtypes.StoreKey]).Set(marker, []byte("after"))
	for _, name := range upgrades.Added {
		archive.GetKVStore(replay.keys[name]).Set(marker, []byte(name))
	}
	want := archive.Commit()

	require.NoError(t, replay.loadReplayParent(ReplayFirstHeight))
	require.Equal(t, prev, replay.LastCommitID())
	cms := replay.CommitMultiStore()
	auth := cms.GetKVStore(replay.keys[authtypes.StoreKey])
	require.Equal(t, []byte("before"), auth.Get(marker))
	auth.Set(marker, []byte("after"))
	for _, name := range upgrades.Added {
		kv := cms.GetKVStore(replay.keys[name])
		require.Nil(t, kv.Get(marker), name)
		kv.Set(marker, []byte(name))
	}
	require.Equal(t, want, cms.Commit())

	// Both an App that executed the upgrade and one opened after it can read
	// the parent, where the added store has no version.
	require.NoError(t, diff.loadReplayParent(ReplayFirstHeight+1))
	for _, a := range []*App{replay, diff} {
		require.Equal(t, want, a.LastCommitID())
		before, err := a.replayView(ReplayFirstHeight - 1)
		require.NoError(t, err)
		require.Equal(t, []byte("before"), before.GetKVStore(a.keys[authtypes.StoreKey]).Get(marker))
		after, err := a.replayView(ReplayFirstHeight)
		require.NoError(t, err)
		require.Equal(t, []byte("after"), after.GetKVStore(a.keys[authtypes.StoreKey]).Get(marker))
		for _, name := range upgrades.Added {
			require.Panics(t, func() { before.GetKVStore(a.keys[name]) }, name)
			require.Equal(t, []byte(name), after.GetKVStore(a.keys[name]).Get(marker))
		}
	}
	_, err := diff.replayView(ReplayFirstHeight - 2)
	require.Error(t, err)
}

// Frozen from the archive CommitInfo at H3607199, which matches the H3607200
// header with its zero mem_capability entry. The fixture omits that entry.
func TestReplayMainnetSegmentEndHash(t *testing.T) {
	bz, err := os.ReadFile("testdata/replay_v19_end.json")
	require.NoError(t, err)
	var roots map[string]string
	require.NoError(t, json.Unmarshal(bz, &roots))
	ci := storetypes.CommitInfo{Version: replayLastHeight}
	for name, root := range roots {
		ci.StoreInfos = append(ci.StoreInfos, storetypes.StoreInfo{
			Name: name, CommitId: storetypes.CommitID{Version: ci.Version, Hash: common.FromHex(root)},
		})
	}
	header := common.FromHex("DD26F33DC44147E0D8740BF6AD04B529837654AB3D3F64F7E10F88DAA7A47DB9")
	duplicate := ci
	duplicate.StoreInfos = append([]storetypes.StoreInfo{{Name: "acc", CommitId: storetypes.CommitID{Hash: []byte("uncommitted")}}}, ci.StoreInfos...)
	require.Equal(t, ci.Hash(), duplicate.Hash())
	require.False(t, matchesReplayCommit(&duplicate, header))
	require.False(t, matchesReplayCommit(&duplicate, duplicate.Hash()))
	require.NotEqual(t, header, ci.Hash())
	require.True(t, matchesReplayCommit(&ci, header))
	for _, si := range ci.StoreInfos {
		si.CommitId.Hash[0] ^= 1
		require.False(t, matchesReplayCommit(&ci, header), si.Name)
		si.CommitId.Hash[0] ^= 1
	}
	ci.Version++
	require.False(t, matchesReplayCommit(&ci, header))
	ci.Version--
	ci.StoreInfos = append(ci.StoreInfos, storetypes.StoreInfo{Name: "mem_capability"})
	require.Equal(t, header, ci.Hash())
	require.True(t, matchesReplayCommit(&ci, header))
	ci.StoreInfos[len(ci.StoreInfos)-1].CommitId.Hash = []byte("invalid")
	require.False(t, matchesReplayCommit(&ci, header))
}

// genesisStateWithValSet is the helper from later Kava test_common.go, which
// v0.19 does not have.
func genesisStateWithValSet(
	app *TestApp,
	genesisState GenesisState,
	valSet *tmtypes.ValidatorSet,
	genAccs []authtypes.GenesisAccount,
	balances ...banktypes.Balance,
) GenesisState {
	currentAuthGenesis := authtypes.GetGenesisStateFromAppState(app.appCodec, genesisState)
	currentAccs, err := authtypes.UnpackAccounts(currentAuthGenesis.Accounts)
	if err != nil {
		panic(fmt.Errorf("error unpacking accounts: %w", err))
	}
	authGenesis := authtypes.NewGenesisState(currentAuthGenesis.Params, append(currentAccs, genAccs...))

	validators := make([]stakingtypes.Validator, 0, len(valSet.Validators))
	delegations := make([]stakingtypes.Delegation, 0, len(valSet.Validators))
	bondAmt := sdk.DefaultPowerReduction
	for _, val := range valSet.Validators {
		pk, err := cryptocodec.FromTmPubKeyInterface(val.PubKey)
		if err != nil {
			panic(fmt.Errorf("error converting validator public key: %w", err))
		}
		pkAny, err := codectypes.NewAnyWithValue(pk)
		if err != nil {
			panic(fmt.Errorf("can't pack public key into Any: %w", err))
		}
		validators = append(validators, stakingtypes.Validator{
			OperatorAddress:   sdk.ValAddress(val.Address).String(),
			ConsensusPubkey:   pkAny,
			Status:            stakingtypes.Bonded,
			Tokens:            bondAmt,
			DelegatorShares:   sdk.OneDec(),
			Description:       stakingtypes.Description{Moniker: "genesis validator"},
			UnbondingTime:     time.Unix(0, 0).UTC(),
			Commission:        stakingtypes.NewCommission(sdk.ZeroDec(), sdk.ZeroDec(), sdk.ZeroDec()),
			MinSelfDelegation: sdk.ZeroInt(),
		})
		delegations = append(delegations, stakingtypes.NewDelegation(genAccs[0].GetAddress(), val.Address.Bytes(), sdk.OneDec()))
	}
	currentStakingGenesis := stakingtypes.GetGenesisStateFromAppState(app.appCodec, genesisState)
	currentStakingGenesis.Params.BondDenom = "ukava"
	stakingGenesis := stakingtypes.NewGenesisState(
		currentStakingGenesis.Params,
		append(currentStakingGenesis.Validators, validators...),
		append(currentStakingGenesis.Delegations, delegations...),
	)

	currentBankGenesis := banktypes.GetGenesisStateFromAppState(app.appCodec, genesisState)
	balances = append(currentBankGenesis.Balances, balances...)
	totalSupply := sdk.NewCoins()
	for _, b := range balances {
		totalSupply = totalSupply.Add(b.Coins...)
	}
	for range delegations {
		totalSupply = totalSupply.Add(sdk.NewCoin("ukava", bondAmt))
	}
	balances = append(balances, banktypes.Balance{
		Address: authtypes.NewModuleAddress(stakingtypes.BondedPoolName).String(),
		Coins:   sdk.Coins{sdk.NewCoin("ukava", bondAmt)},
	})
	bankGenesis := banktypes.NewGenesisState(currentBankGenesis.Params, balances, totalSupply, currentBankGenesis.DenomMetadata)

	genesisState[authtypes.ModuleName] = app.appCodec.MustMarshalJSON(authGenesis)
	genesisState[banktypes.ModuleName] = app.appCodec.MustMarshalJSON(bankGenesis)
	genesisState[stakingtypes.ModuleName] = app.appCodec.MustMarshalJSON(stakingGenesis)
	return genesisState
}
