package app

import (
	"bytes"
	"context"
	"fmt"
	"math/big"
	"sort"
	"sync"

	cmtdb "github.com/cometbft/cometbft-db"
	"github.com/cosmos/cosmos-sdk/baseapp"
	sdkstore "github.com/cosmos/cosmos-sdk/store"
	"github.com/cosmos/cosmos-sdk/store/cachemulti"
	"github.com/cosmos/cosmos-sdk/store/iavl"
	"github.com/cosmos/cosmos-sdk/store/rootmulti"
	storetypes "github.com/cosmos/cosmos-sdk/store/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/rlp"
	abci "github.com/tendermint/tendermint/abci/types"
	"github.com/tendermint/tendermint/libs/log"
	tmstate "github.com/tendermint/tendermint/proto/tendermint/state"
	"github.com/tendermint/tendermint/state"
	"github.com/tendermint/tendermint/store"
	tmtypes "github.com/tendermint/tendermint/types"
	dbm "github.com/tendermint/tm-db"
	dtypes "github.com/tharsis/ethermint/debank/types"
	rpctypes "github.com/tharsis/ethermint/rpc/ethereum/types"

	"github.com/kava-labs/kava/app/params"
)

const (
	ReplayChainID           = "kava_2222-10"
	ReplayFirstHeight int64 = 2098400 // v0.19.0 mainnet upgrade
	replayLastHeight  int64 = 3607199 // last block before v0.21.0
)

type ReplayArchive struct {
	blocks     *store.BlockStore
	state      state.Store
	db         dbm.DB
	encoding   params.EncodingConfig
	scratch    string
	serialMu   sync.Mutex
	serial     replayLane
	workers    chan struct{}
	sessionsMu sync.Mutex
	sessions   map[string]*replaySession
	seeds      vestingSnapshots
	openScanDB func() (dbm.DB, error)
}

func NewReplayArchive(blockDB, stateDB cmtdb.DB, appDB dbm.DB, scratch string, encoding params.EncodingConfig) *ReplayArchive {
	return &ReplayArchive{
		blocks:   store.NewBlockStore(blockDB),
		state:    state.NewStore(replayCometDB{stateDB}, state.StoreOptions{}),
		db:       appDB,
		encoding: encoding,
		scratch:  scratch,
		workers:  make(chan struct{}, 48),
		sessions: make(map[string]*replaySession),
	}
}

// LastHeight needs a successor header to authenticate the application and tx results.
func (r *ReplayArchive) LastHeight() int64 {
	return min(replayLastHeight, r.blocks.Height()-1, rootmulti.GetLatestVersion(r.db))
}

func (r *ReplayArchive) Replay(ctx context.Context, id rpctypes.BlockNumberOrHash) (out *rpctypes.DebankOutPutJs, err error) {
	return r.ReplayMode(ctx, id, "")
}

type ReplayMode string

const (
	OnlyBlockFile ReplayMode = "onlyblockfile"
	OnlyStateDiff ReplayMode = "onlystatediff"
)

func (mode ReplayMode) valid() bool {
	return mode == "" || mode == OnlyBlockFile || mode == OnlyStateDiff
}

func (r *ReplayArchive) ReplayMode(ctx context.Context, id rpctypes.BlockNumberOrHash, mode ReplayMode) (out *rpctypes.DebankOutPutJs, err error) {
	if !mode.valid() {
		return nil, fmt.Errorf("invalid replay mode %q", mode)
	}
	select {
	case r.workers <- struct{}{}:
		defer func() { <-r.workers }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	// A sequential caller keeps a hot App; simultaneous single-height RPCs
	// may proceed independently against authenticated archive parents.
	r.serialMu.Lock()
	lane := r.serial
	r.serial = replayLane{}
	r.serialMu.Unlock()
	if lane.mode != mode {
		lane = replayLane{mode: mode}
	}
	out, err = r.replay(ctx, id, &lane, false)
	if err == nil {
		r.serialMu.Lock()
		r.serial = lane
		r.serialMu.Unlock()
	}
	return out, err
}

func (r *ReplayArchive) replay(ctx context.Context, id rpctypes.BlockNumberOrHash, lane *replayLane, backfill bool) (out *rpctypes.DebankOutPutJs, err error) {
	// IAVL and several SDK database readers report corrupt/pruned data by panicking.
	defer func() {
		if p := recover(); p != nil {
			out, err = nil, fmt.Errorf("Kava replay: %v", p)
		}
		if err != nil {
			*lane = replayLane{}
		}
	}()
	var height int64
	switch {
	case id.BlockNumber != nil && id.BlockHash == nil:
		height = int64(*id.BlockNumber)
		if *id.BlockNumber == rpctypes.EthLatestBlockNumber {
			height = r.LastHeight()
		}
	case id.BlockHash != nil && id.BlockNumber == nil:
		known := r.blocks.LoadBlockByHash(id.BlockHash.Bytes())
		if known == nil || !bytes.Equal(known.Hash(), id.BlockHash.Bytes()) {
			return nil, fmt.Errorf("unknown block %s", id.BlockHash)
		}
		height = known.Height
	default:
		return nil, fmt.Errorf("expected a block height or hash")
	}
	if height < ReplayFirstHeight || height > r.LastHeight() {
		return nil, fmt.Errorf("height %d outside available Kava v0.19 range [%d,%d]", height, ReplayFirstHeight, r.LastHeight())
	}
	block := r.blocks.LoadBlock(height)
	next := r.blocks.LoadBlockMeta(height + 1)
	parent := lane.header
	if parent == nil || parent.Height != height-1 {
		meta := r.blocks.LoadBlockMeta(height - 1)
		if meta == nil {
			return nil, fmt.Errorf("missing parent at %d", height)
		}
		parent = &meta.Header
	}
	if block == nil || next == nil {
		return nil, fmt.Errorf("missing block or adjacent headers at %d", height)
	}
	if id.BlockHash != nil && common.BytesToHash(block.Hash()) != *id.BlockHash {
		return nil, fmt.Errorf("block hash is not canonical at %d", height)
	}
	vals := lane.validators
	if vals == nil || !bytes.Equal(vals.Hash(), parent.ValidatorsHash) {
		vals, err = r.state.LoadValidators(height - 1)
		if err != nil {
			return nil, err
		}
	}
	cons, err := r.state.LoadConsensusParams(height)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(tmtypes.HashConsensusParams(cons), block.ConsensusHash) {
		return nil, fmt.Errorf("consensus parameters mismatch at %d", height)
	}
	return r.execute(ctx, lane, block, parent, &next.Header, vals, cons.Block.MaxGas, backfill)
}

func (r *ReplayArchive) execute(ctx context.Context, lane *replayLane, block *tmtypes.Block, parent, next *tmtypes.Header, vals *tmtypes.ValidatorSet, gasLimit int64, backfill bool) (*rpctypes.DebankOutPutJs, error) {
	h := block.Height
	if block.ChainID != ReplayChainID || parent.ChainID != block.ChainID || next.ChainID != block.ChainID ||
		parent.Height != h-1 || next.Height != h+1 || !bytes.Equal(block.LastBlockID.Hash, parent.Hash()) ||
		!bytes.Equal(next.LastBlockID.Hash, block.Hash()) || !block.Time.After(parent.Time) {
		return nil, fmt.Errorf("broken Kava header chain at %d", h)
	}
	if err := block.ValidateBasic(); err != nil {
		return nil, fmt.Errorf("invalid block %d: %w", h, err)
	}
	if block.LastCommit.Height != h-1 || !block.LastCommit.BlockID.Equals(block.LastBlockID) {
		return nil, fmt.Errorf("last commit does not identify parent at %d", h)
	}
	if !bytes.Equal(vals.Hash(), parent.ValidatorsHash) || len(vals.Validators) != block.LastCommit.Size() {
		return nil, fmt.Errorf("last commit validator set mismatch at %d", h)
	}
	votes := make([]abci.VoteInfo, len(vals.Validators))
	for i, v := range vals.Validators {
		sig := block.LastCommit.Signatures[i]
		if !sig.Absent() && !bytes.Equal(sig.ValidatorAddress, v.Address) {
			return nil, fmt.Errorf("last commit vote %d at %d", i, h)
		}
		votes[i] = abci.VoteInfo{Validator: tmtypes.TM2PB.Validator(v), SignedLastBlock: !sig.Absent()}
	}

	consecutive := lane.parent == common.BytesToHash(parent.Hash())
	diffOnly := lane.mode == OnlyStateDiff
	archived := diffOnly || backfill && h != ReplayFirstHeight && r.archiveOnlyBlock(block)
	loadHeight := h - 1
	if archived {
		loadHeight = h
	}
	if diffOnly && lane.end >= h {
		loadHeight = lane.end
	}
	a, messages := lane.app, lane.messages
	// A diff lane reads immutable versions from one App anchored at the segment end.
	reload := archived || !consecutive || lane.count >= 16
	if diffOnly {
		reload = a == nil || a.LastCommitID().Version != loadHeight
	}
	if a == nil || reload {
		lane.count = 0
		opts := DefaultOptions
		opts.SkipLoadLatest = true
		opts.replayUpgrade = loadHeight == ReplayFirstHeight-1
		messages = new(replayMsgServer)
		opts.replayMessages = messages
		a = NewApp(log.NewNopLogger(), newOverlayDB(r.db), r.scratch, nil, r.encoding, opts,
			baseapp.SetIAVLDisableFastNode(true), baseapp.SetIAVLCacheSize(128),
			baseapp.SetInterBlockCache(sdkstore.NewCommitKVStoreCacheManager()),
			baseapp.SetPruning(storetypes.PruneNothing))
		if messages.MsgServer == nil {
			return nil, fmt.Errorf("EVM message service was not registered")
		}
		if err := a.loadReplayParent(loadHeight + 1); err != nil {
			return nil, fmt.Errorf("open replay state %d: %w", loadHeight, err)
		}
	}
	old, err := archiveCommitInfo(r.db, h-1, block.AppHash)
	if err != nil {
		return nil, err
	}
	// An App loaded from the archive hashes the stored CommitInfo, which may
	// omit the zero mem_capability entry; one that committed the previous block
	// in process includes it and matches the header.
	loaded, appHash := old, block.AppHash
	if loadHeight != h-1 {
		appHash = next.AppHash
		if loadHeight != h {
			meta := r.blocks.LoadBlockMeta(loadHeight + 1)
			if meta == nil {
				return nil, fmt.Errorf("missing header after %d", loadHeight)
			}
			appHash = meta.Header.AppHash
		}
		if loaded, err = archiveCommitInfo(r.db, loadHeight, appHash); err != nil {
			return nil, err
		}
	}
	if id := a.LastCommitID(); id.Version != loadHeight || (!bytes.Equal(id.Hash, loaded.Hash()) && !bytes.Equal(id.Hash, appHash)) {
		return nil, fmt.Errorf("replay state AppHash mismatch at %d", loadHeight)
	}
	var before sdk.Context
	schedule := lane.schedule
	if lane.mode != OnlyBlockFile {
		beforeStore, err := a.replayView(h - 1)
		if err != nil {
			return nil, err
		}
		before = sdk.NewContext(beforeStore, *parent.ToProto(), false, a.Logger())
		if schedule == nil || !consecutive {
			id := replayStoreID(old, authtypes.StoreKey)
			schedule, err = r.vestingAt(ctx, a, id, parent.Time.Unix())
			if err != nil {
				return nil, fmt.Errorf("seed vesting at %d: %w", h-1, err)
			}
		}
	}
	var file *dtypes.BlockFile
	var header *dtypes.Header
	var after sdk.Context
	if diffOnly {
		store, err := a.CommitMultiStore().CacheMultiStoreWithVersion(h)
		if err != nil {
			return nil, err
		}
		after = sdk.NewContext(store, *block.Header.ToProto(), false, a.Logger())
		a.evmKeeper.WithChainID(after)
		file = &dtypes.BlockFile{}
		header = &dtypes.Header{
			Number: (*hexutil.Big)(big.NewInt(h)), Hash: common.BytesToHash(block.Hash()),
			ParentHash: common.BytesToHash(parent.Hash()), StateRoot: common.BytesToHash(block.AppHash),
		}
	} else {
		observed := make([][]*signedCall, len(block.Txs))
		var results *tmstate.ABCIResponses
		if archived {
			results, err = r.state.LoadABCIResponses(h)
			if err != nil {
				return nil, err
			}
			if results.BeginBlock == nil || results.EndBlock == nil || len(results.DeliverTxs) != len(block.Txs) || !bytes.Equal(state.ABCIResponsesResultsHash(results), next.LastResultsHash) {
				return nil, fmt.Errorf("invalid archived ABCI results at %d", h)
			}
		} else {
			results, err = r.executeBlock(ctx, a, messages, block, next, votes, observed)
			if err != nil {
				return nil, err
			}
		}
		after = a.NewUncachedContext(false, *block.Header.ToProto())
		if archived {
			a.evmKeeper.WithChainID(after)
		}
		file, header, err = a.replayBlockFile(block, results, observed, r.encoding.TxConfig.TxDecoder(), gasLimit, after)
		if err != nil {
			return nil, fmt.Errorf("blockfile %d: %w", h, err)
		}
	}
	// Only publish the updated schedule after the complete output is ready.
	out := &rpctypes.DebankOutPutJs{BlockFile: file, Header: header}
	if !diffOnly {
		out.ValidationHash = file.Validation().ValidationHash
	}
	if lane.mode == OnlyBlockFile {
		sort.Strings(file.StorageContracts)
	} else {
		diff, err := a.replayStateDiff(ctx, r.db, before, after, old, next.AppHash, schedule, file)
		if err != nil {
			return nil, fmt.Errorf("state diff %d: %w", h, err)
		}
		wire, err := rlp.EncodeToBytes(diff)
		if err != nil {
			return nil, err
		}
		out.StateDiff = wire
	}
	*lane = replayLane{
		mode: lane.mode, end: lane.end, header: &block.Header, validators: vals, app: a, messages: messages,
		schedule: schedule, parent: common.BytesToHash(block.Hash()), count: lane.count + 1,
	}
	return out, nil
}

func (r *ReplayArchive) executeBlock(ctx context.Context, a *App, messages *replayMsgServer, block *tmtypes.Block, next *tmtypes.Header, votes []abci.VoteInfo, observed [][]*signedCall) (*tmstate.ABCIResponses, error) {
	h := block.Height
	byzantine := make([]abci.Evidence, 0)
	for _, evidence := range block.Evidence.Evidence {
		byzantine = append(byzantine, evidence.ABCI()...)
	}
	begin := a.BeginBlock(abci.RequestBeginBlock{
		Hash:                block.Hash(),
		Header:              *block.Header.ToProto(),
		LastCommitInfo:      abci.LastCommitInfo{Round: block.LastCommit.Round, Votes: votes},
		ByzantineValidators: byzantine,
	})
	a.evmKeeper.SetTransactionTracer(messages.trace)

	results := &tmstate.ABCIResponses{BeginBlock: &begin, DeliverTxs: make([]*abci.ResponseDeliverTx, len(block.Txs))}
	for i, raw := range block.Txs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		messages.calls = nil
		res := a.DeliverTx(abci.RequestDeliverTx{Tx: raw})
		if messages.err != nil {
			return nil, fmt.Errorf("trace at %d/tx[%d]: %w", h, i, messages.err)
		}
		observed[i] = messages.calls
		results.DeliverTxs[i] = &res
	}
	a.evmKeeper.SetTransactionTracer(nil)
	end := a.EndBlock(abci.RequestEndBlock{Height: h})
	results.EndBlock = &end
	if err := r.verifyResults(h, results, next.LastResultsHash); err != nil {
		return nil, err
	}
	if commit := a.Commit(); !bytes.Equal(commit.Data, next.AppHash) {
		return nil, fmt.Errorf("replayed AppHash %X at %d, want %X", commit.Data, h, next.AppHash)
	}
	return results, nil
}

// Only message types with known native dispatch qualify. Unknown messages,
// wrappers, undecodable transactions and archived responses that lost their
// BeginBlock events retain full execution.
func (r *ReplayArchive) archiveOnlyBlock(block *tmtypes.Block) bool {
	for _, raw := range block.Txs {
		tx, err := r.encoding.TxConfig.TxDecoder()(raw)
		if err != nil || len(tx.GetMsgs()) == 0 {
			return false
		}
		for _, msg := range tx.GetMsgs() {
			switch sdk.MsgTypeURL(msg) {
			case "/cosmos.bank.v1beta1.MsgSend", "/cosmos.bank.v1beta1.MsgMultiSend",
				"/cosmos.staking.v1beta1.MsgDelegate", "/cosmos.staking.v1beta1.MsgUndelegate", "/cosmos.staking.v1beta1.MsgBeginRedelegate",
				"/cosmos.distribution.v1beta1.MsgWithdrawDelegatorReward", "/cosmos.distribution.v1beta1.MsgWithdrawValidatorCommission",
				"/kava.evmutil.v1beta1.MsgConvertERC20ToCoin", "/kava.evmutil.v1beta1.MsgConvertCoinToERC20":
			default:
				return false
			}
		}
	}
	results, err := r.state.LoadABCIResponses(block.Height)
	return err != nil || results.BeginBlock == nil || len(results.BeginBlock.Events) > 0
}

func (a *App) loadReplayParent(height int64) error {
	if height != ReplayFirstHeight {
		return a.LoadHeight(height - 1)
	}
	// SDK v0.45 only finishes BaseApp initialization inside its own loaders.
	a.SetStoreLoader(func(ms sdk.CommitMultiStore) error {
		upgrades := v19StoreUpgrades()
		return ms.LoadVersionAndUpgrade(height-1, &upgrades)
	})
	return a.LoadLatestVersion()
}

// replayView opens a committed version for reading. SDK v0.45 rejects the
// whole view when one mounted store lacks that version, so the parent of the
// upgrade block leaves out the stores that the upgrade adds.
func (a *App) replayView(version int64) (sdk.CacheMultiStore, error) {
	cms := a.CommitMultiStore()
	if version >= ReplayFirstHeight {
		return cms.CacheMultiStoreWithVersion(version)
	}
	upgrades := v19StoreUpgrades()
	stores := make(map[storetypes.StoreKey]storetypes.CacheWrapper, len(a.keys))
	for name, key := range a.keys {
		if upgrades.IsAdded(name) {
			continue
		}
		view, err := cms.GetCommitKVStore(key).(*iavl.Store).GetImmutable(version)
		if err != nil {
			return nil, fmt.Errorf("%s at %d: %w", name, version, err)
		}
		stores[key] = view
	}
	return cachemulti.NewStore(dbm.NewMemDB(), stores, nil, nil, nil), nil
}
