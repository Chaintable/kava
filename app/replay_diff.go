package app

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	clog "cosmossdk.io/log"
	storetypes "github.com/cosmos/cosmos-sdk/store/types"
	"github.com/cosmos/cosmos-sdk/store/wrapper"
	sdk "github.com/cosmos/cosmos-sdk/types"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	vesting "github.com/cosmos/cosmos-sdk/x/auth/vesting/exported"
	vesttypes "github.com/cosmos/cosmos-sdk/x/auth/vesting/types"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
	"github.com/cosmos/iavl"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/holiman/uint256"
	dbm "github.com/tendermint/tm-db"
	dtypes "github.com/tharsis/ethermint/debank/types"
	evmtypes "github.com/tharsis/ethermint/x/evm/types"

	utilkeeper "github.com/kava-labs/kava/x/evmutil/keeper"
	utiltypes "github.com/kava-labs/kava/x/evmutil/types"
)

// Each address is scheduled at the first block second that can change its
// spendable balance. Delegations and incentive extensions also modify x/auth.
type vestingSchedule map[common.Address]int64

func (v vestingSchedule) update(addr common.Address, account authtypes.AccountI, now int64) {
	delete(v, addr)
	va, ok := account.(vesting.VestingAccount)
	if !ok {
		return
	}
	switch acc := va.(type) {
	case *vesttypes.PermanentLockedAccount:
		return
	case *vesttypes.PeriodicVestingAccount:
		if now >= acc.EndTime {
			return
		}
		at := acc.StartTime
		for _, period := range acc.VestingPeriods {
			at += period.Length
			if at > now {
				v[addr] = min(at, acc.EndTime)
				return
			}
		}
		v[addr] = acc.EndTime
	case *vesttypes.DelayedVestingAccount:
		if now < acc.EndTime {
			v[addr] = acc.EndTime
		}
	case *vesttypes.ContinuousVestingAccount:
		if now < acc.EndTime {
			v[addr] = max(now, acc.StartTime) + 1
		}
	default:
		// An account with custom LockedCoins still gets checked at each new second.
		v[addr] = now + 1
	}
}

// Scan the authenticated parent directly. Scanning through the SDK write
// overlay would cache every physical IAVL node read for the whole account set.
func (a *App) seedVesting(ctx context.Context, db dbm.DB, id storetypes.CommitID, now int64) (vestingSchedule, error) {
	tree := openReplayTree(db, authtypes.StoreKey)
	parent, err := tree.GetImmutable(id.Version)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(parent.Hash(), id.Hash) {
		return nil, fmt.Errorf("vesting parent root mismatch at %d", id.Version)
	}
	prefix := authtypes.AddressStoreKeyPrefix
	end := storetypes.PrefixEndBytes(prefix)
	// This IAVL version can stop iterating on a missing child without setting
	// Iterator.Error. The ranks in the same root give an independent leaf count.
	first, _, err := parent.GetWithIndex(prefix)
	if err != nil {
		return nil, err
	}
	last, _, err := parent.GetWithIndex(end)
	if err != nil {
		return nil, err
	}
	it, err := parent.Iterator(prefix, end, true)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	schedule := vestingSchedule{}
	var scanned int64
	for ; it.Valid(); it.Next() {
		scanned++
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := it.Key()[len(prefix):]
		if len(key) != common.AddressLength {
			continue
		}
		var account authtypes.AccountI
		if err := a.appCodec.UnmarshalInterface(it.Value(), &account); err != nil {
			return nil, err
		}
		if !bytes.Equal(key, account.GetAddress()) {
			return nil, fmt.Errorf("auth address mismatch for %X", key)
		}
		schedule.update(common.BytesToAddress(key), account, now)
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	if scanned != last-first {
		return nil, fmt.Errorf("incomplete vesting scan at %d: read %d of %d auth records", id.Version, scanned, last-first)
	}
	return schedule, nil
}

type replayChanges struct {
	addresses map[common.Address]struct{}
	slots     map[common.Address][]common.Hash
	codes     map[common.Hash][]byte
}

func (c *replayChanges) collect(store string, p *iavl.KVPair) error {
	key := p.Key
	switch {
	case store == authtypes.StoreKey && bytes.HasPrefix(key, authtypes.AddressStoreKeyPrefix):
		key = key[len(authtypes.AddressStoreKeyPrefix):]
	case store == banktypes.StoreKey && bytes.HasPrefix(key, banktypes.BalancesPrefix):
		// SDK v0.45 balance keys are a length-prefixed address followed by the denom.
		rest := key[len(banktypes.BalancesPrefix):]
		addr, err := banktypes.AddressFromBalancesStore(rest)
		if err != nil || len(rest) <= 1+len(addr) {
			return fmt.Errorf("malformed bank balance key %X", key)
		}
		// SpendableCoins subtracts locked coins across all denoms.
		key = addr
	case store == utiltypes.StoreKey && bytes.HasPrefix(key, utiltypes.AccountStoreKeyPrefix):
		key = key[len(utiltypes.AccountStoreKeyPrefix):]
		if len(key) == 0 || int(key[0]) != len(key)-1 {
			return fmt.Errorf("malformed evmutil account key %X", p.Key)
		}
		key = key[1:]
	case store == evmtypes.StoreKey && bytes.HasPrefix(key, evmtypes.KeyPrefixStorage):
		key = key[len(evmtypes.KeyPrefixStorage):]
		if len(key) != common.AddressLength+common.HashLength {
			return fmt.Errorf("malformed EVM storage key %X", p.Key)
		}
		addr := common.BytesToAddress(key[:common.AddressLength])
		c.slots[addr] = append(c.slots[addr], common.BytesToHash(key[common.AddressLength:]))
		return nil
	case store == evmtypes.StoreKey && bytes.HasPrefix(key, evmtypes.KeyPrefixCode):
		key = key[len(evmtypes.KeyPrefixCode):]
		if len(key) != common.HashLength {
			return fmt.Errorf("malformed EVM code key %X", p.Key)
		}
		if !p.Delete && len(p.Value) > 0 {
			return c.addCode(common.BytesToHash(key), p.Value)
		}
		return nil
	default:
		return nil
	}
	if len(key) == common.AddressLength {
		c.addresses[common.BytesToAddress(key)] = struct{}{}
	}
	return nil
}

func (c *replayChanges) addCode(hash common.Hash, code []byte) error {
	if len(code) == 0 || crypto.Keccak256Hash(code) != hash {
		return fmt.Errorf("bytecode missing or invalid for %s", hash)
	}
	c.codes[hash] = code
	return nil
}

func archiveCommitInfo(db dbm.DB, height int64, appHash []byte) (*storetypes.CommitInfo, error) {
	// SDK v0.45 keeps its CommitInfo reader private; use its key and encoding.
	raw, err := db.Get([]byte(fmt.Sprintf("s/%d", height)))
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, fmt.Errorf("no commit info found at %d", height)
	}
	info := &storetypes.CommitInfo{}
	if err := info.Unmarshal(raw); err != nil {
		return nil, fmt.Errorf("commit info at %d: %w", height, err)
	}
	if info.Version != height || !matchesReplayCommit(info, appHash) {
		return nil, fmt.Errorf("archive CommitInfo disagrees with header at %d", height)
	}
	return info, nil
}

// SDK v0.45 committed mem_capability with a zero CommitID. A height rewritten
// by a later SDK can omit it. Authenticate the persistent roots against the
// header using the original store set.
func matchesReplayCommit(info *storetypes.CommitInfo, want []byte) bool {
	const legacyCapabilityStore = "mem_capability"
	// CommitInfo.Hash reduces entries to a map. Ambiguous entries cannot
	// authenticate the particular store ID selected for the physical tree.
	names := make(map[string]struct{}, len(info.StoreInfos))
	for _, store := range info.StoreInfos {
		if _, duplicate := names[store.Name]; duplicate {
			return false
		}
		names[store.Name] = struct{}{}
	}
	if bytes.Equal(info.Hash(), want) {
		return true
	}
	_, hasMemory := names[legacyCapabilityStore]
	if info.Version < ReplayFirstHeight-1 || info.Version > replayLastHeight || hasMemory {
		return false
	}
	original := *info
	original.StoreInfos = append(slices.Clone(info.StoreInfos), storetypes.StoreInfo{Name: legacyCapabilityStore})
	return bytes.Equal(original.Hash(), want)
}

func replayStoreID(info *storetypes.CommitInfo, name string) storetypes.CommitID {
	for _, store := range info.StoreInfos {
		if store.Name == name {
			return store.CommitId
		}
	}
	return storetypes.CommitID{}
}

func openReplayTree(db dbm.DB, name string) *iavl.MutableTree {
	prefix := dbm.NewPrefixDB(db, []byte("s/k:"+name+"/"))
	return iavl.NewMutableTree(wrapper.NewCosmosDB(prefix), 128, true, clog.NewNopLogger())
}

func readStoreChanges(db dbm.DB, name string, height int64, parent, current storetypes.CommitID, c *replayChanges) error {
	return walkStoreChanges(db, name, height, parent, current, func(pair *iavl.KVPair) error { return c.collect(name, pair) })
}

func walkStoreChanges(db dbm.DB, name string, height int64, parent, current storetypes.CommitID, visit func(*iavl.KVPair) error) error {
	tree := openReplayTree(db, name)
	for i, id := range []storetypes.CommitID{parent, current} {
		version := height - 1 + int64(i)
		if version < ReplayFirstHeight {
			continue // the first block has no committed parent
		}
		if id.Version != version {
			return fmt.Errorf("missing %s commit at %d", name, version)
		}
		root, err := tree.GetImmutable(version)
		if err != nil {
			return fmt.Errorf("%s root %d: %w", name, version, err)
		}
		if !bytes.Equal(root.Hash(), id.Hash) {
			return fmt.Errorf("%s root hash mismatch at %d", name, version)
		}
	}
	// Identical authenticated roots contain identical KV pairs. Time-based
	// vesting updates are handled independently of this tree traversal.
	if bytes.Equal(parent.Hash, current.Hash) {
		return nil
	}
	// This IAVL version takes an inclusive end and silently clamps missing
	// versions. Require both adjacent roots above and exactly the H callback.
	seen := false
	err := tree.TraverseStateChanges(height, height, func(v int64, changes *iavl.ChangeSet) error {
		if seen || v != height {
			return fmt.Errorf("unexpected %s changes at %d", name, v)
		}
		seen = true
		for _, pair := range changes.Pairs {
			if err := visit(pair); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil && !seen {
		return fmt.Errorf("missing %s change set at %d", name, height)
	}
	return err
}

func (a *App) validateReplayDenom(ctx sdk.Context) error {
	// Ethermint reads the EVM denomination from this version of the store.
	if denom := a.evmKeeper.GetParams(ctx).EvmDenom; denom != utilkeeper.EvmDenom {
		return fmt.Errorf("EVM balance denomination at %d is %q, want %q", ctx.BlockHeight(), denom, utilkeeper.EvmDenom)
	}
	return nil
}

func (a *App) replayAccount(ctx sdk.Context, addr common.Address) (dtypes.NewAccount, bool, error) {
	// SDK SpendableCoins zeros all denominations if any lock is underfunded.
	// Point reads of the contributing denoms propagate a missing IAVL child.
	address := sdk.AccAddress(addr.Bytes())
	balances := sdk.NewCoins(a.bankKeeper.GetBalance(ctx, address, utilkeeper.CosmosDenom))
	locked := a.bankKeeper.LockedCoins(ctx, address)
	for _, coin := range locked {
		if coin.Denom != utilkeeper.CosmosDenom {
			balances = balances.Add(a.bankKeeper.GetBalance(ctx, address, coin.Denom))
		}
	}
	spendable, negative := balances.SafeSub(locked)
	if negative {
		spendable = nil
	}
	whole := spendable.AmountOf(utilkeeper.CosmosDenom).Mul(utilkeeper.ConversionMultiplier)
	balance := whole.Add(a.evmutilKeeper.GetBalance(ctx, address)).BigInt()
	amount, overflow := uint256.FromBig(balance)
	if balance.Sign() < 0 || overflow {
		return dtypes.NewAccount{}, false, fmt.Errorf("invalid akava balance for %s", addr)
	}
	record := dtypes.NewAccount{Address: crypto.Keccak256Hash(addr[:]), Balance: amount, CodeHash: common.BytesToHash(evmtypes.EmptyCodeHash)}
	acc := a.evmKeeper.GetAccountWithoutBalance(ctx, addr)
	if acc != nil {
		record.Nonce, record.CodeHash = acc.Nonce, common.BytesToHash(acc.CodeHash)
	}
	return record, acc != nil || !amount.IsZero(), nil
}

func (a *App) replayStateDiff(ctx context.Context, db dbm.DB, before, after sdk.Context, old *storetypes.CommitInfo, nextHash []byte, schedule vestingSchedule, file *dtypes.BlockFile) (*dtypes.BlockStorageDiff, error) {
	h := after.BlockHeight()
	current, err := archiveCommitInfo(db, h, nextHash)
	if err != nil {
		return nil, err
	}
	c := replayChanges{
		addresses: make(map[common.Address]struct{}),
		slots:     make(map[common.Address][]common.Hash),
		codes:     make(map[common.Hash][]byte),
	}
	for _, name := range []string{authtypes.StoreKey, banktypes.StoreKey, evmtypes.StoreKey, utiltypes.StoreKey} {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := readStoreChanges(db, name, h, replayStoreID(old, name), replayStoreID(current, name), &c); err != nil {
			return nil, err
		}
	}
	for addr, due := range schedule {
		if due <= after.BlockTime().Unix() {
			c.addresses[addr] = struct{}{}
		}
	}
	diff := &dtypes.BlockStorageDiff{Hash: common.BytesToHash(after.BlockHeader().AppHash), ParentHash: common.BytesToHash(before.BlockHeader().AppHash)}
	contracts := map[string]struct{}{}
	for _, addr := range file.StorageContracts {
		contracts[addr] = struct{}{}
	}
	if len(c.addresses) > 0 {
		for _, version := range []sdk.Context{before, after} {
			if version.BlockHeight() < ReplayFirstHeight {
				continue // no parameters before InitChain
			}
			if err := a.validateReplayDenom(version); err != nil {
				return nil, err
			}
		}
	}
	for addr := range c.addresses {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		prev, existed, err := a.replayAccount(before, addr)
		if err != nil {
			return nil, err
		}
		now, exists, err := a.replayAccount(after, addr)
		if err != nil {
			return nil, err
		}
		schedule.update(addr, a.accountKeeper.GetAccount(after, addr.Bytes()), after.BlockTime().Unix())
		if exists == existed && prev.Nonce == now.Nonce && prev.CodeHash == now.CodeHash && prev.Balance.Eq(now.Balance) {
			continue
		}
		contracts[strings.ToLower(addr.Hex())] = struct{}{}
		if !exists {
			diff.DeletedAccounts = append(diff.DeletedAccounts, prev.Address)
			continue
		}
		diff.NewAccounts = append(diff.NewAccounts, now)
		if now.CodeHash != prev.CodeHash && now.CodeHash != common.BytesToHash(evmtypes.EmptyCodeHash) {
			// Before v0.18 a selfdestruct also removed the bytecode shared by
			// other contracts, so a live account can have a hash without code.
			if code := a.evmKeeper.GetCode(after, now.CodeHash); len(code) > 0 {
				if err := c.addCode(now.CodeHash, code); err != nil {
					return nil, err
				}
			}
		}
	}
	for addr, slots := range c.slots {
		storage := dtypes.AccountStorageDiff{Address: crypto.Keccak256Hash(addr[:])}
		for _, slot := range slots {
			value := a.evmKeeper.GetState(after, addr, slot)
			if value == a.evmKeeper.GetState(before, addr, slot) {
				continue
			}
			storage.Values = append(storage.Values, dtypes.IndexValuePair{Index: crypto.Keccak256Hash(slot[:]), Value: new(uint256.Int).SetBytes(value[:])})
		}
		if len(storage.Values) > 0 {
			contracts[strings.ToLower(addr.Hex())] = struct{}{}
			sort.Slice(storage.Values, func(i, j int) bool { return bytes.Compare(storage.Values[i].Index[:], storage.Values[j].Index[:]) < 0 })
			diff.StorageDiff = append(diff.StorageDiff, storage)
		}
	}
	for hash, code := range c.codes {
		diff.NewCodes = append(diff.NewCodes, dtypes.NewCode{CodeHash: hash, Code: code})
	}
	sort.Slice(diff.NewAccounts, func(i, j int) bool {
		return bytes.Compare(diff.NewAccounts[i].Address[:], diff.NewAccounts[j].Address[:]) < 0
	})
	sort.Slice(diff.DeletedAccounts, func(i, j int) bool { return bytes.Compare(diff.DeletedAccounts[i][:], diff.DeletedAccounts[j][:]) < 0 })
	sort.Slice(diff.NewCodes, func(i, j int) bool {
		return bytes.Compare(diff.NewCodes[i].CodeHash[:], diff.NewCodes[j].CodeHash[:]) < 0
	})
	sort.Slice(diff.StorageDiff, func(i, j int) bool {
		return bytes.Compare(diff.StorageDiff[i].Address[:], diff.StorageDiff[j].Address[:]) < 0
	})
	file.StorageContracts = make([]string, 0, len(contracts))
	for addr := range contracts {
		file.StorageContracts = append(file.StorageContracts, addr)
	}
	sort.Strings(file.StorageContracts)
	return diff, nil
}
