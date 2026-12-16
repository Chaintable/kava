package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"

	dbm "github.com/cometbft/cometbft-db"
	storetypes "github.com/cosmos/cosmos-sdk/store/types"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	"github.com/cosmos/iavl"
	"github.com/ethereum/go-ethereum/common"
)

// Snapshots belong to one stopped archive. Only private clones can be advanced
// by a lane; an account due before the target time remains a candidate until
// replayStateDiff checks its authenticated before/after balance.
type vestingSnapshots struct {
	sync.Mutex
	byHeight map[int64]vestingSchedule
}

// SetVestingScanSource supplies a separate stopped-archive reader for the
// initial traversal of every auth leaf. Configure it before serving requests.
func (r *ReplayArchive) SetVestingScanSource(open func() (dbm.DB, error)) { r.openScanDB = open }

func (r *ReplayArchive) scanVesting(ctx context.Context, a *App, id storetypes.CommitID, now int64) (schedule vestingSchedule, err error) {
	db := r.db
	if r.openScanDB != nil {
		db, err = r.openScanDB()
		if err != nil {
			return nil, err
		}
		defer func() { err = errors.Join(err, db.Close()) }()
	}
	return a.seedVesting(ctx, db, id, now)
}

func (r *ReplayArchive) vestingAt(ctx context.Context, a *App, target storetypes.CommitID, now int64) (vestingSchedule, error) {
	s := &r.seeds
	s.Lock()
	defer s.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.byHeight == nil {
		s.byHeight = make(map[int64]vestingSchedule)
	}
	h := target.Version
	if seed, ok := s.byHeight[h]; ok {
		return maps.Clone(seed), nil
	}
	var base int64
	for v := range s.byHeight {
		if v < h && v > base && h-v <= 2048 {
			base = v
		}
	}
	if base == 0 {
		base = h - (h-(ReplayFirstHeight-1))%1024
	}
	if base < h {
		schedule, err := r.advanceVesting(ctx, a, base, target)
		if err == nil {
			return schedule, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// A cropped archive can retain the requested parent but not all
		// intermediate auth versions. Rebuild from that exact parent.
	}
	schedule, err := r.scanVesting(ctx, a, target, now)
	if err == nil {
		s.remember(h, maps.Clone(schedule))
	}
	return schedule, err
}

func (r *ReplayArchive) advanceVesting(ctx context.Context, a *App, base int64, target storetypes.CommitID) (vestingSchedule, error) {
	s := &r.seeds
	h := target.Version
	if s.byHeight[base] == nil {
		parent, next := r.blocks.LoadBlockMeta(base), r.blocks.LoadBlockMeta(base+1)
		if parent == nil || next == nil {
			return nil, fmt.Errorf("missing vesting anchor headers at %d", base)
		}
		ids, err := archiveCommitInfo(r.db, base, next.Header.AppHash)
		if err != nil {
			return nil, err
		}
		id := ids[authtypes.StoreKey]
		if id.Version != base {
			return nil, fmt.Errorf("missing auth root at %d", base)
		}
		snapshot, err := r.scanVesting(ctx, a, id, parent.Header.Time.Unix())
		if err != nil {
			return nil, err
		}
		s.remember(base, snapshot)
	}
	schedule := maps.Clone(s.byHeight[base])
	for v := base + 1; v <= h; v++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		parent, next := r.blocks.LoadBlockMeta(v), r.blocks.LoadBlockMeta(v+1)
		if parent == nil || next == nil {
			return nil, fmt.Errorf("missing vesting headers at %d", v)
		}
		old, err := archiveCommitInfo(r.db, v-1, parent.Header.AppHash)
		if err != nil {
			return nil, err
		}
		current, err := archiveCommitInfo(r.db, v, next.Header.AppHash)
		if err != nil {
			return nil, err
		}
		auth := current[authtypes.StoreKey]
		if v == h && !bytes.Equal(auth.Hash, target.Hash) {
			return nil, fmt.Errorf("vesting target root mismatch at %d", v)
		}
		// Use committed auth writes here. Other stores and elapsed time can
		// change spendable balance, but cannot create a vesting account.
		at := parent.Header.Time.Unix()
		err = walkStoreChanges(r.db, authtypes.StoreKey, v, old[authtypes.StoreKey], auth, func(p *iavl.KVPair) error {
			key, ok := bytes.CutPrefix(p.Key, authtypes.AddressStoreKeyPrefix)
			if !ok || len(key) != common.AddressLength {
				return nil
			}
			address := common.BytesToAddress(key)
			if p.Delete {
				delete(schedule, address)
				return nil
			}
			var acc authtypes.AccountI
			if err := a.appCodec.UnmarshalInterface(p.Value, &acc); err != nil {
				return err
			}
			if !bytes.Equal(key, acc.GetAddress()) {
				return fmt.Errorf("auth address mismatch for %X", key)
			}
			schedule.update(address, acc, at)
			return nil
		})
		if err != nil {
			return nil, err
		}
		if v == h || (v-ReplayFirstHeight+1)%16 == 0 {
			s.remember(v, maps.Clone(schedule))
		}
	}
	return schedule, nil
}

// vestingSeedInterval is how often a lane that advances block by block leaves
// a copy of its schedule, so a later rebuild walks at most this many blocks
// instead of rescanning x/auth.
var vestingSeedInterval int64 = 128

// offer records the schedule a completed replay holds after block h. It skips
// the copy while another request is building a snapshot.
func (s *vestingSnapshots) offer(h int64, v vestingSchedule) {
	if v == nil || h%vestingSeedInterval != 0 || !s.TryLock() {
		return
	}
	defer s.Unlock()
	if _, ok := s.byHeight[h]; !ok {
		s.remember(h, maps.Clone(v))
	}
}

func (s *vestingSnapshots) remember(h int64, v vestingSchedule) {
	if s.byHeight == nil {
		s.byHeight = make(map[int64]vestingSchedule)
	}
	if len(s.byHeight) >= 128 {
		var oldest int64 = 1<<63 - 1
		for k := range s.byHeight {
			oldest = min(oldest, k)
		}
		delete(s.byHeight, oldest)
	}
	s.byHeight[h] = v
}
