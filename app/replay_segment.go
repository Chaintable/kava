package app

import (
	"context"
	"fmt"
	"time"

	tmtypes "github.com/cometbft/cometbft/types"
	"github.com/ethereum/go-ethereum/common"
	rpctypes "github.com/evmos/ethermint/rpc/types"
)

// ReplaySegment is the background-tracer range descriptor.
type ReplaySegment struct {
	Mode  ReplayMode `json:"mode,omitempty"`
	ID    string     `json:"id"`
	Start int64      `json:"start"`
	End   int64      `json:"end"`
}

type replayLane struct {
	mode       ReplayMode
	end        int64
	app        *App
	messages   *replayMsgServer
	schedule   vestingSchedule
	parent     common.Hash
	count      int
	header     *tmtypes.Header
	validators *tmtypes.ValidatorSet
	// reused reports that the last request ran on this lane's existing App,
	// which therefore no longer holds the state recorded in the lane.
	reused bool
}

type replaySession struct {
	segment ReplaySegment
	lane    replayLane
	busy    bool
	used    time.Time
	next    int64
}

func (r *ReplayArchive) ReplaySegment(ctx context.Context, id rpctypes.BlockNumberOrHash, segment ReplaySegment) (*rpctypes.DebankOutPutJs, error) {
	if !segment.Mode.valid() || segment.ID == "" || len(segment.ID) > 128 || segment.Start < ReplayFirstHeight || segment.End < segment.Start || segment.End > r.LastHeight() || id.BlockNumber == nil || id.BlockHash != nil {
		return nil, fmt.Errorf("invalid replay segment or height")
	}
	h := int64(*id.BlockNumber)
	if h < segment.Start || h > segment.End {
		return nil, fmt.Errorf("height %d outside replay segment", h)
	}
	select {
	case r.workers <- struct{}{}:
		defer func() { <-r.workers }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	session, err := r.acquireSegment(segment, h)
	if err != nil {
		return nil, err
	}
	session.lane.mode, session.lane.end = segment.Mode, segment.End
	out, err := r.replay(ctx, id, &session.lane, true)
	r.sessionsMu.Lock()
	session.busy = false
	session.used = time.Now()
	if err == nil {
		session.next = h + 1
	}
	if h == segment.End && err == nil {
		delete(r.sessions, segment.ID)
	}
	r.sessionsMu.Unlock()
	return out, err
}

func (r *ReplayArchive) acquireSegment(segment ReplaySegment, h int64) (*replaySession, error) {
	r.sessionsMu.Lock()
	defer r.sessionsMu.Unlock()
	s := r.sessions[segment.ID]
	if s != nil {
		if s.busy || s.segment != segment || (h != s.next && h != s.next-1) {
			return nil, fmt.Errorf("unexpected request at %d for segment %s", h, segment.ID)
		}
	} else {
		// Evict abandoned idle sessions. A retried or evicted height can
		// always rebuild from the authenticated archive.
		if len(r.sessions) >= cap(r.workers) {
			var oldest *replaySession
			for _, other := range r.sessions {
				if !other.busy && (oldest == nil || other.used.Before(oldest.used)) {
					oldest = other
				}
			}
			if oldest == nil {
				return nil, fmt.Errorf("all replay sessions are busy")
			}
			delete(r.sessions, oldest.segment.ID)
		}
		s = &replaySession{segment: segment, next: h}
		r.sessions[segment.ID] = s
	}
	s.busy = true
	return s, nil
}
