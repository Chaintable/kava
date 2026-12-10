package app

import (
	"fmt"

	dbm "github.com/cometbft/cometbft-db"
	"github.com/cosmos/cosmos-sdk/store/cachekv"
	"github.com/cosmos/cosmos-sdk/store/dbadapter"
)

// overlayDB buffers every write in memory over a read-only parent, so a
// replayed block can be committed natively without touching the archive.
// The SDK cache store merges buffered writes and deletes into reads and
// iterators.
type overlayDB struct {
	cache *cachekv.Store
}

var _ dbm.DB = (*overlayDB)(nil)

func newOverlayDB(parent dbm.DB) *overlayDB {
	return &overlayDB{cache: cachekv.NewStore(dbadapter.Store{DB: checkedReplayDB{parent}})}
}

func (o *overlayDB) Get(key []byte) ([]byte, error) { return o.cache.Get(key), nil }
func (o *overlayDB) Has(key []byte) (bool, error)   { return o.cache.Has(key), nil }

func (o *overlayDB) Set(key, value []byte) error {
	o.cache.Set(key, value)
	return nil
}

func (o *overlayDB) SetSync(key, value []byte) error { return o.Set(key, value) }

func (o *overlayDB) Delete(key []byte) error {
	o.cache.Delete(key)
	return nil
}

func (o *overlayDB) DeleteSync(key []byte) error { return o.Delete(key) }

func (o *overlayDB) Iterator(start, end []byte) (dbm.Iterator, error) {
	return overlayIterator{o.cache.Iterator(start, end)}, nil
}

func (o *overlayDB) ReverseIterator(start, end []byte) (dbm.Iterator, error) {
	return overlayIterator{o.cache.ReverseIterator(start, end)}, nil
}

// overlayIterator reports no error once exhausted, as tm-db iterators do; the
// cache store's merge iterator returns an error then, which IAVL treats as
// fatal when it scans a store that is still empty.
type overlayIterator struct {
	dbm.Iterator
}

func (overlayIterator) Error() error { return nil }

// Close leaves the shared parent open.
func (o *overlayDB) Close() error             { return nil }
func (o *overlayDB) Print() error             { return nil }
func (o *overlayDB) Stats() map[string]string { return nil }
func (o *overlayDB) NewBatch() dbm.Batch      { return &overlayBatch{db: o} }

type overlayOp struct {
	key, value []byte
	delete     bool
}

type overlayBatch struct {
	db  *overlayDB
	ops []overlayOp
}

func (b *overlayBatch) Set(key, value []byte) error {
	b.ops = append(b.ops, overlayOp{key: append([]byte{}, key...), value: append([]byte{}, value...)})
	return nil
}

func (b *overlayBatch) Delete(key []byte) error {
	b.ops = append(b.ops, overlayOp{key: append([]byte{}, key...), delete: true})
	return nil
}

func (b *overlayBatch) Write() error {
	for _, op := range b.ops {
		if op.delete {
			b.db.cache.Delete(op.key)
		} else {
			b.db.cache.Set(op.key, op.value)
		}
	}
	b.ops = nil
	return nil
}

func (b *overlayBatch) WriteSync() error { return b.Write() }
func (b *overlayBatch) Close() error     { return nil }

// cachekv considers exhaustion an error and does not forward read failures.
// Check the physical iterator where the database still distinguishes the two.
type checkedReplayDB struct{ dbm.DB }
type checkedIterator struct{ dbm.Iterator }

// The v0.26 upgrade created this IAVL tree with a non-genesis initial
// version. Its first leaf was moved from (1,1) to (1,0), but historical
// inner nodes still refer to (1,1). Resolve point reads beneath the App
// overlay, leaving its own writes and deletions authoritative.
const (
	packetRootPrefix = "s/k:packetfowardmiddleware/s" + "\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00"
	packetFirstLeaf  = "\x00\x02\x01\x00\x03\x0a\x01\x30" // exact IAVL encoding authenticated by the upgrade store root
)

func (d checkedReplayDB) Get(key []byte) ([]byte, error) {
	value, err := d.DB.Get(key)
	if err != nil || value != nil || string(key) != packetRootPrefix+"\x01" {
		return value, err
	}
	value, err = d.DB.Get([]byte(packetRootPrefix + "\x00"))
	if err != nil || value == nil {
		return value, err
	}
	if string(value) != packetFirstLeaf {
		return nil, fmt.Errorf("invalid relocated v0.26 packet-forward initial leaf")
	}
	return value, nil
}

func (d checkedReplayDB) Iterator(start, end []byte) (dbm.Iterator, error) {
	it, err := d.DB.Iterator(start, end)
	return checkedIterator{it}, err
}
func (d checkedReplayDB) ReverseIterator(start, end []byte) (dbm.Iterator, error) {
	it, err := d.DB.ReverseIterator(start, end)
	return checkedIterator{it}, err
}
func (it checkedIterator) Valid() bool {
	if it.Iterator.Valid() {
		return true
	}
	if err := it.Iterator.Error(); err != nil {
		panic(err)
	}
	return false
}
