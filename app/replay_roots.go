package app

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sync"

	storetypes "github.com/cosmos/cosmos-sdk/store/types"
	dbm "github.com/tendermint/tm-db"
)

// rootRepairDB corrects IAVL root references written by IAVL v1.0.0, which records
// only the version of a reused root node and reads it back as that version's root
// (fixed in IAVL v1.2.0). When deletes promote a non-root node of an older version,
// the right node is found below the previous root by its CommitInfo store hash and
// returned as a v1.2.0 reference with its nonce.
type rootRepairDB struct {
	dbm.DB
	mu    sync.Mutex
	found map[string][]byte // store name + CommitInfo hash -> root reference
}

func newRootRepairDB(db dbm.DB) *rootRepairDB {
	return &rootRepairDB{DB: db, found: map[string][]byte{}}
}

func (d *rootRepairDB) Get(key []byte) ([]byte, error) {
	value, err := d.DB.Get(key)
	if err != nil || len(value) != 9 || value[0] != 's' {
		return value, err
	}
	store, version, ok := parseRootKey(key)
	if !ok {
		return value, nil
	}
	want, err := d.storeHash(store, version)
	if err != nil {
		return nil, err
	}
	ref := int64(binary.BigEndian.Uint64(value[1:]))
	node, err := d.DB.Get(iavlNodeKey(store, ref, 1))
	if err != nil {
		return nil, err
	}
	if hash, _, err := iavlNodeHash(node, ref); err != nil || bytes.Equal(hash, want) {
		return value, err
	}
	memo := store + "\x00" + string(want)
	d.mu.Lock()
	fixed, ok := d.found[memo]
	d.mu.Unlock()
	if ok {
		return fixed, nil
	}
	// Versions holding the same reference share one root; search below the first.
	prev := version - 1
	for prev > 1 {
		raw, err := d.DB.Get(iavlNodeKey(store, prev, 1))
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(raw, value) {
			break
		}
		prev--
	}
	if fixed, err = d.search(store, prev, want); err != nil {
		return nil, fmt.Errorf("repair %s root at %d: %w", store, version, err)
	}
	d.mu.Lock()
	d.found[memo] = fixed
	d.mu.Unlock()
	return fixed, nil
}

// search walks the tree of a version breadth first for the node with hash want.
func (d *rootRepairDB) search(store string, version int64, want []byte) ([]byte, error) {
	rootKey := iavlNodeKey(store, version, 1)
	root, err := d.Get(rootKey)
	if err != nil {
		return nil, err
	}
	switch {
	case len(root) == 9 && root[0] == 's':
		rootKey = iavlNodeKey(store, int64(binary.BigEndian.Uint64(root[1:])), 1)
	case len(root) == 13 && root[0] == 's':
		rootKey = append([]byte("s/k:"+store+"/"), root...)
	}
	queue := [][]byte{rootKey}
	for visited := 0; len(queue) > 0 && visited < 100_000; visited++ {
		key := queue[0]
		queue = queue[1:]
		node, err := d.DB.Get(key)
		if err != nil {
			return nil, err
		}
		if len(node) == 0 {
			return nil, fmt.Errorf("missing node %X", key)
		}
		nk := key[len(key)-13:]
		hash, children, err := iavlNodeHash(node, int64(binary.BigEndian.Uint64(nk[1:9])))
		if err != nil {
			return nil, err
		}
		if bytes.Equal(hash, want) {
			return append([]byte{}, nk...), nil
		}
		for _, child := range children {
			queue = append(queue, iavlNodeKey(store, child[0], uint32(child[1])))
		}
	}
	return nil, fmt.Errorf("no node with hash %X under version %d", want, version)
}

func (d *rootRepairDB) storeHash(store string, version int64) ([]byte, error) {
	bz, err := d.DB.Get([]byte(fmt.Sprintf("s/%d", version)))
	if err != nil || bz == nil {
		return nil, fmt.Errorf("commit info %d: %v", version, err)
	}
	var info storetypes.CommitInfo
	if err := info.Unmarshal(bz); err != nil {
		return nil, err
	}
	for _, s := range info.StoreInfos {
		if s.Name == store {
			return s.CommitId.Hash, nil
		}
	}
	return nil, fmt.Errorf("store %s missing from commit info %d", store, version)
}

// parseRootKey accepts "s/k:<store>/s" followed by a big-endian version and nonce 1.
func parseRootKey(key []byte) (string, int64, bool) {
	const prefix = "s/k:"
	if len(key) < len(prefix)+15 || !bytes.HasPrefix(key, []byte(prefix)) {
		return "", 0, false
	}
	node := key[len(key)-14:]
	if node[0] != '/' || node[1] != 's' || binary.BigEndian.Uint32(node[10:]) != 1 {
		return "", 0, false
	}
	return string(key[len(prefix) : len(key)-14]), int64(binary.BigEndian.Uint64(node[2:10])), true
}

func iavlNodeKey(store string, version int64, nonce uint32) []byte {
	key := binary.BigEndian.AppendUint64([]byte("s/k:"+store+"/s"), uint64(version))
	return binary.BigEndian.AppendUint32(key, nonce)
}

// iavlNodeHash decodes an IAVL v1 node. It returns the hash and, for inner nodes,
// the (version, nonce) of both children.
func iavlNodeHash(buf []byte, version int64) ([]byte, [][2]int64, error) {
	r := bytes.NewReader(buf)
	height, err := binary.ReadVarint(r)
	if err != nil {
		return nil, nil, err
	}
	size, err := binary.ReadVarint(r)
	if err != nil {
		return nil, nil, err
	}
	key, err := readIAVLBytes(r)
	if err != nil {
		return nil, nil, err
	}
	if height == 0 {
		value, err := readIAVLBytes(r)
		if err != nil {
			return nil, nil, err
		}
		valueHash := sha256.Sum256(value)
		var b []byte
		b = binary.AppendVarint(b, 0)
		b = binary.AppendVarint(b, size)
		b = binary.AppendVarint(b, version)
		b = binary.AppendUvarint(b, uint64(len(key)))
		b = append(b, key...)
		b = binary.AppendUvarint(b, sha256.Size)
		b = append(b, valueHash[:]...)
		hash := sha256.Sum256(b)
		return hash[:], nil, nil
	}
	hash, err := readIAVLBytes(r)
	if err != nil {
		return nil, nil, err
	}
	mode, err := binary.ReadVarint(r)
	if err != nil {
		return nil, nil, err
	}
	if mode != 0 {
		return nil, nil, fmt.Errorf("legacy child reference")
	}
	children := make([][2]int64, 2)
	for i := range children {
		for j := range children[i] {
			if children[i][j], err = binary.ReadVarint(r); err != nil {
				return nil, nil, err
			}
		}
	}
	return hash, children, nil
}

func readIAVLBytes(r *bytes.Reader) ([]byte, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	if n > uint64(r.Len()) {
		return nil, fmt.Errorf("truncated node")
	}
	b := make([]byte, n)
	_, err = r.Read(b)
	return b, err
}
