package main

import (
	"encoding/json"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/stretchr/testify/require"
)

func TestMergeStagedIdentityAndContracts(t *testing.T) {
	id := identity{Number: first, Hash: common.HexToHash("01"), ParentHash: common.HexToHash("02"), StateRoot: common.HexToHash("03")}
	header, err := json.Marshal(id)
	require.NoError(t, err)
	var validation int64 = 9007199254740993
	block := partial{Mode: blockMode, Header: header, Validation: &validation, BlockFile: fields{"storage_contracts": json.RawMessage(`["b","a"]`)}}
	diff := partial{Mode: diffMode, Number: first, Hash: id.Hash, ParentHash: id.ParentHash, StateRoot: id.StateRoot, Diff: []byte{1}, Contracts: []string{"c", "a"}}
	got, err := merge(first, block, diff)
	require.NoError(t, err)
	require.JSONEq(t, `{"storage_contracts":["a","b","c"]}`, string(got["block_file"]))
	require.Equal(t, "9007199254740993", string(got["validation_hash"]))
	for _, f := range []func(*partial){
		func(p *partial) { p.Hash = common.Hash{} }, func(p *partial) { p.StateRoot = common.Hash{} },
		func(p *partial) { p.ParentHash = common.Hash{} }, func(p *partial) { p.Number++ },
		func(p *partial) { p.Mode = blockMode }, func(p *partial) { p.Diff = nil }, func(p *partial) { p.Contracts = nil },
	} {
		bad := diff
		f(&bad)
		_, err = merge(first, block, bad)
		require.Error(t, err)
	}
}

func TestRangeCacheByteLimit(t *testing.T) {
	c, err := newRangeCache(5)
	require.NoError(t, err)
	rows := func(size int) []fields { return []fields{{"value": make(json.RawMessage, size)}} }
	c.add(1, rows(2))
	c.add(2, rows(2))
	_, ok := c.get(1)
	require.True(t, ok)
	c.add(3, rows(2))
	_, ok = c.get(2)
	require.False(t, ok)
	c.add(3, rows(3))
	require.Equal(t, 5, c.bytes)
	c.add(4, rows(6))
	_, ok = c.get(4)
	require.False(t, ok)
	require.Equal(t, 5, c.bytes)
}
