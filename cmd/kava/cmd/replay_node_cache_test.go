package cmd

import (
	"bytes"
	"testing"

	dbm "github.com/cometbft/cometbft-db"
	"github.com/stretchr/testify/require"
)

func TestReplayNodeCache(t *testing.T) {
	raw := dbm.NewMemDB()
	db, err := newReplayNodeCache(raw, 32)
	require.NoError(t, err)
	defer db.cache.Reset()
	for _, node := range [][]byte{append([]byte{'s'}, make([]byte, 12)...), append([]byte{'n'}, make([]byte, 32)...)} {
		key := append([]byte("s/k:auth/"), node...)
		require.True(t, isReplayNodeKey(key))
		missing, err := db.Get(key)
		require.NoError(t, err)
		require.Nil(t, missing)
		require.NoError(t, raw.Set(key, []byte("encoded")))
		value, err := db.Get(key)
		require.NoError(t, err)
		value[0] = 'X'
		cached, err := db.Get(key)
		require.NoError(t, err)
		require.Equal(t, []byte("encoded"), cached)
		require.True(t, db.cache.Has(key))
	}
	for _, key := range [][]byte{[]byte("s/latest"), []byte("s/k:auth/s"), append([]byte("s/k:auth/f"), bytes.Repeat([]byte{0}, 12)...)} {
		require.False(t, isReplayNodeKey(key))
	}
}
