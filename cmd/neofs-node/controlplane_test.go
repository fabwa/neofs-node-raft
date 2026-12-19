package main

import (
	"path/filepath"
	"testing"

	"github.com/nspcc-dev/neofs-node/pkg/util/state"
	"github.com/stretchr/testify/require"
)

func TestBindControlPlane(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	db, err := state.NewPersistentStorage(path, false)
	require.NoError(t, err)
	require.NoError(t, bindControlPlane(db, nil, "original"))
	require.NoError(t, db.Close())

	db, err = state.NewPersistentStorage(path, false)
	require.NoError(t, err)
	defer db.Close()
	binding, err := db.Bytes(controlPlaneIDKey)
	require.NoError(t, err)
	require.NoError(t, bindControlPlane(db, binding, "original"))
	require.Error(t, bindControlPlane(db, binding, "different"))
	stored, err := db.Bytes(controlPlaneIDKey)
	require.NoError(t, err)
	require.Equal(t, "original", string(stored))
}
