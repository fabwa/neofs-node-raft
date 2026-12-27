package shard

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor/fstree"
	meta "github.com/nspcc-dev/neofs-node/pkg/local_object_storage/metabase"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/writecache"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	objecttest "github.com/nspcc-dev/neofs-sdk-go/object/test"
	"github.com/stretchr/testify/require"
)

// failingMetabase reports each put as failed, after or instead of storing it.
type failingMetabase struct {
	*meta.DB
	err    error
	stores bool
}

func (x failingMetabase) PutCounted(hdr *object.Object) (meta.CountersDiff, error) {
	if !x.stores {
		return meta.CountersDiff{}, x.err
	}
	diff, err := x.DB.PutCounted(hdr)
	return diff, errors.Join(err, x.err)
}

func TestShard_Put_MetabaseSyncFailure(t *testing.T) {
	for _, tc := range []struct {
		name       string
		stores     bool
		writeCache bool
	}{
		{name: "changes visible", stores: true},
		{name: "changes visible, write-cache", stores: true, writeCache: true},
		{name: "changes lost"},
		{name: "changes lost, write-cache", writeCache: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			sh := New(
				WithBlobstor(fstree.New(fstree.WithPath(filepath.Join(dir, "blob")))),
				WithMetaBaseOptions(meta.WithPath(filepath.Join(dir, "meta")), meta.WithEpochState(epochState{})),
				WithWriteCache(tc.writeCache),
				WithWriteCacheOptions(writecache.WithPath(filepath.Join(dir, "wc"))),
			)
			require.NoError(t, sh.Open())
			require.NoError(t, sh.Init())
			t.Cleanup(func() { require.NoError(t, sh.Close()) })

			obj := objecttest.Object()
			obj.SetType(object.TypeRegular)
			obj.SetAttributes()
			obj.ResetRelations()
			obj.SetPayloadSize(uint64(len(obj.Payload())))
			addr := obj.Address()

			syncErr := errors.New("fdatasync: input/output error")
			sh.metaBaseIface = failingMetabase{DB: sh.metaBase, err: syncErr, stores: tc.stores}
			require.ErrorIs(t, sh.Put(&obj, nil), syncErr)
			sh.metaBaseIface = sh.metaBase

			// The metabase and the storage of objects must agree: what exists
			// can be read.
			exists, err := sh.Exists(addr, false)
			require.NoError(t, err)
			require.Equal(t, tc.stores, exists)

			got, err := sh.Get(addr, false)
			if tc.stores {
				require.NoError(t, err)
				require.Equal(t, obj.Payload(), got.Payload())
			} else {
				require.ErrorIs(t, err, apistatus.ErrObjectNotFound)
			}

			require.NoError(t, sh.Put(&obj, nil))
			got, err = sh.Get(addr, false)
			require.NoError(t, err)
			require.Equal(t, obj.Payload(), got.Payload())
		})
	}
}
