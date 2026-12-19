package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	meta "github.com/nspcc-dev/neofs-node/pkg/local_object_storage/metabase"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard/mode"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/stretchr/testify/require"
)

type cnrSource struct{}

func (c cnrSource) Get(cid.ID) (container.Container, error) {
	return container.Container{}, apistatus.ContainerNotFound{} // value not used, only err
}

func TestStorageEngine_ContainerCleanUp(t *testing.T) {
	path := t.TempDir()

	synctest.Test(t, func(t *testing.T) {
		e := New(
			WithContainersSource(cnrSource{}),
		)
		t.Cleanup(func() {
			_ = e.Close()
		})

		for i := range 5 {
			_, err := e.AddShard(
				shard.WithBlobstor(newStorage(filepath.Join(path, strconv.Itoa(i)))),
				shard.WithMetaBaseOptions(
					meta.WithPath(filepath.Join(path, fmt.Sprintf("%d.metabase", i))),
					meta.WithPermissions(0700),
					meta.WithEpochState(epochState{}),
				),
			)
			require.NoError(t, err)
		}
		o1 := generateObjectWithCID(cidtest.ID())
		o2 := generateObjectWithCID(cidtest.ID())
		o2.SetPayload(make([]byte, errSmallSize+1))

		err := e.Put(context.Background(), o1, nil)
		require.NoError(t, err)

		err = e.Put(context.Background(), o2, nil)
		require.NoError(t, err)

		require.NoError(t, e.Init())

		time.Sleep(time.Second)
		_, err1 := e.Get(context.Background(), o1.Address())
		_, err2 := e.Get(context.Background(), o2.Address())

		require.ErrorIs(t, err1, new(apistatus.ObjectNotFound))
		require.ErrorIs(t, err2, new(apistatus.ObjectNotFound))
	})
}

func TestStorageEngine_ContainerUsage(t *testing.T) {
	e := testNewEngineWithShardNum(t, 2)
	ctx := t.Context()
	shards := e.unsortedShards()
	shared, other := cidtest.ID(), cidtest.ID()
	put := func(i int, id cid.ID) {
		t.Helper()
		o := generateObjectWithCID(id)
		o.SetPayloadSize(uint64(len(o.Payload())))
		require.NoError(t, shards[i].Put(o, nil))
	}
	put(0, shared)
	put(1, shared)
	put(0, other)
	usage, err := e.ContainerUsage(ctx)
	require.NoError(t, err)
	require.Equal(t, map[cid.ID]meta.ContainerInfo{
		shared: {StorageSize: 10, ObjectsNumber: 2},
		other:  {StorageSize: 5, ObjectsNumber: 1},
	}, usage)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	usage, err = e.ContainerUsage(canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, usage)

	// A missing shard must not produce a valid-looking partial total.
	require.NoError(t, shards[1].SetMode(mode.DegradedReadOnly))
	usage, err = e.ContainerUsage(ctx)
	require.ErrorIs(t, err, shard.ErrDegradedMode)
	require.Nil(t, usage)
	// Existing callers retain the best-effort behavior.
	size, count, err := e.ContainerInfo(ctx, shared)
	require.NoError(t, err)
	require.EqualValues(t, 5, size)
	require.EqualValues(t, 1, count)
}

func TestStorageEngine_ContainerUsageBlocked(t *testing.T) {
	e := testNewEngineWithShardNum(t, 1)
	blocked := errors.New("blocked")
	require.NoError(t, e.BlockExecution(blocked))
	usage, err := e.ContainerUsage(t.Context())
	require.ErrorIs(t, err, blocked)
	require.Nil(t, usage)
}
