package controlplane

import (
	"math"
	"testing"
	"time"

	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	netmaptest "github.com/nspcc-dev/neofs-sdk-go/netmap/test"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
)

func TestQuotaHeadroom(t *testing.T) {
	require.Equal(t, uint64(math.MaxUint64), quota{}.headroom(5))
	require.EqualValues(t, 20, quota{Soft: 70, Hard: 100}.headroom(50))
	require.EqualValues(t, 20, quota{Soft: 70, Hard: 100}.headroom(80))
	require.EqualValues(t, 50, quota{Hard: 100}.headroom(50))
	require.Zero(t, quota{Hard: 100}.headroom(200))
}

func TestReportUsageBudget(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	a, b := netmaptest.NodeInfo(), netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(a))
	require.NoError(t, s.AddPeer(b))
	_, err := s.Tick(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	id := cidtest.ID()
	require.NoError(t, s.PublishUsage(ctx, b.PublicKey(), nil))

	// written reports whether the usage advanced the catalog revision.
	written := func(n uint64) bool {
		t.Helper()
		before, err := s.kv.Get(ctx, s.prefix)
		require.NoError(t, err)
		require.NoError(t, s.ReportUsage(ctx, a.PublicKey(), []ContainerUsage{{ID: id, Bytes: n, Objects: 1}}))
		after, err := s.kv.Get(ctx, s.prefix)
		require.NoError(t, err)
		return after.Header.Revision != before.Header.Revision
	}

	require.True(t, written(1), "first report")
	require.False(t, written(1<<40), "no quota anywhere")

	_, err = s.kv.Put(ctx, s.prefix+"quotas/containers/"+id.String(), `{"soft":0,"hard":1000}`)
	require.NoError(t, err)
	require.True(t, written(1<<40), "a new quota exposes the stale report")
	require.True(t, written(100))
	// 900 bytes left, two nodes, so 225 may stay unpublished.
	require.False(t, written(325))
	require.True(t, written(326))
	require.True(t, written(1000), "limit reached")
	require.True(t, written(1001), "no budget at the limit")

	_, err = s.kv.Delete(ctx, s.prefix+"quotas/containers/"+id.String())
	require.NoError(t, err)
	require.False(t, written(2000))
	node := s.usage.nodes
	for k, r := range node {
		r.written = r.written.Add(-usageMaxAge)
		node[k] = r
	}
	require.True(t, written(2000), "maximum age")
}

func TestReportUsageUserBudget(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	node := netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(node))
	_, err := s.Tick(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	owner := usertest.User()
	create := func(name string) cid.ID {
		c := catalogContainer(t, owner.ID)
		var d container.Domain
		d.SetName(name)
		c.WriteDomain(d)
		id, err := s.Put(ctx, c, owner.PublicKeyBytes, catalogSign(t, owner, c.Marshal()), nil, nil, nil, nil, nil)
		require.NoError(t, err)
		return id
	}
	first, second := create("first"), create("second")
	require.NoError(t, s.PublishUsage(ctx, node.PublicKey(), nil))
	_, err = s.kv.Put(ctx, s.prefix+"quotas/users/"+owner.ID.String(), `{"soft":0,"hard":1000}`)
	require.NoError(t, err)

	within := func(a, b uint64) bool {
		t.Helper()
		ok, err := s.withinBudget(ctx, nil, []ContainerUsage{{ID: first, Bytes: a}, {ID: second, Bytes: b}})
		require.NoError(t, err)
		return ok
	}
	// One node may hold back 500 bytes of the user, over all containers.
	require.True(t, within(250, 250))
	require.False(t, within(250, 251))

	ok, err := s.withinBudget(ctx, nil, []ContainerUsage{{ID: cidtest.ID(), Bytes: 1}})
	require.NoError(t, err)
	require.True(t, ok, "a removed container is charged to nobody")
}

// A change on another node must shrink the headroom of this node at once.
func TestReportUsageSeesOtherNodes(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	a, b := netmaptest.NodeInfo(), netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(a))
	require.NoError(t, s.AddPeer(b))
	_, err := s.Tick(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	id := cidtest.ID()
	_, err = s.kv.Put(ctx, s.prefix+"quotas/containers/"+id.String(), `{"soft":0,"hard":1000}`)
	require.NoError(t, err)
	require.NoError(t, s.PublishUsage(ctx, a.PublicKey(), nil))
	require.NoError(t, s.PublishUsage(ctx, b.PublicKey(), nil))

	within := func() bool {
		t.Helper()
		ok, err := s.withinBudget(ctx, nil, []ContainerUsage{{ID: id, Bytes: 100}})
		require.NoError(t, err)
		return ok
	}
	require.True(t, within())
	require.NoError(t, s.PublishUsage(ctx, b.PublicKey(), []ContainerUsage{{ID: id, Bytes: 700}}))
	require.False(t, within())
	require.NoError(t, s.PublishUsage(ctx, b.PublicKey(), nil))
	require.True(t, within())
}
