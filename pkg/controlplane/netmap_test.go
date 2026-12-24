package controlplane

import (
	"bytes"
	"encoding/hex"
	"math/big"
	"slices"
	"testing"
	"time"

	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	netmaptest "github.com/nspcc-dev/neofs-sdk-go/netmap/test"
	protonetmap "github.com/nspcc-dev/neofs-sdk-go/proto/netmap"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
)

var _ netmapcore.Source = (*Store)(nil)

func TestNetmapValidation(t *testing.T) {
	s := new(Store)
	require.Error(t, s.initNetwork(t.Context()))
	s.settings.Duration = -time.Second
	require.Error(t, s.initNetwork(t.Context()))
	require.Error(t, s.AddPeer(netmap.NodeInfo{}))
	for _, v := range []int64{-1, 4, 1<<32 + 1} {
		require.Error(t, s.UpdatePeerState(nil, big.NewInt(v)))
	}
}

func TestEtcdNetmap(t *testing.T) {
	s := newTestStore(t)
	s.settings.Magic = 123
	s.settings.MaxObjectSize = 4096
	s.settings.TombstoneLifetime = 2
	open := func() *Store {
		return &Store{ctx: s.ctx, kv: s.kv, prefix: s.prefix, settings: s.settings}
	}
	concurrent := func(f func(*Store, int) error) {
		t.Helper()
		var g errgroup.Group
		for i := range 8 {
			g.Go(func() error {
				store := open()
				if err := store.initNetwork(t.Context()); err != nil {
					return err
				}
				return f(store, i)
			})
		}
		require.NoError(t, g.Wait())
	}

	duration := s.settings.Duration
	_, err := s.Epoch()
	require.Error(t, err)
	concurrent(func(store *Store, _ int) error { _, err := store.Epoch(); return err })
	require.NoError(t, s.initNetwork(t.Context()))
	for _, alter := range []func(*Store){
		func(s *Store) { s.settings.Duration *= 2 },
		func(s *Store) { s.settings.Magic++ },
		func(s *Store) { s.settings.CleanupThreshold++ },
		func(s *Store) { s.settings.MaxObjectSize++ },
		func(s *Store) { s.settings.TombstoneLifetime++ },
	} {
		wrong := open()
		alter(wrong)
		require.Error(t, wrong.initNetwork(t.Context()))
	}
	now := time.Now()
	_, err = s.Tick(t.Context(), now)
	require.NoError(t, err)
	for epoch := range uint64(2) {
		m, err := s.GetNetMapByEpoch(epoch)
		require.NoError(t, err)
		require.Equal(t, epoch, m.Epoch())
		require.Zero(t, m.Version())
		require.Empty(t, m.Nodes())
	}
	_, err = s.GetNetMapByEpoch(2)
	require.Error(t, err)

	nodes := make([]netmap.NodeInfo, 8)
	for i := range nodes {
		nodes[i] = netmaptest.NodeInfo()
		nodes[i].SetAttributes([][2]string{{"z", "z"}, {"a", "a"}})
	}
	concurrent(func(store *Store, i int) error { return store.AddPeer(nodes[i]) })
	candidates := make([]netmap.NodeInfo, len(nodes))
	for i := range nodes {
		candidates[i], err = s.GetPeer(nodes[i].PublicKey())
		require.NoError(t, err)
	}
	slices.SortFunc(candidates, func(a, b netmap.NodeInfo) int {
		return bytes.Compare(a.PublicKey(), b.PublicKey())
	})
	require.Equal(t, "a", candidates[0].GetAttributes()[0][0])
	require.Equal(t, "z", nodes[0].GetAttributes()[0][0])
	before, err := s.NetMap()
	require.NoError(t, err)
	require.Empty(t, before.Nodes())

	now = now.Add(duration)
	concurrent(func(store *Store, _ int) error { _, err := store.Tick(t.Context(), now); return err })
	first, err := s.NetMap()
	require.NoError(t, err)
	require.Equal(t, uint64(2), first.Epoch())
	require.EqualValues(t, 1, first.Version())
	require.Equal(t, candidates, first.Nodes())

	maintenance := big.NewInt(int64(protonetmap.NodeInfo_MAINTENANCE))
	online := big.NewInt(int64(protonetmap.NodeInfo_ONLINE))
	a, b := candidates[0].PublicKey(), candidates[1].PublicKey()
	require.NoError(t, s.UpdatePeerState(a, maintenance))
	require.NoError(t, s.UpdatePeerState(b, nil))
	s = open()
	require.NoError(t, s.initNetwork(t.Context()))
	require.NotEmpty(t, s.NetworkID())
	reopened := open()
	require.NoError(t, reopened.initNetwork(t.Context()))
	require.Equal(t, s.NetworkID(), reopened.NetworkID())
	p, err := s.GetPeer(a)
	require.NoError(t, err)
	require.True(t, p.IsMaintenance())
	_, err = s.GetPeer(b)
	require.ErrorIs(t, err, ErrPeerNotFound)
	require.ErrorIs(t, s.UpdatePeerState(b, online), ErrPeerNotFound)

	now = now.Add(duration)
	_, err = s.Tick(t.Context(), now)
	require.NoError(t, err)
	m, err := s.NetMap()
	require.NoError(t, err)
	require.Equal(t, uint64(3), m.Epoch())
	require.Len(t, m.Nodes(), len(nodes)-1)
	require.True(t, m.Nodes()[0].IsMaintenance())
	require.NoError(t, s.UpdatePeerState(a, online))

	// A prolonged outage advances one epoch, giving survivors time to heartbeat.
	now = now.Add(100 * duration)
	concurrent(func(store *Store, _ int) error { _, err := store.Tick(t.Context(), now); return err })
	m, err = s.NetMap()
	require.NoError(t, err)
	require.Equal(t, uint64(4), m.Epoch())
	// Last seen at epoch 1. The threshold is exclusive, so these
	// registrations survive epoch 4 and disappear in epoch 5.
	require.Len(t, m.Nodes(), len(nodes)-1)
	_, err = s.Tick(t.Context(), now.Add(duration))
	require.NoError(t, err)
	m, err = s.NetMap()
	require.NoError(t, err)
	require.EqualValues(t, 5, m.Epoch())
	require.Len(t, m.Nodes(), 1)
	require.True(t, m.Nodes()[0].IsOnline())
	require.Equal(t, a, m.Nodes()[0].PublicKey())
	_, err = s.GetPeer(candidates[2].PublicKey())
	require.ErrorIs(t, err, ErrPeerNotFound)
	previous, err := s.readVersion(t.Context(), first.Version())
	require.NoError(t, err)
	require.Equal(t, first, previous)
}

func TestDecommissionedPeer(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	node, other := netmaptest.NodeInfo(), netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(node))
	require.NoError(t, s.AddPeer(other))
	now := time.Now().Add(2 * time.Hour)
	_, err := s.Tick(ctx, now)
	require.NoError(t, err)
	key := node.PublicKey()
	suffix := hex.EncodeToString(key)
	// Match the Console's atomic block, removal and netmap change notification.
	_, err = s.kv.Txn(ctx).Then(
		clientv3.OpPut(s.prefix+"network/blocked/"+suffix, ""),
		clientv3.OpDelete(s.prefix+peerPrefix+suffix),
		clientv3.OpPut(s.prefix+peerChange, ""),
	).Commit()
	require.NoError(t, err)

	// A stale process cannot bring the identity back through either path.
	online := big.NewInt(int64(protonetmap.NodeInfo_ONLINE))
	require.ErrorContains(t, s.UpdatePeerState(key, online), "decommissioned")
	require.ErrorContains(t, s.AddPeer(node), "decommissioned")
	_, err = s.GetPeer(key)
	require.ErrorIs(t, err, ErrPeerNotFound)
	require.NoError(t, s.UpdatePeerState(other.PublicKey(), online))

	current, err := s.NetMap()
	require.NoError(t, err)
	require.Len(t, current.Nodes(), 2)
	_, err = s.Tick(ctx, now.Add(time.Hour))
	require.NoError(t, err)
	next, err := s.NetMap()
	require.NoError(t, err)
	require.Len(t, next.Nodes(), 1)
	require.Equal(t, other.PublicKey(), next.Nodes()[0].PublicKey())
	require.ErrorContains(t, s.AddPeer(node), "decommissioned")
}

func TestNetmapVersionHistory(t *testing.T) {
	s := catalogStore(t)
	node := netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(node))
	now := time.Now().Add(time.Hour)
	tick := func() *netmap.NetMap {
		t.Helper()
		now = now.Add(time.Hour)
		epoch, err := s.Tick(t.Context(), now)
		require.NoError(t, err)
		m, err := s.GetNetMapByEpoch(epoch)
		require.NoError(t, err)
		require.Equal(t, epoch, m.Epoch())
		return m
	}

	first := tick()
	require.EqualValues(t, 1, first.Version())
	online := big.NewInt(int64(protonetmap.NodeInfo_ONLINE))
	for range previousSnapshots + 2 {
		require.NoError(t, s.UpdatePeerState(node.PublicKey(), online))
		require.Equal(t, first.Version(), tick().Version())
	}
	// Every registration signals a possible address or attribute change.
	for i := range previousSnapshots {
		require.NoError(t, s.AddPeer(node))
		require.EqualValues(t, i+2, tick().Version())
	}
	m, err := s.GetNetMapByEpoch(first.Epoch())
	require.NoError(t, err)
	require.Equal(t, first, m)
	require.NoError(t, s.AddPeer(node))
	require.EqualValues(t, previousSnapshots+2, tick().Version())
	_, err = s.readVersion(t.Context(), first.Version())
	require.Error(t, err)
	_, err = s.GetNetMapByEpoch(first.Epoch() + 1)
	require.Error(t, err)
	res, err := s.kv.Get(t.Context(), s.prefix+"network/maps/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	require.NoError(t, err)
	require.EqualValues(t, previousSnapshots+1, res.Count)
}

func TestCandidateCleanupThreshold(t *testing.T) {
	p := candidate{Seen: 8}
	clock := epochClock{Epoch: 10}
	require.False(t, p.expired(clock)) // disabled
	clock.CleanupThreshold = 2
	require.False(t, p.expired(clock))
	clock.Epoch++
	require.True(t, p.expired(clock))
}

func TestRegistrationBeforeFirstContainer(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	require.NoError(t, s.AddPeer(netmaptest.NodeInfo()))
	epoch, err := s.Tick(ctx, time.Now().Add(joinDelay))
	require.NoError(t, err)
	require.EqualValues(t, 2, epoch)

	_, err = s.kv.Put(ctx, s.prefix+"containers/first", "present")
	require.NoError(t, err)
	require.NoError(t, s.AddPeer(netmaptest.NodeInfo()))
	next, err := s.Tick(ctx, time.Now().Add(joinDelay))
	require.NoError(t, err)
	require.Equal(t, epoch, next)
	m, err := s.NetMap()
	require.NoError(t, err)
	require.Len(t, m.Nodes(), 1)
}

// Registrations on an empty network share one early epoch, and neither they nor
// repeated ones make epochs advance as fast as they can be ticked.
func TestRegistrationsDoNotSpinEpochs(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	node := netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(node))
	early, err := s.Tick(ctx, time.Now())
	require.NoError(t, err)
	require.EqualValues(t, 1, early)

	first, err := s.Tick(ctx, time.Now().Add(joinDelay))
	require.NoError(t, err)
	require.EqualValues(t, 2, first)

	require.NoError(t, s.AddPeer(node))
	epoch, err := s.Tick(ctx, time.Now().Add(joinDelay))
	require.NoError(t, err)
	require.Equal(t, first, epoch)
}
