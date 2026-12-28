package controlplane

import (
	"bytes"
	"encoding/hex"
	"math"
	"math/big"
	"net"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	netmaptest "github.com/nspcc-dev/neofs-sdk-go/netmap/test"
	protonetmap "github.com/nspcc-dev/neofs-sdk-go/proto/netmap"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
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
		return newStore(s.ctx, s.kv, s.prefix, s.settings)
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

func TestNetMapPreflight(t *testing.T) {
	s := catalogStore(t)
	require.Equal(t, defaultMaxRequestBytes, s.maxRequestBytes)
	core, logs := observer.New(zap.WarnLevel)
	WithLogger(zap.New(core))(s)
	WithMaxRequestBytes(0)(s)
	require.Equal(t, defaultMaxRequestBytes, s.maxRequestBytes)
	WithMaxRequestBytes(100_000)(s)

	const mapLimit = 100_000*netMapRejectPercent/100 - tickOverhead
	require.True(t, s.admitNetMap(1000, 0, 1))
	require.Zero(t, logs.Len())
	require.True(t, s.admitNetMap(50_000, 0, 1))
	require.Equal(t, 1, logs.FilterLevelExact(zap.WarnLevel).Len())
	require.False(t, s.admitNetMap(mapLimit+1000, 0, 1))
	require.Equal(t, 1, logs.FilterLevelExact(zap.ErrorLevel).Len())
	// An oversized map can still shrink.
	require.True(t, s.admitNetMap(mapLimit+1000, mapLimit+2000, 1))
	require.False(t, s.admitNetMap(math.MaxInt32, 0, 1))

	peer := func(padding int) netmap.NodeInfo {
		n := netmaptest.NodeInfo()
		n.SetAttribute("Padding", strings.Repeat("x", padding))
		return n
	}
	ctx := t.Context()
	first, second := peer(20_000), peer(20_000)
	require.NoError(t, s.AddPeer(first))
	require.NoError(t, s.AddPeer(second))
	require.ErrorIs(t, s.AddPeer(peer(30_000)), ErrNetMapTooLarge)
	_, err := s.GetPeer(first.PublicKey())
	require.NoError(t, err)
	// Repeating a registration does not grow the map.
	require.NoError(t, s.AddPeer(first))
	_, err = s.Tick(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	published, err := s.NetMap()
	require.NoError(t, err)
	require.Len(t, published.Nodes(), 2)

	// Growth which only Tick sees, as after concurrent registrations or a
	// lowered limit: the epoch advances under the old map.
	WithMaxRequestBytes(defaultMaxRequestBytes)(s)
	third := peer(50_000)
	require.NoError(t, s.AddPeer(third))
	WithMaxRequestBytes(100_000)(s)
	epoch, err := s.Epoch()
	require.NoError(t, err)
	next, err := s.Tick(ctx, time.Now().Add(4*time.Hour))
	require.NoError(t, err)
	require.Equal(t, epoch+1, next)
	kept, err := s.NetMap()
	require.NoError(t, err)
	require.Equal(t, published.Version(), kept.Version())
	require.Len(t, kept.Nodes(), 2)

	// A departing node leaves the map even while the newcomer has to wait.
	require.NoError(t, s.UpdatePeerState(second.PublicKey(), nil))
	_, err = s.Tick(ctx, time.Now().Add(6*time.Hour))
	require.NoError(t, err)
	reduced, err := s.NetMap()
	require.NoError(t, err)
	require.Equal(t, published.Version()+1, reduced.Version())
	require.Len(t, reduced.Nodes(), 1)
	require.Equal(t, first.PublicKey(), reduced.Nodes()[0].PublicKey())

	// Nothing else to remove, so there is no new version.
	// Heartbeats keep the survivors from expiring.
	for _, n := range []netmap.NodeInfo{first, third} {
		require.NoError(t, s.UpdatePeerState(n.PublicKey(), big.NewInt(int64(protonetmap.NodeInfo_ONLINE))))
	}
	_, err = s.Tick(ctx, time.Now().Add(8*time.Hour))
	require.NoError(t, err)
	same, err := s.NetMap()
	require.NoError(t, err)
	require.Equal(t, reduced.Version(), same.Version())

	// The newcomer stays pending until the map fits.
	for _, n := range []netmap.NodeInfo{first, third} {
		require.NoError(t, s.UpdatePeerState(n.PublicKey(), big.NewInt(int64(protonetmap.NodeInfo_ONLINE))))
	}
	WithMaxRequestBytes(defaultMaxRequestBytes)(s)
	_, err = s.Tick(ctx, time.Now().Add(10*time.Hour))
	require.NoError(t, err)
	full, err := s.NetMap()
	require.NoError(t, err)
	require.Len(t, full.Nodes(), 2)
}

// The encoded epoch grows by a byte at 128. That is not the map growing.
func TestNetMapEpochIsNotGrowth(t *testing.T) {
	s := newTestStore(t)
	s.settings.CleanupThreshold = 0
	require.NoError(t, s.initNetwork(t.Context()))
	n := netmaptest.NodeInfo()
	n.SetAttribute("Padding", strings.Repeat("x", 60_000))
	require.NoError(t, s.AddPeer(n))
	tick := func(i int) uint64 {
		t.Helper()
		epoch, err := s.Tick(t.Context(), time.Now().Add(time.Duration(i)*2*time.Hour))
		require.NoError(t, err)
		return epoch
	}
	for i := 1; tick(i) < 127; i++ {
	}
	WithMaxRequestBytes(80_000)(s) // the map is now above 80%
	require.NoError(t, s.UpdatePeerState(n.PublicKey(), big.NewInt(int64(protonetmap.NodeInfo_MAINTENANCE))))
	require.EqualValues(t, 128, tick(127))
	m, err := s.NetMap()
	require.NoError(t, err)
	require.EqualValues(t, 2, m.Version())
	require.True(t, m.Nodes()[0].IsMaintenance())
}

// Servers may allow requests beyond the client's own 2 MiB send limit.
func TestLargeNetMap(t *testing.T) {
	bin := os.Getenv("NEOFS_TEST_ETCD_BIN")
	if bin == "" {
		t.Skip("set NEOFS_TEST_ETCD_BIN to a local etcd binary")
	}
	const maxRequestBytes = 8 * 1024 * 1024
	address := func() string {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		require.NoError(t, l.Close())
		return "http://" + l.Addr().String()
	}
	client, peers := address(), address()
	cmd := exec.CommandContext(t.Context(), bin, "--data-dir", t.TempDir(),
		"--listen-client-urls", client, "--advertise-client-urls", client, "--listen-peer-urls", peers,
		"--max-request-bytes", strconv.Itoa(maxRequestBytes), "--log-level", "error")
	cmd.Env = []string{"NO_PROXY=*"}
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Wait() }) // The test context kills it.

	config := clientv3.Config{Endpoints: []string{client}, DialTimeout: requestTimeout}
	ConfigureRequestLimit(&config, maxRequestBytes)
	kv, err := clientv3.New(config)
	require.NoError(t, err)
	t.Cleanup(func() { _ = kv.Close() })
	s, err := Open(t.Context(), kv, NetworkSettings{Magic: 1, Duration: time.Hour}, WithMaxRequestBytes(maxRequestBytes))
	require.NoError(t, err)

	for range 5 {
		n := netmaptest.NodeInfo()
		n.SetAttribute("Padding", strings.Repeat("x", 500_000))
		require.NoError(t, s.AddPeer(n))
	}
	for i := range 2 {
		epoch, err := s.Tick(t.Context(), time.Now().Add(time.Duration(i+1)*2*time.Hour))
		require.NoError(t, err)
		require.EqualValues(t, i+2, epoch)
	}
	m, err := s.NetMap()
	require.NoError(t, err)
	require.Len(t, m.Nodes(), 5)
}
