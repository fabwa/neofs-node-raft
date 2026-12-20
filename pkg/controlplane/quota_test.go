package controlplane

import (
	"fmt"
	"math"
	"testing"
	"time"

	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	netmaptest "github.com/nspcc-dev/neofs-sdk-go/netmap/test"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
	etcd "go.etcd.io/etcd/client/v3"
)

func TestRemainingQuota(t *testing.T) {
	require.Equal(t, uint64(math.MaxUint64), remainingQuota(0, 100))
	require.EqualValues(t, 1, remainingQuota(20, 19))
	require.Zero(t, remainingQuota(20, 20))
	require.Zero(t, remainingQuota(20, 21))
	require.Equal(t, uint64(math.MaxUint64), addUsage(math.MaxUint64, 10))
}

func TestEtcdQuotas(t *testing.T) {
	ctx := t.Context()
	s := catalogStore(t)
	objects := s.Objects(0)
	owner := usertest.User()
	first, second, other := cidtest.ID(), cidtest.ID(), cidtest.ID()
	put := func(key, val string) {
		t.Helper()
		_, err := s.kv.Put(ctx, key, val)
		require.NoError(t, err)
	}
	check := func(soft, hard uint64) {
		t.Helper()
		actualSoft, actualHard, err := objects.AvailableQuotasLeft(first, owner.ID)
		require.NoError(t, err)
		require.Equal(t, soft, actualSoft)
		require.Equal(t, hard, actualHard)
	}
	unavailable := func() {
		t.Helper()
		_, _, err := objects.AvailableQuotasLeft(first, owner.ID)
		require.Error(t, err)
	}
	bucket := s.prefix + "quotas/containers/" + first.String()
	account := s.prefix + "quotas/users/" + owner.ID.String()
	check(math.MaxUint64, math.MaxUint64)
	put(bucket, `{"soft":0,"hard":0}`)
	check(math.MaxUint64, math.MaxUint64)
	put(bucket, `{"soft":70,"hard":100}`)
	unavailable() // no netmap
	a, b := netmaptest.NodeInfo(), netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(a))
	require.NoError(t, s.AddPeer(b))
	_, err := s.Tick(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	require.NoError(t, s.PublishUsage(ctx, a.PublicKey(), []ContainerUsage{
		{ID: first, Bytes: 30}, {ID: second, Bytes: 45}, {ID: other, Bytes: 500},
	}))
	unavailable() // missing member b
	require.NoError(t, s.PublishUsage(ctx, b.PublicKey(), nil))
	check(40, 70)
	// A new epoch without a membership change still uses the same reports.
	_, err = s.Tick(ctx, time.Now().Add(4*time.Hour))
	require.NoError(t, err)
	check(40, 70)
	require.NoError(t, s.PublishUsage(ctx, b.PublicKey(), []ContainerUsage{{ID: first, Bytes: 10}}))
	check(30, 60)
	put(s.ownerKey(owner.ID, first), "")
	put(s.ownerKey(owner.ID, second), "")
	put(s.ownerKey(usertest.ID(), other), "")
	put(account, `{"soft":80,"hard":130}`)
	check(0, 45)
	check(0, 45) // unchanged snapshot
	put(account, `{"soft":0,"hard":125}`)
	check(30, 40) // immediate limit change, no new report
	_, err = s.kv.Delete(ctx, s.ownerKey(owner.ID, second))
	require.NoError(t, err)
	check(30, 60)
	require.NoError(t, s.PublishUsage(ctx, a.PublicKey(), []ContainerUsage{{ID: first, Bytes: math.MaxUint64}}))
	check(0, 0) // sum saturates
	require.NoError(t, s.PublishUsage(ctx, a.PublicKey(), nil))
	check(60, 90)
	marker := fmt.Sprintf("%susage/%x/current", s.prefix, b.PublicKey())
	current, err := s.kv.Get(ctx, marker)
	require.NoError(t, err)
	require.Len(t, current.Kvs, 1)
	_, err = s.kv.Revoke(ctx, etcd.LeaseID(current.Kvs[0].Lease))
	require.NoError(t, err)
	unavailable()
	put(bucket, `{"soft":0,"hard":0}`)
	put(account, `{"soft":0,"hard":0}`)
	check(math.MaxUint64, math.MaxUint64)
	for _, val := range []string{"null", "{}", `{"hard":null,"soft":0}`, `{"soft":0,"hard":-1}`, "broken"} {
		put(account, val)
		unavailable()
	}
	s.id = "wrong"
	_, _, err = objects.AvailableQuotasLeft(first, owner.ID)
	require.ErrorIs(t, err, errNetworkChanged)
}

func TestQuotaReportIntegrity(t *testing.T) {
	s := catalogStore(t)
	objects := s.Objects(0)
	ctx := t.Context()
	node := netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(node))
	_, err := s.Tick(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	id, owner := cidtest.ID(), usertest.ID()
	_, err = s.kv.Put(ctx, s.prefix+"quotas/containers/"+id.String(), `{"soft":0,"hard":100}`)
	require.NoError(t, err)
	base := fmt.Sprintf("%susage/%x/", s.prefix, node.PublicKey())
	for _, tc := range []struct{ name, pages, page string }{
		{"missing page", "1", ""},
		{"bad page count", "not a number", ""},
		{"bad page JSON", "1", "bad"},
		{"empty page", "1", "[]"},
		{"incomplete row", "1", "[{}]"},
		{"wrong page count", "0", "[{}]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lease, err := s.kv.Grant(t.Context(), usageLeaseSeconds)
			require.NoError(t, err)
			if tc.page != "" {
				pageKey := fmt.Sprintf("%spages/%d/0", base, lease.ID)
				_, err = s.kv.Put(t.Context(), pageKey, tc.page, etcd.WithLease(lease.ID))
				require.NoError(t, err)
			}
			_, err = s.kv.Put(t.Context(), base+"current", tc.pages, etcd.WithLease(lease.ID))
			require.NoError(t, err)
			_, _, err = objects.AvailableQuotasLeft(id, owner)
			require.Error(t, err)
		})
	}
	report := make([]ContainerUsage, usagePageSize+1)
	for i := range report {
		report[i] = ContainerUsage{ID: cidtest.ID(), Bytes: 1}
	}
	report[len(report)-1] = ContainerUsage{ID: id, Bytes: 15}
	require.NoError(t, s.PublishUsage(ctx, node.PublicKey(), report))
	_, hard, err := objects.AvailableQuotasLeft(id, owner)
	require.NoError(t, err)
	require.EqualValues(t, 85, hard)
	current, err := s.kv.Get(ctx, base+"current")
	require.NoError(t, err)
	_, err = s.kv.Delete(ctx, fmt.Sprintf("%spages/%d/1", base, current.Kvs[0].Lease))
	require.NoError(t, err)
	_, _, err = objects.AvailableQuotasLeft(id, owner)
	require.Error(t, err)
}

func TestDeleteContainerRemovesQuota(t *testing.T) {
	ctx := t.Context()
	s := catalogStore(t)
	owner := usertest.User()
	c := catalogContainer(t, owner.ID)
	id, err := s.Put(ctx, c, owner.PublicKeyBytes, catalogSign(t, owner, c.Marshal()), nil, nil, nil, nil, nil)
	require.NoError(t, err)
	k := s.prefix + "quotas/containers/" + id.String()
	_, err = s.kv.Put(ctx, k, `{"soft":0,"hard":100}`)
	require.NoError(t, err)
	require.NoError(t, s.Delete(ctx, id, owner.PublicKeyBytes, catalogSign(t, owner, id[:]), nil, nil))
	r, err := s.kv.Get(ctx, k)
	require.NoError(t, err)
	require.Empty(t, r.Kvs)
}

func TestUploadQuotas(t *testing.T) {
	ctx := t.Context()
	s := catalogStore(t)
	owner := usertest.User()
	c := catalogContainer(t, owner.ID)
	id, err := s.Put(ctx, c, owner.PublicKeyBytes, catalogSign(t, owner, c.Marshal()), nil, nil, nil, nil, nil)
	require.NoError(t, err)
	node := netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(node))
	_, err = s.Tick(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	require.NoError(t, s.PublishUsage(ctx, node.PublicKey(), []ContainerUsage{{ID: id, Bytes: 30}}))

	uploads := UploadQuotas{Source: s.Objects(0)}
	check := func(soft, hard uint64) {
		t.Helper()
		gotSoft, gotHard, err := uploads.AvailableQuotasLeft(id, owner.ID)
		require.NoError(t, err)
		require.Equal(t, soft, gotSoft)
		require.Equal(t, hard, gotHard)
	}
	check(math.MaxUint64, math.MaxUint64)

	// An existing stream may keep its allowance until a fresh policy
	// read observes a change. A new PUT performs that read at admission.
	key := s.prefix + "quotas/users/" + owner.ID.String()
	_, err = s.kv.Put(ctx, key, `{"soft":40,"hard":60}`)
	require.NoError(t, err)
	check(math.MaxUint64, math.MaxUint64)
	_, _, err = uploads.Source.GetPolicy(id)
	require.NoError(t, err)
	check(10, 30)

	// No other traffic. Expire the confirmation without sleeping.
	_, err = s.kv.Put(ctx, s.prefix+"quotas/containers/"+id.String(), `{"soft":0,"hard":35}`)
	require.NoError(t, err)
	check(10, 30)
	s.floor.mu.Lock()
	s.floor.confirmed = time.Now().Add(-UsageReportInterval)
	s.floor.mu.Unlock()
	check(10, 5)

	// An updated usage report must affect both limits at the next revision.
	require.NoError(t, s.PublishUsage(ctx, node.PublicKey(), []ContainerUsage{{ID: id, Bytes: 50}}))
	_, _, err = uploads.Source.GetPolicy(id)
	require.NoError(t, err)
	check(0, 0)

	// The bounded follower path still attempts a fresh read.
	_, err = s.kv.Put(ctx, key, "broken")
	require.NoError(t, err)
	bounded := UploadQuotas{Source: s.Objects(time.Minute)}
	_, _, err = bounded.AvailableQuotasLeft(id, owner.ID)
	require.ErrorContains(t, err, "invalid quota")
	_, _, err = uploads.AvailableQuotasLeft(id, owner.ID)
	require.ErrorContains(t, err, "invalid quota")
}

func TestUploadQuotaCache(t *testing.T) {
	ctx := t.Context()
	s := catalogStore(t)
	id, owner := cidtest.ID(), usertest.ID()
	node := netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(node))
	_, err := s.Tick(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	require.NoError(t, s.PublishUsage(ctx, node.PublicKey(), []ContainerUsage{{ID: id, Bytes: 7}}))

	quotas := UploadQuotas{Source: s.Objects(time.Minute)}
	quotas.Source.CacheTTL = 10 * time.Minute
	check := func(want uint64) {
		t.Helper()
		_, left, err := quotas.AvailableQuotasLeft(id, owner)
		require.NoError(t, err)
		require.Equal(t, want, left)
	}
	check(math.MaxUint64)
	key := s.prefix + "quotas/containers/" + id.String()
	_, err = s.kv.Put(ctx, key, `{"soft":0,"hard":100}`)
	require.NoError(t, err)
	check(math.MaxUint64)

	// An observed update invalidates even a cached unlimited allowance.
	_, err = s.Epoch()
	require.NoError(t, err)
	check(93)

	_, err = s.kv.Put(ctx, key, `{"soft":0,"hard":50}`)
	require.NoError(t, err)
	// The outage bound takes precedence over a longer quota TTL.
	s.floor.mu.Lock()
	s.floor.confirmed = time.Now().Add(-quotas.Source.grace)
	s.floor.mu.Unlock()
	check(43)
}
