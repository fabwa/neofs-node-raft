package controlplane

import (
	"encoding/json"
	"strconv"
	"testing"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/stretchr/testify/require"
	etcd "go.etcd.io/etcd/client/v3"
)

func TestPublishUsage(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	key := []byte{1}
	report := make([]ContainerUsage, usagePagesPerWrite*usagePageSize+1)
	for i := range report {
		report[i] = ContainerUsage{ID: cidtest.ID(), Bytes: uint64(i + 1), Objects: 1}
	}
	require.NoError(t, s.PublishUsage(ctx, key, report))
	prefix := s.prefix + "usage/01/"
	result, err := s.kv.Get(ctx, prefix, etcd.WithPrefix())
	require.NoError(t, err)
	const pages = usagePagesPerWrite + 1
	require.Len(t, result.Kvs, pages+1) // pages and the current marker
	require.Equal(t, strconv.Itoa(pages), string(result.Kvs[0].Value))
	firstLease := result.Kvs[0].Lease
	require.NotZero(t, firstLease)
	for _, v := range result.Kvs[1:] {
		require.Equal(t, firstLease, v.Lease)
		var rows []ContainerUsage
		require.NoError(t, json.Unmarshal(v.Value, &rows))
		require.LessOrEqual(t, len(rows), usagePageSize)
	}
	require.NoError(t, s.PublishUsage(ctx, key, nil))
	current, err := s.kv.Get(ctx, prefix+"current")
	require.NoError(t, err)
	require.Equal(t, "0", string(current.Kvs[0].Value))
	lastLease := current.Kvs[0].Lease
	require.NotEqual(t, firstLease, lastLease)
	_, err = s.kv.Revoke(ctx, etcd.LeaseID(lastLease))
	require.NoError(t, err)
	current, err = s.kv.Get(ctx, prefix+"current")
	require.NoError(t, err)
	require.Empty(t, current.Kvs)
	s.id = "mismatched"
	require.ErrorIs(t, s.PublishUsage(ctx, key, nil), errNetworkChanged)
}

func TestPublishUsageReusesLease(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	key := []byte{1}
	report := func(n int) []ContainerUsage {
		rows := make([]ContainerUsage, n)
		for i := range rows {
			rows[i] = ContainerUsage{ID: cidtest.ID(), Bytes: 1, Objects: 1}
		}
		return rows
	}
	check := func(n int) int64 {
		t.Helper()
		usage := make(map[cid.ID]uint64)
		r, err := s.kv.Get(ctx, s.prefix+"usage/01/current")
		require.NoError(t, err)
		require.Len(t, r.Kvs, 1)
		require.NoError(t, s.readNodeUsage(ctx, r.Header.Revision, "01", usage))
		require.Len(t, usage, n)
		return r.Kvs[0].Lease
	}

	require.NoError(t, s.PublishUsage(ctx, key, report(2*usagePageSize)))
	lease := check(2 * usagePageSize)
	for _, n := range []int{1, 0, 3 * usagePageSize} {
		require.NoError(t, s.PublishUsage(ctx, key, report(n)))
		require.Equal(t, lease, check(n))
	}

	_, err := s.kv.Revoke(ctx, etcd.LeaseID(lease))
	require.NoError(t, err)
	require.NoError(t, s.PublishUsage(ctx, key, report(1)))
	require.NotEqual(t, lease, check(1))
}

func TestPublishUnchangedUsage(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	key := []byte{1}
	rows := []ContainerUsage{{ID: cidtest.ID(), Bytes: 1, Objects: 1}, {ID: cidtest.ID(), Bytes: 2, Objects: 1}}
	current := s.prefix + "usage/01/current"
	publish := func() int64 {
		t.Helper()
		require.NoError(t, s.PublishUsage(ctx, key, rows))
		r, err := s.kv.Get(ctx, current)
		require.NoError(t, err)
		require.Len(t, r.Kvs, 1)
		return r.Header.Revision
	}

	first := publish()
	rows[0], rows[1] = rows[1], rows[0]
	require.Equal(t, first, publish())

	rows[0].Bytes++
	changed := publish()
	require.Greater(t, changed, first)

	// A lost marker is restored even though the usage did not change.
	_, err := s.kv.Delete(ctx, current)
	require.NoError(t, err)
	require.Greater(t, publish(), changed)

	s.id = "mismatched"
	require.ErrorIs(t, s.PublishUsage(ctx, key, rows), errNetworkChanged)
}
