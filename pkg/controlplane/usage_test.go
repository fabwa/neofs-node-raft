package controlplane

import (
	"encoding/json"
	"strconv"
	"testing"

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
