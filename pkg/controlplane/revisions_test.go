package controlplane

import (
	"context"
	"testing"
	"time"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
	netmaptest "github.com/nspcc-dev/neofs-sdk-go/netmap/test"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
	etcd "go.etcd.io/etcd/client/v3"
)

// watching enables the background watches which Open starts.
func watching(t *testing.T, s *Store) {
	t.Helper()
	s.following = true
	s.policy.start(s)
	waitWatch(t, &s.policy)
}

func waitWatch(t *testing.T, r *revisionTracker) {
	t.Helper()
	require.Eventually(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.watch != nil
	}, requestTimeout, time.Millisecond)
}

// observe makes the node see the current revision, as epoch polling does.
func observe(t *testing.T, s *Store) {
	t.Helper()
	_, err := s.Epoch()
	require.NoError(t, err)
}

func unrelatedWrite(t *testing.T, s *Store) {
	t.Helper()
	_, err := s.kv.Put(t.Context(), s.prefix+"network/unrelated", "")
	require.NoError(t, err)
	observe(t, s)
}

func policyContainer(t *testing.T, s *Store) (cid.ID, usertest.UserSigner) {
	t.Helper()
	owner := usertest.User()
	c := catalogContainer(t, owner.ID)
	id, err := s.Put(t.Context(), c, owner.PublicKeyBytes, catalogSign(t, owner, c.Marshal()), nil, nil, nil, nil, nil)
	require.NoError(t, err)
	return id, owner
}

// countTxns returns the number of transactions sent by s from now on.
func countTxns(t *testing.T, s *Store) func() int64 {
	t.Helper()
	_, release, calls := holdFirstTxn(t, s)
	close(release)
	return calls.Load
}

func TestPolicyCacheIgnoresUnrelatedWrites(t *testing.T) {
	for _, mode := range []struct {
		name string
		ttl  time.Duration
		// Catalog transactions of a cached lookup: strict mode still
		// confirms the latest revision.
		txns int64
	}{{"cached", time.Minute, 0}, {"strict", 0, 1}} {
		t.Run(mode.name, func(t *testing.T) {
			s := catalogStore(t)
			txns := countTxns(t, s)
			watching(t, s)
			id, _ := policyContainer(t, s)
			other, _ := policyContainer(t, s)
			objects := s.Objects(0)
			objects.CacheTTL = mode.ttl
			key := objectReadKey([]string{s.containerKey(id), s.tableKey(id)})
			read := func() {
				t.Helper()
				_, _, err := objects.GetPolicy(id)
				require.NoError(t, err)
			}
			cachedAt := func() int64 {
				r, ok := s.objectReads.cache.Get(key)
				require.True(t, ok)
				return r.Header.Revision
			}
			read()
			first := cachedAt()

			// Another prefix and a usage report advance only the etcd revision.
			unrelatedWrite(t, s)
			require.NoError(t, s.PublishUsage(t.Context(), netmaptest.NodeInfo().PublicKey(), nil))
			observe(t, s)
			before := txns()
			read()
			require.Equal(t, mode.txns, txns()-before)
			require.Equal(t, first, cachedAt())

			// Any policy change invalidates, even of another container.
			_, err := s.kv.Delete(t.Context(), s.containerKey(other))
			require.NoError(t, err)
			observe(t, s)
			read()
			require.Greater(t, cachedAt(), first)
		})
	}
}

func TestPolicyCacheSeesChanges(t *testing.T) {
	for _, ttl := range []time.Duration{0, time.Minute} {
		t.Run(ttl.String(), func(t *testing.T) {
			s := catalogStore(t)
			watching(t, s)
			id, owner := policyContainer(t, s)
			objects := s.Objects(0)
			objects.CacheTTL = ttl
			_, table, err := objects.GetPolicy(id)
			require.NoError(t, err)
			require.Empty(t, table)

			acl := eacl.ConstructTable([]eacl.Record{})
			acl.SetCID(id)
			require.NoError(t, s.PutEACL(t.Context(), acl, owner.PublicKeyBytes, catalogSign(t, owner, acl.Marshal()), nil, nil))
			_, table, err = objects.GetPolicy(id)
			require.NoError(t, err)
			require.Equal(t, acl.Marshal(), table)

			// A change written by another node, observed by the next poll.
			_, err = s.kv.Delete(t.Context(), s.tableKey(id))
			require.NoError(t, err)
			observe(t, s)
			_, table, err = objects.GetPolicy(id)
			require.NoError(t, err)
			require.Empty(t, table)

			require.NoError(t, s.Delete(t.Context(), id, owner.PublicKeyBytes, catalogSign(t, owner, id[:]), nil, nil))
			_, _, err = objects.GetPolicy(id)
			require.Error(t, err)
		})
	}
}

// Without a working watch every newer revision invalidates, as before.
func TestPolicyCacheWithoutWatch(t *testing.T) {
	s := catalogStore(t)
	txns := countTxns(t, s)
	objects := s.Objects(0)
	objects.CacheTTL = time.Minute
	id, _ := policyContainer(t, s)
	read := func() int64 {
		t.Helper()
		before := txns()
		_, err := objects.Get(id)
		require.NoError(t, err)
		return txns() - before
	}
	read()
	unrelatedWrite(t, s)
	require.EqualValues(t, 1, read()) // refresh
}

func TestRevisionTrackerCompaction(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	old, err := s.kv.Put(ctx, s.tableKey(cid.ID{1}), "old")
	require.NoError(t, err)
	last, err := s.kv.Put(ctx, s.tableKey(cid.ID{1}), "new")
	require.NoError(t, err)
	_, err = s.kv.Compact(ctx, last.Header.Revision, etcd.WithCompactPhysical())
	require.NoError(t, err)

	// A watch which fell behind the compaction cannot vouch for anything.
	require.ErrorContains(t, s.policy.watchFrom(s, old.Header.Revision-1), "compacted")
	require.False(t, s.policy.unchanged(ctx, s, last.Header.Revision, last.Header.Revision))

	// It starts over at the current revision and knows nothing older.
	watching(t, s)
	require.False(t, s.policy.unchanged(ctx, s, old.Header.Revision, last.Header.Revision))
	other, err := s.kv.Put(ctx, s.prefix+"unrelated", "")
	require.NoError(t, err)
	require.True(t, s.policy.unchanged(ctx, s, last.Header.Revision, other.Header.Revision))
	change, err := s.kv.Put(ctx, s.prefix+deletionPrefix+"x", "")
	require.NoError(t, err)
	require.False(t, s.policy.unchanged(ctx, s, other.Header.Revision, change.Header.Revision))
}

// A watch which stops answering must delay only one lookup.
func TestRevisionTrackerStalled(t *testing.T) {
	kv, err := etcd.New(etcd.Config{Endpoints: []string{"http://127.0.0.1:1"}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = kv.Close() })
	s := &Store{kv: kv}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var r revisionTracker
	r.apply(ctx, 5, etcd.WatchResponse{Created: true})
	require.True(t, r.unchanged(ctx, s, 5, 5))
	require.False(t, r.unchanged(ctx, s, 4, 5))
	require.False(t, r.unchanged(ctx, s, 5, 6))
	require.True(t, r.stalled)
	started := time.Now()
	require.False(t, r.unchanged(ctx, s, 5, 6))
	require.Less(t, time.Since(started), progressBudget)
}

func TestQuotaUsageSnapshotReuse(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	node := netmaptest.NodeInfo()
	require.NoError(t, s.AddPeer(node))
	_, err := s.Tick(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	watching(t, s)
	id, owner := policyContainer(t, s)
	require.NoError(t, s.PublishUsage(ctx, node.PublicKey(), []ContainerUsage{{ID: id, Bytes: 30}}))
	_, err = s.kv.Put(ctx, s.prefix+"quotas/users/"+owner.ID.String(), `{"soft":0,"hard":100}`)
	require.NoError(t, err)

	objects := s.Objects(0)
	left := func() uint64 {
		t.Helper()
		_, hard, err := objects.AvailableQuotasLeft(id, owner.ID)
		require.NoError(t, err)
		return hard
	}
	require.EqualValues(t, 70, left())
	waitWatch(t, &s.accounting)
	// The first snapshot may predate the watch.
	unrelatedWrite(t, s)
	require.EqualValues(t, 70, left())
	loaded := s.quotaUsage.revision

	unrelatedWrite(t, s)
	require.EqualValues(t, 70, left())
	require.Equal(t, loaded, s.quotaUsage.revision)

	require.NoError(t, s.PublishUsage(ctx, node.PublicKey(), []ContainerUsage{{ID: id, Bytes: 40}}))
	require.EqualValues(t, 60, left())
	require.Greater(t, s.quotaUsage.revision, loaded)

	_, err = s.kv.Delete(ctx, s.ownerKey(owner.ID, id))
	require.NoError(t, err)
	require.EqualValues(t, 100, left())

	// Expired reports still make accounting unavailable.
	marker, err := s.kv.Get(ctx, s.prefix+usagePrefix, etcd.WithPrefix())
	require.NoError(t, err)
	require.NotEmpty(t, marker.Kvs)
	_, err = s.kv.Revoke(ctx, etcd.LeaseID(marker.Kvs[0].Lease))
	require.NoError(t, err)
	_, _, err = objects.AvailableQuotasLeft(id, owner.ID)
	require.Error(t, err)
}

// A missing container is only believed at the revision it was read at.
func TestCachedAbsence(t *testing.T) {
	s := catalogStore(t)
	watching(t, s)
	id := cid.ID{1}
	objects := s.Objects(0)
	objects.CacheTTL = time.Minute
	key := objectReadKey([]string{s.containerKey(id), s.tableKey(id)})
	read := func() int64 {
		t.Helper()
		_, _, err := objects.GetPolicy(id)
		require.ErrorIs(t, err, apistatus.ErrContainerNotFound)
		r, ok := s.objectReads.cache.Get(key)
		require.True(t, ok)
		return r.Header.Revision
	}
	first := read()
	unrelatedWrite(t, s)
	require.True(t, s.policy.unchanged(t.Context(), s, first, first+1))
	require.Greater(t, read(), first)
}
