package controlplane

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	etcd "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// testEnv returns a variable which integration tests need. Without it they
// skip, except under CI or NEOFS_TEST_REQUIRE_ETCD, where a skip would pass for
// success.
func testEnv(t *testing.T, name, hint string) string {
	t.Helper()
	v := os.Getenv(name)
	switch {
	case v != "":
	case os.Getenv("CI") != "" || os.Getenv("NEOFS_TEST_REQUIRE_ETCD") != "":
		t.Fatalf("%s is required: %s", name, hint)
	default:
		t.Skip(hint)
	}
	return v
}

// newTestStore reserves a distinct prefix on the shared test endpoint.
// Leave the network uninitialized so the netmap test can race first startup.
func newTestStore(t *testing.T) *Store {
	t.Helper()
	endpoint := testEnv(t, "NEOFS_TEST_ETCD", "set NEOFS_TEST_ETCD to a test etcd endpoint")
	kv, err := etcd.New(etcd.Config{Endpoints: []string{endpoint}, DialTimeout: requestTimeout})
	require.NoError(t, err)
	prefix := "/neofs-test/" + uuid.NewString() + "/"
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
		defer cancel()
		_, err := kv.Delete(ctx, prefix, etcd.WithPrefix())
		require.NoError(t, err)
		require.NoError(t, kv.Close())
	})
	return newStore(t.Context(), kv, prefix, NetworkSettings{CleanupThreshold: 3, Duration: time.Hour})
}

func catalogStore(t *testing.T) *Store {
	t.Helper()
	s := newTestStore(t)
	require.NoError(t, s.initNetwork(t.Context()))
	return s
}

// With a compaction or outage between the initial scan and the watch, the
// next scan must find all previously committed deletion markers.
func TestFollowDeletions(t *testing.T) {
	s := catalogStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	before, after := cidtest.ID(), cidtest.ID()
	put := func(id cid.ID) int64 {
		t.Helper()
		r, err := s.kv.Put(ctx, s.prefix+"deleted/"+id.String(), s.id)
		require.NoError(t, err)
		return r.Header.Revision
	}
	put(before)
	seen := make(chan cid.ID, 2)
	done := make(chan error, 1)
	go func() {
		done <- s.FollowDeletions(ctx, func(_ context.Context, id cid.ID) error {
			seen <- id
			return nil
		})
	}()
	expect := func(want cid.ID) {
		select {
		case got := <-seen:
			require.Equal(t, want, got)
		case err := <-done:
			t.Fatalf("watch stopped: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	expect(before)
	rev := put(after)
	expect(after)
	require.False(t, s.floor.accept(rev-1, time.Minute))
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestCatalogIdentityChanged(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	id := cidtest.ID()
	// A cached absence must not authorize removal on a different network.
	_, err := s.Get(id)
	require.ErrorIs(t, err, apistatus.ErrContainerNotFound)
	_, err = s.kv.Put(ctx, s.prefix+identityKey, "another-network")
	require.NoError(t, err)

	objects := s.Objects(time.Minute)
	objects.CacheTTL = time.Minute
	_, err = objects.Get(id)
	require.ErrorIs(t, err, errNetworkChanged)
	_, err = s.Get(id)
	require.ErrorIs(t, err, errNetworkChanged)
	_, err = s.GetEACL(id)
	require.ErrorIs(t, err, errNetworkChanged)
	_, err = s.Epoch()
	require.ErrorIs(t, err, errNetworkChanged)
	err = s.FollowDeletions(ctx, func(context.Context, cid.ID) error {
		t.Fatal("unexpected deletion on another network")
		return nil
	})
	require.ErrorIs(t, err, errNetworkChanged)
}

// Simulate an established connection that stops responding. The next
// invocation succeeds, without needing a live cluster or a network fault.
func TestRetryCatalogRead(t *testing.T) {
	var attempts int
	stall := func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
		attempts++
		if attempts == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		if attempts == 2 {
			return status.Error(codes.Unavailable, "keepalive ping failed")
		}
		r := reply.(*pb.TxnResponse)
		r.Succeeded = true
		r.Header = &pb.ResponseHeader{Revision: 7}
		return nil
	}
	kv, err := etcd.New(etcd.Config{
		Endpoints:   []string{"http://127.0.0.1:1", "http://127.0.0.1:2"},
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(stall)},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = kv.Close() })
	s := &Store{kv: kv, prefix: "/test/"}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r, err := s.read(ctx, etcd.OpGet("key"))
	require.NoError(t, err)
	require.EqualValues(t, 7, r.Header.Revision)
	require.Equal(t, 3, attempts)

	_, err = s.read(ctx, etcd.OpPut("key", "value"))
	require.Error(t, err)
	require.Equal(t, 3, attempts)
}

func TestRevisionFloor(t *testing.T) {
	var f revisionFloor
	require.False(t, f.accept(10, time.Minute))
	start := time.Now().Add(-time.Second)
	f.observe(11, start)
	require.False(t, f.accept(10, time.Minute))
	require.True(t, f.accept(11, time.Minute))
	require.True(t, f.accept(12, time.Minute))
	require.False(t, f.accept(11, time.Minute))
	require.False(t, f.accept(12, time.Millisecond))
	f.observe(14, time.Time{})
	require.False(t, f.accept(13, time.Minute))
	require.False(t, f.accept(14, time.Millisecond))
	f.observe(15, time.Now())
	require.True(t, f.accept(15, time.Minute))
}

func TestWalkContainerIDs(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	prefix := s.prefix + containerPrefix
	ids := []cid.ID{cidtest.ID(), cidtest.ID(), cidtest.ID()}
	for _, id := range ids {
		_, err := s.kv.Put(ctx, s.containerKey(id), "")
		require.NoError(t, err)
	}

	// Remove the entire index after one page. The scan must finish
	// against the original snapshot and return its revision.
	var got []cid.ID
	revision, err := s.walkContainerIDs(ctx, prefix, 0, 1, func(id cid.ID) error {
		got = append(got, id)
		if len(got) == 1 {
			_, err := s.kv.Delete(ctx, prefix, etcd.WithPrefix())
			return err
		}
		return nil
	})
	require.NoError(t, err)
	require.ElementsMatch(t, ids, got)
	page, err := s.kv.Get(ctx, prefix, etcd.WithPrefix(), etcd.WithRev(revision))
	require.NoError(t, err)
	require.Len(t, page.Kvs, len(ids))
}

// A read that arrives after dispatch must not join a response still in
// transit. Hold the first quorum response while the catalog advances.
func TestObjectRevisionAfterDispatch(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	intercept := func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
		rev := calls.Add(1)
		r := reply.(*pb.TxnResponse)
		r.Succeeded = true
		r.Header = &pb.ResponseHeader{Revision: rev}
		if rev == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	kv, err := etcd.New(etcd.Config{
		Endpoints:   []string{"http://127.0.0.1:1"},
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(intercept)},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = kv.Close() })
	s := &Store{ctx: t.Context(), kv: kv}
	first := s.objectRevision()
	<-started
	second := s.objectRevision()
	third := s.objectRevision()
	close(release)

	// The two later readers share one new quorum read.
	check := func(result singleflight.Result, want int64) {
		t.Helper()
		require.NoError(t, result.Err)
		require.Equal(t, want, result.Val)
	}
	check(<-first, 1)
	check(<-second, 2)
	check(<-third, 2)
	require.EqualValues(t, 2, calls.Load())
}

func holdFirstTxn(t *testing.T, s *Store) (<-chan struct{}, chan<- struct{}, *atomic.Int64) {
	t.Helper()
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	hold := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := next(ctx, method, req, reply, cc, opts...)
		if _, ok := req.(*pb.TxnRequest); ok && calls.Add(1) == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return err
	}
	client, err := etcd.New(etcd.Config{Endpoints: s.kv.Endpoints(), DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(hold)}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	s.kv = client
	return started, release, &calls
}

func TestObjectRefresh(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	keys := []string{s.containerKey(cidtest.ID())}
	key := objectReadKey(keys)
	const ttl = time.Minute
	_, err := s.kv.Put(ctx, key, "first")
	require.NoError(t, err)

	started, release, calls := holdFirstTxn(t, s)
	first := s.refreshObject(key, keys, ttl)
	<-started
	second := s.refreshObject(key, keys, ttl)

	// A canceled waiter must leave the shared read running.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = s.readObject(canceled, keys, ttl)
	require.ErrorIs(t, err, context.Canceled)

	// The next poll observes the update while the old response is in flight.
	_, err = s.kv.Put(ctx, key, "second")
	require.NoError(t, err)
	_, err = s.Tick(ctx, time.Now())
	require.NoError(t, err)
	current, err := s.readObject(ctx, keys, ttl)
	close(release)
	require.NoError(t, err)
	require.Equal(t, "second", string(current.Responses[0].GetResponseRange().Kvs[0].Value))
	for _, read := range []<-chan singleflight.Result{first, second} {
		result := <-read
		require.NoError(t, result.Err)
		require.True(t, result.Shared)
	}
	require.EqualValues(t, 3, calls.Load()) // two revisions and the poll

	// A late response for the old revision must never be reused.
	current, err = s.readObject(ctx, keys, ttl)
	require.NoError(t, err)
	require.Equal(t, "second", string(current.Responses[0].GetResponseRange().Kvs[0].Value))
}

// A new PUT must not join a quota read from before its policy check.
func TestUploadQuotasDuringRefresh(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	owner := usertest.User()
	c := catalogContainer(t, owner.ID)
	id, err := s.Put(ctx, c, owner.PublicKeyBytes, catalogSign(t, owner, c.Marshal()), nil, nil, nil, nil, nil)
	require.NoError(t, err)

	started, release, calls := holdFirstTxn(t, s)
	quotas := UploadQuotas{Source: s.Objects(0)}
	done := make(chan error, 1)
	go func() {
		_, _, err := quotas.AvailableQuotasLeft(id, owner.ID)
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("quota read returned early: %v", err)
	}

	_, err = s.kv.Put(ctx, s.prefix+"quotas/users/"+owner.ID.String(), "broken")
	require.NoError(t, err)
	_, _, err = quotas.Source.GetPolicy(id)
	require.NoError(t, err)
	_, _, err = quotas.AvailableQuotasLeft(id, owner.ID)
	close(release)
	require.NoError(t, <-done)
	require.ErrorContains(t, err, "invalid quota")
	// The first read completed last. The policy read already proved
	// that result stale, so refresh it in a single transaction.
	before := calls.Load()
	_, _, err = quotas.AvailableQuotasLeft(id, owner.ID)
	require.ErrorContains(t, err, "invalid quota")
	require.EqualValues(t, 1, calls.Load()-before)
}
