package controlplane

import (
	"context"
	"testing"
	"time"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	etcd "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

// With a compaction or outage between the initial scan and the watch, the
// next scan must find all previously committed deletion markers.
func TestFollowDeletions(t *testing.T) {
	s := catalogStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	before, after := cidtest.ID(), cidtest.ID()
	put := func(id cid.ID) {
		_, err := s.kv.Put(ctx, s.prefix+"deleted/"+id.String(), s.id)
		require.NoError(t, err)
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
	put(after)
	expect(after)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestCatalogIdentityChanged(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	id := cidtest.ID()
	_, err := s.kv.Put(ctx, s.prefix+identityKey, "another-network")
	require.NoError(t, err)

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
	s := newStore(t.Context(), kv, "/test")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r, err := s.read(ctx, etcd.OpGet("key"))
	require.NoError(t, err)
	require.EqualValues(t, 7, r.Header.Revision)
	require.Equal(t, 2, attempts)

	_, err = s.read(ctx, etcd.OpPut("key", "value"))
	require.Error(t, err)
	require.Equal(t, 2, attempts)
}
