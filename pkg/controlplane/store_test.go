package controlplane

import (
	"context"
	"testing"
	"time"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/stretchr/testify/require"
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
