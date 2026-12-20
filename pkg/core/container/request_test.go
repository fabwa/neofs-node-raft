package containercore

import (
	"sync"
	"sync/atomic"
	"testing"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/stretchr/testify/require"
)

type countingPolicySource struct {
	reads atomic.Int32
}

func (s *countingPolicySource) GetPolicy(cid.ID) (container.Container, []byte, error) {
	s.reads.Add(1)
	return container.Container{}, []byte("malformed"), nil
}

func TestRequestPolicy(t *testing.T) {
	var src countingPolicySource
	id := cidtest.ID()
	ctx := WithPolicySource(t.Context(), &src)
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			if _, err := Get(ctx, nil, id); err != nil {
				t.Error(err)
			}
		})
	}
	readers.Wait()

	// A malformed ACL must not be treated as an absent ACL.
	_, err := GetEACL(ctx, nil, id)
	require.Error(t, err)
	require.NotErrorIs(t, err, apistatus.ErrEACLNotFound)
	require.EqualValues(t, 1, src.reads.Load())
}
