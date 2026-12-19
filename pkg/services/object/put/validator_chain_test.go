package putsvc

import (
	"errors"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/util"
	objectcore "github.com/nspcc-dev/neofs-node/pkg/core/object"
	containertest "github.com/nspcc-dev/neofs-sdk-go/container/test"
	sessionv2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
)

type unavailableNames struct {
	objectcore.FSChain
	err error
}

func (n unavailableNames) HasUserInNNS(string, util.Uint160) (bool, error) {
	return false, n.err
}

func TestFormatValidatorWithoutContainerClient(t *testing.T) {
	cluster := newTestClusterForRepPolicy(t, 1, 1, 1)
	unavailable := errors.New("name resolution unavailable")
	svc := NewService(&cluster.nodeNetworks[0], nil, nil, nil,
		WithNetworkState(&cluster.nodeNetworks[0]),
		WithContainerSource(mockContainer(containertest.Container())),
		WithFormatValidatorChain(unavailableNames{err: unavailable}),
		WithMaxSizeSource(mockMaxSize(maxObjectSize)),
	)
	owner := usertest.User()
	obj := newSignedRegularObject(t, owner, owner.ID)
	require.NoError(t, svc.VerifyObjectHeader(t.Context(), obj))

	token := newSessionTokenV2(t, obj.GetContainerID(), owner, nil, []sessionv2.Verb{sessionv2.VerbObjectPut})
	require.NoError(t, token.AddSubject(sessionv2.NewTargetNamed("holder.neofs")))
	require.NoError(t, token.Sign(owner))
	obj.SetSessionTokenV2(token)
	require.NoError(t, obj.SetVerificationFields(usertest.User()))
	require.ErrorIs(t, svc.VerifyObjectHeader(t.Context(), obj), unavailable)
}
