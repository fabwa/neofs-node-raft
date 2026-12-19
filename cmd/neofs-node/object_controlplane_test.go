package main

import (
	"context"
	"testing"

	icrypto "github.com/nspcc-dev/neofs-node/internal/crypto"
	"github.com/nspcc-dev/neofs-node/pkg/controlplane"
	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
)

func TestPrivateObjectSettings(t *testing.T) {
	var c cfg
	c.plane = new(controlplane.Store)
	c.networkState = newNetworkState(nil, 42)
	c.networkState.epoch.Store(17)
	var nm netmap.NetMap
	nm.SetEpoch(17)
	nm.SetVersion(5)
	c.netMap.Store(nm)
	c.networkState.epochDuration.Store(10)
	info, err := c.GetNetworkInfo()
	require.NoError(t, err)
	require.EqualValues(t, 17, info.CurrentEpoch())
	require.EqualValues(t, 5, info.NetmapVersion())

	size, err := c.MaxObjectSize()
	require.NoError(t, err)
	require.Equal(t, c.plane.MaxObjectSize(), size)

	initPaymentChecker(&c)
	require.True(t, c.containerPayments.PaymentsDisabled())
	c.containerPayments.resetCache()
	epoch, err := c.containerPayments.UnpaidSince(cid.ID{})
	require.NoError(t, err)
	require.Equal(t, int64(-1), epoch)

	keys, err := (&innerRingFetcherWithNotary{cfg: &c}).InnerRingKeys()
	require.NoError(t, err)
	require.Empty(t, keys)
	_, err = c.GetEpochBlock(1)
	require.Error(t, err)
	_, err = c.GetEpochBlockByTime(1)
	require.Error(t, err)
}

func TestPrivateObjectAuthentication(t *testing.T) {
	var c cfg
	c.plane = new(controlplane.Store)
	auth := struct {
		*fsChainForObjects
		*cfg
	}{&fsChainForObjects{FSChain: c.plane}, &c}

	owner := usertest.User()
	obj := object.New(cidtest.ID(), owner.ID)
	require.NoError(t, obj.SetVerificationFields(owner))
	require.NoError(t, icrypto.AuthenticateObject(*obj, auth, nil, nil))

	sig := neofscrypto.NewSignatureFromRawKey(neofscrypto.N3, []byte{1}, nil)
	obj.SetSignature(&sig)
	require.ErrorContains(t, icrypto.AuthenticateObject(*obj, auth, nil, nil), "get FS chain height")
}

type privateObjectClient struct{ clientcore.MultiAddressClient }

func (p *privateObjectClient) Get(context.Context, netmap.NodeInfo) (clientcore.MultiAddressClient, error) {
	return p, nil
}

func TestObjectClientWithoutReputation(t *testing.T) {
	peer := new(privateObjectClient)
	constructor := coreClientConstructor{basicConstructor: peer}
	got, err := constructor.Get(t.Context(), netmap.NodeInfo{})
	require.NoError(t, err)
	require.Same(t, peer, got)
}
