package putsvc

import (
	"errors"
	"testing"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type testQuotaPolicy struct {
	owner      user.ID
	soft, hard uint64
	calls      int
	err        error
}

type catalogQuotas struct{ *testQuotaPolicy }

func (catalogQuotas) EnforceContainerOwnerQuotas() bool { return true }

func (p *testQuotaPolicy) AvailableQuotasLeft(_ cid.ID, owner user.ID) (uint64, uint64, error) {
	p.calls++
	p.owner = owner
	return p.soft, p.hard, p.err
}

func TestContainerOwnerQuotas(t *testing.T) {
	owner, writer := usertest.ID(), usertest.ID()
	obj := object.New(cidtest.ID(), writer)
	q := &testQuotaPolicy{soft: 5, hard: 10, err: errors.New("report unavailable")}
	v := validatingTarget{l: zap.NewNop(), quotaLimiter: q, cachedRepNumber: 2}
	v.cachedCnr.SetOwner(owner)
	require.NoError(t, v.checkQuotaLimits(obj, 6))
	require.Equal(t, writer, q.owner)
	v.quotaLimiter = catalogQuotas{q}
	require.NoError(t, v.checkQuotaLimits(obj, 6))
	require.Equal(t, owner, q.owner)
	q.err = nil
	require.NoError(t, v.checkQuotaLimits(obj, 5))
	require.ErrorIs(t, v.checkQuotaLimits(obj, 6), apistatus.ErrQuotaExceeded)
}
