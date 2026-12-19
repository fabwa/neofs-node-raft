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
	owner  user.ID
	strict bool
	err    error
}

func (p *testQuotaPolicy) EnforceContainerOwnerQuotas() bool { return p.strict }
func (p *testQuotaPolicy) AvailableQuotasLeft(_ cid.ID, owner user.ID) (uint64, uint64, error) {
	p.owner = owner
	return 5, 10, p.err
}
func TestMandatoryQuotaValidation(t *testing.T) {
	owner, writer := usertest.ID(), usertest.ID()
	obj := object.New(cidtest.ID(), writer)
	q := &testQuotaPolicy{err: errors.New("report unavailable")}
	v := validatingTarget{l: zap.NewNop(), quotaLimiter: q, cachedRepNumber: 2}
	v.cachedCnr.SetOwner(owner)
	require.NoError(t, v.checkQuotaLimits(obj, 6))
	require.Equal(t, writer, q.owner)
	q.strict = true
	require.ErrorIs(t, v.checkQuotaLimits(obj, 6), q.err)
	require.Equal(t, owner, q.owner)
	q.err = nil
	require.NoError(t, v.checkQuotaLimits(obj, 5))
	require.ErrorIs(t, v.checkQuotaLimits(obj, 6), apistatus.ErrQuotaExceeded)
}
