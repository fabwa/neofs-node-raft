package putsvc

import (
	"crypto/sha256"
	"errors"
	"testing"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type chunkWriter struct {
	called bool
	n      int
	err    error
}

func (s *chunkWriter) WriteHeader(*object.Object) error { return nil }
func (s *chunkWriter) Write([]byte) (int, error)        { s.called = true; return s.n, s.err }
func (s *chunkWriter) Close() (oid.ID, error)           { return oid.ID{}, nil }

type chunkQuotas struct {
	soft  uint64
	hard  uint64
	calls int
}

func (q *chunkQuotas) AvailableQuotasLeft(cid.ID, user.ID) (uint64, uint64, error) {
	q.calls++
	return q.soft, q.hard, nil
}

func TestValidatingTargetWrite(t *testing.T) {
	chunk := []byte("hello")
	writeErr := errors.New("write failed")
	for _, tc := range []struct {
		name    string
		limit   uint64
		writer  chunkWriter
		wantN   int
		wantErr error
	}{
		{"success", 8, chunkWriter{n: 5}, 5, nil},
		{"partial write", 8, chunkWriter{n: 2, err: writeErr}, 2, writeErr},
		{"quota", 7, chunkWriter{n: 5}, 0, apistatus.ErrQuotaExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &chunkQuotas{soft: tc.limit, hard: tc.limit}
			v := &validatingTarget{
				l: zap.NewNop(), nextTarget: &tc.writer, hash: sha256.New(), quotaLimiter: q,
				payloadSz: 8, writtenPayload: 3, cachedHeader: object.New(cidtest.ID(), usertest.ID()), cachedRepNumber: 1,
			}
			n, err := v.Write(chunk)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.wantN, n)
			require.Equal(t, 1, q.calls)
			require.Equal(t, tc.limit >= 8, tc.writer.called)
			if err == nil {
				require.Equal(t, uint64(8), v.writtenPayload)
			}
		})
	}
}
