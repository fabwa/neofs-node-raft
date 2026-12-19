package putsvc

import (
	"crypto/sha256"
	"errors"
	"testing"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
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

func TestValidatingTargetWrite(t *testing.T) {
	chunk := []byte("hello")
	writeErr := errors.New("write failed")
	for _, tc := range []struct {
		name     string
		catalog  bool
		quotaErr error
		limit    uint64
		writer   chunkWriter
		wantN    int
		wantErr  error
	}{
		{"success", true, nil, 8, chunkWriter{n: 5}, 5, nil},
		{"partial write", true, nil, 8, chunkWriter{n: 2, err: writeErr}, 2, writeErr},
		{"quota", true, nil, 7, chunkWriter{n: 5}, 0, apistatus.ErrQuotaExceeded},
		{"unavailable usage", true, errors.New("missing report"), 0, chunkWriter{n: 5}, 5, nil},
		{"chain checks after forwarding", false, nil, 7, chunkWriter{n: 5}, 5, apistatus.ErrQuotaExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &testQuotaPolicy{soft: tc.limit, hard: tc.limit, err: tc.quotaErr}
			v := &validatingTarget{
				l: zap.NewNop(), nextTarget: &tc.writer, hash: sha256.New(), quotaLimiter: q,
				payloadSz: 8, writtenPayload: 3, cachedHeader: object.New(cidtest.ID(), usertest.ID()), cachedRepNumber: 1,
			}
			if tc.catalog {
				v.quotaLimiter = catalogQuotas{q}
			}
			n, err := v.Write(chunk)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.wantN, n)
			require.Equal(t, 1, q.calls)
			require.Equal(t, tc.wantN > 0, tc.writer.called)
			if err == nil {
				require.Equal(t, uint64(8), v.writtenPayload)
			}
		})
	}
}
