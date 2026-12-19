package main

import (
	"context"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neofs-node/cmd/neofs-node/config"
	"github.com/nspcc-dev/neofs-node/pkg/util/state"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

func TestBindControlPlane(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	db, err := state.NewPersistentStorage(path, false)
	require.NoError(t, err)
	require.NoError(t, bindControlPlane(db, nil, "original"))
	require.NoError(t, db.Close())

	db, err = state.NewPersistentStorage(path, false)
	require.NoError(t, err)
	defer db.Close()
	binding, err := db.Bytes(controlPlaneIDKey)
	require.NoError(t, err)
	require.NoError(t, bindControlPlane(db, binding, "original"))
	require.Error(t, bindControlPlane(db, binding, "different"))
	stored, err := db.Bytes(controlPlaneIDKey)
	require.NoError(t, err)
	require.Equal(t, "original", string(stored))
}

type emptyCatalog struct{ pb.UnimplementedKVServer }

func (*emptyCatalog) Txn(context.Context, *pb.TxnRequest) (*pb.TxnResponse, error) {
	return &pb.TxnResponse{
		Header:    &pb.ResponseHeader{Revision: 1},
		Succeeded: true,
		Responses: []*pb.ResponseOp{{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{}}}},
	}, nil
}

func TestControlPlaneDuringShutdown(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	pb.RegisterKVServer(srv, new(emptyCatalog))
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(lis) }()

	var c cfg
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c.ctx, c.log, c.wg = ctx, zap.NewNop(), new(sync.WaitGroup)
	c.appCfg = &config.Config{ControlPlane: config.ControlPlane{
		Endpoints: []string{lis.Addr().String()}, EpochDuration: time.Minute,
	}}
	key, err := keys.NewPrivateKey()
	require.NoError(t, err)
	b := initControlPlane(&c, key)

	// A draining gRPC handler must still be able to check the container.
	var lookupErr error
	c.onShutdown(func() { _, lookupErr = b.cnrSrc.Get(cid.ID{}) })
	cancel()
	shutdown(&c)
	require.ErrorIs(t, lookupErr, apistatus.ErrContainerNotFound)
	_, err = b.cnrSrc.Get(cid.ID{})
	require.ErrorIs(t, err, context.Canceled)
}
