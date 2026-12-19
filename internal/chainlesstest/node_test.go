// Package chainlesstest tests the storage node over the public NeoFS API.
package chainlesstest

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"fmt"
	"io"
	randv2 "math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	"github.com/nspcc-dev/neofs-sdk-go/client"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	"github.com/nspcc-dev/neofs-sdk-go/container/acl"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/metadata"
)

type node struct {
	dir, addr, bin string
	client         *client.Client
	cmd            *exec.Cmd
	log            bytes.Buffer
	done           chan error
}

func newNode(t *testing.T, bin, endpoint string, magic uint32) *node {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	n := &node{bin: bin, addr: ln.Addr().String(), dir: t.TempDir()}
	require.NoError(t, ln.Close())
	w, err := wallet.NewWallet(filepath.Join(n.dir, "wallet.json"))
	require.NoError(t, err)
	defer w.Close()
	w.Scrypt.N = 1024 // Short-lived test accounts.
	require.NoError(t, w.CreateAccount("test", "password"))
	cfg := fmt.Sprintf(`
logger:
  level: warn
node:
  wallet:
    path: wallet.json
    address: %q
    password: password
  addresses: [%q]
  attributes: ["Price:1"]
grpc:
  - endpoint: %q
control_plane:
  endpoints: [%q]
  magic: %d
  epoch_duration: 2s
  max_object_size: 8388608
  tombstone_lifetime: 604800
storage:
  shards:
    - metabase:
        path: meta
      blobstor:
        type: fstree
        path: blob
`, w.Accounts[0].Address, n.addr, n.addr, endpoint, magic)
	require.NoError(t, os.WriteFile(filepath.Join(n.dir, "node.yaml"), []byte(cfg), 0600))
	t.Cleanup(func() {
		n.stop(t)
		if t.Failed() {
			t.Logf("%s\n%s", n.addr, n.log.String())
		}
	})
	n.start(t)
	return n
}

func (n *node) start(t *testing.T) {
	t.Helper()
	cmd := exec.Command(n.bin, "-config", "node.yaml")
	cmd.Dir, cmd.Stdout, cmd.Stderr = n.dir, &n.log, &n.log
	// Do not inherit host storage, wallet or endpoint overrides.
	cmd.Env = []string{}
	require.NoError(t, cmd.Start())
	n.cmd, n.done = cmd, make(chan error, 1)
	go func() { n.done <- cmd.Wait() }()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
		select {
		case err := <-n.done:
			n.cmd = nil
			t.Fatalf("node exited during startup: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		c, err := client.New(client.PrmInit{})
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err = c.DialEndpoint(ctx, n.addr)
		cancel()
		if err == nil {
			n.client = c
			return
		}
	}
	t.Fatal("node startup timed out")
}

func (n *node) stop(t *testing.T) {
	t.Helper()
	if n.cmd == nil {
		return
	}
	if n.client != nil {
		_ = n.client.Close()
		n.client = nil
	}
	_ = n.cmd.Process.Signal(os.Interrupt)
	select {
	case err := <-n.done:
		if err != nil {
			t.Errorf("node shutdown: %v", err)
		}
	case <-time.After(10 * time.Second):
		_ = n.cmd.Process.Kill()
		t.Errorf("node shutdown timed out: %v", <-n.done)
	}
	n.cmd = nil
}

// TestStorageNodes runs two independent processes with persistent shards. Set
// NEOFS_TEST_ETCD to a local test endpoint and optionally NEOFS_TEST_NODE to
// a prebuilt neofs-node executable.
func TestStorageNodes(t *testing.T) {
	endpoint := os.Getenv("NEOFS_TEST_ETCD")
	if endpoint == "" {
		t.Skip("set NEOFS_TEST_ETCD to a local etcd endpoint")
	}
	bin := os.Getenv("NEOFS_TEST_NODE")
	if bin == "" {
		bin = filepath.Join(t.TempDir(), "neofs-node")
		out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../../cmd/neofs-node").CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	bin, err := filepath.Abs(bin)
	require.NoError(t, err)

	magic := randv2.Uint32() | 1
	prefix := fmt.Sprintf("/neofs/v1/%d/", magic)
	kv, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = kv.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	// Atomically reserve a completely unused namespace. Cleanup must still own
	// the reservation before it can delete any data.
	marker, token := prefix+"test-owner", uuid.NewString()
	res, err := kv.Txn(ctx).If(clientv3.Compare(clientv3.Version(prefix).WithPrefix(), "=", 0)).
		Then(clientv3.OpPut(marker, token)).Commit()
	require.NoError(t, err)
	require.True(t, res.Succeeded, "test network already exists")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		res, err := kv.Txn(ctx).If(clientv3.Compare(clientv3.Value(marker), "=", token)).
			Then(clientv3.OpDelete(prefix, clientv3.WithPrefix())).Commit()
		require.NoError(t, err)
		require.True(t, res.Succeeded, "test network ownership changed")
	})
	a := newNode(t, bin, endpoint, magic)
	b := newNode(t, bin, endpoint, magic)
	waitForMap := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			x, err := a.client.NetMapSnapshot(ctx, client.PrmNetMapSnapshot{})
			if err != nil || len(x.Nodes()) != 2 {
				return false
			}
			y, err := b.client.NetMapSnapshot(ctx, client.PrmNetMapSnapshot{})
			return err == nil && len(y.Nodes()) == 2 && x.Version() == y.Version()
		}, 15*time.Second, 100*time.Millisecond)
	}
	waitForMap()
	info, err := a.client.NetworkInfo(ctx, client.PrmNetworkInfo{})
	require.NoError(t, err)
	require.EqualValues(t, magic, info.MagicNumber())
	require.EqualValues(t, 8388608, info.MaxObjectSize())

	signer := func() user.Signer {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		return user.NewAutoIDSignerRFC6979(*key)
	}
	owner, other := signer(), signer()
	var policy netmap.PlacementPolicy
	require.NoError(t, policy.DecodeString("REP 2"))
	var cnr container.Container
	cnr.Init()
	cnr.SetOwner(owner.UserID())
	var domain container.Domain
	domain.SetName("archive")
	cnr.WriteDomain(domain)
	cnr.SetBasicACL(acl.PublicROExtended)
	cnr.SetPlacementPolicy(policy)
	_, err = a.client.ContainerPut(ctx, cnr, other, client.PrmContainerPut{})
	require.Error(t, err)
	id, err := a.client.ContainerPut(ctx, cnr, owner, client.PrmContainerPut{})
	require.NoError(t, err)
	ids, err := b.client.ContainerList(ctx, owner.UserID(), client.PrmContainerList{})
	require.NoError(t, err)
	require.Contains(t, ids, id)
	lookup := func(name string) []cid.ID {
		t.Helper()
		query := metadata.AppendToOutgoingContext(ctx, "neofs-container-domain", name)
		ids, err := b.client.ContainerList(query, user.ID{}, client.PrmContainerList{})
		require.NoError(t, err)
		return ids
	}
	require.Equal(t, []cid.ID{id}, lookup("archive.container"))
	require.Empty(t, lookup("missing.container"))
	got, err := b.client.ContainerGet(ctx, id, client.PrmContainerGet{})
	require.NoError(t, err)
	require.Equal(t, owner.UserID(), got.Owner())
	table := eacl.NewTableForContainer(id, []eacl.Record{
		eacl.ConstructRecord(eacl.ActionDeny, eacl.OperationGet, []eacl.Target{eacl.NewTargetByRole(eacl.RoleOthers)}),
	})
	var setACL client.PrmContainerSetEACL
	setACL.AttachContainerRevision(got.Revision())
	require.Error(t, b.client.ContainerSetEACL(ctx, table, other, setACL))
	require.NoError(t, b.client.ContainerSetEACL(ctx, table, owner, setACL))
	require.ErrorIs(t, a.client.ContainerSetEACL(ctx, table, owner, setACL), apistatus.ErrContainerRevisionMismatch)
	require.Error(t, b.client.ContainerDelete(ctx, id, other, client.PrmContainerDelete{}))
	readTable, err := a.client.ContainerEACL(ctx, id, client.PrmContainerEACL{})
	require.NoError(t, err)
	require.Equal(t, table.Marshal(), readTable.Marshal())

	payload := []byte("replicated through the NeoFS API")
	obj := object.New(id, owner.UserID())
	obj.SetPayload(payload)
	obj.SetPayloadSize(uint64(len(payload)))
	obj.SetCreationEpoch(info.CurrentEpoch())
	require.NoError(t, obj.SetVerificationFields(owner))
	w, err := a.client.ObjectPutInit(ctx, *obj, owner, client.PrmObjectPutInit{})
	require.NoError(t, err)
	_, err = w.Write(payload)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	oid := w.GetResult().StoredObjectID()
	require.Equal(t, obj.GetID(), oid)
	readLocal := func(n *node) {
		t.Helper()
		var prm client.PrmObjectGet
		prm.MarkLocal()
		hdr, r, err := n.client.ObjectGetInit(ctx, id, oid, owner, prm)
		require.NoError(t, err)
		defer r.Close()
		require.Equal(t, oid, hdr.GetID())
		data, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, payload, data)
	}
	// The container allows public reads, but its eACL denies GET by others.
	_, _, err = b.client.ObjectGetInit(ctx, id, oid, other, client.PrmObjectGet{})
	require.ErrorIs(t, err, apistatus.ErrObjectAccessDenied)
	_, err = b.client.ObjectDelete(ctx, id, oid, other, client.PrmObjectDelete{})
	require.ErrorIs(t, err, apistatus.ErrObjectAccessDenied)
	readLocal(a)
	a.stop(t)
	readLocal(b)
	a.start(t)
	waitForMap()
	readLocal(a)

	_, err = b.client.ObjectDelete(ctx, id, oid, owner, client.PrmObjectDelete{})
	require.NoError(t, err)
	_, err = a.client.ObjectHead(ctx, id, oid, owner, client.PrmObjectHead{})
	require.ErrorIs(t, err, apistatus.ErrObjectAlreadyRemoved)
	require.NoError(t, a.client.ContainerDelete(ctx, id, owner, client.PrmContainerDelete{}))
	_, err = b.client.ContainerGet(ctx, id, client.PrmContainerGet{})
	require.ErrorIs(t, err, apistatus.ErrContainerNotFound)
}
