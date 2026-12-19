package controlplane

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
	etcd "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

type quorumMember struct {
	name, endpoint, peer, dir string
	cmd                       *exec.Cmd
	client                    *etcd.Client
}

func (m *quorumMember) stop() {
	if m.cmd != nil {
		_ = m.cmd.Process.Kill()
		_ = m.cmd.Wait()
		m.cmd = nil
	}
}

func TestEtcdQuorum(t *testing.T) {
	bin := os.Getenv("NEOFS_TEST_ETCD_BIN")
	if bin == "" {
		t.Skip("set NEOFS_TEST_ETCD_BIN to a local etcd binary")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	// Keep the six addresses reserved until the bootstrap configuration is complete.
	var listeners []net.Listener
	address := func() string {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		listeners = append(listeners, l)
		t.Cleanup(func() { _ = l.Close() })
		return "http://" + l.Addr().String()
	}
	members := make([]*quorumMember, 3)
	var cluster []string
	for i := range members {
		m := &quorumMember{name: fmt.Sprintf("member%d", i), endpoint: address(), peer: address(), dir: t.TempDir()}
		members[i] = m
		cluster = append(cluster, m.name+"="+m.peer)
		t.Cleanup(m.stop)
	}
	for _, l := range listeners {
		require.NoError(t, l.Close())
	}

	token := uuid.NewString()
	start := func(m *quorumMember) {
		t.Helper()
		cmd := exec.CommandContext(ctx, bin,
			"--name", m.name, "--data-dir", filepath.Join(m.dir, "data"),
			"--listen-client-urls", m.endpoint, "--advertise-client-urls", m.endpoint,
			"--listen-peer-urls", m.peer, "--initial-advertise-peer-urls", m.peer,
			"--initial-cluster", strings.Join(cluster, ","), "--initial-cluster-token", token,
			"--log-level", "error")
		// In particular, never inherit ETCD_* discovery or proxy settings.
		cmd.Env = []string{"NO_PROXY=*"}
		cmd.Stderr = os.Stderr
		require.NoError(t, cmd.Start())
		m.cmd = cmd
	}
	for _, m := range members {
		start(m)
		cli, err := etcd.New(etcd.Config{Endpoints: []string{m.endpoint}, DialTimeout: time.Second, Logger: zap.NewNop()})
		require.NoError(t, err)
		m.client = cli
		t.Cleanup(func() { _ = cli.Close() })
	}

	status := func(m *quorumMember) (*etcd.StatusResponse, error) {
		call, done := context.WithTimeout(ctx, 500*time.Millisecond)
		defer done()
		return m.client.Status(call, m.endpoint)
	}
	// Only stop a leader after every live member reports the same leader.
	leader := func() *quorumMember {
		t.Helper()
		deadline := time.Now().Add(12 * time.Second)
		for ctx.Err() == nil && time.Now().Before(deadline) {
			var elected *quorumMember
			var id uint64
			consistent := true
			for _, m := range members {
				if m.cmd == nil {
					continue
				}
				st, err := status(m)
				if err != nil || st.Leader == 0 || (id != 0 && id != st.Leader) {
					consistent = false
					break
				}
				id = st.Leader
				if st.Header.MemberId == id {
					elected = m
				}
			}
			if consistent && elected != nil {
				return elected
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal("live etcd members failed to agree on a leader")
		return nil
	}

	owner := usertest.User()
	stores := make(map[*quorumMember]*Store)
	store := func(m *quorumMember) *Store { return stores[m] }
	write := func(call context.Context, m *quorumMember, c container.Container) (cid.ID, error) {
		return store(m).Put(call, c, owner.PublicKeyBytes, catalogSign(t, owner, c.Marshal()), nil, nil, nil, nil, nil)
	}
	commit := func(m *quorumMember) cid.ID {
		t.Helper()
		call, done := context.WithTimeout(ctx, 5*time.Second)
		defer done()
		id, err := write(call, m, catalogContainer(t, owner.ID))
		require.NoError(t, err)
		return id
	}
	first := leader()
	for _, m := range members {
		stores[m] = newStore(ctx, m.client, "/test/"+token)
		require.NoError(t, stores[m].initNetwork(ctx, time.Hour))
	}
	before := commit(first)
	t.Log("stopping leader", first.name)
	first.stop()
	second := leader()
	got, err := store(second).Get(before)
	require.NoError(t, err)
	require.Equal(t, owner.ID, got.Owner())
	after := commit(second)
	t.Log("stopping replacement leader", second.name)
	second.stop()

	var minority *quorumMember
	for _, m := range members {
		if m.cmd != nil {
			minority = m
		}
	}
	require.Eventually(t, func() bool {
		st, err := status(minority)
		return err == nil && st.Leader == 0
	}, 5*time.Second, 100*time.Millisecond)
	attempt := catalogContainer(t, owner.ID)
	call, done := context.WithTimeout(ctx, 1500*time.Millisecond)
	_, err = write(call, minority, attempt)
	done()
	require.ErrorIs(t, err, context.DeadlineExceeded, "a minority must not acknowledge writes")
	require.NoError(t, ctx.Err())
	t.Log("minority write returned", err)

	// A timeout alone does not say whether a proposal will eventually commit.
	// After recovery all members must agree, including on the attempted write.
	start(first)
	start(second)
	restored := leader()
	recovered := commit(restored)
	expected, err := store(restored).List(owner.ID)
	require.NoError(t, err)
	committed := []cid.ID{before, after, recovered}
	attemptedID := cid.NewFromMarshalledContainer(attempt.Marshal())
	if slices.Contains(expected, attemptedID) {
		t.Log("timed-out write committed after quorum returned")
		committed = append(committed, attemptedID)
	} else {
		t.Log("timed-out write absent after recovery")
	}
	require.ElementsMatch(t, committed, expected)
	for _, m := range members {
		ids, err := store(m).List(owner.ID)
		require.NoError(t, err)
		require.Equal(t, expected, ids)
		for _, id := range ids {
			c, err := store(m).Get(id)
			require.NoError(t, err)
			require.Equal(t, owner.ID, c.Owner())
			require.EqualValues(t, 1, c.Revision())
		}
	}
}
