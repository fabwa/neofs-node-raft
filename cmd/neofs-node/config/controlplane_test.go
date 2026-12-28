package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestControlPlane(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`control_plane:
  endpoints: ["http://127.0.0.1:2379"]
  magic: 42
  epoch_duration: 10s
  object_grace_period: 30s
  max_object_size: 8388608
  tombstone_lifetime: 604800
`), 0600))
	cfg, err := New(WithConfigFile(path))
	require.NoError(t, err)
	p := cfg.ControlPlane
	require.EqualValues(t, 3, p.CleanupThreshold)
	require.Equal(t, 10*time.Second, p.EpochDuration)
	require.Equal(t, 30*time.Second, p.ObjectGracePeriod)
	require.NoError(t, p.Validate())
	p.CacheTTL = -time.Second
	require.Error(t, p.Validate())
	p.CacheTTL = 0
	p.QuotaCacheTTL = -time.Second
	require.Error(t, p.Validate())
	p.QuotaCacheTTL = 0
	p.ObjectGracePeriod = -time.Second
	require.Error(t, p.Validate())
	p.ObjectGracePeriod = 0
	p.MaxRequestBytes = -1
	require.Error(t, p.Validate())
	p.MaxRequestBytes = 0
	require.NoError(t, p.Validate())
	for _, ep := range []string{"", "https://example.com:2379", "http://example.com:2379", "http://localhost:2379", "http://127.0.0.1:0", "http://127.0.0.1:99999", "http://127.0.0.1:2379/abc", "http://foo@127.0.0.1:2379", "tcp://127.0.0.1:2379"} {
		bad := p
		bad.Endpoints = []string{ep}
		require.Error(t, bad.Validate(), ep)
	}
	p.Endpoints = []string{"https://host:2379"}
	p.CA = "ca.pem"
	require.Error(t, p.Validate())
	p.Cert, p.Key = "cert.pem", "key.pem"
	require.NoError(t, p.Validate())
	p.EpochDuration = time.Millisecond
	require.Error(t, p.Validate())
}

func TestDisableCandidateCleanup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`control_plane:
  endpoints: ["http://127.0.0.1:2379"]
  cleanup_threshold: 0
`), 0600))
	cfg, err := New(WithConfigFile(path))
	require.NoError(t, err)
	require.Zero(t, cfg.ControlPlane.CleanupThreshold)
}
