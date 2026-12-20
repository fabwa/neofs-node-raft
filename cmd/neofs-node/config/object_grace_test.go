package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestObjectGracePeriod(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	const endpoints = "control_plane:\n  endpoints: [\"http://127.0.0.1:2379\"]\n"
	for _, tc := range []struct {
		name                 string
		body                 string
		grace, policy, quota time.Duration
	}{
		{"no catalog", "{}", 0, 0, 0},
		{"default", endpoints, time.Minute, 15 * time.Second, 10 * time.Minute},
		{"strict", endpoints + "  object_grace_period: 0s\n", 0, 0, 0},
		{"custom", endpoints + "  object_grace_period: 25s\n  cache_ttl: 3s\n  quota_ttl: 5s\n", 25 * time.Second, 3 * time.Second, 5 * time.Second},
		{"no cache", endpoints + "  cache_ttl: 0s\n  quota_ttl: 0s\n", time.Minute, 0, 0},
		{"no fallback", endpoints + "  object_grace_period: 0s\n  cache_ttl: 3s\n", 0, 3 * time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(path, []byte(tc.body), 0600))
			cfg, err := New(WithConfigFile(path))
			require.NoError(t, err)
			require.Equal(t, tc.grace, cfg.ControlPlane.ObjectGracePeriod)
			require.Equal(t, tc.policy, cfg.ControlPlane.CacheTTL)
			require.Equal(t, tc.quota, cfg.ControlPlane.QuotaCacheTTL)
		})
	}
}
