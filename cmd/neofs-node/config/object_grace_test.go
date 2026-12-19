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
		name string
		body string
		want time.Duration
	}{
		{"no catalog", "{}", 0},
		{"default", endpoints, time.Minute},
		{"strict", endpoints + "  object_grace_period: 0s\n", 0},
		{"custom", endpoints + "  object_grace_period: 25s\n", 25 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(path, []byte(tc.body), 0600))
			cfg, err := New(WithConfigFile(path))
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.ControlPlane.ObjectGracePeriod)
		})
	}
}
