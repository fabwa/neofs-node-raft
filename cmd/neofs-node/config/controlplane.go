package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"
)

// ControlPlane configures a private network backed by etcd. All storage
// nodes in the network must agree on the network parameters.
type ControlPlane struct {
	Endpoints         []string      `mapstructure:"endpoints"`
	Magic             uint32        `mapstructure:"magic"`
	CacheTTL          time.Duration `mapstructure:"cache_ttl"`
	QuotaCacheTTL     time.Duration `mapstructure:"quota_ttl"`
	ObjectGracePeriod time.Duration `mapstructure:"object_grace_period"`
	EpochDuration     time.Duration `mapstructure:"epoch_duration"`
	CleanupThreshold  uint64        `mapstructure:"cleanup_threshold"`
	MaxObjectSize     uint64        `mapstructure:"max_object_size"`
	TombstoneLifetime uint64        `mapstructure:"tombstone_lifetime"`
	MaxRequestBytes   int           `mapstructure:"max_request_bytes"`
	CA                string        `mapstructure:"ca"`
	Cert              string        `mapstructure:"cert"`
	Key               string        `mapstructure:"key"`
}

// Validate requires mutual TLS except for local development clusters.
func (p ControlPlane) Validate() error {
	if len(p.Endpoints) == 0 || p.Magic == 0 || p.MaxObjectSize == 0 || p.TombstoneLifetime == 0 {
		return errors.New("control_plane requires endpoints, magic, max_object_size and tombstone_lifetime")
	}
	if p.CacheTTL < 0 || p.QuotaCacheTTL < 0 {
		return errors.New("control_plane cache durations cannot be negative")
	}
	if p.ObjectGracePeriod < 0 {
		return errors.New("control_plane.object_grace_period cannot be negative")
	}
	if p.EpochDuration < time.Second || p.EpochDuration%time.Second != 0 {
		return errors.New("control_plane.epoch_duration must be a positive whole number of seconds")
	}
	if p.MaxRequestBytes < 0 {
		return errors.New("control_plane.max_request_bytes cannot be negative")
	}
	secure := p.CA != "" || p.Cert != "" || p.Key != ""
	if secure && (p.CA == "" || p.Cert == "" || p.Key == "") {
		return errors.New("control_plane requires ca, cert and key together")
	}
	for i, ep := range p.Endpoints {
		u, err := url.Parse(ep)
		if err != nil || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Hostname() == "" {
			return fmt.Errorf("invalid control_plane endpoint %d", i)
		}
		port, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || port == 0 {
			return fmt.Errorf("invalid control_plane port at endpoint %d", i)
		}
		if secure && u.Scheme == "https" {
			continue
		}
		if !secure && u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback() {
			continue
		}
		return fmt.Errorf("control_plane endpoint %d requires HTTPS and mutual TLS outside loopback", i)
	}
	return nil
}
