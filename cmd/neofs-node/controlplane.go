package main

import (
	"context"
	"errors"
	"math/big"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neofs-node/pkg/controlplane"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	netmapEvent "github.com/nspcc-dev/neofs-node/pkg/morph/event/netmap"
	"github.com/nspcc-dev/neofs-node/pkg/util/state"
	"go.etcd.io/etcd/client/pkg/v3/transport"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	etcdDialTimeout = 5 * time.Second
	// Detect an unresponsive endpoint even if TCP has not closed the connection.
	etcdKeepAliveInterval = 10 * time.Second
	etcdKeepAliveTimeout  = 2 * time.Second
)

var controlPlaneIDKey = []byte("control_plane_id")

// A new or misdirected catalog must never make existing containers appear
// deleted to the policer, even if the network magic was reused.
func bindControlPlane(db *state.PersistentStorage, binding []byte, id string) error {
	if binding == nil {
		return db.SetBytes(controlPlaneIDKey, []byte(id))
	}
	if string(binding) != id {
		return errors.New("storage node state belongs to another etcd catalog")
	}
	return nil
}

func initControlPlane(c *cfg, key *keys.PrivateKey) basics {
	settings := c.appCfg.ControlPlane
	clientConfig := clientv3.Config{
		Endpoints:            settings.Endpoints,
		Logger:               c.log.Named("etcd"),
		DialTimeout:          etcdDialTimeout,
		DialKeepAliveTime:    etcdKeepAliveInterval,
		DialKeepAliveTimeout: etcdKeepAliveTimeout,
	}
	controlplane.ConfigureRequestLimit(&clientConfig, settings.MaxRequestBytes)
	if settings.CA != "" {
		info := transport.TLSInfo{TrustedCAFile: settings.CA, CertFile: settings.Cert, KeyFile: settings.Key}
		var err error
		clientConfig.TLS, err = info.ClientConfig()
		fatalOnErrDetails("etcd TLS", err)
	}
	kv, err := clientv3.New(clientConfig)
	fatalOnErrDetails("create etcd client", err)
	// The signal context ends before gRPC drains. Keep catalog requests alive
	// until the API closers have finished and the client is closed.
	c.onShutdown(func() { _ = kv.Close() })
	plane, err := controlplane.Open(kv.Ctx(), kv, controlplane.NetworkSettings{
		Magic:             settings.Magic,
		Duration:          settings.EpochDuration,
		MaxObjectSize:     settings.MaxObjectSize,
		TombstoneLifetime: settings.TombstoneLifetime,
		CleanupThreshold:  settings.CleanupThreshold,
	}, controlplane.WithLogger(c.log), controlplane.WithMaxRequestBytes(settings.MaxRequestBytes))
	fatalOnErrDetails("open control plane", err)
	ns := newNetworkState(c.log, uint64(settings.Magic))
	ns.updateEpochDuration(uint64(settings.EpochDuration / time.Second))
	objects := plane.Objects(settings.ObjectGracePeriod)
	// Match upstream policy caching for comparable object reads. Checking
	// quorum on every request would pick up remote ACL changes sooner.
	objects.CacheTTL = settings.CacheTTL
	return basics{
		plane:        plane,
		key:          key,
		binPublicKey: key.PublicKey().Bytes(),
		networkState: ns,
		cnrSrc:       objects,
		eaclSrc:      objects,
		netMapSource: newCachedNetmapStorage(ns, plane),
	}
}

func (c *cfg) runDeletions(ctx context.Context) {
	for ctx.Err() == nil {
		err := c.plane.FollowDeletions(ctx, c.cfgObject.cfgLocalStorage.localStorage.InhumeContainer)
		if ctx.Err() != nil {
			return
		}
		c.log.Warn("resuming container deletion watch", zap.Error(err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// All nodes may drive the clock. Only the etcd transaction winner publishes
// the next map. Re-read the committed epoch after a lost response or outage.
func (c *cfg) runEpochs(ctx context.Context) {
	// Poll at least four times per epoch, even on short test networks.
	const pollsPerEpoch = 4
	epochDuration := time.Duration(c.networkState.CurrentEpochDuration()) * time.Second
	ticker := time.NewTicker(min(time.Second, epochDuration/pollsPerEpoch))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if err := c.refreshEpoch(ctx, now); err != nil && ctx.Err() == nil {
				c.log.Warn("refresh network epoch", zap.Error(err))
			}
		}
	}
}

func (c *cfg) refreshEpoch(ctx context.Context, now time.Time) error {
	epoch, err := c.plane.Tick(ctx, now)
	if err != nil || epoch <= c.CurrentEpoch() {
		return err
	}
	current, err := c.GetNetworkMap()
	if err != nil {
		return err
	}
	next, err := c.netMapSource.GetNetMapByEpoch(epoch)
	if err != nil {
		return err
	}
	c.handleLocalNodeInfoFromNetwork(c.cacheNetmap(next))
	for _, h := range c.cfgNetmap.subscribers[event.TypeFromString(newEpochNotification)] {
		h(netmapEvent.EpochChanged(epoch))
	}
	if next.Version() == current.Version() {
		return nil
	}
	change := netmapEvent.NetmapChanged{Version: new(big.Int).SetUint64(next.Version())}
	for _, h := range c.cfgNetmap.subscribers[event.TypeFromString(newNetmapVersionNotification)] {
		h(change)
	}
	return nil
}
