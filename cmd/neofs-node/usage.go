package main

import (
	"context"
	"time"

	"github.com/nspcc-dev/neofs-node/pkg/controlplane"
	"go.uber.org/zap"
)

// runUsage reports physical counts from local shards. The catalog reader
// filters deleted containers, so publishing needs no per-container RPCs.
func (c *cfg) runUsage(ctx context.Context) {
	if !c.needBootstrap() {
		return
	}
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		if err := c.reportUsage(ctx); err != nil && ctx.Err() == nil {
			c.log.Warn("publish storage usage", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (c *cfg) reportUsage(ctx context.Context) error {
	st := c.cfgObject.cfgLocalStorage.localStorage
	ids, err := st.ListContainers(ctx)
	if err != nil {
		return err
	}
	report := make([]controlplane.ContainerUsage, 0, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		size, count, err := st.ContainerInfo(ctx, id)
		if err != nil {
			return err
		}
		if size != 0 || count != 0 {
			report = append(report, controlplane.ContainerUsage{ID: id, Bytes: size, Objects: count})
		}
	}
	return c.plane.PublishUsage(ctx, c.binPublicKey, report)
}
