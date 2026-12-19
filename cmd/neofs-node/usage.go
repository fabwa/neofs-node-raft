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
	const reportInterval = 5 * time.Second
	ticker := time.NewTicker(reportInterval)
	defer ticker.Stop()
	for {
		if err := c.reportUsage(ctx); err != nil && ctx.Err() == nil {
			c.log.Warn("publish storage usage", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *cfg) reportUsage(ctx context.Context) error {
	// A partial scan must not replace the previous leased report.
	totals, err := c.cfgObject.cfgLocalStorage.localStorage.ContainerUsage(ctx)
	if err != nil {
		return err
	}
	report := make([]controlplane.ContainerUsage, 0, len(totals))
	for id, info := range totals {
		if err := ctx.Err(); err != nil {
			return err
		}
		if info.StorageSize != 0 || info.ObjectsNumber != 0 {
			report = append(report, controlplane.ContainerUsage{ID: id, Bytes: info.StorageSize, Objects: info.ObjectsNumber})
		}
	}
	return c.plane.PublishUsage(ctx, c.binPublicKey, report)
}
