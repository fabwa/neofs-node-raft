package controlplane

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	etcd "go.etcd.io/etcd/client/v3"
)

// ContainerUsage is one storage node's physical usage of one container.
type ContainerUsage struct {
	ID      cid.ID
	Bytes   uint64
	Objects uint64
}

const (
	// UsageReportInterval is the time between storage node usage reports.
	UsageReportInterval = 5 * time.Second
	// Keep the last complete report for four reporting intervals.
	usageLeaseSeconds = int64(4 * UsageReportInterval / time.Second)
	usagePageSize     = 256
	// Keep transactions and read responses below etcd's default size limits.
	usagePagesPerWrite = 16
	usagePagesPerRead  = 32
)

// PublishUsage replaces the node's entire report, including empty reports.
// Readers use the lease ID of the current marker to select one generation.
// Partial uploads and previous generations expire without manual cleanup.
func (s *Store) PublishUsage(ctx context.Context, key []byte, usage []ContainerUsage) error {
	if len(key) == 0 {
		return errors.New("missing reporting node")
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	lease, err := s.kv.Grant(ctx, usageLeaseSeconds)
	if err != nil {
		return err
	}
	base := s.prefix + "usage/" + hex.EncodeToString(key) + "/"
	opts := etcd.WithLease(lease.ID)
	var ops []etcd.Op
	commit := func() error {
		r, err := s.kv.Txn(ctx).If(s.matchesNetwork()).Then(ops...).Commit()
		if err != nil {
			return err
		}
		if !r.Succeeded {
			return errNetworkChanged
		}
		ops = ops[:0]
		return nil
	}
	var pages int
	for page := range slices.Chunk(usage, usagePageSize) {
		data, err := json.Marshal(page)
		if err != nil {
			return err
		}
		k := fmt.Sprintf("%spages/%d/%d", base, lease.ID, pages)
		ops = append(ops, etcd.OpPut(k, string(data), opts))
		pages++
		if len(ops) == usagePagesPerWrite {
			if err = commit(); err != nil {
				return err
			}
		}
	}
	ops = append(ops, etcd.OpPut(base+"current", strconv.Itoa(pages), opts))
	return commit()
}
