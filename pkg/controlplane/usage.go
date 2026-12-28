package controlplane

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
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

// usageReports remembers the last committed report of each reporting node.
type usageReports struct {
	mu    sync.Mutex
	nodes map[string]usageReport
	// Container owners never change.
	owners map[cid.ID]user.ID
	// Network-wide usage for postponing decisions.
	totals *usageTotals
}

type usageReport struct {
	lease  etcd.LeaseID
	pages  int
	digest [sha256.Size]byte
	// Bytes per container as last written, and when.
	bytes   map[cid.ID]uint64
	written time.Time
}

// PublishUsage replaces the node's entire report, including empty reports.
// An unchanged report only renews its lease and leaves the catalog revision,
// and so the caches of all nodes, alone.
// Readers use the lease ID of the current marker to select one generation.
// A report that fits in one transaction is replaced in place under the same
// lease. A larger one takes a new lease, so that readers never observe a
// partial update. Previous generations expire without manual cleanup.
func (s *Store) PublishUsage(ctx context.Context, key []byte, usage []ContainerUsage) error {
	return s.publishUsage(ctx, key, usage, false)
}

// ReportUsage is the periodic form of PublishUsage. It also postpones changed
// reports while they are too small to matter for any quota, see withinBudget.
func (s *Store) ReportUsage(ctx context.Context, key []byte, usage []ContainerUsage) error {
	return s.publishUsage(ctx, key, usage, true)
}

func (s *Store) publishUsage(ctx context.Context, key []byte, usage []ContainerUsage, mayPostpone bool) error {
	if len(key) == 0 {
		return errors.New("missing reporting node")
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	s.usage.mu.Lock()
	defer s.usage.mu.Unlock()

	// The order of rows must not make equal reports differ.
	usage = slices.SortedFunc(slices.Values(usage), func(a, b ContainerUsage) int {
		return bytes.Compare(a.ID[:], b.ID[:])
	})
	var pages []string
	digest := sha256.New()
	for page := range slices.Chunk(usage, usagePageSize) {
		data, err := json.Marshal(page)
		if err != nil {
			return err
		}
		pages = append(pages, string(data))
		digest.Write(data)
	}
	report := usageReport{pages: len(pages)}
	digest.Sum(report.digest[:0])

	node := hex.EncodeToString(key)
	last, known := s.usage.nodes[node]
	lease := last.lease
	alive := known
	if alive {
		_, err := s.kv.KeepAliveOnce(ctx, lease)
		if errors.Is(err, rpctypes.ErrLeaseNotFound) {
			alive = false
		} else if err != nil {
			return err
		}
	}
	base := s.prefix + usagePrefix + node + "/"
	skip := alive && last.digest == report.digest
	if !skip && alive && mayPostpone && time.Since(last.written) < usageMaxAge {
		within, err := s.withinBudget(ctx, last.bytes, usage)
		// Without complete accounting there is no budget to rely on.
		skip = err == nil && within
	}
	if skip {
		// Reading the marker writes nothing and confirms it is still ours.
		r, err := s.get(ctx, base+"current")
		if err != nil {
			return err
		}
		if len(r.Kvs) == 1 && etcd.LeaseID(r.Kvs[0].Lease) == lease {
			return nil
		}
		alive = false
	}
	reuse := alive && last.pages <= usagePagesPerWrite && len(pages) <= usagePagesPerWrite
	if !reuse {
		r, err := s.kv.Grant(ctx, usageLeaseSeconds)
		if err != nil {
			return err
		}
		lease = r.ID
	}

	pageKey := func(i int) string { return fmt.Sprintf("%spages/%d/%d", base, lease, i) }
	opts := etcd.WithLease(lease)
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
	for i, data := range pages {
		ops = append(ops, etcd.OpPut(pageKey(i), data, opts))
		if !reuse && len(ops) == usagePagesPerWrite {
			if err := commit(); err != nil {
				return err
			}
		}
	}
	if reuse {
		for i := len(pages); i < last.pages; i++ {
			ops = append(ops, etcd.OpDelete(pageKey(i)))
		}
	}
	ops = append(ops, etcd.OpPut(base+"current", strconv.Itoa(len(pages)), opts))
	if err := commit(); err != nil {
		// The outcome may be unknown. Start a new generation next time.
		delete(s.usage.nodes, node)
		return err
	}
	if s.usage.nodes == nil {
		s.usage.nodes = make(map[string]usageReport)
	}
	report.lease = lease
	report.written = time.Now()
	report.bytes = make(map[cid.ID]uint64, len(usage))
	for _, u := range usage {
		report.bytes[u.ID] = u.Bytes
	}
	s.usage.nodes[node] = report
	return nil
}
