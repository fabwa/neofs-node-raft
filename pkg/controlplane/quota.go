package controlplane

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"go.etcd.io/etcd/api/v3/mvccpb"
	etcd "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/singleflight"
)

// strictQuotaTTL lets the chunks of uploads share one quota lookup when no
// cache is configured. It limits how old a confirmation may be and is not
// tied to how often nodes report usage.
const strictQuotaTTL = 5 * time.Second

type quota struct {
	Soft uint64 `json:"soft"`
	Hard uint64 `json:"hard"`
}

// Missing keys mean unlimited. A malformed record must never look unlimited.
func readQuota(kvs []*mvccpb.KeyValue) (quota, error) {
	if len(kvs) == 0 {
		return quota{}, nil
	}
	var data struct{ Soft, Hard *uint64 }
	d := json.NewDecoder(bytes.NewReader(kvs[0].Value))
	d.DisallowUnknownFields()
	if err := d.Decode(&data); err != nil || !json.Valid(kvs[0].Value) || data.Soft == nil || data.Hard == nil {
		return quota{}, fmt.Errorf("invalid quota at %s", kvs[0].Key)
	}
	return quota{Soft: *data.Soft, Hard: *data.Hard}, nil
}

func remainingQuota(limit, taken uint64) uint64 {
	if limit == 0 {
		return math.MaxUint64
	}
	return limit - min(limit, taken)
}

// UploadQuotas shares quota lookups between PUTs on one storage node.
// The validator still compares every chunk's physical cost with both limits.
type UploadQuotas struct {
	Source  ObjectSource
	refresh singleflight.Group
}

// AvailableQuotasLeft uses the configured object cache. In strict mode a
// new PUT checks policy against quorum first, so chunks at the same revision
// can share a quota refresh for strictQuotaTTL.
func (q *UploadQuotas) AvailableQuotasLeft(id cid.ID, owner user.ID) (uint64, uint64, error) {
	if q.Source.grace > 0 || q.Source.CacheTTL > 0 {
		return q.Source.AvailableQuotasLeft(id, owner)
	}

	s := q.Source.store
	keys := s.quotaKeys(id, owner)
	key := objectReadKey(keys)
	ctx, cancel := s.request()
	defer cancel()
	if cached, fresh := s.cachedObject(ctx, key, strictQuotaTTL); fresh {
		return s.quotaBalance(ctx, id, owner, cached, false)
	}

	// A reader that has observed a newer revision must never join an older
	// refresh, even when the container and owner are the same.
	revision, _ := s.floor.snapshot()
	result, err, _ := q.refresh.Do(refreshKey(key, revision), func() (any, error) {
		soft, hard, err := q.Source.AvailableQuotasLeft(id, owner)
		return quota{Soft: soft, Hard: hard}, err
	})
	if err != nil {
		return 0, 0, err
	}
	left := result.(quota)
	return left.Soft, left.Hard, nil
}

func (s *Store) quotaKeys(id cid.ID, owner user.ID) []string {
	return []string{s.prefix + clockKey, s.prefix + "quotas/containers/" + id.String(), s.prefix + "quotas/users/" + owner.String()}
}

// AvailableQuotasLeft returns remaining physical bytes, including replicas.
// Leased usage reports require quorum. If accounting is unavailable the upload
// validator logs the error and proceeds.
func (o ObjectSource) AvailableQuotasLeft(id cid.ID, owner user.ID) (uint64, uint64, error) {
	s := o.store
	ctx, cancel := s.request()
	defer cancel()
	res, local, err := o.read(ctx, s.quotaKeys(id, owner)...)
	if err != nil {
		return 0, 0, err
	}
	return s.quotaBalance(ctx, id, owner, res, local)
}

func (s *Store) quotaBalance(ctx context.Context, id cid.ID, owner user.ID, res *etcd.TxnResponse, local bool) (uint64, uint64, error) {
	clock, err := decodeClock(res)
	if err != nil {
		return 0, 0, err
	}
	bucket, err := readQuota(res.Responses[1].GetResponseRange().Kvs)
	if err != nil {
		return 0, 0, err
	}
	account, err := readQuota(res.Responses[2].GetResponseRange().Kvs)
	if err != nil {
		return 0, 0, err
	}
	if bucket == (quota{}) && account == (quota{}) {
		return math.MaxUint64, math.MaxUint64, nil
	}
	if local {
		return 0, 0, errors.New("quota accounting requires catalog quorum")
	}
	used, total, err := s.quotaTaken(ctx, clock.Version, res.Header.Revision, id, owner, account != (quota{}))
	if err != nil {
		return 0, 0, fmt.Errorf("read quota usage: %w", err)
	}
	return min(remainingQuota(bucket.Soft, used), remainingQuota(account.Soft, total)),
		min(remainingQuota(bucket.Hard, used), remainingQuota(account.Hard, total)), nil
}

// Only reuse a snapshot of the same netmap while no usage report or owner
// index entry changed. In particular, a lease expiry, owner-index deletion or
// report replacement invalidates it. Without a current watch of those keys,
// the etcd revision has to match exactly.
type quotaUsageCache struct {
	mu         sync.Mutex
	version    uint64
	revision   int64
	containers map[cid.ID]uint64
	users      map[user.ID]uint64
}

func (s *Store) quotaTaken(ctx context.Context, version uint64, rev int64, id cid.ID, owner user.ID, chargeUser bool) (uint64, uint64, error) {
	cache := &s.quotaUsage
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if s.following {
		s.accounting.start(s)
	}
	if cache.containers == nil || cache.version != version ||
		cache.revision != rev && !s.accounting.unchanged(ctx, s, cache.revision, rev) {
		usage, err := s.readUsage(ctx, version, rev)
		if err != nil {
			return 0, 0, err
		}
		cache.version = version
		cache.revision = rev
		cache.containers = usage
		cache.users = make(map[user.ID]uint64)
	}
	used := cache.containers[id]
	if !chargeUser {
		return used, 0, nil
	}
	if total, ok := cache.users[owner]; ok {
		return used, total, nil
	}
	var total uint64
	_, err := s.walkContainerIDs(ctx, s.ownerPrefix(owner), rev, containerPageSize, func(bucket cid.ID) error {
		total = addUsage(total, cache.containers[bucket])
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	cache.users[owner] = total
	return used, total, nil
}

func addUsage(a, b uint64) uint64 {
	return a + min(math.MaxUint64-a, b)
}

func (s *Store) readUsage(ctx context.Context, version uint64, rev int64) (map[cid.ID]uint64, error) {
	m, err := s.readVersion(ctx, version, etcd.WithRev(rev))
	if err != nil {
		return nil, err
	}
	if len(m.Nodes()) == 0 {
		return nil, errors.New("empty netmap")
	}
	usage := make(map[cid.ID]uint64)
	for _, n := range m.Nodes() {
		key := hex.EncodeToString(n.PublicKey())
		if err := s.readNodeUsage(ctx, rev, key, usage); err != nil {
			return nil, fmt.Errorf("node %s: %w", key, err)
		}
	}
	return usage, nil
}

// readNodeUsage follows the current lease only. Paged uploads become visible
// when their marker is published. A zero-page report explicitly means empty.
func (s *Store) readNodeUsage(ctx context.Context, rev int64, key string, usage map[cid.ID]uint64) error {
	base := s.prefix + usagePrefix + key + "/"
	r, err := s.get(ctx, base+"current", etcd.WithRev(rev))
	if err != nil {
		return err
	}
	if len(r.Kvs) != 1 || r.Kvs[0].Lease == 0 {
		return errors.New("missing leased usage report")
	}
	marker := r.Kvs[0]
	pages, err := strconv.Atoi(string(marker.Value))
	if err != nil || pages < 0 {
		return errors.New("invalid usage page count")
	}
	prefix := fmt.Sprintf("%spages/%d/", base, marker.Lease)
	seen := make(map[cid.ID]struct{})
	var count int
	for start := prefix; ; {
		r, err = s.get(ctx, start, etcd.WithRange(etcd.GetPrefixRangeEnd(prefix)), etcd.WithRev(rev), etcd.WithLimit(usagePagesPerRead))
		if err != nil {
			return err
		}
		for _, kv := range r.Kvs {
			index := strings.TrimPrefix(string(kv.Key), prefix)
			i, err := strconv.Atoi(index)
			if err != nil || i < 0 || i >= pages || strconv.Itoa(i) != index ||
				kv.Lease != marker.Lease || kv.ModRevision > marker.ModRevision {
				return errors.New("inconsistent usage page")
			}
			var rows []struct {
				ID             cid.ID
				Bytes, Objects *uint64
			}
			if err := json.Unmarshal(kv.Value, &rows); err != nil {
				return err
			}
			if len(rows) == 0 || len(rows) > usagePageSize || (i < pages-1 && len(rows) != usagePageSize) {
				return errors.New("invalid usage page size")
			}
			for _, row := range rows {
				if row.ID.IsZero() || row.Bytes == nil || row.Objects == nil {
					return errors.New("incomplete usage row")
				}
				if _, ok := seen[row.ID]; ok {
					return errors.New("duplicate container usage")
				}
				seen[row.ID] = struct{}{}
				usage[row.ID] = addUsage(usage[row.ID], *row.Bytes)
			}
			count++
		}
		if !r.More {
			break
		}
		start = string(r.Kvs[len(r.Kvs)-1].Key) + "\x00"
	}
	if count != pages {
		return errors.New("incomplete usage report")
	}
	return nil
}
