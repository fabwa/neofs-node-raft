package controlplane

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	etcd "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/singleflight"
)

// Object lookups cache only quorum-confirmed point reads.
type objectReads struct {
	cache   *lru.Cache[string, *etcd.TxnResponse]
	refresh singleflight.Group
	next    singleflight.Group
	mu      sync.Mutex
}

// Catalog keys here consist of fixed paths and text IDs, never NUL.
func objectReadKey(keys []string) string {
	return strings.Join(keys, "\x00")
}

func refreshKey(key string, revision int64) string {
	return key + "\x00" + strconv.FormatInt(revision, 10)
}

// cachedObject returns an entry which still holds at the last observed revision
// and whether it can be used without a quorum check. Never reuse an absence
// for GC.
func (s *Store) cachedObject(ctx context.Context, key string, ttl time.Duration) (*etcd.TxnResponse, bool) {
	cached, ok := s.objectReads.cache.Get(key)
	if !ok {
		return nil, false
	}
	revision, confirmed := s.floor.snapshot()
	if !s.stillHolds(ctx, key, cached, revision) {
		return nil, false
	}
	return cached, time.Since(confirmed) < ttl && len(cached.Responses[0].GetResponseRange().Kvs) != 0
}

// stillHolds reports whether a cached lookup is also the answer at revision.
// The policer removes objects of containers which are not found, so that
// answer is never carried to another revision on the word of a watch.
func (s *Store) stillHolds(ctx context.Context, key string, cached *etcd.TxnResponse, revision int64) bool {
	if cached.Header.Revision == revision {
		return true
	}
	i := 0
	for k := range strings.SplitSeq(key, "\x00") {
		if strings.HasPrefix(k, s.prefix+containerPrefix) && len(cached.Responses[i].GetResponseRange().Kvs) == 0 {
			return false
		}
		i++
	}
	return s.policyUnchanged(ctx, key, cached.Header.Revision, revision)
}

func (s *Store) readObject(ctx context.Context, keys []string, ttl time.Duration) (*etcd.TxnResponse, error) {
	key := objectReadKey(keys)
	if cached, fresh := s.cachedObject(ctx, key, ttl); fresh {
		return cached, nil
	} else if cached != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case r := <-s.objectRevision(): //nolint:contextcheck // One waiter must not cancel a shared quorum read.
			if r.Err != nil {
				return nil, r.Err
			}
			if s.stillHolds(ctx, key, cached, r.Val.(int64)) {
				return cached, nil
			}
		}
	}
	if ttl <= 0 {
		return s.fetchObject(ctx, key, keys)
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-s.refreshObject(key, keys, ttl): //nolint:contextcheck // Each waiter has its own deadline.
		if result.Err != nil {
			return nil, result.Err
		}
		if !result.Shared {
			return result.Val.(*etcd.TxnResponse), nil
		}
		// Another caller may have a shorter TTL or have observed a newer revision.
		if cached, fresh := s.cachedObject(ctx, key, ttl); fresh {
			return cached, nil
		}
		return s.fetchObject(ctx, key, keys)
	}
}

// A policy change can invalidate every reader of the same policy at once.
// Only share the refresh among readers at the same observed revision.
func (s *Store) refreshObject(key string, keys []string, ttl time.Duration) <-chan singleflight.Result {
	revision, _ := s.floor.snapshot()
	return s.objectReads.refresh.DoChan(refreshKey(key, revision), func() (any, error) {
		// A previous refresh may have finished since the initial cache miss.
		if cached, fresh := s.cachedObject(s.ctx, key, ttl); fresh {
			return cached, nil
		}
		call, cancel := s.request()
		defer cancel()
		return s.fetchObject(etcd.WithRequireLeader(call), key, keys)
	})
}

func (s *Store) fetchObject(ctx context.Context, key string, keys []string) (*etcd.TxnResponse, error) {
	ops := make([]etcd.Op, len(keys))
	for i, k := range keys {
		ops[i] = etcd.OpGet(k)
	}
	response, err := s.read(ctx, ops...)
	if err == nil {
		s.objectReads.cache.Add(key, response)
	}
	return response, err
}

// Each waiter has its own deadline. The shared call uses the store's
// lifetime so a canceled waiter cannot interrupt another caller.
func (s *Store) objectRevision() <-chan singleflight.Result {
	reads := &s.objectReads
	return reads.next.DoChan("", func() (any, error) {
		// Group waiters while the previous read runs. Close the group
		// before dispatch so a later request cannot miss a revocation.
		reads.mu.Lock()
		defer reads.mu.Unlock()
		reads.next.Forget("")

		call, cancel := s.request()
		defer cancel()
		r, err := s.read(call, etcd.OpGet(s.prefix+identityKey, etcd.WithCountOnly()))
		if err != nil {
			return nil, err
		}
		return r.Header.Revision, nil
	})
}
