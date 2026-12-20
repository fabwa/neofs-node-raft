package controlplane

import (
	"context"
	"strings"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	etcd "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/singleflight"
)

// Object lookups cache only quorum-confirmed point reads.
type objectReads struct {
	cache *lru.Cache[string, *etcd.TxnResponse]
	next  singleflight.Group
	mu    sync.Mutex
}

// Catalog keys here consist of fixed paths and text IDs, never NUL.
func objectReadKey(keys []string) string {
	return strings.Join(keys, "\x00")
}

func (s *Store) readObject(ctx context.Context, keys []string, ops []etcd.Op, ttl time.Duration) (*etcd.TxnResponse, error) {
	key := objectReadKey(keys)
	// A newer observed revision rules out reuse without a quorum check.
	revision, confirmed := s.floor.snapshot()
	if cached, ok := s.objectReads.cache.Get(key); ok && cached.Header.Revision == revision {
		// Never use a cached absence to authorize garbage collection.
		if time.Since(confirmed) < ttl && len(cached.Responses[0].GetResponseRange().Kvs) != 0 {
			return cached, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case r := <-s.objectRevision(): //nolint:contextcheck // One waiter must not cancel a shared quorum read.
			if r.Err != nil {
				return nil, r.Err
			}
			if r.Val == cached.Header.Revision {
				return cached, nil
			}
		}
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
