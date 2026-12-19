// Package controlplane provides the replicated catalog for private NeoFS networks.
package controlplane

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Store scopes all network state to one etcd namespace. The caller owns the client.
type Store struct {
	quotaUsage        quotaUsageCache
	ctx               context.Context
	kv                *clientv3.Client
	prefix            string
	id                string
	magic             uint32
	maxObjectSize     uint64
	tombstoneLifetime uint64
}

// newStore binds a network to a namespace on a shared etcd cluster.
func newStore(ctx context.Context, kv *clientv3.Client, prefix string) *Store {
	return &Store{ctx: ctx, kv: kv, prefix: strings.TrimRight(prefix, "/") + "/"}
}

func (s *Store) request() (context.Context, context.CancelFunc) {
	return context.WithTimeout(s.ctx, 5*time.Second)
}

var errNetworkChanged = errors.New("control plane identity changed")

// Compare the identity in the same transaction as the operation. In particular,
// the policer may garbage collect objects on a container-not-found response.
func (s *Store) matchesNetwork() clientv3.Cmp {
	return clientv3.Compare(clientv3.Value(s.prefix+identityKey), "=", s.id)
}

func (s *Store) get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	r, err := s.kv.Txn(ctx).If(s.matchesNetwork()).Then(clientv3.OpGet(key, opts...)).Commit()
	if err != nil {
		return nil, err
	}
	if !r.Succeeded {
		return nil, errNetworkChanged
	}
	return (*clientv3.GetResponse)(r.Responses[0].GetResponseRange()), nil
}

// Open creates the network on first use, or verifies the parameters stored
// by its first member. The magic number scopes both keys and request signatures.
func Open(ctx context.Context, kv *clientv3.Client, magic uint32, duration time.Duration, maxObjectSize, tombstoneLifetime uint64) (*Store, error) {
	s := newStore(ctx, kv, fmt.Sprintf("/neofs/v1/%d/", magic))
	s.magic, s.maxObjectSize, s.tombstoneLifetime = magic, maxObjectSize, tombstoneLifetime
	if err := s.initNetwork(ctx, duration); err != nil {
		return nil, err
	}
	return s, nil
}

// FollowDeletions replays durable deletion markers before watching new ones.
// Restarting after compaction is safe because removing local data is idempotent.
func (s *Store) FollowDeletions(ctx context.Context, remove func(context.Context, cid.ID) error) error {
	prefix := s.prefix + "deleted/"
	apply := func(key []byte) error {
		id, err := cid.DecodeString(string(key[len(prefix):]))
		if err != nil {
			return fmt.Errorf("decode deletion marker: %w", err)
		}
		return remove(ctx, id)
	}
	var rev int64
	for start := prefix; ; {
		read, cancel := context.WithTimeout(ctx, 5*time.Second)
		r, err := s.get(read, start, clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix)), clientv3.WithLimit(512), clientv3.WithKeysOnly(), clientv3.WithRev(rev))
		cancel()
		if err != nil {
			return err
		}
		if rev == 0 {
			rev = r.Header.Revision
		}
		for _, kv := range r.Kvs {
			if err := apply(kv.Key); err != nil {
				return err
			}
		}
		if !r.More {
			break
		}
		start = string(r.Kvs[len(r.Kvs)-1].Key) + "\x00"
	}
	watch, cancel := context.WithCancel(ctx)
	defer cancel()
	for r := range s.kv.Watch(watch, prefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1)) {
		if err := r.Err(); err != nil {
			return err
		}
		for _, e := range r.Events {
			if e.Type == clientv3.EventTypePut {
				if string(e.Kv.Value) != s.id {
					return errNetworkChanged
				}
				if err := apply(e.Kv.Key); err != nil {
					return err
				}
			}
		}
	}
	return ctx.Err()
}

// NetworkID identifies a catalog independently of its configurable magic.
func (s *Store) NetworkID() string { return s.id }

// MaxObjectSize is the negotiated object size limit in bytes.
func (s *Store) MaxObjectSize() uint64 { return s.maxObjectSize }

// TombstoneLifetime is the retention interval in seconds.
func (s *Store) TombstoneLifetime() uint64 { return s.tombstoneLifetime }
